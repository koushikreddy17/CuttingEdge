"""Quantum hardware runs for the dashboard: simulator vs noisy device model vs real IBM QPU.

A run = one lab scenario (same generator as the Optimizer lab). Steps, in a background thread:
  1. tune the QAOA angles on Aer and find the exact optimum by brute force,
  2. sample the tuned circuit on the chosen target (Aer / fake IBM device / real IBM QPU),
  3. decode the measured bitstrings and compare with the ideal simulator.
Real hardware jobs wait in IBM's queue; this module polls them every 15 s.
Runs are kept in memory and, when the database is reachable, in the quantum_jobs table.
"""

from __future__ import annotations

import json
import threading
import time
import uuid

import psycopg

from common import config
from optimization.problem import Solution
from optimization.quantum import ibm
from optimization.quantum.qaoa import QuantumSolveError, solve_qaoa
from optimization.quantum.qubo import brute_force, build_qubo
from optimization.scenarios import synthetic

MAX_QUBITS = 18
_jobs: dict[str, dict] = {}
_lock = threading.Lock()
_handles: dict[str, object] = {}

SCHEMA = """CREATE TABLE IF NOT EXISTS quantum_jobs (
    run_id      TEXT PRIMARY KEY,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    target      TEXT,
    status      TEXT,
    record      JSONB
)"""


def _db():
    return psycopg.connect(config.PG_DSN, autocommit=True, connect_timeout=2)


def _save(rec: dict):
    try:
        with _db() as c:
            c.execute(SCHEMA)
            c.execute("""INSERT INTO quantum_jobs (run_id, target, status, record) VALUES (%s, %s, %s, %s)
                         ON CONFLICT (run_id) DO UPDATE SET status = EXCLUDED.status, record = EXCLUDED.record""",
                      (rec["run_id"], rec["target"], rec["status"], json.dumps(rec, default=str)))
    except psycopg.Error:
        pass                                    # the lab works without a database


def _update(run_id: str, **fields):
    with _lock:
        rec = _jobs[run_id]
        rec.update(fields)
        rec["updated"] = time.time()
        snapshot = json.loads(json.dumps(rec, default=str))
    _save(snapshot)


def list_jobs(limit: int = 20) -> list[dict]:
    with _lock:
        mem = {k: dict(v) for k, v in _jobs.items()}
    try:                                         # include runs from before a restart
        with _db() as c:
            c.execute(SCHEMA)
            for (rec,) in c.execute("SELECT record FROM quantum_jobs ORDER BY created_at DESC LIMIT %s", (limit,)):
                r = rec if isinstance(rec, dict) else json.loads(rec)
                mem.setdefault(r["run_id"], r)
    except psycopg.Error:
        pass
    return sorted(mem.values(), key=lambda r: -r.get("created", 0))[:limit]


def get(run_id: str) -> dict | None:
    with _lock:
        if run_id in _jobs:
            return dict(_jobs[run_id])
    return next((r for r in list_jobs(50) if r["run_id"] == run_id), None)


def start(drones: int, busy: float, seed: int, clustered: bool, target: str, shots: int) -> dict:
    if target != "aer" and not target.startswith(("fake:", "ibm")):
        raise ValueError(f"unknown target {target}")
    if target.startswith("ibm") and not ibm.token_configured():
        raise ValueError("IBM_QUANTUM_TOKEN is not set: create the ibm-quantum secret (see README)")
    run_id = uuid.uuid4().hex[:10]
    rec = {"run_id": run_id, "created": time.time(), "updated": time.time(), "target": target, "shots": shots,
           "scenario": {"drones": drones, "busy": busy, "seed": seed, "clustered": clustered},
           "status": "PREPARING", "steps": []}
    with _lock:
        _jobs[run_id] = rec
    _save(rec)
    threading.Thread(target=_run, args=(run_id,), name=f"qjob-{run_id}", daemon=True).start()
    return dict(rec)


def _step(run_id: str, text: str):
    with _lock:
        _jobs[run_id]["steps"].append({"t": time.time(), "text": text})


def _run(run_id: str):
    rec = get(run_id)
    sc, target, shots = rec["scenario"], rec["target"], rec["shots"]
    try:
        problem = synthetic(sc["drones"], seed=sc["seed"], busy_fraction=sc["busy"], clustered=sc["clustered"],
                            t0_epoch=float(int(time.time())))
        model = build_qubo(problem, 3)
        if not 0 < model.n <= MAX_QUBITS:
            raise ValueError(f"{model.n} qubits: choose 2-6 drones (at most {MAX_QUBITS} qubits)")
        _step(run_id, f"QUBO built: {model.n} qubits, {model.conflict_pairs} conflict couplings")
        bits, _ = brute_force(model)
        chosen, _ = model.decode(bits)
        optimum = Solution(chosen, {}, "optimum").total_cost if chosen else None
        _step(run_id, f"exact optimum by brute force over 2^{model.n} states: cost {optimum:.1f}")
        tuned = solve_qaoa(problem, max_qubits=MAX_QUBITS)
        d = tuned.details
        _step(run_id, f"angles tuned on Aer: {d['evaluations']} evaluations, p = {d['reps']}")
        ideal_counts = ibm.run_aer(ibm.bound_circuit(model, d["optimal_params"], d["reps"]), shots)
        ideal = ibm.analyse(model, ideal_counts, optimum)
        _update(run_id, qubits=model.n, reps=d["reps"], optimal_params=d["optimal_params"], optimum_cost=optimum,
                logical_depth=d["circuit_depth"], logical_two_qubit_gates=d["two_qubit_gates"], ideal=ideal,
                status="SUBMITTING")
        job, info = ibm.submit(target, model, d["optimal_params"], d["reps"], shots)
        _update(run_id, backend=info["backend"], real_hardware=info["real_hardware"], ibm_job_id=info["job_id"],
                transpiled=info.get("transpiled"), pending_jobs_at_submit=info.get("pending_jobs_at_submit"),
                status="QUEUED" if info["real_hardware"] else "RUNNING", submitted=time.time())
        _step(run_id, f"submitted to {info['backend']}" + (f" (job {info['job_id']})" if info["job_id"] else ""))
        if job is None:                                    # Aer: already done
            counts = info["counts"]
        else:
            _handles[run_id] = job
            if info["real_hardware"]:
                last = None
                while True:
                    st = ibm.poll(info["job_id"])
                    if st["status"] != last:
                        _step(run_id, f"IBM job status: {st['status']}")
                        last = st["status"]
                    _update(run_id, status=st["status"] if st["status"] != "DONE" else "FETCHING")
                    if st["status"] in ("DONE", "ERROR", "CANCELLED"):
                        if st["status"] != "DONE":
                            raise ibm.QuantumHardwareError(st.get("error") or f"job {st['status'].lower()}")
                        break
                    time.sleep(15)
            counts = ibm.counts_from_result(job.result())
            if info["real_hardware"]:
                _update(run_id, usage=ibm.usage(job))
        measured = ibm.analyse(model, counts, optimum)
        _update(run_id, measured=measured, status="DONE", finished=time.time())
        _step(run_id, f"done: {100 * measured['valid_fraction']:.1f}% valid samples, best valid cost "
                      f"{measured['best_valid_cost']} (optimum {measured['optimum_cost']})")
    except (QuantumSolveError, ibm.QuantumHardwareError, ValueError) as e:
        _update(run_id, status="ERROR", error=str(e), finished=time.time())
    except Exception as e:                                 # report anything else on the dashboard
        _update(run_id, status="ERROR", error=f"{type(e).__name__}: {e}", finished=time.time())
    finally:
        _handles.pop(run_id, None)
