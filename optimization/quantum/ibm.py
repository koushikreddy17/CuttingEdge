"""QAOA on real IBM quantum hardware (IBM Quantum Platform, Qiskit Runtime)  [US5 + US9].

The same QAOA circuit as qaoa.py, with the angles tuned on the Aer simulator, is sampled
on a quantum processor through Qiskit Runtime's SamplerV2:

    target "aer"              ideal simulator (no noise), runs here
    target "fake:<FakeFez>"   a local noisy simulator built from an IBM device's real
                              calibration data (qiskit_ibm_runtime.fake_provider), runs here
    target "ibm"              the least busy real IBM QPU your account can use
    target "ibm:<ibm_fez>"    that specific real QPU

Real hardware needs an IBM Quantum Platform API key in IBM_QUANTUM_TOKEN (and, if your
account has several instances, IBM_QUANTUM_INSTANCE = the instance CRN or name). Jobs wait
in IBM's queue (seconds to hours), so submission is asynchronous: submit() returns at once
and poll() checks the job. The free Open Plan allows 10 minutes of QPU time per 28 days;
one job here (a few thousand shots of a 6-18 qubit circuit) uses a few seconds.

Why tune on the simulator: QAOA needs ~60 circuit evaluations to tune its angles. On the
Open Plan every evaluation would be a separate queued job, so we tune where it is free and
spend hardware time on the final sampling, which is what we compare (simulator vs noisy
model vs real QPU).

Check your setup from the repo root:   python -m optimization.quantum.ibm --check
"""

from __future__ import annotations

import argparse
import os
import threading
import time

import numpy as np
from qiskit.transpiler import generate_preset_pass_manager

from optimization.quantum.qaoa import qaoa_circuit
from optimization.quantum.qubo import QuboModel

FAKE_BACKENDS = ("FakeFez", "FakeTorino", "FakeBrisbane")
TWO_QUBIT_GATES = ("cz", "ecr", "cx", "rzz")


class QuantumHardwareError(RuntimeError):
    """IBM Quantum is not configured or not reachable."""


# ---- service --------------------------------------------------------------------------------

_service = None
_service_lock = threading.Lock()


def token_configured() -> bool:
    return bool(os.getenv("IBM_QUANTUM_TOKEN", "").strip())


def service():
    """QiskitRuntimeService from the environment (cached)."""
    global _service
    with _service_lock:
        if _service is not None:
            return _service
        if not token_configured():
            raise QuantumHardwareError("IBM_QUANTUM_TOKEN is not set (see README: IBM Quantum)")
        from qiskit_ibm_runtime import QiskitRuntimeService
        try:
            _service = QiskitRuntimeService(
                channel=os.getenv("IBM_QUANTUM_CHANNEL", "ibm_quantum_platform"),
                token=os.environ["IBM_QUANTUM_TOKEN"].strip(),
                instance=os.getenv("IBM_QUANTUM_INSTANCE") or None)
        except Exception as e:                            # bad key, no network, ...
            raise QuantumHardwareError(f"could not connect to IBM Quantum: {type(e).__name__}: {e}") from e
        return _service


def status() -> dict:
    """What the dashboard shows: is a key configured, which QPUs are there, how busy."""
    out = {"token_configured": token_configured(), "instance": os.getenv("IBM_QUANTUM_INSTANCE") or None,
           "fake_backends": list(FAKE_BACKENDS), "backends": [], "error": None}
    if not out["token_configured"]:
        return out
    try:
        for b in service().backends(operational=True, simulator=False):
            try:
                pending = b.status().pending_jobs
            except Exception:
                pending = None
            out["backends"].append({"name": b.name, "qubits": b.num_qubits, "pending_jobs": pending})
        out["backends"].sort(key=lambda b: (b["pending_jobs"] is None, b["pending_jobs"] or 0))
    except QuantumHardwareError as e:
        out["error"] = str(e)
    except Exception as e:
        out["error"] = f"{type(e).__name__}: {e}"
    return out


def resolve_backend(target: str, n_qubits: int):
    """target -> (backend object, display name, is_real_hardware)."""
    if target.startswith("fake:"):
        from qiskit_ibm_runtime import fake_provider
        name = target.split(":", 1)[1] or FAKE_BACKENDS[0]
        if name not in FAKE_BACKENDS:
            raise QuantumHardwareError(f"unknown fake backend {name!r}; choose one of {', '.join(FAKE_BACKENDS)}")
        b = getattr(fake_provider, name)()
        return b, f"{name} (noisy local model of {b.name})", False
    if target == "ibm" or target.startswith("ibm:"):
        svc = service()
        name = target.split(":", 1)[1] if ":" in target else ""
        try:
            b = svc.backend(name) if name else svc.least_busy(min_num_qubits=n_qubits, operational=True,
                                                               simulator=False)
        except Exception as e:
            raise QuantumHardwareError(f"no IBM backend available: {type(e).__name__}: {e}") from e
        return b, b.name, True
    raise QuantumHardwareError(f"unknown target {target!r}")


# ---- circuit and results ------------------------------------------------------------------

def bound_circuit(model: QuboModel, params: list[float], reps: int):
    qc, gamma, beta = qaoa_circuit(model, reps)
    return qc.assign_parameters(dict(zip([*gamma, *beta], params)))


def transpile_for(backend, circuit, seed: int = 7):
    pm = generate_preset_pass_manager(optimization_level=1, backend=backend, seed_transpiler=seed)
    isa = pm.run(circuit)
    ops = isa.count_ops()
    return isa, {"depth": isa.depth(), "two_qubit_gates": int(sum(v for g, v in ops.items() if g in TWO_QUBIT_GATES)),
                 "gates": {k: int(v) for k, v in ops.items()}}


def analyse(model: QuboModel, counts: dict[str, int], optimum_cost: float | None) -> dict:
    """Decode measured bitstrings: share of valid plans, best plan found, probability of the optimum."""
    keys = list(counts)
    bits = np.array([[int(c) for c in k.replace(" ", "")[::-1]] for k in keys], dtype=np.int8)
    freq = np.array([counts[k] for k in keys], dtype=float)
    energy = model.energies(bits)
    total = freq.sum()
    valid = best_cost = 0.0
    best_cost = None
    best_bits = None
    optimal = 0.0
    samples = []
    for b, e, f in zip(bits, energy, freq):
        chosen, _ = model.decode(b)
        cost = round(sum(o.cost for o in chosen.values()), 1) if chosen else None
        is_opt = chosen is not None and optimum_cost is not None and abs(cost - round(optimum_cost, 1)) < 0.05
        if chosen is not None:
            valid += f
            if best_cost is None or cost < best_cost:
                best_cost, best_bits = cost, b
        if is_opt:
            optimal += f
        samples.append({"bits": "".join(str(int(x)) for x in b), "count": int(f), "energy": round(float(e), 5),
                        "valid": chosen is not None, "cost": cost, "optimal": bool(is_opt)})
    by_count = sorted(samples, key=lambda s: -s["count"])[:25]
    by_energy = sorted(samples, key=lambda s: s["energy"])[:15]
    top = sorted({s["bits"]: s for s in by_count + by_energy}.values(), key=lambda s: s["energy"])
    return {"shots": int(total), "distinct_outcomes": len(keys),
            "valid_fraction": round(valid / total, 4) if total else 0.0,
            "optimum_probability": round(optimal / total, 4) if total else 0.0,
            "best_valid_cost": best_cost, "optimum_cost": round(optimum_cost, 1) if optimum_cost is not None else None,
            "found_optimum": best_cost is not None and optimum_cost is not None and abs(best_cost - round(optimum_cost, 1)) < 0.05,
            "best_bits": "".join(str(int(x)) for x in best_bits) if best_bits is not None else None,
            "top_samples": top}


def counts_from_result(result) -> dict[str, int]:
    data = result[0].data
    register = getattr(data, "meas", None)
    if register is None:                                   # any classical register name
        register = next(iter(data.values())) if hasattr(data, "values") else getattr(data, next(iter(data)))
    return register.get_counts()


def run_aer(circuit, shots: int, seed: int = 11) -> dict[str, int]:
    from qiskit_aer import AerSimulator
    from qiskit import transpile
    sim = AerSimulator(seed_simulator=seed)
    return sim.run(transpile(circuit, sim), shots=shots).result().get_counts()


def submit(target: str, model: QuboModel, params: list[float], reps: int, shots: int = 4096):
    """Start the job. Returns (handle, info). handle.result() blocks; for real hardware use
    poll() / fetch() with info['job_id'] instead (the queue can take a long time)."""
    circuit = bound_circuit(model, params, reps)
    if target == "aer":
        return None, {"backend": "Qiskit Aer (ideal simulator)", "real_hardware": False,
                      "counts": run_aer(circuit, shots), "transpiled": None, "job_id": None}
    from qiskit_ibm_runtime import SamplerV2
    backend, name, real = resolve_backend(target, model.n)
    isa, tinfo = transpile_for(backend, circuit)
    info = {"backend": name, "backend_name": backend.name, "real_hardware": real, "transpiled": tinfo,
            "job_id": None, "pending_jobs_at_submit": None}
    if real:
        try:
            info["pending_jobs_at_submit"] = backend.status().pending_jobs
        except Exception:
            pass
    sampler = SamplerV2(mode=backend)
    if real:
        # error suppression that costs no extra QPU time: dynamical decoupling on idle qubits
        sampler.options.dynamical_decoupling.enable = True
        sampler.options.dynamical_decoupling.sequence_type = "XY4"
    job = sampler.run([isa], shots=shots)
    info["job_id"] = job.job_id()
    return job, info


def poll(job_id: str) -> dict:
    """Status of a real IBM job: QUEUED / RUNNING / DONE / ERROR / CANCELLED (+ usage when done)."""
    job = service().job(job_id)
    st = job.status()
    st = st if isinstance(st, str) else getattr(st, "name", str(st))
    out = {"status": st, "job": job}
    if st == "ERROR":
        try:
            out["error"] = job.error_message()
        except Exception:
            out["error"] = "job failed"
    return out


def usage(job) -> dict:
    try:
        m = job.metrics()
        ts = m.get("timestamps") or {}
        use = m.get("usage") or {}
        qs = use.get("quantum_seconds") or use.get("seconds")
        if qs is None and ts.get("running") and ts.get("finished"):
            from datetime import datetime
            parse = lambda v: datetime.fromisoformat(str(v).replace("Z", "+00:00"))
            qs = round((parse(ts["finished"]) - parse(ts["running"])).total_seconds(), 1)   # time on the QPU side
        return {"quantum_seconds": qs, "created": ts.get("created"), "running": ts.get("running"),
                "finished": ts.get("finished")}
    except Exception:
        return {}


# ---- command-line check -------------------------------------------------------------------------

def _check(target: str, shots: int, drones: int):
    from optimization.quantum.qaoa import solve_qaoa
    from optimization.quantum.qubo import brute_force, build_qubo
    from optimization.problem import Solution
    from optimization.scenarios import synthetic
    print(f"IBM_QUANTUM_TOKEN set: {token_configured()}")
    if target.startswith("ibm"):
        st = status()
        if st["error"]:
            raise SystemExit(f"IBM Quantum: {st['error']}")
        print("Real QPUs available to this account (least busy first):")
        for b in st["backends"]:
            print(f"   {b['name']:<16} {b['qubits']:>4} qubits   {b['pending_jobs']} jobs waiting")
    problem = synthetic(drones, seed=1, busy_fraction=0.7, clustered=True)
    model = build_qubo(problem, 3)
    qaoa = solve_qaoa(problem, max_qubits=20)
    bits, _ = brute_force(model)
    chosen, _ = model.decode(bits)
    optimum = Solution(chosen, {}, "optimum").total_cost
    print(f"{drones} drones -> {model.n} qubits; angles tuned on Aer ({qaoa.details['evaluations']} evaluations)")
    job, info = submit(target, model, qaoa.details["optimal_params"], qaoa.details["reps"], shots)
    print(f"submitted to {info['backend']}" + (f"  job id {info['job_id']}" if info["job_id"] else ""))
    if info.get("transpiled"):
        print(f"   transpiled for the device: depth {info['transpiled']['depth']}, "
              f"{info['transpiled']['two_qubit_gates']} two-qubit gates")
    if job is None:
        counts = info["counts"]
    else:
        t0 = time.time()
        while info["real_hardware"]:
            st = poll(info["job_id"])["status"]
            print(f"   {time.strftime('%H:%M:%S')}  {st}")
            if st in ("DONE", "ERROR", "CANCELLED"):
                break
            time.sleep(15)
        counts = counts_from_result(job.result())
        print(f"   finished after {time.time() - t0:.0f} s; usage {usage(job)}")
    a = analyse(model, counts, optimum)
    print(f"valid plans in {100 * a['valid_fraction']:.1f}% of shots, optimum in {100 * a['optimum_probability']:.2f}%,"
          f" best valid cost {a['best_valid_cost']} (optimum {a['optimum_cost']}) -> found optimum: {a['found_optimum']}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description="Check the IBM Quantum connection with a small QAOA job")
    ap.add_argument("--check", action="store_true", help="run the check (default target: fake:FakeFez)")
    ap.add_argument("--target", default="fake:FakeFez", help="aer | fake:FakeFez | ibm | ibm:<backend name>")
    ap.add_argument("--shots", type=int, default=4096)
    ap.add_argument("--drones", type=int, default=3)
    args = ap.parse_args()
    try:
        _check(args.target, args.shots, args.drones)
    except QuantumHardwareError as e:
        raise SystemExit(f"IBM Quantum: {e}")
