"""AeroQuanta Control Center  —  operator UI backend.

Serves the single-page UI (ui/static) and a small JSON API over the live PostgreSQL
tables and the optimizer:

    GET  /api/state   drones, vertiports, recent events, pipeline metrics      (polled every 1 s)
    GET  /api/slots   current and upcoming vertiport slots                      (polled every 2 s)
    POST /api/plan    run an optimizer on the live fleet ("compare" runs all three)
    GET  /api/plan    the last plan
    POST /api/lab     synthetic scenario: greedy vs genetic vs QAOA vs exact optimum

Run from the repo root:
    python -m ui.server                  # http://localhost:8000, database from PG_DSN
"""

from __future__ import annotations

import os
import threading
import time
from pathlib import Path

import psycopg
import uvicorn
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from common import config
from common.vertiports import SITES
from optimization.classical.genetic import solve_genetic
from optimization.classical.greedy import solve_greedy
from optimization.hybrid import HybridOptimizer
from optimization.problem import Problem, Solution, closest_approach, validate
from optimization.quantum.qaoa import QuantumSolveError, solve_qaoa
from optimization.quantum.qubo import brute_force, build_qubo
from optimization.scenarios import from_database, synthetic

STATIC = Path(__file__).resolve().parent / "static"
MAX_QUBITS = 18

app = FastAPI(title="AeroQuanta Control Center", docs_url="/api/docs")
app.mount("/static", StaticFiles(directory=STATIC), name="static")
_last_plan: dict | None = None
_plan_lock = threading.Lock()


def db():
    return psycopg.connect(config.PG_DSN, autocommit=True, connect_timeout=3)


@app.get("/")
def index():
    return FileResponse(STATIC / "index.html")


# ---- live data ------------------------------------------------------------------------

@app.get("/api/state")
def state():
    out = {"server_time": time.time(), "db": "ok", "drones": [], "vertiports": [], "events": [], "metrics": {},
           "sites": {k: {"lat": v[0], "lon": v[1], "pads": v[2]} for k, v in SITES.items()}}
    try:
        with db() as conn:
            out["drones"] = [dict(zip(
                ("id", "lat", "lon", "alt_m", "heading_deg", "speed_mps", "battery_pct", "status", "dest", "age_s"), r))
                for r in conn.execute(
                    """SELECT drone_id, lat, lon, alt_m, heading_deg, speed_mps, battery_pct, status,
                              destination_vertiport, extract(epoch FROM now() - updated_at)::float
                       FROM fleet_state WHERE updated_at > now() - interval '60 seconds' ORDER BY drone_id""")]
            out["vertiports"] = [dict(zip(
                ("id", "lat", "lon", "status", "pads_total", "pads_available", "queue_length", "queue", "pads", "age_s"), r))
                for r in conn.execute(
                    """SELECT vertiport_id, lat, lon, status, pads_total, pads_available, queue_length, queue, pads,
                              extract(epoch FROM now() - updated_at)::float
                       FROM vertiport_state ORDER BY vertiport_id""")]
            out["events"] = [dict(zip(("ts", "source_id", "source_type", "event_type", "severity", "details"), r))
                             for r in conn.execute(
                    """SELECT extract(epoch FROM ts)::float, source_id, source_type, event_type, severity, details
                       FROM events ORDER BY ts DESC LIMIT 25""")]
            tel, p50, p95 = conn.execute(
                """SELECT count(*) FILTER (WHERE ingested_at > now() - interval '10 seconds') / 10.0,
                          percentile_cont(0.5) WITHIN GROUP (ORDER BY lat),
                          percentile_cont(0.95) WITHIN GROUP (ORDER BY lat)
                   FROM (SELECT ingested_at, extract(epoch FROM ingested_at - ts) * 1000 AS lat
                         FROM telemetry WHERE ingested_at > now() - interval '30 seconds') t""").fetchone()
            vps = conn.execute("SELECT count(*) / 10.0 FROM vertiport_status "
                               "WHERE ingested_at > now() - interval '10 seconds'").fetchone()[0]
            ev5 = conn.execute("SELECT count(*) FROM events WHERE ts > now() - interval '5 minutes'").fetchone()[0]
            out["metrics"] = {"telemetry_per_s": float(tel or 0), "snapshots_per_s": float(vps or 0),
                              "latency_p50_ms": round(p50, 1) if p50 is not None else None,
                              "latency_p95_ms": round(p95, 1) if p95 is not None else None,
                              "events_5min": ev5}
    except psycopg.errors.UndefinedTable:
        out["db"] = "waiting"          # Fleet State Manager has not created its tables yet
    except psycopg.OperationalError as e:
        out["db"] = "unavailable"
        out["db_error"] = str(e).strip().splitlines()[0]
    return out


@app.get("/api/slots")
def slots(horizon_s: int = 600):
    try:
        with db() as conn:
            rows = conn.execute(
                """SELECT vertiport_id, pad_id, extract(epoch FROM start_ts)::float, extract(epoch FROM end_ts)::float,
                          state, purpose, reserved_by
                   FROM vertiport_slots
                   WHERE end_ts > now() AND start_ts < now() + make_interval(secs => %s)
                   ORDER BY vertiport_id, pad_id, start_ts""", (horizon_s,)).fetchall()
            now = conn.execute("SELECT extract(epoch FROM now())::float").fetchone()[0]
    except (psycopg.errors.UndefinedTable, psycopg.OperationalError):
        return {"server_time": time.time(), "slots": []}
    keys = ("vertiport_id", "pad_id", "start", "end", "state", "purpose", "reserved_by")
    return {"server_time": now, "slots": [dict(zip(keys, r)) for r in rows]}


# ---- planning on the live fleet ---------------------------------------------------------

class PlanRequest(BaseModel):
    solver: str = Field("hybrid", pattern="^(hybrid|qaoa|genetic|greedy|compare)$")
    max_drones: int | None = Field(5, ge=1, le=200)
    timeout_s: float = Field(30, gt=0, le=120)


def load_problem(max_drones: int | None) -> Problem:
    with db() as conn:
        return from_database(conn, max_drones=max_drones)


def run_solver(problem: Problem, name: str, timeout_s: float = 30) -> Solution:
    if name == "greedy":
        return solve_greedy(problem)
    if name == "genetic":
        return solve_genetic(problem, time_budget_s=2.0)
    if name == "qaoa":
        return solve_qaoa(problem, max_qubits=MAX_QUBITS)
    return HybridOptimizer(quantum_timeout_s=timeout_s, max_qubits=MAX_QUBITS).solve(problem)


def plan_json(problem: Problem, sol: Solution) -> dict:
    d = sol.to_dict(problem)
    d["valid"] = not validate(problem, sol)
    gap = closest_approach(sol)
    d["closest_approach_m"] = round(gap, 1) if gap is not None else None
    return d


@app.post("/api/plan")
def plan(req: PlanRequest):
    global _last_plan
    try:
        problem = load_problem(req.max_drones)
    except (psycopg.errors.UndefinedTable, psycopg.OperationalError) as e:
        raise HTTPException(503, f"database not ready: {str(e).strip().splitlines()[0]}")
    if not problem.drones:
        raise HTTPException(409, "no active drones in fleet_state - is the drone simulator running?")
    names = ["greedy", "genetic", "qaoa"] if req.solver == "compare" else [req.solver]
    plans = {}
    with _plan_lock:                       # one optimizer run at a time
        for name in names:
            try:
                plans[name] = plan_json(problem, run_solver(problem, name, req.timeout_s))
            except QuantumSolveError as e:
                plans[name] = {"solver": name, "error": str(e)}
    _last_plan = {"created": time.time(), "t0": problem.t0_epoch, "requested": req.solver,
                  "drones_considered": [d.id for d in problem.drones], "plans": plans}
    return _last_plan


@app.get("/api/plan")
def last_plan():
    return _last_plan or {"plans": {}}


# ---- optimizer lab (synthetic) --------------------------------------------------------------

class LabRequest(BaseModel):
    drones: int = Field(4, ge=1, le=60)
    clustered: bool = True
    busy: float = Field(0.7, ge=0, le=0.95)
    seed: int = 1


@app.post("/api/lab")
def lab(req: LabRequest):
    problem = synthetic(req.drones, seed=req.seed, busy_fraction=req.busy, clustered=req.clustered,
                        t0_epoch=float(int(time.time())))
    plans: dict[str, dict] = {}
    with _plan_lock:
        plans["greedy"] = plan_json(problem, solve_greedy(problem))
        plans["genetic"] = plan_json(problem, solve_genetic(problem, time_budget_s=2.0))
        model = build_qubo(problem, 3)
        qubo = {"qubits": model.n, "conflict_pairs": model.conflict_pairs, "couplings": len(model.quadratic),
                "max_qubits": MAX_QUBITS}
        optimum_cost = None
        if 0 < model.n <= MAX_QUBITS:
            bits, _ = brute_force(model)
            chosen, _ = model.decode(bits)
            if chosen:
                opt = Solution(chosen, dict(model.excluded), "optimum")
                plans["optimum"] = plan_json(problem, opt)
                optimum_cost = opt.total_cost
            try:
                plans["qaoa"] = plan_json(problem, solve_qaoa(problem, max_qubits=MAX_QUBITS))
            except QuantumSolveError as e:
                plans["qaoa"] = {"solver": "qaoa", "error": str(e)}
        else:
            plans["qaoa"] = {"solver": "qaoa", "error": f"skipped: {model.n} qubits needed, budget is {MAX_QUBITS}"}
    if "qaoa" in plans and "routes" in plans["qaoa"] and optimum_cost is not None:
        plans["qaoa"]["hit_optimum"] = abs(plans["qaoa"]["total_cost"] - round(optimum_cost, 1)) < 0.05
        for s in plans["qaoa"]["details"].get("top_samples", []):
            s["optimal"] = s["valid"] and s["cost"] is not None and abs(s["cost"] - optimum_cost) < 0.05
    return {
        "t0": problem.t0_epoch,
        "drones": [{"id": d.id, "lat": d.lat, "lon": d.lon, "priority": d.priority, "battery_pct": round(d.battery_pct, 1),
                    "preferred": d.preferred, "speed_mps": round(d.speed_mps, 1)} for d in problem.drones],
        "vertiports": [{"id": v.id, "lat": v.lat, "lon": v.lon, "pads": SITES[v.id][2]} for v in problem.vertiports.values()],
        "free_slots": len(problem.slots), "layers_m": list(problem.config.layers_m),
        "separation_m": problem.config.separation_m, "qubo": qubo, "plans": plans,
    }


def main():
    uvicorn.run(app, host=os.getenv("UI_HOST", "0.0.0.0"), port=int(os.getenv("UI_PORT", "8000")), log_level="warning")


if __name__ == "__main__":
    main()
