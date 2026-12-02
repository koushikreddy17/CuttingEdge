"""AeroQuanta Control Center  —  operator UI backend.

Serves the single-page UI (ui/static) and a small JSON API over the live PostgreSQL
tables and the optimizer:

    GET  /api/state   drones, vertiports, recent events, pipeline metrics      (polled every 1 s)
    GET  /api/slots   current and upcoming vertiport slots                      (polled every 2 s)
    POST /api/plan    run an optimizer on the live fleet ("compare" runs all three)
    GET  /api/plan    the last plan
    POST /api/lab     synthetic scenario: greedy vs genetic vs QAOA vs exact optimum
    GET  /api/routing           route service status over gRPC + dispatched routes  [US7, US8]
    POST /api/routing/replan    re-plan now (all flying drones, or only those that need it)
    POST /api/routing/auto      automatic re-routing on / off
    GET  /api/quantum/status    IBM Quantum configuration and available QPUs
    POST /api/quantum/run       sample a lab scenario on Aer / a noisy IBM model / a real IBM QPU
    GET  /api/quantum/jobs      runs and their results
    GET  /api/evaluation        live KPIs (Kafka vs gRPC latency, landings, re-routes, solvers)  [US9]
    POST /api/evaluation/benchmark   quantum vs classical benchmark (background)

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
from ui import evaluation, quantum_jobs, routing_client

STATIC = Path(__file__).resolve().parent / "static"
MAX_QUBITS = 18

app = FastAPI(title="AeroQuanta Control Center", docs_url="/api/docs")
app.mount("/static", StaticFiles(directory=STATIC), name="static")


@app.middleware("http")
async def revalidate_page_and_scripts(request, call_next):
    """Browsers must re-check the page and our own JS/CSS on every load, so an updated
    image is picked up by a normal refresh (bundled libraries may still be cached)."""
    response = await call_next(request)
    path = request.url.path
    if path == "/" or (path.startswith("/static/") and not path.startswith("/static/vendor/")):
        response.headers["Cache-Control"] = "no-cache"
    return response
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
            out["routes"] = dispatched_routes(conn)
    except psycopg.errors.UndefinedTable:
        out["db"] = "waiting"          # Fleet State Manager has not created its tables yet
    except psycopg.OperationalError as e:
        out["db"] = "unavailable"
        out["db_error"] = str(e).strip().splitlines()[0]
    return out


def dispatched_routes(conn) -> list[dict]:
    """Routes the route service sent over gRPC and the drones are flying now  [US7]."""
    try:
        rows = conn.execute(
            """SELECT DISTINCT ON (a.drone_id) a.drone_id, a.kind, a.vertiport_id, a.pad_id, a.slot_id, a.altitude_m,
                      a.layer, extract(epoch FROM a.depart_at)::float, extract(epoch FROM a.arrive_at)::float,
                      extract(epoch FROM a.window_start)::float, a.status, a.booking_status, a.solver, a.reason,
                      a.rtt_ms, f.lat, f.lon
               FROM route_assignments a JOIN fleet_state f ON f.drone_id = a.drone_id
               WHERE a.status IN ('SENT', 'RECEIVED') AND a.window_end > now() - interval '20 seconds'
                 AND f.updated_at > now() - interval '60 seconds'
               ORDER BY a.drone_id, a.sent_at DESC""").fetchall()
    except psycopg.errors.UndefinedTable:
        return []
    keys = ("drone_id", "kind", "vertiport_id", "pad_id", "slot_id", "altitude_m", "layer", "depart_at", "arrive_at",
            "window_start", "status", "booking_status", "solver", "reason", "rtt_ms", "lat", "lon")
    out = []
    for r in rows:
        d = dict(zip(keys, r))
        site = SITES.get(d["vertiport_id"])
        if site:
            d["target_lat"], d["target_lon"] = site[0], site[1]
            out.append(d)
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


# ---- route service (gRPC)  [US7, US8] ---------------------------------------------------------

@app.get("/api/routing")
def routing():
    out = routing_client.status()
    out["plans"], out["assignments"] = [], []
    try:
        with db() as conn:
            out["plans"] = [dict(zip(("plan_id", "created", "trigger", "solver", "drones", "assigned", "qubits",
                                      "fallback_reason", "runtime_s", "total_cost", "valid"), r))
                            for r in conn.execute(
                """SELECT plan_id, extract(epoch FROM created_at)::float, trigger, solver, drones, assigned, qubits,
                          fallback_reason, runtime_s, total_cost, valid
                   FROM route_plans ORDER BY created_at DESC LIMIT 12""")]
            out["assignments"] = [dict(zip(("drone_id", "kind", "vertiport_id", "pad_id", "altitude_m", "window_start",
                                            "status", "booking_status", "booking_reason", "rtt_ms", "solver", "reason",
                                            "sent_at"), r))
                                  for r in conn.execute(
                """SELECT drone_id, kind, vertiport_id, pad_id, altitude_m, extract(epoch FROM window_start)::float,
                          status, booking_status, booking_reason, rtt_ms, solver, reason, extract(epoch FROM sent_at)::float
                   FROM route_assignments ORDER BY sent_at DESC LIMIT 40""")]
    except (psycopg.errors.UndefinedTable, psycopg.OperationalError):
        pass
    return out


class ReplanRequest(BaseModel):
    all_active: bool = False


@app.post("/api/routing/replan")
def routing_replan(req: ReplanRequest):
    try:
        return routing_client.replan(req.all_active)
    except routing_client.grpc.RpcError as e:
        raise HTTPException(503, f"route service unreachable: {routing_client.unavailable(e)['error']}")


class AutoRequest(BaseModel):
    enabled: bool


@app.post("/api/routing/auto")
def routing_auto(req: AutoRequest):
    try:
        return routing_client.set_auto(req.enabled)
    except routing_client.grpc.RpcError as e:
        raise HTTPException(503, f"route service unreachable: {routing_client.unavailable(e)['error']}")


# ---- quantum hardware (IBM Quantum) ------------------------------------------------------------

_ibm_status_cache: dict = {"t": 0.0, "value": None}


@app.get("/api/quantum/status")
def quantum_status(refresh: bool = False):
    from optimization.quantum import ibm
    if refresh or _ibm_status_cache["value"] is None or time.time() - _ibm_status_cache["t"] > 60:
        _ibm_status_cache.update(t=time.time(), value=ibm.status())
    return _ibm_status_cache["value"]


class QuantumRunRequest(BaseModel):
    drones: int = Field(3, ge=2, le=6)
    busy: float = Field(0.7, ge=0, le=0.95)
    seed: int = 1
    clustered: bool = True
    target: str = Field("fake:FakeFez", pattern=r"^(aer|fake:[A-Za-z]+|ibm(:[A-Za-z0-9_]+)?)$")
    shots: int = Field(4096, ge=256, le=20000)


@app.post("/api/quantum/run")
def quantum_run(req: QuantumRunRequest):
    try:
        return quantum_jobs.start(req.drones, req.busy, req.seed, req.clustered, req.target, req.shots)
    except ValueError as e:
        raise HTTPException(400, str(e))


@app.get("/api/quantum/jobs")
def quantum_list():
    return {"jobs": quantum_jobs.list_jobs()}


@app.get("/api/quantum/jobs/{run_id}")
def quantum_job(run_id: str):
    rec = quantum_jobs.get(run_id)
    if rec is None:
        raise HTTPException(404, "no such run")
    return rec


# ---- evaluation  [US9] -----------------------------------------------------------------------------

@app.get("/api/evaluation")
def evaluation_kpis(window_min: int = 30):
    out = evaluation.kpis(max(1, min(240, window_min)))
    out["benchmark"] = evaluation.benchmark_state()
    return out


class BenchmarkRequest(BaseModel):
    sizes: list[int] = Field(default_factory=lambda: [2, 3, 4, 5, 6, 10, 25])
    trials: int = Field(2, ge=1, le=5)
    scenario: str = Field("clustered", pattern="^(clustered|spread)$")


@app.post("/api/evaluation/benchmark")
def evaluation_benchmark(req: BenchmarkRequest):
    sizes = sorted({n for n in req.sizes if 1 <= n <= 60})
    if not sizes:
        raise HTTPException(422, "sizes must be between 1 and 60")
    return evaluation.start_benchmark(sizes, req.trials, req.scenario)


def main():
    uvicorn.run(app, host=os.getenv("UI_HOST", "0.0.0.0"), port=int(os.getenv("UI_PORT", "8000")), log_level="warning")


if __name__ == "__main__":
    main()
