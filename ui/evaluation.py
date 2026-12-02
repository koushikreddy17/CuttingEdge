"""Evaluation for the dashboard  [US9]: live system KPIs and an on-demand optimizer benchmark.

Live KPIs come from the tables the system already writes:
    telemetry           -> Kafka edge-to-cloud latency (drone timestamp -> stored)
    route_assignments   -> gRPC command round trip, booking round trip, landings, re-routes, misses
    route_plans         -> plans per solver, quantum vs fallback share, optimizer time
"""

from __future__ import annotations

import threading
import time

import psycopg

from common import config
from optimization.benchmark import run_benchmark, summarize


def _db():
    return psycopg.connect(config.PG_DSN, autocommit=True, connect_timeout=3)


def kpis(window_min: int = 30) -> dict:
    out: dict = {"window_min": window_min}
    try:
        with _db() as c:
            q = lambda sql, *a: c.execute(sql, a).fetchall()
            w = f"now() - interval '{int(window_min)} minutes'"
            k50, k95, kn = q(f"""SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY ms), percentile_cont(0.95) WITHIN GROUP (ORDER BY ms), count(*)
                                 FROM (SELECT extract(epoch FROM ingested_at - ts) * 1000 AS ms FROM telemetry
                                       WHERE ingested_at > {w}) t""")[0]
            out["kafka"] = {"p50_ms": _r(k50), "p95_ms": _r(k95), "messages": kn}
            try:
                g = q(f"""SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY rtt_ms), percentile_cont(0.95) WITHIN GROUP (ORDER BY rtt_ms),
                                 count(rtt_ms),
                                 percentile_cont(0.5) WITHIN GROUP (ORDER BY booking_rtt_ms), percentile_cont(0.95) WITHIN GROUP (ORDER BY booking_rtt_ms)
                          FROM route_assignments WHERE sent_at > {w}""")[0]
                out["grpc"] = {"p50_ms": _r(g[0]), "p95_ms": _r(g[1]), "commands_acked": g[2],
                               "booking_p50_ms": _r(g[3]), "booking_p95_ms": _r(g[4])}
                st = dict(q(f"SELECT status, count(*) FROM route_assignments WHERE sent_at > {w} GROUP BY 1"))
                kinds = dict(q(f"SELECT kind, count(*) FROM route_assignments WHERE sent_at > {w} GROUP BY 1"))
                bk = dict(q(f"SELECT booking_status, count(*) FROM route_assignments WHERE sent_at > {w} GROUP BY 1"))
                late = q(f"""SELECT count(*) FROM route_assignments WHERE sent_at > {w} AND status = 'COMPLETED'
                             AND completed_at > window_end + interval '5 seconds'""")[0][0]
                out["operations"] = {
                    "commands": sum(st.values()), "routes": kinds.get("ROUTE", 0), "reroutes": kinds.get("REROUTE", 0),
                    "landings": st.get("COMPLETED", 0), "landed_on_time_pct": _pct(st.get("COMPLETED", 0) - late, st.get("COMPLETED", 0)),
                    "missed": st.get("MISSED", 0), "bookings_rejected": bk.get("REJECTED", 0),
                    "bookings_cancelled": bk.get("CANCELLED", 0),
                    "landings_per_hour": round(st.get("COMPLETED", 0) * 60 / window_min, 1)}
                solvers = q(f"""SELECT solver, count(*), avg(runtime_s), count(*) FILTER (WHERE fallback_reason IS NOT NULL),
                                       avg(qubits) FILTER (WHERE solver = 'qaoa'), sum(assigned)
                                FROM route_plans WHERE created_at > {w} GROUP BY 1 ORDER BY 2 DESC""")
                out["plans"] = [{"solver": s, "plans": n, "avg_runtime_s": _r(rt, 3), "fallbacks": fb,
                                 "avg_qubits": _r(qb, 1), "drones_routed": int(dr or 0)} for s, n, rt, fb, qb, dr in solvers]
                reasons = q(f"""SELECT split_part(fallback_reason, ':', 1), count(*) FROM route_plans
                                WHERE created_at > {w} AND fallback_reason IS NOT NULL GROUP BY 1 ORDER BY 2 DESC LIMIT 5""")
                out["fallback_reasons"] = [{"reason": r, "count": n} for r, n in reasons]
                series = q(f"""SELECT extract(epoch FROM date_trunc('minute', sent_at))::bigint,
                                      count(*) FILTER (WHERE kind = 'ROUTE'), count(*) FILTER (WHERE kind = 'REROUTE'),
                                      count(*) FILTER (WHERE status = 'COMPLETED')
                               FROM route_assignments WHERE sent_at > {w} GROUP BY 1 ORDER BY 1""")
                out["per_minute"] = [{"t": t, "routes": a, "reroutes": b, "landings": l} for t, a, b, l in series]
            except psycopg.errors.UndefinedTable:
                out["grpc"] = out["operations"] = None
                out["plans"], out["fallback_reasons"], out["per_minute"] = [], [], []
        out["db"] = "ok"
    except psycopg.errors.UndefinedTable:
        out["db"] = "waiting"
    except psycopg.OperationalError as e:
        out["db"] = "unavailable"
        out["error"] = str(e).strip().splitlines()[0]
    return out


def _r(v, n=2):
    return round(float(v), n) if v is not None else None


def _pct(a, b):
    return round(100 * a / b, 1) if b else None


# ---- benchmark (background) ------------------------------------------------------------------

_bench = {"status": "idle"}
_bench_lock = threading.Lock()


def benchmark_state() -> dict:
    with _bench_lock:
        return dict(_bench)


def start_benchmark(sizes: list[int], trials: int, scenario: str) -> dict:
    with _bench_lock:
        if _bench.get("status") == "running":
            return dict(_bench)
        _bench.clear()
        _bench.update(status="running", started=time.time(), sizes=sizes, trials=trials, scenario=scenario,
                      done=0, total=len(sizes) * trials)

    def work():
        def progress(n, t):
            with _bench_lock:
                _bench["done"] += 1
        try:
            rows = run_benchmark(sizes, trials, scenario, progress=progress)
            with _bench_lock:
                _bench.update(status="done", finished=time.time(), summary=summarize(rows))
        except Exception as e:
            with _bench_lock:
                _bench.update(status="error", error=f"{type(e).__name__}: {e}")

    threading.Thread(target=work, name="benchmark", daemon=True).start()
    return benchmark_state()
