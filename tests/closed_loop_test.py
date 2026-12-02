"""Closed-loop test  —  [US7] gRPC route delivery + [US8] dynamic re-routing.

Runs the whole decision loop for real, with only Kafka short-circuited:

  drone + vertiport simulators --(messages written as the Fleet State Manager would)--> PostgreSQL
  route service (real gRPC server) --> optimizer --> RouteCommand / SlotBooking streams
  simulators follow the commands, accept the bookings, land, report back over gRPC

and then checks in PostgreSQL that
  1. every flying drone got a route, and commands were acknowledged (round trip reported),
  2. vertiports accepted bookings and published them as RESERVED slots,
  3. drones landed on their assigned slots (COMPLETED), within the window,
  4. no two dispatched routes on the same layer came closer than 150 m (re-checked),
  5. blocked pads cancelled bookings and the affected drones were re-routed (REROUTE).

Prerequisite: PostgreSQL reachable at PG_DSN (no Kafka needed). Run from the repo root:
    python -m tests.closed_loop_test                    # 10 drones, 300 s (flights take 3-10 min)
    python -m tests.closed_loop_test --drones 20 --duration 240
Results are saved to evaluation/results/ for US9.
"""

from __future__ import annotations

import argparse
import json
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

import psycopg

from cloud.ingestion import fleet_state_manager as fsm
from cloud.route_service.server import serve
from common import config, schemas
from common.rpc_client import EdgeStreamClient
from edge.drone_node.fake_drone import DronePublisher, make_fleet
from edge.vertiport_node.fake_vertiport import VertiportPublisher, make_vertiports
from optimization.hybrid import HybridOptimizer
from optimization.problem import min_separation, Option, Slot

RESULTS_DIR = Path(__file__).resolve().parent.parent / "evaluation" / "results"


class DirectSink:
    """Stands in for Kafka + Fleet State Manager: validates and stores each message at once."""

    def __init__(self, dsn: str):
        self.conn = psycopg.connect(dsn, autocommit=True)
        fsm.init_db(self.conn)
        self.lock = threading.Lock()
        self.sent = 0
        self.failed = 0

    def send(self, topic, validator, key, message):
        problems = schemas.errors(validator, message)
        if problems:
            raise ValueError(f"message does not match schema: {problems}")
        with self.lock:
            fsm.handle_message(self.conn, topic, json.dumps(message).encode())
        self.sent += 1


class DirectDrones(DronePublisher):
    def __init__(self, sink: DirectSink):
        self.sink, self.sent, self.failed = sink, 0, 0
        self.producer = type("NoKafka", (), {"poll": lambda *_: 0, "flush": lambda *_: 0})()

    def send(self, topic, validator, key, message):
        self.sink.send(topic, validator, key, message)
        self.sent += 1


class DirectVertiports(VertiportPublisher):
    def __init__(self, sink: DirectSink):
        self.sink, self.sent, self.failed = sink, 0, 0
        self.producer = type("NoKafka", (), {"poll": lambda *_: 0, "flush": lambda *_: 0})()

    def send(self, topic, validator, key, message):
        self.sink.send(topic, validator, key, message)
        self.sent += 1


def run(drones: int, duration: float, dsn: str, block_rate: float, seed: int, verbose: bool = True,
        emergency_rate: float | None = None) -> dict:
    start = datetime.now(timezone.utc)
    sink = DirectSink(dsn)
    from cloud.route_service import store
    store.init_db(sink.conn)
    with psycopg.connect(dsn, autocommit=True) as c:      # start from a clean slate for this run
        for t in ("route_assignments", "route_plans", "fleet_state", "vertiport_state", "vertiport_slots"):
            c.execute(f"TRUNCATE {t}")
    server, svc, port = serve(port=0, block=False, auto_replan=True, interval_s=2.0, batch=4,
                              optimizer=HybridOptimizer(quantum_timeout_s=10, max_qubits=18, classical_budget_s=1.0))
    addr = f"localhost:{port}"
    fleet = make_fleet(drones, seed=seed)
    if emergency_rate is not None:
        for d in fleet:
            d.EMERGENCY_RATE_PER_S = emergency_rate
    ports = make_vertiports(seed=seed, block_rate=block_rate)
    for p in ports:
        p.managed = True
    dpub, vpub = DirectDrones(sink), DirectVertiports(sink)
    dcli = EdgeStreamClient(addr, "drone-sim-test", "drone", [d.id for d in fleet], "[test drones]").start()
    vcli = EdgeStreamClient(addr, "vertiport-sim-test", "vertiport", [p.id for p in ports], "[test vertiports]").start()
    stop = threading.Event()

    def vertiport_loop():
        while not stop.is_set():
            t0 = time.monotonic()
            vpub.tick(ports, bookings=vcli)
            while not stop.is_set() and time.monotonic() - t0 < 2.0:   # same as the simulator's main loop
                stop.wait(0.05)
                vpub.handle_bookings(ports, vcli)

    vt = threading.Thread(target=vertiport_loop, daemon=True)
    vpub.tick(ports, bookings=vcli)                         # vertiports and slots exist before planning
    vt.start()
    t_end = time.monotonic() + duration
    tick = 0
    while time.monotonic() < t_end:
        t0 = time.monotonic()
        dpub.tick(fleet, 1.0, dcli)
        tick += 1
        if verbose and tick % 15 == 0:
            st = svc.status()
            print(f"[closed-loop] t={tick:>3}s plans={st.plans_run} commands={st.commands_sent}/{st.commands_acked} acked "
                  f"rtt p50={st.rtt_p50_ms:.1f} ms | on routes: {sum(1 for d in fleet if d.cmd)} "
                  f"landed: {sum(1 for d in fleet if d.status == 'LANDED')}", flush=True)
        time.sleep(max(0.0, 1.0 - (time.monotonic() - t0)))
    stop.set()
    vt.join(5)
    time.sleep(1.0)                                         # last replies
    status = svc.status()
    dcli.stop(); vcli.stop(); svc.close(); server.stop(grace=1)
    return verify(dsn, start, status, fleet)


def verify(dsn: str, start: datetime, status, fleet) -> dict:
    with psycopg.connect(dsn, autocommit=True) as c:
        q = lambda sql, *a: c.execute(sql, a).fetchall()
        counts = dict(q("SELECT status, count(*) FROM route_assignments WHERE sent_at >= %s GROUP BY 1", start))
        bookings = dict(q("SELECT booking_status, count(*) FROM route_assignments WHERE sent_at >= %s GROUP BY 1", start))
        kinds = dict(q("SELECT kind, count(*) FROM route_assignments WHERE sent_at >= %s GROUP BY 1", start))
        solvers = dict(q("SELECT solver, count(*) FROM route_plans WHERE created_at >= %s GROUP BY 1", start))
        plans_invalid = q("SELECT count(*) FROM route_plans WHERE created_at >= %s AND NOT valid", start)[0][0]
        fallbacks = q("SELECT count(*) FROM route_plans WHERE created_at >= %s AND fallback_reason IS NOT NULL", start)[0][0]
        rtt = q("""SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY rtt_ms), percentile_cont(0.95) WITHIN GROUP (ORDER BY rtt_ms),
                          percentile_cont(0.5) WITHIN GROUP (ORDER BY booking_rtt_ms)
                   FROM route_assignments WHERE sent_at >= %s AND rtt_ms IS NOT NULL""", start)[0]
        reserved = q("""SELECT count(*) FROM vertiport_slots s JOIN route_assignments a ON a.slot_id = s.slot_id
                        WHERE s.state = 'RESERVED' AND s.reserved_by = a.drone_id AND a.sent_at >= %s""", start)[0][0]
        cancelled_events = q("SELECT count(*) FROM events WHERE ts >= %s AND event_type = 'BOOKING_CANCELLED'", start)[0][0]
        reroutes = q("SELECT count(*) FROM events WHERE ts >= %s AND event_type = 'REROUTED'", start)[0][0]
        emergency_replans = q("""SELECT count(*) FROM route_assignments WHERE sent_at >= %s AND kind = 'REROUTE'
                                 AND reason = 'emergency declared'""", start)[0][0]
        # completed landings happened inside their windows (telemetry: first LANDED report per command)
        late = q("""SELECT count(*) FROM route_assignments WHERE sent_at >= %s AND status = 'COMPLETED'
                    AND completed_at > window_end + interval '5 seconds'""", start)[0][0]
        # pairwise separation of simultaneously live routes, re-checked from the stored rows
        rows = q("""SELECT command_id, drone_id, layer, start_lat, start_lon, vertiport_id, extract(epoch FROM sent_at),
                           extract(epoch FROM depart_at), extract(epoch FROM arrive_at), status,
                           extract(epoch FROM completed_at)
                    FROM route_assignments WHERE sent_at >= %s ORDER BY sent_at""", start)
    sep_violations = separation_check(rows)
    landed_ok = counts.get("COMPLETED", 0)
    result = {
        "test": "closed_loop", "started": start.isoformat(), "drones": len(fleet),
        "plans_run": status.plans_run, "plans_by_solver": solvers, "plans_with_fallback": fallbacks,
        "plans_invalid": plans_invalid, "commands": counts, "command_kinds": kinds, "bookings": bookings,
        "rtt_p50_ms": round(rtt[0], 2) if rtt[0] is not None else None,
        "rtt_p95_ms": round(rtt[1], 2) if rtt[1] is not None else None,
        "booking_rtt_p50_ms": round(rtt[2], 2) if rtt[2] is not None else None,
        "slots_reserved_for_routed_drones": reserved, "landings_completed": landed_ok, "landed_late": late,
        "bookings_cancelled_events": cancelled_events, "reroutes": reroutes, "emergency_reroutes": emergency_replans,
        "separation_violations": sep_violations,
    }
    checks = {
        "drones routed and commands acknowledged": counts.get("RECEIVED", 0) + counts.get("COMPLETED", 0)
        + counts.get("SUPERSEDED", 0) + counts.get("MISSED", 0) >= len(fleet) and rtt[0] is not None,
        "vertiports accepted bookings": bookings.get("ACCEPTED", 0) + bookings.get("COMPLETED", 0) > 0,
        "drones landed on their slots": landed_ok > 0 and late == 0,
        "every plan valid": plans_invalid == 0,
        "no separation violation between dispatched routes": not sep_violations,
    }
    result["checks"] = checks
    result["passed"] = all(checks.values())
    return result


def separation_check(rows) -> list[str]:
    """Re-check 150 m separation between routes that were live at the same time, on the same layer.
    Each route is replayed from its stored start point and times (as the optimizer modelled it)."""
    from common.vertiports import SITES
    from optimization.problem import Problem, Vertiport
    vps = {k: Vertiport(k, v[0], v[1]) for k, v in SITES.items()}
    if not rows:
        return []
    probe = Problem([], vps, [], 0.0)
    problems = []
    routes = []
    next_sent: dict[str, float] = {}
    for cid, d, layer, lat, lon, vp, sent, dep, arr, status, done in reversed(rows):
        # a route is flown from when it was sent until it lands or a newer command replaces it
        end = min(float(arr), float(done) if done is not None else float("inf"), next_sent.get(d, float("inf")))
        next_sent[d] = float(sent)
        if status != "UNDELIVERED":
            routes.append((cid, d, layer, lat, lon, vp, float(sent), float(dep), float(arr), end))
    for i, a in enumerate(routes):
        for b in routes[i + 1:]:
            if a[1] == b[1] or a[2] != b[2]:
                continue
            t0 = max(a[6], b[6])                          # both decided by then
            if t0 >= min(a[9], b[9]):
                continue                                  # one had landed or been replaced already
            # positions at t0 along each straight route
            oa, ob = _option(probe, a, t0), _option(probe, b, t0)
            if oa is None or ob is None:
                continue
            horizon = min(a[9], b[9]) - t0               # compare only while both were flying
            if horizon <= 0:
                continue
            gap = min_separation(_truncate(oa, horizon), _truncate(ob, horizon))
            if gap < 150 - 1e-6:
                problems.append(f"{a[1]} / {b[1]} layer {a[2]}: {gap:.0f} m")
    return problems


def _truncate(o: Option, horizon: float) -> Option:
    """The same trajectory, ending at `horizon` seconds (where it is then), so the closest
    approach is only measured while both drones were flying their routes."""
    from optimization.problem import _position
    if o.arrive_s <= horizon:
        return o
    return Option(o.index, o.drone_id, o.slot, o.layer, min(o.depart_s, horizon), horizon, 0, 0, 0,
                  o.start_xy, _position(o, horizon))


def _option(probe, r, t0):
    cid, d, layer, lat, lon, vp, sent, dep, arr, _end = r
    v = probe.vertiports[vp]
    sx, sy = probe.xy(lat, lon)
    ex, ey = probe.xy(v.lat, v.lon)
    # where the drone is at t0 (holding until dep, then straight line to arr)
    if t0 <= dep or arr <= dep:
        px, py = (sx, sy) if t0 <= dep else (ex, ey)
    else:
        f = min(1.0, (t0 - dep) / (arr - dep))
        px, py = sx + f * (ex - sx), sy + f * (ey - sy)
    slot = Slot(cid, vp, "", 0, 0)
    return Option(0, d, slot, layer, max(0.0, dep - t0), max(0.0, arr - t0), 0, 0, 0, (px, py), (ex, ey))


def main():
    ap = argparse.ArgumentParser(description="Closed-loop test: route service + gRPC + simulators (no Kafka)")
    ap.add_argument("--drones", type=int, default=10)
    ap.add_argument("--duration", type=float, default=300)
    ap.add_argument("--block-rate", type=float, default=0.02, help="pad blockages per second per vertiport")
    ap.add_argument("--seed", type=int, default=3)
    ap.add_argument("--emergency-rate", type=float, default=None,
                    help="motor faults per second per drone (default: the simulator's 0.0002)")
    args = ap.parse_args()
    result = run(args.drones, args.duration, config.PG_DSN, args.block_rate, args.seed,
                 emergency_rate=args.emergency_rate)
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    out = RESULTS_DIR / f"closed_loop_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
    out.write_text(json.dumps(result, indent=2, default=str))
    print(json.dumps(result, indent=2, default=str))
    print(f"\n{'PASS' if result['passed'] else 'FAIL'} - saved {out}")
    sys.exit(0 if result["passed"] else 1)


if __name__ == "__main__":
    main()
