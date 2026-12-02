"""Route & Schedule Service  —  gRPC command and control  [US7] + dynamic re-routing  [US8].

The cloud side of the loop  edge -> Kafka -> PostgreSQL -> optimizer -> gRPC -> edge:

  * every few seconds (and right after a booking is rejected or cancelled) it finds the
    drones that need a route (planner.find_needs), runs the hybrid optimizer for a small
    batch of them (QAOA when it fits, classical fallback otherwise) and
  * dispatches the result over gRPC: a RouteCommand on the drone's command stream and a
    SlotBooking on the vertiport's booking stream,
  * records every plan, command, acknowledgement and booking reply in PostgreSQL
    (route_plans, route_assignments) and the decisions in the events feed,
  * measures the command round trip (sent -> drone acknowledged) for the evaluation.

The Control Center talks to it over gRPC too (GetStatus, Replan, SetAutoReplan).

Run from the repo root:
    python -m cloud.route_service.server                  # gRPC on :50051, database from PG_DSN
Environment: PG_DSN, ROUTE_SERVICE_PORT (50051), AUTO_REPLAN (1), REPLAN_INTERVAL_S (3),
             PLAN_BATCH (4), QUANTUM_TIMEOUT_S (10), MAX_QUBITS (18)
"""

from __future__ import annotations

import json
import os
import queue
import signal
import statistics
import threading
import time
import uuid
from collections import deque
from concurrent import futures

import grpc
import psycopg

from cloud.route_service import planner, store
from common import config
from common.rpc import aeroquanta_pb2 as pb
from common.rpc import aeroquanta_pb2_grpc as pb_grpc
from optimization.hybrid import HybridOptimizer

KEEPALIVE_S = 1.0          # stream loops wake up this often to notice cancelled clients


def log(msg: str):
    print(f"[route_service] {msg}", flush=True)


def connect_with_retry(dsn: str, attempts: int = 60, delay: float = 2.0) -> psycopg.Connection:
    for i in range(1, attempts + 1):
        try:
            return psycopg.connect(dsn, autocommit=True, connect_timeout=5)
        except psycopg.OperationalError as e:
            if i == attempts:
                raise
            log(f"database not reachable yet ({i}/{attempts}): {str(e).strip().splitlines()[0]}")
            time.sleep(delay)


class Hub:
    """Open server streams: which node serves which drone / vertiport."""

    def __init__(self):
        self.lock = threading.Lock()
        self.drone_nodes: dict[str, tuple[queue.Queue, set[str]]] = {}
        self.vp_nodes: dict[str, tuple[queue.Queue, set[str]]] = {}

    def add(self, table: dict, node_id: str, ids: set[str]) -> queue.Queue:
        q: queue.Queue = queue.Queue()
        with self.lock:
            table[node_id] = (q, ids)
        return q

    def remove(self, table: dict, node_id: str, q: queue.Queue):
        with self.lock:
            if table.get(node_id, (None,))[0] is q:      # a reconnect may already have replaced it
                del table[node_id]

    def queue_for(self, table: dict, target: str) -> queue.Queue | None:
        with self.lock:
            for q, ids in table.values():
                if target in ids:
                    return q
        return None

    def reachable_drones(self) -> set[str]:
        with self.lock:
            return set().union(*(ids for _, ids in self.drone_nodes.values())) if self.drone_nodes else set()


class RouteService(pb_grpc.RouteServiceServicer):
    def __init__(self, dsn: str = config.PG_DSN, auto_replan: bool = True, interval_s: float = 3.0,
                 batch: int = 4, optimizer: HybridOptimizer | None = None):
        self.dsn = dsn
        self.hub = Hub()
        self.auto_replan = auto_replan
        self.interval_s = interval_s
        self.batch = batch
        self.optimizer = optimizer or HybridOptimizer(quantum_timeout_s=10.0, max_qubits=18, classical_budget_s=1.0)
        self.db = connect_with_retry(dsn)            # for RPC handlers (serialized by db_lock)
        self.db_lock = threading.Lock()
        store.init_db(self.db)

        self.plan_lock = threading.Lock()            # one optimizer run at a time
        self.wake = threading.Event()
        self.stop_event = threading.Event()
        self.sent_at: dict[str, float] = {}          # command / booking id -> epoch sent (round trip)
        self.rtt_ms: deque[tuple[float, float]] = deque(maxlen=500)
        self.counters = {"commands_sent": 0, "commands_acked": 0, "bookings_sent": 0, "bookings_rejected": 0,
                         "plans_run": 0}
        self.last_plan: dict = {}

    def conn(self) -> psycopg.Connection:
        """The handlers' connection; reopened if Postgres restarted (call with db_lock held)."""
        if self.db.closed or self.db.broken:
            self.db = psycopg.connect(self.dsn, autocommit=True, connect_timeout=5)
        return self.db

    # ------------------------------------------------------------------ drones
    def SubscribeCommands(self, request, context):
        ids = set(request.drone_ids)
        q = self.hub.add(self.hub.drone_nodes, request.node_id, ids)
        log(f"drone node {request.node_id} connected ({len(ids)} drones)")
        self.wake.set()                              # plan its drones right away
        try:
            while context.is_active() and not self.stop_event.is_set():
                try:
                    yield q.get(timeout=KEEPALIVE_S)
                except queue.Empty:
                    continue
        finally:
            self.hub.remove(self.hub.drone_nodes, request.node_id, q)
            log(f"drone node {request.node_id} disconnected")

    def AckCommand(self, request, context):
        now = time.time()
        try:
            with self.db_lock:
                db = self.conn()
                if request.status == pb.CommandAck.RECEIVED:
                    sent = self.sent_at.pop(request.command_id, None)
                    rtt = (now - sent) * 1000 if sent else None
                    if store.set_status(db, request.command_id, "RECEIVED", rtt, only_if=("SENT",)) and rtt is not None:
                        self.rtt_ms.append((now, rtt))
                        self.counters["commands_acked"] += 1
                elif request.status == pb.CommandAck.COMPLETED:
                    store.set_status(db, request.command_id, "COMPLETED", only_if=store.LIVE_STATUSES)
                elif request.status == pb.CommandAck.MISSED:
                    if store.set_status(db, request.command_id, "MISSED", only_if=store.LIVE_STATUSES):
                        store.add_event(db, request.drone_id, "SLOT_MISSED", "WARNING",
                                        {"command_id": request.command_id, "detail": request.detail})
                        self.wake.set()
        except psycopg.Error as e:
            log(f"could not record ack {request.command_id}: {str(e).strip().splitlines()[0]}")
            context.abort(grpc.StatusCode.UNAVAILABLE, "database unavailable")   # the client retries
        return pb.AckReply(ok=True)

    # ------------------------------------------------------------------ vertiports
    def SubscribeBookings(self, request, context):
        ids = set(request.vertiport_ids)
        q = self.hub.add(self.hub.vp_nodes, request.node_id, ids)
        log(f"vertiport node {request.node_id} connected ({', '.join(sorted(ids))})")
        try:
            while context.is_active() and not self.stop_event.is_set():
                try:
                    yield q.get(timeout=KEEPALIVE_S)
                except queue.Empty:
                    continue
        finally:
            self.hub.remove(self.hub.vp_nodes, request.node_id, q)
            log(f"vertiport node {request.node_id} disconnected")

    def ReportBooking(self, request, context):
        status = pb.BookingUpdate.Status.Name(request.status)
        now = time.time()
        try:
            with self.db_lock:
                db = self.conn()
                sent = self.sent_at.pop("b:" + request.booking_id, None)
                rtt = (now - sent) * 1000 if sent and status in ("ACCEPTED", "REJECTED") else None
                store.set_booking(db, request.booking_id, status, request.reason or None, rtt)
                if status in ("REJECTED", "CANCELLED"):
                    self.counters["bookings_rejected"] += 1
                    a = store.assignment(db, request.booking_id)
                    if a and a["status"] in store.LIVE_STATUSES:
                        store.add_event(db, request.vertiport_id, "BOOKING_CANCELLED", "WARNING", {
                            "drone_id": request.drone_id, "pad_id": a["pad_id"], "slot_id": request.slot_id,
                            "status": status.lower(), "reason": request.reason})
                        self.wake.set()              # re-route that drone now
        except psycopg.Error as e:
            log(f"could not record booking {request.booking_id}: {str(e).strip().splitlines()[0]}")
            context.abort(grpc.StatusCode.UNAVAILABLE, "database unavailable")
        return pb.AckReply(ok=True)

    # ------------------------------------------------------------------ operator
    def status(self) -> pb.ServiceStatus:
        recent = [ms for t, ms in self.rtt_ms if t > time.time() - 300]
        p50 = statistics.median(recent) if recent else 0.0
        p95 = sorted(recent)[max(0, int(round(0.95 * len(recent))) - 1)] if recent else 0.0
        with self.hub.lock:
            drone_nodes, vp_nodes = len(self.hub.drone_nodes), len(self.hub.vp_nodes)
        return pb.ServiceStatus(
            auto_replan=self.auto_replan, drone_nodes=drone_nodes, drones_reachable=len(self.hub.reachable_drones()),
            vertiport_nodes=vp_nodes, rtt_p50_ms=round(p50, 2), rtt_p95_ms=round(p95, 2),
            last_plan_json=json.dumps(self.last_plan), server_time=time.time(), plan_batch=self.batch,
            replan_interval_s=self.interval_s, **self.counters)

    def GetStatus(self, request, context):
        return self.status()

    def Replan(self, request, context):
        plans = self.plan_and_dispatch(force_all=request.all_active, trigger=request.reason or "operator",
                                       until_done=True)
        msg = f"{len(plans)} plan(s), {sum(p.get('assigned', 0) for p in plans)} drones routed" if plans \
            else "no drone needs a route"
        return pb.ReplanReply(ok=True, message=msg, plan_json=json.dumps(plans))

    def SetAutoReplan(self, request, context):
        self.auto_replan = request.enabled
        log(f"automatic re-routing {'on' if self.auto_replan else 'off'}")
        if self.auto_replan:
            self.wake.set()
        return self.status()

    # ------------------------------------------------------------------ planning loop
    def loop(self):
        conn = None
        while not self.stop_event.is_set():
            self.wake.wait(self.interval_s)
            self.wake.clear()
            if self.stop_event.is_set() or not self.auto_replan:
                continue
            try:
                self.plan_and_dispatch(trigger="auto")
            except psycopg.Error as e:
                log(f"database error in the planning loop: {str(e).strip().splitlines()[0]}")
            except Exception as e:                       # never let the loop die
                log(f"planning loop error: {type(e).__name__}: {e}")

    def plan_and_dispatch(self, force_all: bool = False, trigger: str = "auto", until_done: bool = False) -> list[dict]:
        """One optimizer run (auto loop) or, for the operator, runs until every drone that needs a
        route has one. force_all: re-plan every flying drone with a command stream."""
        done: list[dict] = []
        with self.plan_lock, psycopg.connect(self.dsn, autocommit=True, connect_timeout=5) as conn:
            force: set[str] | None = None
            for _ in range(15 if until_done else 1):
                reachable = self.hub.reachable_drones()
                if not reachable:
                    break
                try:
                    if force_all and force is None:
                        force = set(planner.flying_drones(conn)) & reachable
                    result = planner.run_cycle(conn, self.optimizer, reachable, self.batch, force)
                except psycopg.errors.UndefinedTable:
                    break                                # simulators / Fleet State Manager not started yet
                if result.solution is None:
                    break
                done.append(self.dispatch(conn, result, trigger))
                if force:
                    force -= set(result.needs)           # each forced drone is re-planned once
                if not result.summary.get("pending_after"):
                    break
        return done

    def dispatch(self, conn: psycopg.Connection, result: planner.CycleResult, trigger: str) -> dict:
        problem, solution, summary = result.problem, result.solution, dict(result.summary)
        plan_id = uuid.uuid4().hex[:12]
        summary.update(plan_id=plan_id, trigger=trigger, created=time.time())
        self.counters["plans_run"] += 1
        store.record_plan(conn, plan_id, trigger, summary)
        self.last_plan = summary
        if not summary["valid"]:
            log(f"plan {plan_id} failed validation, not dispatched: {summary.get('errors')}")
            return summary

        fb = summary.get("fallback_reason")
        qubits = f" ({summary['qubits']} qubits)" if summary.get("qubits") else ""
        log(f"plan {plan_id} ({trigger}): {summary['assigned']}/{summary['drones']} drones by "
            f"{summary['solver']}{qubits}{' - fallback: ' + fb if fb else ''} in {summary['runtime_s']:.2f} s")

        t0 = problem.t0_epoch
        for d_id, o in sorted(solution.assignments.items()):
            need = result.needs.get(d_id)
            prev = need.previous if need else None
            drone = problem.drone_by_id[d_id]
            vp = problem.vertiports[o.slot.vertiport_id]
            command_id = uuid.uuid4().hex
            kind = pb.RouteCommand.REROUTE if prev else pb.RouteCommand.ROUTE
            reason = need.reason if need else trigger
            cmd = pb.RouteCommand(
                command_id=command_id, kind=kind, drone_id=d_id, vertiport_id=vp.id, pad_id=o.slot.pad_id,
                slot_id=o.slot.slot_id, altitude_m=problem.config.layers_m[o.layer], depart_at=t0 + o.depart_s,
                arrive_at=t0 + o.arrive_s, window_start=t0 + o.slot.start_s, window_end=t0 + o.slot.end_s,
                target_lat=vp.lat, target_lon=vp.lon, reason=reason, solver=solution.solver, sent_at=time.time())
            drone_q = self.hub.queue_for(self.hub.drone_nodes, d_id)
            vp_q = self.hub.queue_for(self.hub.vp_nodes, vp.id)
            if prev:                                    # release the old slot first
                store.set_status(conn, prev.command_id, "SUPERSEDED", only_if=store.LIVE_STATUSES)
                old_q = self.hub.queue_for(self.hub.vp_nodes, prev.vertiport_id)
                if old_q and prev.booking_status not in store.DEAD_BOOKINGS:
                    old_q.put(pb.SlotBooking(booking_id=prev.command_id, kind=pb.SlotBooking.CANCEL,
                                             vertiport_id=prev.vertiport_id, pad_id=prev.pad_id,
                                             slot_id=prev.slot_id, drone_id=d_id, sent_at=time.time()))
                    store.set_booking(conn, prev.command_id, "RELEASED", "drone re-routed")
            store.insert_assignment(conn, {
                "command_id": command_id, "plan_id": plan_id, "drone_id": d_id,
                "kind": pb.RouteCommand.Kind.Name(kind), "vertiport_id": vp.id, "pad_id": o.slot.pad_id,
                "slot_id": o.slot.slot_id, "altitude_m": cmd.altitude_m, "layer": o.layer,
                "depart_at": cmd.depart_at, "arrive_at": cmd.arrive_at, "window_start": cmd.window_start,
                "window_end": cmd.window_end, "start_lat": drone.lat, "start_lon": drone.lon,
                "solver": solution.solver, "reason": reason, "drone_status": drone.status,
                "status": "SENT" if drone_q else "UNDELIVERED",
                "booking_status": "PENDING" if vp_q else "UNDELIVERED"})
            if drone_q:
                self.sent_at[command_id] = cmd.sent_at
                drone_q.put(cmd)
                self.counters["commands_sent"] += 1
            if vp_q:
                self.sent_at["b:" + command_id] = time.time()
                vp_q.put(pb.SlotBooking(booking_id=command_id, kind=pb.SlotBooking.BOOK, vertiport_id=vp.id,
                                        pad_id=o.slot.pad_id, slot_id=o.slot.slot_id, drone_id=d_id,
                                        window_start=cmd.window_start, window_end=cmd.window_end,
                                        arrive_at=cmd.arrive_at, sent_at=time.time()))
                self.counters["bookings_sent"] += 1
            details = {"vertiport_id": vp.id, "pad_id": o.slot.pad_id, "altitude_m": cmd.altitude_m,
                       "arrive_in_s": round(o.arrive_s), "solver": solution.solver, "reason": reason}
            if prev:
                details.update(previous=f"{prev.vertiport_id} {prev.pad_id}")
            store.add_event(conn, d_id, "REROUTED" if prev else "ROUTE_ASSIGNED", "WARNING" if prev else "INFO",
                            details, drone.lat, drone.lon)
        for d_id, why in solution.unassigned.items():
            store.add_event(conn, d_id, "SLOT_MISSED", "WARNING", {"detail": f"no slot: {why}"})
        # forget round-trip timers that will never be answered (stream closed, client gone)
        cutoff = time.time() - 120
        for k in [k for k, t in self.sent_at.items() if t < cutoff]:
            del self.sent_at[k]
        return summary

    def close(self):
        self.stop_event.set()
        self.wake.set()


def serve(port: int | None = None, block: bool = True, **kwargs):
    port = port if port is not None else int(os.getenv("ROUTE_SERVICE_PORT", "50051"))
    svc = RouteService(
        auto_replan=kwargs.pop("auto_replan", os.getenv("AUTO_REPLAN", "1") not in ("0", "false", "no")),
        interval_s=kwargs.pop("interval_s", float(os.getenv("REPLAN_INTERVAL_S", "3"))),
        batch=kwargs.pop("batch", int(os.getenv("PLAN_BATCH", "4"))),
        optimizer=kwargs.pop("optimizer", HybridOptimizer(
            quantum_timeout_s=float(os.getenv("QUANTUM_TIMEOUT_S", "10")),
            max_qubits=int(os.getenv("MAX_QUBITS", "18")), classical_budget_s=1.0)),
        **kwargs)
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=64),
                         options=[("grpc.keepalive_time_ms", 20000), ("grpc.keepalive_permit_without_calls", 1),
                                  ("grpc.http2.min_ping_interval_without_data_ms", 10000)])
    pb_grpc.add_RouteServiceServicer_to_server(svc, server)
    bound = server.add_insecure_port(f"0.0.0.0:{port}")
    server.start()
    loop = threading.Thread(target=svc.loop, name="planner", daemon=True)
    loop.start()
    log(f"gRPC RouteService on :{bound} · auto re-routing {'on' if svc.auto_replan else 'off'} · "
        f"every {svc.interval_s:g} s · batch {svc.batch} drones · database {config.PG_DSN.split('@')[-1]}")
    if not block:
        return server, svc, bound

    done = threading.Event()

    def stop(*_):
        svc.close()
        done.set()

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)
    done.wait()
    server.stop(grace=2).wait()
    log("stopped")


if __name__ == "__main__":
    serve()
