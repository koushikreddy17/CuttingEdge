"""The Control Center's gRPC client for the route service  [US7].

The operator's commands (re-plan now, automatic re-routing on/off) and the service status
travel over gRPC, the same channel that carries route commands to the drones.
"""

from __future__ import annotations

import json
import os
import threading

import grpc

from common.rpc import aeroquanta_pb2 as pb
from common.rpc import aeroquanta_pb2_grpc as pb_grpc

ADDRESS = os.getenv("ROUTE_SERVICE_ADDR", "localhost:50051")
_lock = threading.Lock()
_stub = None


def _get_stub():
    global _stub
    with _lock:
        if _stub is None:
            _stub = pb_grpc.RouteServiceStub(grpc.insecure_channel(ADDRESS))
        return _stub


def _status_dict(s: pb.ServiceStatus) -> dict:
    return {"available": True, "address": ADDRESS, "auto_replan": s.auto_replan, "drone_nodes": s.drone_nodes,
            "drones_reachable": s.drones_reachable, "vertiport_nodes": s.vertiport_nodes,
            "commands_sent": s.commands_sent, "commands_acked": s.commands_acked, "bookings_sent": s.bookings_sent,
            "bookings_rejected": s.bookings_rejected, "plans_run": s.plans_run,
            "rtt_p50_ms": s.rtt_p50_ms, "rtt_p95_ms": s.rtt_p95_ms, "plan_batch": s.plan_batch,
            "replan_interval_s": s.replan_interval_s, "last_plan": json.loads(s.last_plan_json or "{}"),
            "server_time": s.server_time}


def unavailable(e: Exception | str) -> dict:
    detail = e.details() if isinstance(e, grpc.RpcError) and hasattr(e, "details") else str(e)
    return {"available": False, "address": ADDRESS, "error": detail or "route service unreachable"}


def status(timeout: float = 1.5) -> dict:
    try:
        return _status_dict(_get_stub().GetStatus(pb.StatusRequest(), timeout=timeout))
    except grpc.RpcError as e:
        return unavailable(e)


def replan(all_active: bool, timeout: float = 120.0) -> dict:
    r = _get_stub().Replan(pb.ReplanRequest(all_active=all_active, reason="operator"), timeout=timeout)
    return {"ok": r.ok, "message": r.message, "plans": json.loads(r.plan_json or "[]")}


def set_auto(enabled: bool, timeout: float = 5.0) -> dict:
    return _status_dict(_get_stub().SetAutoReplan(pb.AutoReplanRequest(enabled=enabled), timeout=timeout))
