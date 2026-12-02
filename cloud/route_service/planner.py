"""Which drones need a (new) route, and the optimizer run for them  [US8 dynamic re-routing].

A drone is (re-)planned when
    * it is flying and has no live assignment (just took off, or its window passed),
    * its vertiport REJECTED or CANCELLED the booking (pad blocked / slot taken),
    * it reported MISSED (could not make the window), or never acknowledged the command,
    * it declared an EMERGENCY after it was planned (priority goes up to 5),
    * the operator asked to re-plan every drone.

Drones are planned a few at a time (batch, most urgent first) so the quantum optimizer
fits its qubit budget (4 drones x 3 options = 12 qubits); routes already flying are passed
to the optimizer as obstacles, so new routes keep 150 m from them and never reuse their slots.
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field

import psycopg

from cloud.route_service import store
from optimization.hybrid import HybridOptimizer
from optimization.problem import Problem, Solution, closest_approach, validate
from optimization.scenarios import _priority, from_database

NO_ACK_AFTER_S = 15.0


@dataclass
class Need:
    drone_id: str
    reason: str
    priority: float
    previous: store.Active | None = None


@dataclass
class CycleResult:
    problem: Problem | None
    solution: Solution | None
    needs: dict[str, Need] = field(default_factory=dict)
    summary: dict = field(default_factory=dict)


def flying_drones(conn: psycopg.Connection, active_within_s: int = 30) -> dict[str, tuple]:
    rows = conn.execute(
        """SELECT drone_id, lat, lon, status, battery_pct FROM fleet_state
           WHERE updated_at > now() - make_interval(secs => %s) AND status <> 'LANDED'""",
        (active_within_s,)).fetchall()
    return {r[0]: (r[1], r[2], r[3] or "", r[4] if r[4] is not None else 100.0) for r in rows}


def find_needs(conn: psycopg.Connection, reachable: set[str], force: set[str] | None = None,
               now: float | None = None) -> tuple[dict[str, Need], dict[str, store.Active], dict[str, tuple]]:
    now = now or time.time()
    fleet = flying_drones(conn)
    active = store.active_assignments(conn)
    needs: dict[str, Need] = {}
    for d_id, (_lat, _lon, status, battery) in fleet.items():
        if d_id not in reachable:
            continue                                   # no command stream: the drone flies on its own
        a = active.get(d_id)
        reason = None
        if a is None:
            reason = "new flight"
        elif a.booking_status in store.DEAD_BOOKINGS:
            reason = f"booking {a.booking_status.lower()} at {a.vertiport_id} {a.pad_id}"
        elif a.status == "SENT" and now - a.sent_at > NO_ACK_AFTER_S:
            reason = "command not acknowledged"
        elif status == "EMERGENCY" and a.drone_status != "EMERGENCY":
            reason = "emergency declared"
        elif force and d_id in force:
            reason = "operator re-plan"
        if reason:
            needs[d_id] = Need(d_id, reason, _priority(battery, status), a)
    return needs, active, fleet


def run_cycle(conn: psycopg.Connection, optimizer: HybridOptimizer, reachable: set[str], batch: int = 4,
              force: set[str] | None = None) -> CycleResult:
    needs, active, fleet = find_needs(conn, reachable, force)
    if not needs:
        return CycleResult(None, None)
    chosen = sorted(needs.values(), key=lambda n: (-n.priority, n.drone_id))[:batch]
    chosen_ids = {n.drone_id for n in chosen}

    # live routes of every other drone are obstacles; their slots are taken
    others = {d: a for d, a in active.items() if d not in chosen_ids and a.booking_status not in store.DEAD_BOOKINGS}
    problem = from_database(conn, drone_ids=chosen_ids, exclude_slot_ids={a.slot_id for a in others.values()})
    for d_id, a in others.items():
        if d_id in fleet and a.vertiport_id in problem.vertiports:
            lat, lon = fleet[d_id][0], fleet[d_id][1]
            t0 = problem.t0_epoch
            problem.commit_route(d_id, lat, lon, a.vertiport_id, a.pad_id, a.slot_id, a.layer,
                                 a.depart_at - t0, a.arrive_at - t0, a.window_start - t0, a.window_end - t0)
    if not problem.drones:
        return CycleResult(None, None)

    solution = optimizer.solve(problem)
    errors = validate(problem, solution)
    gap = closest_approach(solution)
    d = solution.details or {}
    summary = {
        "solver": solution.solver, "drones": len(problem.drones), "assigned": len(solution.assignments),
        "unassigned": len(solution.unassigned), "qubits": d.get("qubits"),
        "fallback_reason": d.get("fallback_reason"), "runtime_s": round(solution.runtime_s, 3),
        "total_cost": round(solution.total_cost, 1), "valid": not errors,
        "closest_approach_m": round(gap, 1) if gap is not None else None,
        "committed_routes": len(problem.committed), "free_slots": len(problem.slots),
        "reasons": {n.drone_id: n.reason for n in chosen},
        "pending_after": max(0, len(needs) - len(chosen)),
    }
    if errors:
        summary["errors"] = errors[:3]
    return CycleResult(problem, solution, {n.drone_id: n for n in chosen}, summary)
