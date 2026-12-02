"""PostgreSQL tables of the route & schedule service  [US7, US8].

    route_plans         one row per optimizer run (trigger, solver, qubits, fallback, cost)
    route_assignments   one row per dispatched command: drone -> vertiport pad slot at an
                        altitude, with its delivery (gRPC ack) and booking (vertiport) status

Command status:  SENT -> RECEIVED -> COMPLETED          (normal)
                 SENT -> UNDELIVERED                    (no open stream for that drone)
                 SENT/RECEIVED -> MISSED                (the drone could not make the window)
                 SENT/RECEIVED -> SUPERSEDED            (replaced by a newer command)
Booking status:  PENDING -> ACCEPTED -> COMPLETED
                 PENDING -> REJECTED | UNDELIVERED       ACCEPTED -> CANCELLED (pad blocked)
                 PENDING/ACCEPTED -> RELEASED            (the cloud re-routed the drone elsewhere)
"""

from __future__ import annotations

import json
import uuid
from dataclasses import dataclass

import psycopg

SCHEMA_SQL = """
-- same definition as the Fleet State Manager's; whichever service starts first creates it
CREATE TABLE IF NOT EXISTS events (
    event_id     TEXT PRIMARY KEY,
    source_id    TEXT        NOT NULL,
    source_type  TEXT        NOT NULL,
    ts           TIMESTAMPTZ NOT NULL,
    event_type   TEXT        NOT NULL,
    severity     TEXT        NOT NULL,
    lat          DOUBLE PRECISION,
    lon          DOUBLE PRECISION,
    details      JSONB,
    ingested_at  TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE IF NOT EXISTS route_plans (
    plan_id          TEXT PRIMARY KEY,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    trigger          TEXT,
    solver           TEXT,
    drones           INTEGER,
    assigned         INTEGER,
    unassigned       INTEGER,
    qubits           INTEGER,
    fallback_reason  TEXT,
    runtime_s        REAL,
    total_cost       REAL,
    valid            BOOLEAN,
    details          JSONB
);
CREATE INDEX IF NOT EXISTS route_plans_created ON route_plans (created_at);

CREATE TABLE IF NOT EXISTS route_assignments (
    command_id       TEXT PRIMARY KEY,
    plan_id          TEXT,
    drone_id         TEXT        NOT NULL,
    kind             TEXT        NOT NULL,
    vertiport_id     TEXT        NOT NULL,
    pad_id           TEXT        NOT NULL,
    slot_id          TEXT        NOT NULL,
    altitude_m       REAL,
    layer            INTEGER,
    depart_at        TIMESTAMPTZ,
    arrive_at        TIMESTAMPTZ,
    window_start     TIMESTAMPTZ,
    window_end       TIMESTAMPTZ,
    start_lat        DOUBLE PRECISION,
    start_lon        DOUBLE PRECISION,
    solver           TEXT,
    reason           TEXT,
    drone_status     TEXT,                -- drone status when planned (EMERGENCY re-plans)
    status           TEXT        NOT NULL,
    sent_at          TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    acked_at         TIMESTAMPTZ,
    rtt_ms           REAL,
    booking_status   TEXT,
    booking_reason   TEXT,
    booking_rtt_ms   REAL,
    completed_at     TIMESTAMPTZ,
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX IF NOT EXISTS route_assignments_drone ON route_assignments (drone_id, sent_at);
CREATE INDEX IF NOT EXISTS route_assignments_sent ON route_assignments (sent_at);
"""

SCHEMA_LOCK_ID = 7_210_001   # same lock as the Fleet State Manager: one schema change at a time
LIVE_STATUSES = ("SENT", "RECEIVED")
DEAD_BOOKINGS = ("REJECTED", "CANCELLED", "UNDELIVERED")


def init_db(conn: psycopg.Connection):
    conn.execute("SELECT pg_advisory_lock(%s)", (SCHEMA_LOCK_ID,))
    try:
        conn.execute(SCHEMA_SQL)
    finally:
        conn.execute("SELECT pg_advisory_unlock(%s)", (SCHEMA_LOCK_ID,))


@dataclass
class Active:
    """The drone's current (live) assignment."""
    command_id: str
    drone_id: str
    vertiport_id: str
    pad_id: str
    slot_id: str
    layer: int
    depart_at: float
    arrive_at: float
    window_start: float
    window_end: float
    status: str
    booking_status: str | None
    drone_status: str | None
    sent_at: float


def active_assignments(conn: psycopg.Connection, grace_s: float = 20.0) -> dict[str, Active]:
    """Latest live command per drone whose window has not long passed."""
    rows = conn.execute(
        """SELECT DISTINCT ON (drone_id) command_id, drone_id, vertiport_id, pad_id, slot_id, layer,
                  extract(epoch FROM depart_at), extract(epoch FROM arrive_at),
                  extract(epoch FROM window_start), extract(epoch FROM window_end),
                  status, booking_status, drone_status, extract(epoch FROM sent_at)
           FROM route_assignments
           WHERE status = ANY(%s) AND window_end > now() - make_interval(secs => %s)
           ORDER BY drone_id, sent_at DESC""", (list(LIVE_STATUSES), grace_s)).fetchall()
    return {r[1]: Active(r[0], r[1], r[2], r[3], r[4], r[5], float(r[6]), float(r[7]), float(r[8]),
                         float(r[9]), r[10], r[11], r[12], float(r[13])) for r in rows}


def record_plan(conn: psycopg.Connection, plan_id: str, trigger: str, summary: dict):
    conn.execute(
        """INSERT INTO route_plans (plan_id, trigger, solver, drones, assigned, unassigned, qubits,
                                    fallback_reason, runtime_s, total_cost, valid, details)
           VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)""",
        (plan_id, trigger, summary.get("solver"), summary.get("drones"), summary.get("assigned"),
         summary.get("unassigned"), summary.get("qubits"), summary.get("fallback_reason"),
         summary.get("runtime_s"), summary.get("total_cost"), summary.get("valid"),
         json.dumps(summary)))


def insert_assignment(conn: psycopg.Connection, row: dict):
    conn.execute(
        """INSERT INTO route_assignments (command_id, plan_id, drone_id, kind, vertiport_id, pad_id, slot_id,
                altitude_m, layer, depart_at, arrive_at, window_start, window_end, start_lat, start_lon,
                solver, reason, drone_status, status, booking_status)
           VALUES (%(command_id)s, %(plan_id)s, %(drone_id)s, %(kind)s, %(vertiport_id)s, %(pad_id)s, %(slot_id)s,
                %(altitude_m)s, %(layer)s, to_timestamp(%(depart_at)s), to_timestamp(%(arrive_at)s),
                to_timestamp(%(window_start)s), to_timestamp(%(window_end)s), %(start_lat)s, %(start_lon)s,
                %(solver)s, %(reason)s, %(drone_status)s, %(status)s, %(booking_status)s)""", row)


def set_status(conn: psycopg.Connection, command_id: str, status: str, rtt_ms: float | None = None,
               only_if: tuple[str, ...] | None = None) -> int:
    sql = "UPDATE route_assignments SET status = %s, updated_at = clock_timestamp()"
    args: list = [status]
    if status == "RECEIVED":
        sql += ", acked_at = clock_timestamp(), rtt_ms = %s"
        args.append(rtt_ms)
    if status == "COMPLETED":
        sql += ", completed_at = clock_timestamp()"
    sql += " WHERE command_id = %s"
    args.append(command_id)
    if only_if:
        sql += " AND status = ANY(%s)"
        args.append(list(only_if))
    return conn.execute(sql, args).rowcount


def set_booking(conn: psycopg.Connection, command_id: str, status: str, reason: str | None = None,
                rtt_ms: float | None = None) -> int:
    return conn.execute(
        """UPDATE route_assignments SET booking_status = %s, booking_reason = COALESCE(%s, booking_reason),
                  booking_rtt_ms = COALESCE(%s, booking_rtt_ms), updated_at = clock_timestamp()
           WHERE command_id = %s AND (booking_status IS DISTINCT FROM 'RELEASED' OR %s = 'RELEASED')""",
        (status, reason, rtt_ms, command_id, status)).rowcount   # a late reply never revives a released slot


def assignment(conn: psycopg.Connection, command_id: str) -> dict | None:
    cur = conn.execute("SELECT * FROM route_assignments WHERE command_id = %s", (command_id,))
    row = cur.fetchone()
    return dict(zip([c.name for c in cur.description], row)) if row else None


def add_event(conn: psycopg.Connection, source_id: str, event_type: str, severity: str, details: dict,
              lat: float | None = None, lon: float | None = None):
    """Route-service decisions go into the same events table as edge events (dashboard feed)."""
    conn.execute(
        """INSERT INTO events (event_id, source_id, source_type, ts, event_type, severity, lat, lon, details)
           VALUES (%s, %s, 'ROUTE_SERVICE', clock_timestamp(), %s, %s, %s, %s, %s)
           ON CONFLICT (event_id) DO NOTHING""",
        (str(uuid.uuid4()), source_id, event_type, severity, lat, lon, json.dumps(details)))
