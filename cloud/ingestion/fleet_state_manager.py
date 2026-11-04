"""Fleet State Manager  —  [US1] Kafka consumer -> PostgreSQL, extended in [US2] for vertiports.

Consumes `drone.telemetry`, `drone.events` and `vertiport.status` from Kafka,
validates each message against the JSON schemas, and writes to PostgreSQL:

  telemetry         every telemetry message (history; used for evaluation and replay)
  fleet_state       latest state per drone (what the optimizers will read)
  events            every edge event (duplicates ignored by event_id)
  vertiport_status  every vertiport snapshot, summary columns only  [US2]
  vertiport_state   latest snapshot per vertiport (pads, queue)      [US2]
  vertiport_slots   latest bookable time slots, one row per slot     [US2]

Invalid messages are logged and skipped (a dead-letter topic can come later).

[US3] Several replicas can run at once (kubectl scale): they share the Kafka
consumer group, so partitions are split between them, and table creation is
serialized with a Postgres advisory lock.

Run from the repo root:
    python -m cloud.ingestion.fleet_state_manager
"""

import json
import signal
import time

import psycopg
from confluent_kafka import Consumer, KafkaError

from common import config, schemas

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS telemetry (
    id                     BIGSERIAL PRIMARY KEY,
    drone_id               TEXT        NOT NULL,
    ts                     TIMESTAMPTZ NOT NULL,
    lat                    DOUBLE PRECISION NOT NULL,
    lon                    DOUBLE PRECISION NOT NULL,
    alt_m                  REAL,
    heading_deg            REAL,
    speed_mps              REAL,
    battery_pct            REAL,
    status                 TEXT,
    destination_vertiport  TEXT,
    ingested_at            TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX IF NOT EXISTS telemetry_drone_ts ON telemetry (drone_id, ts);
CREATE INDEX IF NOT EXISTS telemetry_ingested ON telemetry (ingested_at);

CREATE TABLE IF NOT EXISTS fleet_state (
    drone_id               TEXT PRIMARY KEY,
    ts                     TIMESTAMPTZ NOT NULL,
    lat                    DOUBLE PRECISION NOT NULL,
    lon                    DOUBLE PRECISION NOT NULL,
    alt_m                  REAL,
    heading_deg            REAL,
    speed_mps              REAL,
    battery_pct            REAL,
    status                 TEXT,
    destination_vertiport  TEXT,
    updated_at             TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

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
CREATE INDEX IF NOT EXISTS events_source_ts ON events (source_id, ts);

-- [US2] vertiport slot status
CREATE TABLE IF NOT EXISTS vertiport_status (
    id              BIGSERIAL PRIMARY KEY,
    vertiport_id    TEXT        NOT NULL,
    ts              TIMESTAMPTZ NOT NULL,
    status          TEXT        NOT NULL,
    pads_total      INTEGER     NOT NULL,
    pads_available  INTEGER     NOT NULL,
    queue_length    INTEGER     NOT NULL,
    ingested_at     TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX IF NOT EXISTS vertiport_status_vp_ts ON vertiport_status (vertiport_id, ts);

CREATE TABLE IF NOT EXISTS vertiport_state (
    vertiport_id    TEXT PRIMARY KEY,
    ts              TIMESTAMPTZ NOT NULL,
    lat             DOUBLE PRECISION NOT NULL,
    lon             DOUBLE PRECISION NOT NULL,
    status          TEXT        NOT NULL,
    pads_total      INTEGER     NOT NULL,
    pads_available  INTEGER     NOT NULL,
    queue_length    INTEGER     NOT NULL,
    queue           JSONB       NOT NULL,
    pads            JSONB       NOT NULL,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE IF NOT EXISTS vertiport_slots (
    slot_id       TEXT PRIMARY KEY,
    vertiport_id  TEXT        NOT NULL,
    pad_id        TEXT        NOT NULL,
    start_ts      TIMESTAMPTZ NOT NULL,
    end_ts        TIMESTAMPTZ NOT NULL,
    state         TEXT        NOT NULL,
    purpose       TEXT,
    reserved_by   TEXT,
    snapshot_ts   TIMESTAMPTZ NOT NULL,
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX IF NOT EXISTS vertiport_slots_vp_start ON vertiport_slots (vertiport_id, start_ts);
"""

TELEMETRY_COLS = ["drone_id", "ts", "lat", "lon", "alt_m", "heading_deg",
                  "speed_mps", "battery_pct", "status", "destination_vertiport"]
_cols = ", ".join(TELEMETRY_COLS)
_vals = ", ".join(f"%({c})s" for c in TELEMETRY_COLS)

INSERT_TELEMETRY = f"INSERT INTO telemetry ({_cols}) VALUES ({_vals})"

UPSERT_FLEET_STATE = f"""
INSERT INTO fleet_state ({_cols}) VALUES ({_vals})
ON CONFLICT (drone_id) DO UPDATE SET
    {", ".join(f"{c} = EXCLUDED.{c}" for c in TELEMETRY_COLS if c != "drone_id")},
    updated_at = clock_timestamp()
WHERE fleet_state.ts <= EXCLUDED.ts
"""

INSERT_EVENT = """
INSERT INTO events (event_id, source_id, source_type, ts, event_type, severity, lat, lon, details)
VALUES (%(event_id)s, %(source_id)s, %(source_type)s, %(ts)s, %(event_type)s, %(severity)s,
        %(lat)s, %(lon)s, %(details)s)
ON CONFLICT (event_id) DO NOTHING
"""

INSERT_VERTIPORT_STATUS = """
INSERT INTO vertiport_status (vertiport_id, ts, status, pads_total, pads_available, queue_length)
VALUES (%(vertiport_id)s, %(ts)s, %(status)s, %(pads_total)s, %(pads_available)s, %(queue_length)s)
"""

# Older, out-of-order snapshots never overwrite newer state (same rule as fleet_state).
UPSERT_VERTIPORT_STATE = """
INSERT INTO vertiport_state (vertiport_id, ts, lat, lon, status, pads_total, pads_available,
                             queue_length, queue, pads)
VALUES (%(vertiport_id)s, %(ts)s, %(lat)s, %(lon)s, %(status)s, %(pads_total)s, %(pads_available)s,
        %(queue_length)s, %(queue)s, %(pads)s)
ON CONFLICT (vertiport_id) DO UPDATE SET
    ts = EXCLUDED.ts, lat = EXCLUDED.lat, lon = EXCLUDED.lon, status = EXCLUDED.status,
    pads_total = EXCLUDED.pads_total, pads_available = EXCLUDED.pads_available,
    queue_length = EXCLUDED.queue_length, queue = EXCLUDED.queue, pads = EXCLUDED.pads,
    updated_at = clock_timestamp()
WHERE vertiport_state.ts <= EXCLUDED.ts
"""

UPSERT_SLOT = """
INSERT INTO vertiport_slots (slot_id, vertiport_id, pad_id, start_ts, end_ts, state, purpose,
                             reserved_by, snapshot_ts)
VALUES (%(slot_id)s, %(vertiport_id)s, %(pad_id)s, %(start_ts)s, %(end_ts)s, %(state)s,
        %(purpose)s, %(reserved_by)s, %(snapshot_ts)s)
ON CONFLICT (slot_id) DO UPDATE SET
    state = EXCLUDED.state, purpose = EXCLUDED.purpose, reserved_by = EXCLUDED.reserved_by,
    snapshot_ts = EXCLUDED.snapshot_ts, updated_at = clock_timestamp()
WHERE vertiport_slots.snapshot_ts <= EXCLUDED.snapshot_ts
"""

# Windows that ended before the oldest window in the newest snapshot are history.
DELETE_PAST_SLOTS = "DELETE FROM vertiport_slots WHERE vertiport_id = %s AND end_ts <= %s"


SCHEMA_LOCK_ID = 7_210_001  # any fixed number; shared by every replica


def init_db(conn: psycopg.Connection):
    """Create tables. Safe when several replicas start at once [US3]: concurrent
    CREATE TABLE IF NOT EXISTS can still collide in Postgres, so replicas take
    turns under an advisory lock."""
    conn.execute("SELECT pg_advisory_lock(%s)", (SCHEMA_LOCK_ID,))
    try:
        conn.execute(SCHEMA_SQL)
    finally:
        conn.execute("SELECT pg_advisory_unlock(%s)", (SCHEMA_LOCK_ID,))


def connect_with_retry(dsn: str, attempts: int = 30, delay: float = 2.0) -> psycopg.Connection:
    """In Kubernetes the database may still be starting when this pod starts [US3]."""
    for i in range(1, attempts + 1):
        try:
            return psycopg.connect(dsn, autocommit=True, connect_timeout=5)
        except psycopg.OperationalError as e:
            if i == attempts:
                raise
            print(f"[fleet_state] database not reachable yet ({i}/{attempts}): {str(e).strip().splitlines()[0]}")
            time.sleep(delay)


def handle_message(conn: psycopg.Connection, topic: str, raw: bytes) -> str:
    """Validate and store one Kafka message.
    Returns 'telemetry', 'event', 'vertiport', 'duplicate' or 'invalid'."""
    try:
        data = json.loads(raw)
    except (json.JSONDecodeError, TypeError):
        print(f"[fleet_state] skipped non-JSON message on {topic}")
        return "invalid"

    if topic == config.TOPIC_TELEMETRY:
        problems = schemas.errors(schemas.TELEMETRY, data)
        if problems:
            print(f"[fleet_state] invalid telemetry skipped: {problems[:2]}")
            return "invalid"
        row = {c: data.get(c) for c in TELEMETRY_COLS}
        with conn.transaction(), conn.cursor() as cur:
            cur.execute(INSERT_TELEMETRY, row)
            cur.execute(UPSERT_FLEET_STATE, row)
        return "telemetry"

    if topic == config.TOPIC_EVENTS:
        problems = schemas.errors(schemas.EVENT, data)
        if problems:
            print(f"[fleet_state] invalid event skipped: {problems[:2]}")
            return "invalid"
        row = {**{k: data.get(k) for k in ("lat", "lon")}, **data,
               "details": json.dumps(data.get("details", {}))}
        if conn.execute(INSERT_EVENT, row).rowcount == 0:
            return "duplicate"  # same event_id already stored (Kafka redelivery)
        print(f"[fleet_state] EVENT {data['severity']:<8} {data['event_type']:<18} from {data['source_id']}")
        return "event"

    if topic == config.TOPIC_VERTIPORT:
        problems = schemas.errors(schemas.VERTIPORT_STATUS, data)
        if problems:
            print(f"[fleet_state] invalid vertiport status skipped: {problems[:2]}")
            return "invalid"
        store_vertiport_status(conn, data)
        return "vertiport"

    return "invalid"


def store_vertiport_status(conn: psycopg.Connection, data: dict):
    """One transaction per snapshot: history row, latest state, slot table."""
    row = {**data, "queue": json.dumps(data["queue"]), "pads": json.dumps(data["pads"])}
    slot_rows = [{**s, "vertiport_id": data["vertiport_id"], "snapshot_ts": data["ts"]}
                 for s in data["slots"]]
    with conn.transaction(), conn.cursor() as cur:
        cur.execute(INSERT_VERTIPORT_STATUS, row)
        cur.execute(UPSERT_VERTIPORT_STATE, row)
        if slot_rows:
            cur.executemany(UPSERT_SLOT, slot_rows)
            oldest = min(s["start_ts"] for s in slot_rows)
            cur.execute(DELETE_PAST_SLOTS, (data["vertiport_id"], oldest))


def describe_assignment(partitions) -> str:
    """'drone.telemetry [0,1] drone.events [2]' — which partitions this replica owns."""
    by_topic: dict[str, list[int]] = {}
    for p in partitions:
        by_topic.setdefault(p.topic, []).append(p.partition)
    return " ".join(f"{t} [{','.join(map(str, sorted(ps)))}]" for t, ps in sorted(by_topic.items())) or "none"


def log_assignment(_consumer, partitions):
    # Printed after each rebalance, e.g. when `kubectl scale` adds or removes replicas.
    print(f"[fleet_state] assigned partitions: {describe_assignment(partitions)}")


def main():
    running = True

    def stop(*_):
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)

    counts = {"telemetry": 0, "event": 0, "vertiport": 0, "duplicate": 0, "invalid": 0}
    last_report = time.monotonic()

    # Connect to the database first, so a replica only joins the consumer group once it can store data.
    with connect_with_retry(config.PG_DSN) as conn:
        init_db(conn)

        # Every replica uses the same group.id, so Kafka splits the topic partitions between
        # them [US3]. Each drone / vertiport key maps to one partition, so per-key order holds.
        consumer = Consumer({
            "bootstrap.servers": config.KAFKA_BOOTSTRAP,
            "group.id": "fleet-state-manager",
            "auto.offset.reset": "latest",
        })
        consumer.subscribe([config.TOPIC_TELEMETRY, config.TOPIC_EVENTS, config.TOPIC_VERTIPORT],
                           on_assign=log_assignment)
        print(f"[fleet_state] consuming {config.TOPIC_TELEMETRY}, {config.TOPIC_EVENTS}, {config.TOPIC_VERTIPORT} "
              f"from {config.KAFKA_BOOTSTRAP} -> Postgres (Ctrl+C to stop)")

        while running:
            msg = consumer.poll(1.0)
            if msg is not None:
                if msg.error():
                    if msg.error().code() not in (KafkaError._PARTITION_EOF,
                                                  KafkaError.UNKNOWN_TOPIC_OR_PART):
                        print(f"[fleet_state] kafka error: {msg.error()}")
                else:
                    counts[handle_message(conn, msg.topic(), msg.value())] += 1

            if time.monotonic() - last_report >= 5:
                last_report = time.monotonic()
                n = conn.execute("SELECT count(*) FROM fleet_state").fetchone()[0]
                v = conn.execute("SELECT count(*) FROM vertiport_state").fetchone()[0]
                print(f"[fleet_state] stored {counts['telemetry']} telemetry, {counts['event']} events, "
                      f"{counts['vertiport']} vertiport snapshots, {counts['invalid']} invalid "
                      f"| drones tracked: {n}, vertiports tracked: {v}")

    consumer.close()
    print("[fleet_state] stopped")


if __name__ == "__main__":
    main()
