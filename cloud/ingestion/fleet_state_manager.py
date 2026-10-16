"""Fleet State Manager  —  [US1] Build Fleet State Manager (Kafka consumer -> PostgreSQL).

Consumes `drone.telemetry` and `drone.events` from Kafka, validates each message
against the JSON schemas, and writes to PostgreSQL:

  telemetry    every telemetry message (history; used for evaluation and replay)
  fleet_state  latest state per drone (what the optimizers will read)
  events       every edge event (duplicates ignored by event_id)

Invalid messages are logged and skipped (a dead-letter topic can come later).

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


def init_db(conn: psycopg.Connection):
    conn.execute(SCHEMA_SQL)


def handle_message(conn: psycopg.Connection, topic: str, raw: bytes) -> str:
    """Validate and store one Kafka message.
    Returns 'telemetry', 'event', 'duplicate' or 'invalid'."""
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

    return "invalid"


def main():
    running = True

    def stop(*_):
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)

    consumer = Consumer({
        "bootstrap.servers": config.KAFKA_BOOTSTRAP,
        "group.id": "fleet-state-manager",
        "auto.offset.reset": "latest",
    })
    consumer.subscribe([config.TOPIC_TELEMETRY, config.TOPIC_EVENTS])

    counts = {"telemetry": 0, "event": 0, "duplicate": 0, "invalid": 0}
    last_report = time.monotonic()

    with psycopg.connect(config.PG_DSN, autocommit=True) as conn:
        init_db(conn)
        print(f"[fleet_state] consuming {config.TOPIC_TELEMETRY}, {config.TOPIC_EVENTS} "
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
                print(f"[fleet_state] stored {counts['telemetry']} telemetry, {counts['event']} events, "
                      f"{counts['invalid']} invalid | drones tracked: {n}")

    consumer.close()
    print("[fleet_state] stopped")


if __name__ == "__main__":
    main()
