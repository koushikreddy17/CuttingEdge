"""End-to-end test  —  [US1] End-to-end test: 10 drones streaming to the cloud.

Publishes telemetry for N simulated drones for a fixed time, then checks in
PostgreSQL that the cloud side (Fleet State Manager) received all of it:

  1. every drone appears in fleet_state with a fresh update
  2. telemetry rows received == telemetry messages sent (no loss)
  3. end-to-end latency (drone timestamp -> stored in Postgres) is reported
     as p50 / p95 / max and must be under the --max-p95-ms threshold

Prerequisites: docker compose stack is up AND the Fleet State Manager is running.

Run from the repo root:
    python -m tests.e2e_test                       # 10 drones, 30 s
    python -m tests.e2e_test --drones 50 --duration 60 --interval 0.5

Results are saved to evaluation/results/ for later use in US9.
"""

import argparse
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import psycopg

from common import config
from edge.drone_node.fake_drone import DronePublisher, make_fleet

RESULTS_DIR = Path(__file__).resolve().parent.parent / "evaluation" / "results"


def verify(conn: psycopg.Connection, start: datetime, drone_ids: list[str],
           telemetry_sent: int, max_p95_ms: float) -> dict:
    """Query Postgres and check the run. Returns a result dict with 'passed'."""
    tracked = {r[0] for r in conn.execute(
        "SELECT drone_id FROM fleet_state WHERE drone_id = ANY(%s) AND updated_at >= %s",
        (drone_ids, start),
    ).fetchall()}

    received, p50, p95, pmax = conn.execute(
        """
        SELECT count(*),
               percentile_cont(0.50) WITHIN GROUP (ORDER BY lat_ms),
               percentile_cont(0.95) WITHIN GROUP (ORDER BY lat_ms),
               max(lat_ms)
        FROM (SELECT EXTRACT(EPOCH FROM (ingested_at - ts)) * 1000 AS lat_ms
              FROM telemetry
              WHERE drone_id = ANY(%s) AND ts >= %s) t
        """,
        (drone_ids, start),
    ).fetchone()

    missing = sorted(set(drone_ids) - tracked)
    checks = {
        "all_drones_tracked": not missing,
        "no_message_loss": received == telemetry_sent,
        "latency_ok": p95 is not None and p95 <= max_p95_ms,
    }
    return {
        "passed": all(checks.values()),
        "checks": checks,
        "drones": len(drone_ids),
        "drones_tracked": len(tracked),
        "missing_drones": missing,
        "telemetry_sent": telemetry_sent,
        "telemetry_received": received,
        "latency_ms": {
            "p50": round(p50, 1) if p50 is not None else None,
            "p95": round(p95, 1) if p95 is not None else None,
            "max": round(float(pmax), 1) if pmax is not None else None,
        },
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="AeroQuanta US1 end-to-end test")
    parser.add_argument("--drones", type=int, default=10)
    parser.add_argument("--duration", type=float, default=30, help="seconds to publish")
    parser.add_argument("--interval", type=float, default=1.0, help="seconds between ticks")
    parser.add_argument("--max-p95-ms", type=float, default=500, help="latency threshold")
    parser.add_argument("--wait", type=float, default=10, help="max seconds to wait for consumer to catch up")
    parser.add_argument("--seed", type=int, default=7)
    parser.add_argument("--first-id", type=int, default=90001,
                        help="test drones are drone-90001.. so they never mix with running simulators")
    args = parser.parse_args()

    fleet = make_fleet(args.drones, args.seed, args.first_id)
    drone_ids = [d.id for d in fleet]
    pub = DronePublisher()

    with psycopg.connect(config.PG_DSN, autocommit=True) as conn:
        try:
            conn.execute("SELECT 1 FROM fleet_state LIMIT 1")
        except psycopg.errors.UndefinedTable:
            print("fleet_state table not found. Start the Fleet State Manager first:\n"
                  "    python -m cloud.ingestion.fleet_state_manager")
            return 2

        start = datetime.now(timezone.utc)
        print(f"Publishing {args.drones} drones for {args.duration:.0f}s ...")
        t0 = time.monotonic()
        telemetry_sent = 0
        while time.monotonic() - t0 < args.duration:
            tick_start = time.monotonic()
            pub.tick(fleet, args.interval)
            telemetry_sent += len(fleet)
            time.sleep(max(0.0, args.interval - (time.monotonic() - tick_start)))

        unsent = pub.flush(15)
        if unsent or pub.failed:
            print(f"Kafka did not accept all messages (unsent={unsent}, failed={pub.failed}). "
                  "Is the broker running?")
            return 2

        # Give the consumer time to finish writing.
        deadline = time.monotonic() + args.wait
        while True:
            result = verify(conn, start, drone_ids, telemetry_sent, args.max_p95_ms)
            if result["telemetry_received"] >= telemetry_sent or time.monotonic() > deadline:
                break
            time.sleep(1)

    result["run"] = {
        "started_at": start.isoformat(),
        "duration_s": args.duration,
        "interval_s": args.interval,
        "seed": args.seed,
        "first_id": args.first_id,
    }

    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    out = RESULTS_DIR / f"e2e_{args.drones}drones_{start.strftime('%Y%m%dT%H%M%SZ')}.json"
    out.write_text(json.dumps(result, indent=2))

    lat = result["latency_ms"]
    print("\n=== US1 end-to-end test ===")
    print(f"Drones tracked     : {result['drones_tracked']}/{result['drones']}"
          + (f"  missing: {result['missing_drones']}" if result["missing_drones"] else ""))
    print(f"Telemetry received : {result['telemetry_received']}/{result['telemetry_sent']}")
    print(f"Latency (ms)       : p50 {lat['p50']}  p95 {lat['p95']}  max {lat['max']}")
    for name, ok in result["checks"].items():
        print(f"  [{'PASS' if ok else 'FAIL'}] {name}")
    print(f"Result: {'PASS' if result['passed'] else 'FAIL'}   (saved to {out.relative_to(Path.cwd()) if out.is_relative_to(Path.cwd()) else out})")
    return 0 if result["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
