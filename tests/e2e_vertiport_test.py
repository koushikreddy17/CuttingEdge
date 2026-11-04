"""End-to-end test  —  [US2] Vertiport slot status streaming to the cloud.

Publishes status snapshots for all simulated vertiports for a fixed time, then
checks in PostgreSQL that the cloud side (Fleet State Manager) received them:

  1. every vertiport appears in vertiport_state with a fresh update
  2. history rows received == snapshots sent (no loss)
  3. vertiport_slots holds exactly pads x HORIZON_SLOTS current slots per vertiport
  4. vertiport_state.pads_available agrees with the stored pad states
  5. end-to-end latency (snapshot timestamp -> stored in Postgres) is reported
     as p50 / p95 / max and must be under the --max-p95-ms threshold

Prerequisites: docker compose stack is up AND the Fleet State Manager is running.

Run from the repo root:
    python -m tests.e2e_vertiport_test                  # 5 vertiports, 30 s
    python -m tests.e2e_vertiport_test --duration 60 --interval 1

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
from edge.vertiport_node.fake_vertiport import HORIZON_SLOTS, SITES, VertiportPublisher, make_vertiports

RESULTS_DIR = Path(__file__).resolve().parent.parent / "evaluation" / "results"


def verify(conn: psycopg.Connection, start: datetime, snapshots_sent: int, max_p95_ms: float) -> dict:
    """Query Postgres and check the run. Returns a result dict with 'passed'."""
    tracked = {r[0] for r in conn.execute(
        "SELECT vertiport_id FROM vertiport_state WHERE updated_at >= %s", (start,)).fetchall()}
    missing = sorted(set(SITES) - tracked)

    received, p50, p95, pmax = conn.execute(
        """
        SELECT count(*),
               percentile_cont(0.50) WITHIN GROUP (ORDER BY lat_ms),
               percentile_cont(0.95) WITHIN GROUP (ORDER BY lat_ms),
               max(lat_ms)
        FROM (SELECT EXTRACT(EPOCH FROM (ingested_at - ts)) * 1000 AS lat_ms
              FROM vertiport_status WHERE ts >= %s) t
        """, (start,)).fetchone()

    slot_counts = dict(conn.execute(
        "SELECT vertiport_id, count(*) FROM vertiport_slots GROUP BY vertiport_id").fetchall())
    wrong_slots = {vid: slot_counts.get(vid, 0) for vid, (_, _, pads) in SITES.items()
                   if slot_counts.get(vid, 0) != pads * HORIZON_SLOTS}

    inconsistent = [r[0] for r in conn.execute(
        """
        SELECT vertiport_id FROM vertiport_state
        WHERE pads_available <> (SELECT count(*) FROM jsonb_array_elements(pads) p
                                 WHERE p->>'state' = 'FREE')
        """).fetchall()]

    checks = {
        "all_vertiports_tracked": not missing,
        "no_message_loss": received == snapshots_sent,
        "slot_table_complete": not wrong_slots,
        "pad_counts_consistent": not inconsistent,
        "latency_ok": p95 is not None and p95 <= max_p95_ms,
    }
    return {
        "passed": all(checks.values()),
        "checks": checks,
        "vertiports": len(SITES),
        "vertiports_tracked": len(tracked),
        "missing_vertiports": missing,
        "slot_count_mismatches": wrong_slots,
        "snapshots_sent": snapshots_sent,
        "snapshots_received": received,
        "latency_ms": {
            "p50": round(p50, 1) if p50 is not None else None,
            "p95": round(p95, 1) if p95 is not None else None,
            "max": round(float(pmax), 1) if pmax is not None else None,
        },
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="AeroQuanta US2 end-to-end test")
    parser.add_argument("--duration", type=float, default=30, help="seconds to publish")
    parser.add_argument("--interval", type=float, default=2.0, help="seconds between snapshots")
    parser.add_argument("--max-p95-ms", type=float, default=500, help="latency threshold")
    parser.add_argument("--wait", type=float, default=10, help="max seconds to wait for consumer to catch up")
    parser.add_argument("--seed", type=int, default=7)
    args = parser.parse_args()

    ports = make_vertiports(args.seed)
    pub = VertiportPublisher()

    with psycopg.connect(config.PG_DSN, autocommit=True) as conn:
        try:
            conn.execute("SELECT 1 FROM vertiport_state LIMIT 1")
        except psycopg.errors.UndefinedTable:
            print("vertiport_state table not found. Start (or restart) the Fleet State Manager first:\n"
                  "    python -m cloud.ingestion.fleet_state_manager")
            return 2

        start = datetime.now(timezone.utc)
        print(f"Publishing {len(ports)} vertiports for {args.duration:.0f}s ...")
        t0 = time.monotonic()
        snapshots_sent = 0
        while time.monotonic() - t0 < args.duration:
            tick_start = time.monotonic()
            n, _ = pub.tick(ports)
            snapshots_sent += n
            time.sleep(max(0.0, args.interval - (time.monotonic() - tick_start)))

        unsent = pub.flush(15)
        if unsent or pub.failed:
            print(f"Kafka did not accept all messages (unsent={unsent}, failed={pub.failed}). "
                  "Is the broker running?")
            return 2

        # Give the consumer time to finish writing.
        deadline = time.monotonic() + args.wait
        while True:
            result = verify(conn, start, snapshots_sent, args.max_p95_ms)
            if result["snapshots_received"] >= snapshots_sent or time.monotonic() > deadline:
                break
            time.sleep(1)

    result["run"] = {"started_at": start.isoformat(), "duration_s": args.duration,
                     "interval_s": args.interval, "seed": args.seed}

    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    out = RESULTS_DIR / f"e2e_vertiports_{start.strftime('%Y%m%dT%H%M%SZ')}.json"
    out.write_text(json.dumps(result, indent=2))

    lat = result["latency_ms"]
    print("\n=== US2 end-to-end test ===")
    print(f"Vertiports tracked  : {result['vertiports_tracked']}/{result['vertiports']}"
          + (f"  missing: {result['missing_vertiports']}" if result["missing_vertiports"] else ""))
    print(f"Snapshots received  : {result['snapshots_received']}/{result['snapshots_sent']}")
    print(f"Latency (ms)        : p50 {lat['p50']}  p95 {lat['p95']}  max {lat['max']}")
    for name, ok in result["checks"].items():
        print(f"  [{'PASS' if ok else 'FAIL'}] {name}")
    print(f"Result: {'PASS' if result['passed'] else 'FAIL'}   (saved to {out.relative_to(Path.cwd()) if out.is_relative_to(Path.cwd()) else out})")
    return 0 if result["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
