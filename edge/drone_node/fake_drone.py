"""Simulated drone edge node  —  [US1] Build simulated drone publisher (Kafka producer).

Each fake drone flies toward a random destination, publishes telemetry every tick
to `drone.telemetry`, and occasionally publishes events (obstacle detected, low
battery, emergency) to `drone.events`. Every message is validated against the JSON
schemas in /schemas before it is sent.

Run from the repo root:
    python -m edge.drone_node.fake_drone --drones 10
    python -m edge.drone_node.fake_drone --drones 10 --duration 60 --seed 42
"""

import argparse
import json
import math
import os
import random
import re
import signal
import time
import uuid
from datetime import datetime, timezone

from confluent_kafka import Producer

from common import config, schemas
from common.vertiports import SITES

# Rough box around Denton, TX. Change to any city you like.
LAT_RANGE = (33.18, 33.25)
LON_RANGE = (-97.17, -97.08)
VERTIPORTS = list(SITES)  # drones fly between the real vertiport locations (US2)
METERS_PER_DEG_LAT = 111_320


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


class FakeDrone:
    def __init__(self, drone_id: str, rng: random.Random):
        self.id = drone_id
        self.rng = rng
        self.lat = rng.uniform(*LAT_RANGE)
        self.lon = rng.uniform(*LON_RANGE)
        self.alt_m = rng.uniform(60, 120)
        self.speed_mps = rng.uniform(8, 15)
        self.battery = rng.uniform(60, 100)
        self.heading = 0.0
        self.status = "EN_ROUTE"
        self.low_battery_reported = False
        self.cruise_speed = self.speed_mps
        self.ground_until = 0.0          # sim seconds; LANDED until then
        self.hold_until = 0.0            # sim seconds; EMERGENCY drones hold until then
        self.clock = 0.0
        self._new_destination()

    # Lifecycle [US4 fix]: fly -> land at the destination (LANDED, recharge, turnaround)
    # -> take off for another vertiport. Below LOW_BATTERY_PCT a drone diverts to the
    # nearest vertiport; an EMERGENCY drone holds, then lands at the nearest vertiport.
    # Without this, drones drained to 0 % and froze in EMERGENCY after a long run.
    LOW_BATTERY_PCT = 20.0
    CHARGE_PCT_PER_S = 1.5
    EMERGENCY_RATE_PER_S = 0.0002

    def _new_destination(self):
        # Next trip goes to a different vertiport than the one just reached.
        options = [v for v in VERTIPORTS if v != getattr(self, "dest", None)]
        self.dest = self.rng.choice(options)
        self.dest_lat, self.dest_lon, _ = SITES[self.dest]

    def _divert_to_nearest(self):
        self.dest = min(VERTIPORTS, key=lambda v: math.hypot(
            SITES[v][0] - self.lat, (SITES[v][1] - self.lon) * math.cos(math.radians(self.lat))))
        self.dest_lat, self.dest_lon, _ = SITES[self.dest]

    def step(self, dt: float) -> list[dict]:
        """Advance the drone by dt seconds. Returns any events produced this tick."""
        events = []
        self.clock += dt

        if self.status == "LANDED":
            self.battery = min(100.0, self.battery + self.CHARGE_PCT_PER_S * dt)
            if self.clock >= self.ground_until and self.battery >= 90:
                self.status, self.low_battery_reported = "EN_ROUTE", False
                self.speed_mps, self.alt_m = self.cruise_speed, self.rng.uniform(60, 120)
                self._new_destination()
            return events

        if self.status == "EMERGENCY" and self.clock < self.hold_until:
            # Hold position and keep reporting until the emergency landing starts.
            self.speed_mps = 0.0
            self.battery = max(0.0, self.battery - 0.02 * dt)
            return events
        if self.status == "EMERGENCY" and self.speed_mps == 0.0:
            self.speed_mps = 6.0                    # slow emergency approach
            self._divert_to_nearest()

        # Fly toward destination.
        dlat = self.dest_lat - self.lat
        dlon = (self.dest_lon - self.lon) * math.cos(math.radians(self.lat))
        dist_m = math.hypot(dlat, dlon) * METERS_PER_DEG_LAT
        if dist_m < 50:
            # Arrived: land, recharge and turn around (30-90 s, until at least 90 %).
            self.status, self.speed_mps, self.alt_m = "LANDED", 0.0, 0.0
            self.ground_until = self.clock + self.rng.uniform(30, 90)
            return events
        self.heading = math.degrees(math.atan2(dlon, dlat)) % 360
        move_deg = min(self.speed_mps * dt, dist_m) / METERS_PER_DEG_LAT
        self.lat += move_deg * math.cos(math.radians(self.heading))
        self.lon += move_deg * math.sin(math.radians(self.heading)) / math.cos(math.radians(self.lat))

        self.alt_m = max(30, min(150, self.alt_m + self.rng.uniform(-1.5, 1.5)))
        self.battery = max(0.0, self.battery - self.rng.uniform(0.02, 0.1) * dt)

        if self.battery < self.LOW_BATTERY_PCT and self.status == "EN_ROUTE":
            self.status = "LOW_BATTERY"
            self._divert_to_nearest()
            if not self.low_battery_reported:
                self.low_battery_reported = True
                events.append(self._event("LOW_BATTERY", "WARNING", {"battery_pct": round(self.battery, 1),
                                                                      "diverting_to": self.dest}))

        # Rare random events, standing in for the AI/CV module (US6).
        if self.rng.random() < 0.01:
            events.append(self._event(
                "OBSTACLE_DETECTED", "WARNING",
                {"object_class": self.rng.choice(["bird", "crane", "drone", "balloon"]),
                 "confidence": round(self.rng.uniform(0.6, 0.99), 2),
                 "distance_m": round(self.rng.uniform(20, 200), 1)},
            ))
        if self.status != "EMERGENCY" and self.rng.random() < self.EMERGENCY_RATE_PER_S * dt:
            self.status, self.speed_mps = "EMERGENCY", 0.0
            self.hold_until = self.clock + self.rng.uniform(60, 180)
            events.append(self._event("EMERGENCY", "CRITICAL", {"reason": "motor_fault"}))

        return events

    def telemetry(self) -> dict:
        return {
            "schema_version": 1,
            "drone_id": self.id,
            "ts": now_iso(),
            "lat": round(self.lat, 6),
            "lon": round(self.lon, 6),
            "alt_m": round(self.alt_m, 1),
            "heading_deg": round(self.heading, 1) % 360,
            "speed_mps": round(self.speed_mps, 1),
            "battery_pct": round(self.battery, 1),
            "status": self.status,
            "destination_vertiport": self.dest,
        }

    def _event(self, event_type: str, severity: str, details: dict) -> dict:
        return {
            "schema_version": 1,
            "event_id": str(uuid.uuid4()),
            "source_id": self.id,
            "source_type": "DRONE",
            "ts": now_iso(),
            "event_type": event_type,
            "severity": severity,
            "lat": round(self.lat, 6),
            "lon": round(self.lon, 6),
            "details": details,
        }


class DronePublisher:
    """Validates messages and sends them to Kafka. Reusable by the E2E test."""

    def __init__(self, bootstrap: str = config.KAFKA_BOOTSTRAP):
        self.producer = Producer({"bootstrap.servers": bootstrap, "linger.ms": 5})
        self.sent = 0
        self.failed = 0

    def _on_delivery(self, err, _msg):
        if err is not None:
            self.failed += 1
            print(f"[fake_drone] delivery failed: {err}")

    def send(self, topic: str, validator, key: str, message: dict):
        problems = schemas.errors(validator, message)
        if problems:
            raise ValueError(f"message does not match schema: {problems}")
        self.producer.produce(topic, key=key, value=json.dumps(message), callback=self._on_delivery)
        self.sent += 1

    def tick(self, fleet: list[FakeDrone], dt: float) -> int:
        events = 0
        for d in fleet:
            for ev in d.step(dt):
                self.send(config.TOPIC_EVENTS, schemas.EVENT, d.id, ev)
                events += 1
            # Key by drone_id so each drone's messages land on one partition, in order.
            self.send(config.TOPIC_TELEMETRY, schemas.TELEMETRY, d.id, d.telemetry())
        self.producer.poll(0)
        return events

    def flush(self, timeout: float = 10):
        return self.producer.flush(timeout)


IDS_PER_REPLICA = 1000


def resolve_first_id(value: str, hostname: str) -> int:
    """'auto' -> first drone number from the StatefulSet pod ordinal in the hostname
    (drone-sim-2 -> 2001), so every replica publishes its own drones [US3]."""
    if value != "auto":
        return int(value)
    match = re.search(r"-(\d+)$", hostname)
    if not match:
        raise SystemExit(f"--first-id auto needs a hostname ending in -<number>, got {hostname!r}")
    return int(match.group(1)) * IDS_PER_REPLICA + 1


def make_fleet(n: int, seed: int | None = None, first_id: int = 1) -> list[FakeDrone]:
    """n drones numbered from first_id. Give each running publisher its own range
    (e.g. replica k uses first_id = k*1000 + 1) so scaled-out replicas never share ids."""
    rng = random.Random(seed)
    return [FakeDrone(f"drone-{i:03d}", rng) for i in range(first_id, first_id + n)]


def main():
    parser = argparse.ArgumentParser(description="Simulated drone fleet publisher")
    parser.add_argument("--drones", type=int, default=10)
    parser.add_argument("--interval", type=float, default=1.0, help="seconds between ticks")
    parser.add_argument("--duration", type=float, default=0, help="stop after N seconds (0 = run until Ctrl+C)")
    parser.add_argument("--seed", type=int, default=None, help="random seed for repeatable runs")
    parser.add_argument("--first-id", default="1",
                        help="number of the first drone (default 1 = drone-001). 'auto' derives it from the "
                             "Kubernetes pod name: drone-sim-0 -> 1, drone-sim-1 -> 1001, drone-sim-2 -> 2001")
    args = parser.parse_args()

    running = True

    def stop(*_):
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)

    pub = DronePublisher()
    if args.first_id == "auto" and args.drones > IDS_PER_REPLICA:
        raise SystemExit(f"--first-id auto allows at most {IDS_PER_REPLICA} drones per replica")
    fleet = make_fleet(args.drones, args.seed, resolve_first_id(args.first_id, os.getenv("HOSTNAME", "")))
    print(f"[fake_drone] {len(fleet)} drones ({fleet[0].id} to {fleet[-1].id}) -> "
          f"'{config.TOPIC_TELEMETRY}' + '{config.TOPIC_EVENTS}' on {config.KAFKA_BOOTSTRAP} (Ctrl+C to stop)")

    start = time.monotonic()
    ticks = 0
    while running and (args.duration <= 0 or time.monotonic() - start < args.duration):
        tick_start = time.monotonic()
        n_events = pub.tick(fleet, args.interval)
        ticks += 1
        if n_events or ticks % 10 == 0:
            print(f"[fake_drone] tick {ticks}: {len(fleet)} telemetry, {n_events} events")
        time.sleep(max(0.0, args.interval - (time.monotonic() - tick_start)))

    unsent = pub.flush()
    print(f"[fake_drone] stopped: {pub.sent - unsent - pub.failed} delivered, "
          f"{pub.failed} failed, {unsent} never reached the broker")
    if unsent:
        print("[fake_drone] is Kafka running?  docker compose -f deploy/docker-compose.yml ps")


if __name__ == "__main__":
    main()
