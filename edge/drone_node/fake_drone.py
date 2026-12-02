"""Simulated drone edge node  —  [US1] Build simulated drone publisher (Kafka producer).

Each fake drone flies toward a random destination, publishes telemetry every tick
to `drone.telemetry`, and occasionally publishes events (obstacle detected, low
battery, emergency) to `drone.events`. Every message is validated against the JSON
schemas in /schemas before it is sent.

[US7/US8] With a route service (--route-service host:port, or ROUTE_SERVICE_ADDR) the
drones are *managed*: they receive RouteCommands over a gRPC stream and fly them —
hold until the departure time, climb to the assigned altitude layer, fly to the
assigned vertiport at the speed that meets the planned arrival, hover until the slot
window opens, land, and report COMPLETED (or MISSED). Without a route service they
fly on their own as before.

Run from the repo root:
    python -m edge.drone_node.fake_drone --drones 10
    python -m edge.drone_node.fake_drone --drones 10 --duration 60 --seed 42
    python -m edge.drone_node.fake_drone --drones 10 --route-service localhost:50051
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
from common.rpc import aeroquanta_pb2 as pb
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
        self.managed = False             # [US7] a route service is connected and sends commands
        self.cmd = None                  # current RouteCommand (managed mode)
        self.wait_started: float | None = None
        self.outbox: list[tuple[str, int, str]] = []   # (command_id, CommandAck status, detail)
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

    # ---- [US7/US8] commands from the route service -------------------------------------
    MANAGED_WAIT_S = 60.0            # without a command, hover at the vertiport this long, then land
    CLIMB_MPS = 3.0

    def apply_command(self, cmd) -> None:
        """Take a RouteCommand: new destination, altitude layer and timing. Replaces any earlier one."""
        if self.status == "LANDED":                      # planned while it was landing: decline it,
            self.outbox.append((cmd.command_id, pb.CommandAck.MISSED, "already landed"))   # re-planned after take-off
            return
        self.cmd = cmd
        self.dest, self.dest_lat, self.dest_lon = cmd.vertiport_id, cmd.target_lat, cmd.target_lon
        self.wait_started = None

    def _finish_command(self, status: int, detail: str = ""):
        if self.cmd is not None:
            self.outbox.append((self.cmd.command_id, status, detail))
        self.cmd = None

    def _fly_command(self, dt: float, now: float, events: list) -> bool:
        """Follow the current command for one tick. Returns True if it handled the tick."""
        c = self.cmd
        flying_status = self.status if self.status in ("LOW_BATTERY", "EMERGENCY") else "EN_ROUTE"
        dlat = self.dest_lat - self.lat
        dlon = (self.dest_lon - self.lon) * math.cos(math.radians(self.lat))
        dist_m = math.hypot(dlat, dlon) * METERS_PER_DEG_LAT
        if now > c.window_end + 20 and dist_m >= 50:
            self._finish_command(pb.CommandAck.MISSED, f"{dist_m:.0f} m from {c.vertiport_id} after the window")
            return False                                 # continue on its own; the cloud re-plans it
        # climb or descend toward the assigned layer
        dz = c.altitude_m - self.alt_m
        self.alt_m += max(-self.CLIMB_MPS * dt, min(self.CLIMB_MPS * dt, dz))
        if now < c.depart_at:                            # hold at the current position
            self.speed_mps = 0.0
            self.status = "HOLDING" if flying_status == "EN_ROUTE" else flying_status
            self.battery = max(0.0, self.battery - 0.03 * dt)
            return True
        if dist_m < 50:
            if now < c.window_start:                     # early: hover until the window opens
                self.speed_mps, self.status = 0.0, ("HOLDING" if flying_status == "EN_ROUTE" else flying_status)
                self.battery = max(0.0, self.battery - 0.03 * dt)
                return True
            self._finish_command(pb.CommandAck.COMPLETED, f"landed on {c.vertiport_id} {c.pad_id}")
            self.status, self.speed_mps, self.alt_m = "LANDED", 0.0, 0.0
            self.ground_until = self.clock + self.rng.uniform(30, 90)
            return True
        # fly at the speed that meets the planned arrival (bounded by what the drone can do)
        remaining = max(1.0, c.arrive_at - now)
        self.speed_mps = max(4.0, min(20.0, dist_m / remaining))
        self.status = flying_status
        self.heading = math.degrees(math.atan2(dlon, dlat)) % 360
        move_deg = min(self.speed_mps * dt, dist_m) / METERS_PER_DEG_LAT
        self.lat += move_deg * math.cos(math.radians(self.heading))
        self.lon += move_deg * math.sin(math.radians(self.heading)) / math.cos(math.radians(self.lat))
        self.battery = max(0.0, self.battery - self.rng.uniform(0.02, 0.1) * dt)
        return True

    def _divert_to_nearest(self):
        self.dest = min(VERTIPORTS, key=lambda v: math.hypot(
            SITES[v][0] - self.lat, (SITES[v][1] - self.lon) * math.cos(math.radians(self.lat))))
        self.dest_lat, self.dest_lon, _ = SITES[self.dest]

    def step(self, dt: float, now: float | None = None) -> list[dict]:
        """Advance the drone by dt seconds. Returns any events produced this tick.
        now: wall-clock epoch seconds (command times are wall-clock)."""
        now = time.time() if now is None else now
        events = []
        self.clock += dt

        if self.status == "LANDED":
            self.battery = min(100.0, self.battery + self.CHARGE_PCT_PER_S * dt)
            if self.clock >= self.ground_until and self.battery >= 90:
                self.status, self.low_battery_reported = "EN_ROUTE", False
                self.speed_mps, self.alt_m = self.cruise_speed, self.rng.uniform(60, 120)
                self._new_destination()
            return events

        if self.cmd is not None and self._fly_command(dt, now, events):
            self._random_events(dt, events)
            return events

        if self.status == "EMERGENCY" and self.clock < self.hold_until:
            # Hold position and keep reporting until the emergency landing starts
            # (a managed drone waits for the route service's emergency slot instead).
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
            if self.managed and self.status != "EMERGENCY":
                # [US8] no slot assigned yet: hover and wait for the route service (fail-safe: land)
                self.wait_started = self.wait_started or now
                if now - self.wait_started < self.MANAGED_WAIT_S:
                    self.speed_mps = 0.0
                    if self.status == "EN_ROUTE":
                        self.status = "HOLDING"
                    self.battery = max(0.0, self.battery - 0.03 * dt)
                    return events
            # Arrived: land, recharge and turn around (30-90 s, until at least 90 %).
            self.status, self.speed_mps, self.alt_m = "LANDED", 0.0, 0.0
            self.ground_until = self.clock + self.rng.uniform(30, 90)
            self.wait_started = None
            return events
        if self.status == "HOLDING":
            self.status = "EN_ROUTE"
        self.heading = math.degrees(math.atan2(dlon, dlat)) % 360
        move_deg = min(self.speed_mps * dt, dist_m) / METERS_PER_DEG_LAT
        self.lat += move_deg * math.cos(math.radians(self.heading))
        self.lon += move_deg * math.sin(math.radians(self.heading)) / math.cos(math.radians(self.lat))

        self.alt_m = max(30, min(150, self.alt_m + self.rng.uniform(-1.5, 1.5)))
        self.battery = max(0.0, self.battery - self.rng.uniform(0.02, 0.1) * dt)

        self._random_events(dt, events)
        return events

    def _random_events(self, dt: float, events: list) -> None:
        if self.battery < self.LOW_BATTERY_PCT and self.status in ("EN_ROUTE", "HOLDING"):
            self.status = "LOW_BATTERY"
            if self.cmd is None:                         # a managed route already keeps the reserve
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

    def tick(self, fleet: list[FakeDrone], dt: float, commands=None) -> int:
        """commands: optional EdgeStreamClient (gRPC) delivering RouteCommands  [US7]."""
        events = 0
        if commands is not None:
            by_id = {d.id: d for d in fleet}
            for cmd in commands.drain():
                if cmd.drone_id in by_id:
                    by_id[cmd.drone_id].apply_command(cmd)
            managed = commands.connected.is_set()
            for d in fleet:
                d.managed = managed
        for d in fleet:
            for ev in d.step(dt):
                self.send(config.TOPIC_EVENTS, schemas.EVENT, d.id, ev)
                events += 1
            # Key by drone_id so each drone's messages land on one partition, in order.
            self.send(config.TOPIC_TELEMETRY, schemas.TELEMETRY, d.id, d.telemetry())
            while d.outbox:                               # COMPLETED / MISSED back to the route service
                command_id, status, detail = d.outbox.pop(0)
                if commands is not None:
                    commands.reply(pb.CommandAck(command_id=command_id, drone_id=d.id, status=status,
                                                 received_at=time.time(), detail=detail))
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
    parser.add_argument("--route-service", default=os.getenv("ROUTE_SERVICE_ADDR", ""),
                        help="host:port of the gRPC route service; empty = drones fly on their own  [US7]")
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
    commands = None
    if args.route_service:
        from common.rpc_client import EdgeStreamClient
        node_id = os.getenv("HOSTNAME") or "drone-sim-local"
        commands = EdgeStreamClient(args.route_service, node_id, "drone", [d.id for d in fleet],
                                    "[fake_drone]").start()
        print(f"[fake_drone] managed mode: route commands over gRPC from {args.route_service}")

    start = time.monotonic()
    ticks = 0
    while running and (args.duration <= 0 or time.monotonic() - start < args.duration):
        tick_start = time.monotonic()
        n_events = pub.tick(fleet, args.interval, commands)
        ticks += 1
        if n_events or ticks % 10 == 0:
            routed = sum(1 for d in fleet if d.cmd is not None)
            grpc_info = (f" | gRPC {'connected' if commands.connected.is_set() else 'reconnecting'}, "
                         f"{routed} drones on assigned routes") if commands else ""
            print(f"[fake_drone] tick {ticks}: {len(fleet)} telemetry, {n_events} events{grpc_info}")
        time.sleep(max(0.0, args.interval - (time.monotonic() - tick_start)))

    if commands:
        commands.stop()
    unsent = pub.flush()
    print(f"[fake_drone] stopped: {pub.sent - unsent - pub.failed} delivered, "
          f"{pub.failed} failed, {unsent} never reached the broker")
    if unsent:
        print("[fake_drone] is Kafka running?  docker compose -f deploy/docker-compose.yml ps")


if __name__ == "__main__":
    main()
