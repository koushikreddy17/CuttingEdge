"""Simulated vertiport edge node  —  [US2] Vertiport slot status (Kafka producer).

Each vertiport manages its own landing pads, a local FIFO queue of drones waiting
for a pad, and a rolling table of time slots. Every tick it publishes a full status
snapshot to `vertiport.status` (key = vertiport_id) and publishes discrete events
(pad blocked / cleared, landing zone blocked) to `drone.events`. Every message is
validated against the JSON schemas in /schemas before it is sent.

Pad lifecycle:   FREE -> RESERVED (drone inbound) -> OCCUPIED (turnaround) -> FREE
                 FREE -> BLOCKED (debris / maintenance) -> FREE

Slots are fixed windows (SLOT_SECONDS) aligned to the wall clock, one per pad per
window, for the next HORIZON_SLOTS windows. Because windows are clock-aligned the
slot_id is stable between snapshots, so the cloud can reserve a slot by id (US8).

NOTE: arrivals are simulated locally (random drone ids from --fleet-size). They are
a stand-in until the route & schedule service assigns slots to real drones.

Run from the repo root:
    python -m edge.vertiport_node.fake_vertiport
    python -m edge.vertiport_node.fake_vertiport --interval 2 --duration 60 --seed 42
"""

import argparse
import json
import math
import random
import signal
import time
import uuid
from collections import deque
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

from confluent_kafka import Producer

from common import config, schemas

SLOT_SECONDS = 30      # length of one bookable window
HORIZON_SLOTS = 10     # windows published per pad (10 x 30 s = 5 minutes ahead)

# id -> (lat, lon, number of pads). Inside the Denton, TX box used by the fake drones.
SITES = {
    "VP-NORTH":   (33.240, -97.125, 4),
    "VP-SOUTH":   (33.190, -97.125, 4),
    "VP-EAST":    (33.215, -97.090, 3),
    "VP-WEST":    (33.215, -97.160, 3),
    "VP-CENTRAL": (33.215, -97.125, 6),
}


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def iso(t: datetime) -> str:
    return t.isoformat()


@dataclass
class Pad:
    pad_id: str
    drone_id: str | None = None
    land_at: datetime | None = None      # when the inbound drone touches down
    depart_at: datetime | None = None    # when it lifts off again (pad is free after)
    blocked_until: datetime | None = None

    def state(self, now: datetime) -> str:
        if self.blocked_until and now < self.blocked_until:
            return "BLOCKED"
        if self.drone_id and self.land_at and now < self.land_at:
            return "RESERVED"
        if self.drone_id and self.depart_at and now < self.depart_at:
            return "OCCUPIED"
        return "FREE"


class Vertiport:
    def __init__(self, vertiport_id: str, lat: float, lon: float, n_pads: int,
                 rng: random.Random, drone_ids: list[str],
                 arrival_rate: float = 0.05, block_rate: float = 0.004):
        """arrival_rate / block_rate are events per second (Poisson-style)."""
        self.id = vertiport_id
        self.lat, self.lon = lat, lon
        self.rng = rng
        self.drone_ids = drone_ids
        self.arrival_rate = arrival_rate
        self.block_rate = block_rate
        self.pads = [Pad(f"PAD-{i}") for i in range(1, n_pads + 1)]
        self.queue: deque[str] = deque()
        self.present: set[str] = set()   # drones queued or on a pad here
        self.landings = 0
        self.departures = 0
        self._last: datetime | None = None
        self._closed_reported = False

    # ---- simulation -------------------------------------------------------
    def step(self, now: datetime) -> list[dict]:
        """Advance the vertiport to `now`. Returns the events produced."""
        dt = 0.0 if self._last is None else max(0.0, (now - self._last).total_seconds())
        self._last = now
        events: list[dict] = []

        # 1. departures free their pad; expired blockages clear.
        for pad in self.pads:
            if pad.drone_id and pad.depart_at and now >= pad.depart_at:
                self.present.discard(pad.drone_id)
                pad.drone_id = pad.land_at = pad.depart_at = None
                self.departures += 1
            if pad.blocked_until and now >= pad.blocked_until:
                pad.blocked_until = None
                events.append(self._event("PAD_STATUS_CHANGED", "INFO", {
                    "pad_id": pad.pad_id, "old_state": "BLOCKED", "new_state": "FREE",
                    "reason": "cleared"}))

        # 2. a free pad may become blocked.
        if self.rng.random() < 1 - math.exp(-self.block_rate * dt):
            free = [p for p in self.pads if p.state(now) == "FREE"]
            if free:
                pad = self.rng.choice(free)
                pad.blocked_until = now + timedelta(seconds=self.rng.uniform(20, 60))
                events.append(self._event("PAD_STATUS_CHANGED", "WARNING", {
                    "pad_id": pad.pad_id, "old_state": "FREE", "new_state": "BLOCKED",
                    "reason": self.rng.choice(["debris", "maintenance", "vehicle_fault"])}))

        # 3. a drone may ask to land; it joins the local FIFO queue.
        if self.rng.random() < 1 - math.exp(-self.arrival_rate * dt):
            candidates = [d for d in self.drone_ids if d not in self.present]
            if candidates:
                drone = self.rng.choice(candidates)
                self.queue.append(drone)
                self.present.add(drone)

        # 4. give free pads to the head of the queue.
        while self.queue:
            free = [p for p in self.pads if p.state(now) == "FREE"]
            if not free:
                break
            pad, drone = free[0], self.queue.popleft()
            pad.drone_id = drone
            pad.land_at = now + timedelta(seconds=self.rng.uniform(10, 25))
            pad.depart_at = pad.land_at + timedelta(seconds=self.rng.uniform(30, 90))
            self.landings += 1

        # 5. report once when every pad is blocked, and once when service resumes.
        usable = sum(1 for p in self.pads if p.state(now) != "BLOCKED")
        if usable == 0 and not self._closed_reported:
            self._closed_reported = True
            events.append(self._event("LANDING_ZONE_BLOCKED", "CRITICAL", {
                "pads_total": len(self.pads), "queue_length": len(self.queue)}))
        elif usable > 0 and self._closed_reported:
            self._closed_reported = False

        return events

    # ---- messages ---------------------------------------------------------
    def slots(self, now: datetime) -> list[dict]:
        base = int(now.timestamp()) // SLOT_SECONDS * SLOT_SECONDS
        out = []
        for pad in self.pads:
            for k in range(HORIZON_SLOTS):
                start_epoch = base + k * SLOT_SECONDS
                ws = datetime.fromtimestamp(start_epoch, timezone.utc)
                we = ws + timedelta(seconds=SLOT_SECONDS)
                state, purpose, reserved_by = "AVAILABLE", None, None
                if pad.blocked_until and pad.blocked_until > ws:
                    state = "BLOCKED"
                elif pad.drone_id and pad.land_at < we and pad.depart_at > ws:
                    state, reserved_by = "RESERVED", pad.drone_id
                    if ws <= pad.land_at < we:
                        purpose = "LANDING"
                    elif ws <= pad.depart_at < we:
                        purpose = "TAKEOFF"
                    else:
                        purpose = "TURNAROUND"
                out.append({
                    "slot_id": f"{self.id}-{pad.pad_id}-{start_epoch}",
                    "pad_id": pad.pad_id,
                    "start_ts": iso(ws),
                    "end_ts": iso(we),
                    "state": state,
                    "purpose": purpose,
                    "reserved_by": reserved_by,
                })
        return out

    def status_message(self, now: datetime) -> dict:
        pads = [{"pad_id": p.pad_id, "state": p.state(now), "drone_id": p.drone_id}
                for p in self.pads]
        blocked = sum(1 for p in pads if p["state"] == "BLOCKED")
        if blocked == len(pads):
            status = "CLOSED"
        elif blocked:
            status = "DEGRADED"
        else:
            status = "OPEN"
        return {
            "schema_version": 1,
            "vertiport_id": self.id,
            "ts": iso(now),
            "lat": self.lat,
            "lon": self.lon,
            "status": status,
            "pads_total": len(pads),
            "pads_available": sum(1 for p in pads if p["state"] == "FREE"),
            "queue_length": len(self.queue),
            "queue": list(self.queue),
            "pads": pads,
            "slots": self.slots(now),
        }

    def _event(self, event_type: str, severity: str, details: dict) -> dict:
        return {
            "schema_version": 1,
            "event_id": str(uuid.uuid4()),
            "source_id": self.id,
            "source_type": "VERTIPORT",
            "ts": iso(utcnow()),
            "event_type": event_type,
            "severity": severity,
            "lat": self.lat,
            "lon": self.lon,
            "details": details,
        }


class VertiportPublisher:
    """Validates messages and sends them to Kafka. Reusable by the E2E test."""

    def __init__(self, bootstrap: str = config.KAFKA_BOOTSTRAP):
        self.producer = Producer({"bootstrap.servers": bootstrap, "linger.ms": 5})
        self.sent = 0
        self.failed = 0

    def _on_delivery(self, err, _msg):
        if err is not None:
            self.failed += 1
            print(f"[vertiport] delivery failed: {err}")

    def send(self, topic: str, validator, key: str, message: dict):
        problems = schemas.errors(validator, message)
        if problems:
            raise ValueError(f"message does not match schema: {problems}")
        self.producer.produce(topic, key=key, value=json.dumps(message), callback=self._on_delivery)
        self.sent += 1

    def tick(self, ports: list[Vertiport], now: datetime | None = None) -> tuple[int, int]:
        """Step every vertiport and publish. Returns (status messages, events)."""
        now = now or utcnow()
        n_events = 0
        for vp in ports:
            for ev in vp.step(now):
                self.send(config.TOPIC_EVENTS, schemas.EVENT, vp.id, ev)
                n_events += 1
            # Key by vertiport_id so each port's snapshots stay ordered on one partition.
            self.send(config.TOPIC_VERTIPORT, schemas.VERTIPORT_STATUS, vp.id, vp.status_message(now))
        self.producer.poll(0)
        return len(ports), n_events

    def flush(self, timeout: float = 10):
        return self.producer.flush(timeout)


def make_vertiports(seed: int | None = None, fleet_size: int = 10,
                    arrival_rate: float = 0.05, block_rate: float = 0.004) -> list[Vertiport]:
    rng = random.Random(seed)
    drone_ids = [f"drone-{i:03d}" for i in range(1, fleet_size + 1)]
    return [Vertiport(vid, lat, lon, pads, random.Random(rng.random()), drone_ids,
                      arrival_rate, block_rate)
            for vid, (lat, lon, pads) in SITES.items()]


def main():
    parser = argparse.ArgumentParser(description="Simulated vertiport edge nodes")
    parser.add_argument("--interval", type=float, default=2.0, help="seconds between status snapshots")
    parser.add_argument("--duration", type=float, default=0, help="stop after N seconds (0 = run until Ctrl+C)")
    parser.add_argument("--seed", type=int, default=None, help="random seed for repeatable runs")
    parser.add_argument("--fleet-size", type=int, default=10, help="number of distinct drone ids that request landings")
    parser.add_argument("--arrival-rate", type=float, default=0.05, help="landing requests per second per vertiport")
    args = parser.parse_args()

    running = True

    def stop(*_):
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)

    pub = VertiportPublisher()
    ports = make_vertiports(args.seed, args.fleet_size, args.arrival_rate)
    print(f"[vertiport] {len(ports)} vertiports -> '{config.TOPIC_VERTIPORT}' + '{config.TOPIC_EVENTS}' "
          f"on {config.KAFKA_BOOTSTRAP} (Ctrl+C to stop)")

    start = time.monotonic()
    ticks = 0
    while running and (args.duration <= 0 or time.monotonic() - start < args.duration):
        tick_start = time.monotonic()
        _, n_events = pub.tick(ports)
        ticks += 1
        if n_events or ticks % 10 == 0:
            summary = "  ".join(f"{p.id[3:]}:{sum(1 for x in p.pads if x.state(utcnow()) == 'FREE')}/{len(p.pads)}free"
                                f"+q{len(p.queue)}" for p in ports)
            print(f"[vertiport] tick {ticks}: {summary} | {n_events} events")
        time.sleep(max(0.0, args.interval - (time.monotonic() - tick_start)))

    unsent = pub.flush()
    print(f"[vertiport] stopped: {pub.sent - unsent - pub.failed} delivered, "
          f"{pub.failed} failed, {unsent} never reached the broker")
    if unsent:
        print("[vertiport] is Kafka running?  docker compose -f deploy/docker-compose.yml ps")


if __name__ == "__main__":
    main()
