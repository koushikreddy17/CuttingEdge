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

Without a route service, arrivals are simulated locally (random drone ids from
--fleet-size), as a stand-in for real traffic.

[US7/US8] With a route service (--route-service host:port, or ROUTE_SERVICE_ADDR) the
vertiports are *managed*: they receive SlotBookings for the real drones over a gRPC stream,
accept them if the pad and window are still free (or reject them), publish booked windows
as RESERVED, cancel bookings when a pad becomes blocked (the cloud then re-routes the
drone) and report each landing as COMPLETED. A landing uses its pad for its 30 s window;
the drone then moves off the pad to a charging stand, so the next window is free again.
The local random arrivals are switched off; "queue" lists the booked inbound drones.

Run from the repo root:
    python -m edge.vertiport_node.fake_vertiport
    python -m edge.vertiport_node.fake_vertiport --interval 2 --duration 60 --seed 42
    python -m edge.vertiport_node.fake_vertiport --route-service localhost:50051
"""

import argparse
import json
import math
import os
import random
import signal
import time
import uuid
from collections import deque
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

from confluent_kafka import Producer

from common import config, schemas
from common.rpc import aeroquanta_pb2 as pb
from common.vertiports import SITES  # id -> (lat, lon, pads); shared with the drone simulator

SLOT_SECONDS = 30      # length of one bookable window
HORIZON_SLOTS = 10     # windows published per pad (10 x 30 s = 5 minutes ahead)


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


@dataclass
class Booking:
    """A landing window booked by the route service for one drone  [US7]."""
    booking_id: str
    drone_id: str
    pad_id: str
    slot_id: str
    start: datetime
    end: datetime


RESERVED_LEAD_S = 60      # a pad shows RESERVED this long before a booked landing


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
        self.managed = False                     # [US7] bookings come from the route service
        self.bookings: dict[str, Booking] = {}   # slot_id -> booking
        self.outbox: list[tuple] = []            # (booking_id, slot_id, drone_id, status, reason)
        self.rejected = 0
        self.cancelled = 0

    # ---- [US7/US8] bookings from the route service -----------------------------
    def booking_on(self, pad_id: str, now: datetime) -> Booking | None:
        """Booking whose window contains now on this pad."""
        for b in self.bookings.values():
            if b.pad_id == pad_id and b.start <= now < b.end:
                return b
        return None

    def next_booking(self, pad_id: str, now: datetime) -> Booking | None:
        upcoming = [b for b in self.bookings.values() if b.pad_id == pad_id and b.start > now]
        return min(upcoming, key=lambda b: b.start) if upcoming else None

    def pad_state(self, pad: Pad, now: datetime) -> str:
        state = pad.state(now)
        if state != "FREE" or not self.bookings:
            return state
        if self.booking_on(pad.pad_id, now):
            return "OCCUPIED"
        nb = self.next_booking(pad.pad_id, now)
        if nb and (nb.start - now).total_seconds() <= RESERVED_LEAD_S:
            return "RESERVED"
        return "FREE"

    def pad_drone(self, pad: Pad, now: datetime) -> str | None:
        if pad.drone_id:
            return pad.drone_id
        b = self.booking_on(pad.pad_id, now) or self.next_booking(pad.pad_id, now)
        return b.drone_id if b and self.pad_state(pad, now) in ("OCCUPIED", "RESERVED") else None

    def handle_booking(self, msg, now: datetime) -> str:
        """Apply a SlotBooking (BOOK or CANCEL). Returns ACCEPTED / REJECTED / CANCELLED."""
        if msg.kind == pb.SlotBooking.CANCEL:
            for slot_id, b in list(self.bookings.items()):
                if b.booking_id == msg.booking_id:
                    del self.bookings[slot_id]
            return "CANCELLED"
        start = datetime.fromtimestamp(msg.window_start, timezone.utc)
        end = datetime.fromtimestamp(msg.window_end, timezone.utc)
        pad = next((p for p in self.pads if p.pad_id == msg.pad_id), None)
        reason = None
        if pad is None:
            reason = f"unknown pad {msg.pad_id}"
        elif end <= now:
            reason = "window already over"
        elif pad.blocked_until and pad.blocked_until > start:
            reason = f"{msg.pad_id} blocked until {pad.blocked_until.strftime('%H:%M:%S')}"
        elif msg.slot_id in self.bookings and self.bookings[msg.slot_id].booking_id != msg.booking_id:
            reason = f"window already booked by {self.bookings[msg.slot_id].drone_id}"
        elif pad.drone_id and pad.land_at and pad.depart_at and pad.land_at < end and pad.depart_at > start:
            reason = f"{msg.pad_id} occupied by {pad.drone_id}"
        if reason:
            self.rejected += 1
            self.outbox.append((msg.booking_id, msg.slot_id, msg.drone_id, "REJECTED", reason))
            return "REJECTED"
        # a drone holds one booking per vertiport: a re-route here replaces its old window
        for slot_id, b in list(self.bookings.items()):
            if b.drone_id == msg.drone_id:
                del self.bookings[slot_id]
        self.bookings[msg.slot_id] = Booking(msg.booking_id, msg.drone_id, msg.pad_id, msg.slot_id, start, end)
        self.outbox.append((msg.booking_id, msg.slot_id, msg.drone_id, "ACCEPTED", ""))
        return "ACCEPTED"

    # ---- simulation -------------------------------------------------------
    def step(self, now: datetime) -> list[dict]:
        """Advance the vertiport to `now`. Returns the events produced."""
        dt = 0.0 if self._last is None else max(0.0, (now - self._last).total_seconds())
        self._last = now
        events: list[dict] = []

        # 0. [US7] booked windows that are over: the drone has landed (or never came)
        for slot_id, b in list(self.bookings.items()):
            if b.end <= now:
                del self.bookings[slot_id]
                self.landings += 1
                self.outbox.append((b.booking_id, b.slot_id, b.drone_id, "COMPLETED", ""))

        # 1. departures free their pad; expired blockages clear.
        for pad in self.pads:
            if pad.drone_id and pad.depart_at and now >= pad.depart_at:
                self.present.discard(pad.drone_id)
                pad.drone_id = pad.land_at = pad.depart_at = None
                self.departures += 1
            if pad.blocked_until and now >= pad.blocked_until:
                pad.blocked_until = None
                events.append(self._event(now, "PAD_STATUS_CHANGED", "INFO", {
                    "pad_id": pad.pad_id, "old_state": "BLOCKED", "new_state": "FREE",
                    "reason": "cleared"}))

        # 2. a free pad may become blocked (bookings in the blocked time are cancelled  [US8]).
        if self.rng.random() < 1 - math.exp(-self.block_rate * dt):
            free = [p for p in self.pads if self.pad_state(p, now) in ("FREE", "RESERVED")]
            if free:
                pad = self.rng.choice(free)
                old = self.pad_state(pad, now)
                pad.blocked_until = now + timedelta(seconds=self.rng.uniform(20, 60))
                reason = self.rng.choice(["debris", "maintenance", "vehicle_fault"])
                events.append(self._event(now, "PAD_STATUS_CHANGED", "WARNING", {
                    "pad_id": pad.pad_id, "old_state": old, "new_state": "BLOCKED", "reason": reason}))
                for slot_id, b in list(self.bookings.items()):
                    if b.pad_id == pad.pad_id and b.start < pad.blocked_until:
                        del self.bookings[slot_id]
                        self.cancelled += 1
                        self.outbox.append((b.booking_id, b.slot_id, b.drone_id, "CANCELLED",
                                            f"{pad.pad_id} blocked ({reason})"))

        # 3. a drone may ask to land; it joins the local FIFO queue (unmanaged mode only).
        if not self.managed and self.rng.random() < 1 - math.exp(-self.arrival_rate * dt):
            candidates = [d for d in self.drone_ids if d not in self.present]
            if candidates:
                drone = self.rng.choice(candidates)
                self.queue.append(drone)
                self.present.add(drone)

        # 4. give free pads to the head of the queue.
        while self.queue:
            free = [p for p in self.pads if self.pad_state(p, now) == "FREE"]
            if not free:
                break
            pad, drone = free[0], self.queue.popleft()
            pad.drone_id = drone
            pad.land_at = now + timedelta(seconds=self.rng.uniform(10, 25))
            pad.depart_at = pad.land_at + timedelta(seconds=self.rng.uniform(30, 90))
            self.landings += 1

        # 5. report once when every pad is blocked, and once when service resumes.
        usable = sum(1 for p in self.pads if self.pad_state(p, now) != "BLOCKED")
        if usable == 0 and not self._closed_reported:
            self._closed_reported = True
            events.append(self._event(now, "LANDING_ZONE_BLOCKED", "CRITICAL", {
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
                booked = self.bookings.get(f"{self.id}-{pad.pad_id}-{start_epoch}")
                if pad.blocked_until and pad.blocked_until > ws:
                    state = "BLOCKED"
                elif booked:
                    state, purpose, reserved_by = "RESERVED", "LANDING", booked.drone_id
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
        pads = [{"pad_id": p.pad_id, "state": self.pad_state(p, now), "drone_id": self.pad_drone(p, now)}
                for p in self.pads]
        if self.managed or self.bookings:              # queue = booked drones still to land, in order
            inbound = sorted((b for b in self.bookings.values() if b.end > now), key=lambda b: b.start)
            queue = list(self.queue) + [b.drone_id for b in inbound]
        else:
            queue = list(self.queue)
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
            "queue_length": len(queue),
            "queue": queue,
            "pads": pads,
            "slots": self.slots(now),
        }

    def _event(self, now: datetime, event_type: str, severity: str, details: dict) -> dict:
        # Stamped with the simulation time, like the status snapshots, so runs on a
        # fake clock (unit tests, replays) keep events and snapshots in step.
        return {
            "schema_version": 1,
            "event_id": str(uuid.uuid4()),
            "source_id": self.id,
            "source_type": "VERTIPORT",
            "ts": iso(now),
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

    def tick(self, ports: list[Vertiport], now: datetime | None = None, bookings=None) -> tuple[int, int]:
        """Step every vertiport and publish. Returns (status messages, events).
        bookings: optional EdgeStreamClient (gRPC) delivering SlotBookings  [US7]."""
        now = now or utcnow()
        n_events = 0
        self.handle_bookings(ports, bookings, now)
        for vp in ports:
            for ev in vp.step(now):
                self.send(config.TOPIC_EVENTS, schemas.EVENT, vp.id, ev)
                n_events += 1
            # Key by vertiport_id so each port's snapshots stay ordered on one partition.
            self.send(config.TOPIC_VERTIPORT, schemas.VERTIPORT_STATUS, vp.id, vp.status_message(now))
            self._send_replies(vp, bookings, now)
        self.producer.poll(0)
        return len(ports), n_events

    def handle_bookings(self, ports: list[Vertiport], bookings, now: datetime | None = None) -> int:
        """Apply the SlotBookings received so far and answer them right away  [US7]. Called every
        tick and, between ticks, as soon as a booking arrives (fast accept/reject round trip)."""
        if bookings is None:
            return 0
        now = now or utcnow()
        by_id = {vp.id: vp for vp in ports}
        n = 0
        for msg in bookings.drain():
            if msg.vertiport_id in by_id:
                by_id[msg.vertiport_id].handle_booking(msg, now)
                n += 1
        for vp in ports:
            vp.managed = bookings.connected.is_set() or vp.managed
            self._send_replies(vp, bookings, now)
        return n

    @staticmethod
    def _send_replies(vp: Vertiport, bookings, now: datetime):
        while vp.outbox:
            booking_id, slot_id, drone_id, status, reason = vp.outbox.pop(0)
            if bookings is not None:
                bookings.reply(pb.BookingUpdate(booking_id=booking_id, vertiport_id=vp.id, slot_id=slot_id,
                                                drone_id=drone_id, status=pb.BookingUpdate.Status.Value(status),
                                                reason=reason, reported_at=now.timestamp()))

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
    parser.add_argument("--route-service", default=os.getenv("ROUTE_SERVICE_ADDR", ""),
                        help="host:port of the gRPC route service; empty = simulate arrivals locally  [US7]")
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
    bookings = None
    if args.route_service:
        from common.rpc_client import EdgeStreamClient
        bookings = EdgeStreamClient(args.route_service, os.getenv("HOSTNAME") or "vertiport-sim-local",
                                    "vertiport", [p.id for p in ports], "[vertiport]").start()
        for p in ports:
            p.managed = True                      # bookings only; no locally simulated arrivals
        print(f"[vertiport] managed mode: slot bookings over gRPC from {args.route_service}")

    start = time.monotonic()
    ticks = 0
    while running and (args.duration <= 0 or time.monotonic() - start < args.duration):
        tick_start = time.monotonic()
        _, n_events = pub.tick(ports, bookings=bookings)
        ticks += 1
        if n_events or ticks % 10 == 0:
            now = utcnow()
            summary = "  ".join(f"{p.id[3:]}:{sum(1 for x in p.pads if p.pad_state(x, now) == 'FREE')}/{len(p.pads)}free"
                                f"+{len(p.bookings) if p.managed else len(p.queue)}{'booked' if p.managed else 'q'}"
                                for p in ports)
            print(f"[vertiport] tick {ticks}: {summary} | {n_events} events")
        # between snapshots, answer bookings as soon as they arrive
        while running and time.monotonic() - tick_start < args.interval:
            time.sleep(0.05)
            pub.handle_bookings(ports, bookings)

    if bookings:
        bookings.stop()
    unsent = pub.flush()
    print(f"[vertiport] stopped: {pub.sent - unsent - pub.failed} delivered, "
          f"{pub.failed} failed, {unsent} never reached the broker")
    if unsent:
        print("[vertiport] is Kafka running?  docker compose -f deploy/docker-compose.yml ps")


if __name__ == "__main__":
    main()
