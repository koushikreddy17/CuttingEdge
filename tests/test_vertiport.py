"""US2 unit tests that need no Kafka or database.  Run:  pytest"""

import math
import random
from datetime import datetime, timedelta, timezone

from common import schemas
from edge.drone_node.fake_drone import VERTIPORTS, FakeDrone
from edge.vertiport_node import fake_vertiport as fv

T0 = datetime(2026, 11, 3, 12, 0, 0, tzinfo=timezone.utc)


def run(ports, seconds=3600, step=2, on_tick=None):
    """Drive the simulation with a fake clock. Yields (port, now, events) per tick."""
    for i in range(0, seconds, step):
        now = T0 + timedelta(seconds=i)
        for vp in ports:
            events = vp.step(now)
            if on_tick:
                on_tick(vp, now, events)


def test_vertiport_names_match_fake_drone_destinations():
    assert set(fv.SITES) == set(VERTIPORTS)


def test_drones_fly_to_the_real_vertiport_location():
    drone = FakeDrone("drone-001", random.Random(8))
    drone.rng.random = lambda: 1.0  # no random obstacle/emergency events mid-flight
    first = drone.dest
    lat, lon, _ = fv.SITES[first]
    assert (drone.dest_lat, drone.dest_lon) == (lat, lon)
    for _ in range(3000):  # 3000 s at 8-15 m/s covers any trip inside the Denton box
        drone.step(1.0)
        if drone.dest != first:
            break
    assert drone.dest != first, "drone never reached its vertiport"
    # it switched destination because it arrived: it is now within 50 m of the old vertiport
    d_m = math.hypot(drone.lat - lat, (drone.lon - lon) * math.cos(math.radians(lat))) * 111_320
    assert d_m < 60
    assert (drone.dest_lat, drone.dest_lon) == fv.SITES[drone.dest][:2]


def test_vertiport_events_carry_the_simulation_time():
    vp = fv.Vertiport("VP-TEST", 33.2, -97.1, 1, random.Random(9), ["drone-001"],
                      arrival_rate=0.0, block_rate=0.0)
    vp.step(T0)
    vp.pads[0].blocked_until = T0 + timedelta(seconds=30)
    t = T0 + timedelta(seconds=5)
    events = vp.step(t)
    assert events and all(e["ts"] == t.isoformat() for e in events)


def test_status_and_events_match_schema():
    seen_events = []

    def check(vp, now, events):
        assert schemas.errors(schemas.VERTIPORT_STATUS, vp.status_message(now)) == []
        for ev in events:
            assert schemas.errors(schemas.EVENT, ev) == []
        seen_events.extend(events)

    run(fv.make_vertiports(seed=1), seconds=900, step=3, on_tick=check)
    assert any(e["event_type"] == "PAD_STATUS_CHANGED" for e in seen_events)


def test_status_invariants():
    def check(vp, now, _events):
        m = vp.status_message(now)
        pads = m["pads"]
        assert m["pads_total"] == len(pads)
        assert m["pads_available"] == sum(p["state"] == "FREE" for p in pads)
        assert m["queue_length"] == len(m["queue"])
        # a drone is never on two pads, or on a pad and in the queue
        holders = [p["drone_id"] for p in pads if p["drone_id"]]
        assert len(holders) == len(set(holders))
        assert not set(holders) & set(m["queue"])
        # slots: one per pad per window, unique ids, reservations name a drone
        assert len(m["slots"]) == len(pads) * fv.HORIZON_SLOTS
        assert len({s["slot_id"] for s in m["slots"]}) == len(m["slots"])
        for s in m["slots"]:
            assert (s["state"] == "RESERVED") == (s["reserved_by"] is not None)
            assert (s["state"] == "RESERVED") == (s["purpose"] is not None)
        # vertiport status agrees with pad states
        blocked = sum(p["state"] == "BLOCKED" for p in pads)
        expected = "CLOSED" if blocked == len(pads) else "DEGRADED" if blocked else "OPEN"
        assert m["status"] == expected

    run(fv.make_vertiports(seed=2, arrival_rate=0.2, block_rate=0.02), seconds=600, on_tick=check)


def test_slot_ids_are_stable_between_snapshots():
    vp = fv.make_vertiports(seed=3)[0]
    a = {s["slot_id"] for s in vp.slots(T0)}
    b = {s["slot_id"] for s in vp.slots(T0 + timedelta(seconds=fv.SLOT_SECONDS))}
    # next window shifts by one: all but one window per pad is shared
    assert len(a & b) == len(a) - len(vp.pads)


def test_queue_forms_when_pads_are_full_and_pads_are_never_double_booked():
    vp = fv.Vertiport("VP-TEST", 33.2, -97.1, 1, random.Random(4),
                      [f"drone-{i:03d}" for i in range(1, 8)], arrival_rate=1.0, block_rate=0.0)
    max_queue = 0
    for i in range(0, 120, 2):
        now = T0 + timedelta(seconds=i)
        vp.step(now)
        max_queue = max(max_queue, len(vp.queue))
        assert sum(p.state(now) in ("RESERVED", "OCCUPIED") for p in vp.pads) <= 1
    assert max_queue > 0
    assert vp.landings >= 1


def test_all_pads_blocked_closes_vertiport_and_raises_one_critical_event():
    vp = fv.Vertiport("VP-TEST", 33.2, -97.1, 2, random.Random(5), ["drone-001"],
                      arrival_rate=0.0, block_rate=0.0)
    vp.step(T0)
    for p in vp.pads:
        p.blocked_until = T0 + timedelta(seconds=60)
    first = vp.step(T0 + timedelta(seconds=1))
    again = vp.step(T0 + timedelta(seconds=2))
    assert [e["event_type"] for e in first] == ["LANDING_ZONE_BLOCKED"]
    assert first[0]["severity"] == "CRITICAL"
    assert again == []  # reported once, not every tick
    msg = vp.status_message(T0 + timedelta(seconds=2))
    assert msg["status"] == "CLOSED"
    assert all(s["state"] == "BLOCKED" for s in msg["slots"] if s["start_ts"] < (T0 + timedelta(seconds=60)).isoformat())
    # blockage expires: pads return to service
    vp.step(T0 + timedelta(seconds=61))
    assert vp.status_message(T0 + timedelta(seconds=61))["status"] == "OPEN"


def test_bad_vertiport_status_is_rejected():
    vp = fv.make_vertiports(seed=6)[0]
    msg = vp.status_message(T0)
    msg["status"] = "ON_FIRE"
    msg["pads_available"] = -1
    msg["vertiport_id"] = "north"
    del msg["slots"]
    assert len(schemas.errors(schemas.VERTIPORT_STATUS, msg)) == 4
