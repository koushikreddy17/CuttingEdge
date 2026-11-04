"""Unit tests that need no Kafka or database.  Run:  pytest"""

import math
import random

from common import schemas
from edge.drone_node.fake_drone import FakeDrone, make_fleet


def test_fake_drone_telemetry_matches_schema():
    for drone in make_fleet(10, seed=1):
        for _ in range(200):
            drone.step(1.0)
            assert schemas.errors(schemas.TELEMETRY, drone.telemetry()) == []


def test_fake_drone_events_match_schema():
    drone = FakeDrone("drone-001", random.Random(3))
    seen = 0
    for _ in range(3000):
        for ev in drone.step(1.0):
            assert schemas.errors(schemas.EVENT, ev) == []
            seen += 1
    assert seen > 0, "expected at least one event in 3000 ticks"


def test_bad_telemetry_is_rejected():
    msg = FakeDrone("drone-001", random.Random(0)).telemetry()
    msg["battery_pct"] = 140
    msg["status"] = "FLYING_SIDEWAYS"
    del msg["lat"]
    problems = schemas.errors(schemas.TELEMETRY, msg)
    assert len(problems) == 3


def test_bad_timestamp_is_rejected():
    msg = FakeDrone("drone-001", random.Random(0)).telemetry()
    msg["ts"] = "yesterday afternoon"
    assert schemas.errors(schemas.TELEMETRY, msg)


def test_drones_move_toward_destination():
    drone = FakeDrone("drone-001", random.Random(5))
    start = (drone.lat, drone.lon)
    drone.step(10.0)
    assert (drone.lat, drone.lon) != start


def test_drones_land_recharge_and_keep_flying_for_hours():
    # 6 simulated hours: before the lifecycle fix every drone ended at 0 % or frozen in EMERGENCY.
    from common.vertiports import SITES
    fleet = make_fleet(10, seed=11)
    seen, landed_far, stuck = set(), 0, 0
    emergency_since = {}
    for t in range(6 * 3600):
        for d in fleet:
            for ev in d.step(1.0):
                assert schemas.errors(schemas.EVENT, ev) == []
            msg = d.telemetry()
            if t % 60 == 0:
                assert schemas.errors(schemas.TELEMETRY, msg) == []
            seen.add(d.status)
            if d.status == "LANDED" and d.alt_m == 0.0:
                lat, lon, _ = SITES[d.dest]
                landed_far += math.hypot(d.lat - lat, d.lon - lon) * 111_320 > 80
            if d.status == "EMERGENCY":
                emergency_since.setdefault(d.id, t)
                stuck += t - emergency_since[d.id] > 1800       # an emergency never lasts 30 min
            else:
                emergency_since.pop(d.id, None)
    assert {"EN_ROUTE", "LANDED", "EMERGENCY"} <= seen   # LOW_BATTERY diversion has its own test
    assert landed_far == 0 and stuck == 0
    batteries = [d.battery for d in fleet]
    assert min(batteries) > 5 and sum(batteries) / len(batteries) > 40


def test_low_battery_drone_diverts_to_nearest_vertiport():
    from common.vertiports import SITES
    d = FakeDrone("drone-001", random.Random(2))
    d.rng.random = lambda: 1.0                     # no random events
    d.battery = 20.05
    d.step(1.0)
    assert d.status == "LOW_BATTERY"
    nearest = min(SITES, key=lambda v: math.hypot(SITES[v][0] - d.lat,
                                                  (SITES[v][1] - d.lon) * math.cos(math.radians(d.lat))))
    assert d.dest == nearest
