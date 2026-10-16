"""Unit tests that need no Kafka or database.  Run:  pytest"""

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
