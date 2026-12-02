"""Runs the closed-loop test (tests/closed_loop_test.py) under pytest when asked to:
    AQ_CLOSED_LOOP=1 PG_DSN=postgresql://... python -m pytest tests/test_closed_loop.py
It needs PostgreSQL (no Kafka) and takes about 5 minutes, so it is skipped by default."""

import os

import psycopg
import pytest

from common import config

pytestmark = pytest.mark.skipif(os.getenv("AQ_CLOSED_LOOP") != "1", reason="set AQ_CLOSED_LOOP=1 to run (5 min)")


def test_closed_loop_routes_land_and_reroute():
    try:
        psycopg.connect(config.PG_DSN, connect_timeout=2).close()
    except psycopg.OperationalError as e:
        pytest.skip(f"PostgreSQL not reachable: {e}")
    from tests.closed_loop_test import run
    result = run(drones=10, duration=300, dsn=config.PG_DSN, block_rate=0.02, seed=3, verbose=False)
    assert result["passed"], result["checks"]
