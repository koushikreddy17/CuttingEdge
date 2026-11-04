"""Control Center API tests. No database needed: an unreachable PG_DSN checks graceful
degradation, and the live planner is fed a synthetic fleet."""

import pytest
from fastapi.testclient import TestClient

from optimization.scenarios import synthetic
from ui import server

client = TestClient(server.app)


@pytest.fixture(autouse=True)
def no_database(monkeypatch):
    # nothing listens on port 1, so every database call fails fast
    monkeypatch.setattr(server.config, "PG_DSN", "postgresql://nobody:nobody@127.0.0.1:1/none")


def test_page_and_bundled_libraries_are_served():
    assert "AeroQuanta Control Center" in client.get("/").text
    for path in ("/static/app.js", "/static/app.css", "/static/vendor/leaflet/leaflet.js",
                 "/static/vendor/chartjs/chart.umd.js"):
        assert client.get(path).status_code == 200, path


def test_state_reports_missing_database_instead_of_failing():
    r = client.get("/api/state")
    assert r.status_code == 200
    s = r.json()
    assert s["db"] == "unavailable" and s["drones"] == [] and len(s["sites"]) == 5
    assert client.get("/api/slots").json()["slots"] == []


def test_plan_without_database_is_a_clear_503():
    r = client.post("/api/plan", json={"solver": "hybrid", "max_drones": 3})
    assert r.status_code == 503 and "database" in r.json()["detail"]


@pytest.fixture
def live_fleet(monkeypatch):
    def fake_problem(max_drones):
        return synthetic(max_drones or 4, seed=3, busy_fraction=0.7, clustered=True)
    monkeypatch.setattr(server, "load_problem", fake_problem)


def test_compare_runs_quantum_and_classical_on_the_live_fleet(live_fleet):
    r = client.post("/api/plan", json={"solver": "compare", "max_drones": 3})
    assert r.status_code == 200
    plans = r.json()["plans"]
    assert set(plans) == {"greedy", "genetic", "qaoa"}
    for name, p in plans.items():
        assert p["valid"] and p["assigned"] == 3, name
        assert {"depart_s", "arrive_s", "layer", "slot_id", "waypoints"} <= set(p["routes"][0])
    assert plans["qaoa"]["details"]["qubits"] == 9
    assert client.get("/api/plan").json()["plans"].keys() == plans.keys()


def test_hybrid_on_a_large_live_fleet_shows_the_fallback(live_fleet):
    p = client.post("/api/plan", json={"solver": "hybrid", "max_drones": 12}).json()["plans"]["hybrid"]
    assert p["solver"] == "genetic" and "too large" in p["details"]["fallback_reason"]


def test_lab_compares_all_solvers_and_exposes_qaoa_internals():
    j = client.post("/api/lab", json={"drones": 3, "clustered": True, "busy": 0.7, "seed": 1}).json()
    assert set(j["plans"]) == {"greedy", "genetic", "optimum", "qaoa"}
    q = j["plans"]["qaoa"]
    assert q["valid"] and "hit_optimum" in q
    d = q["details"]
    assert len(d["cvar_trace"]) == d["evaluations"]
    assert d["top_samples"] and all({"bits", "count", "energy", "valid", "optimal"} <= set(s) for s in d["top_samples"])
    assert len(d["top_samples"][0]["bits"]) == j["qubo"]["qubits"] == 9
    assert any(s["optimal"] for s in d["top_samples"]) == q["hit_optimum"] or q["hit_optimum"]


def test_lab_skips_qaoa_for_large_fleets_but_runs_classical():
    j = client.post("/api/lab", json={"drones": 12, "clustered": False, "busy": 0.5, "seed": 2}).json()
    assert "skipped" in j["plans"]["qaoa"]["error"]
    assert j["plans"]["genetic"]["valid"] and j["plans"]["genetic"]["assigned"] == 12


def test_bad_requests_are_rejected():
    assert client.post("/api/plan", json={"solver": "magic"}).status_code == 422
    assert client.post("/api/lab", json={"drones": 0}).status_code == 422
