"""Control Center API tests. No database needed: an unreachable PG_DSN checks graceful
degradation, and the live planner is fed a synthetic fleet."""

import pytest
from fastapi.testclient import TestClient

from optimization.scenarios import synthetic
from ui import server

client = TestClient(server.app)


@pytest.fixture(autouse=True)
def no_database(monkeypatch):
    # nothing listens on port 1, so every database and route-service call fails fast
    monkeypatch.setattr(server.config, "PG_DSN", "postgresql://nobody:nobody@127.0.0.1:1/none")
    from ui import routing_client
    monkeypatch.setattr(routing_client, "ADDRESS", "127.0.0.1:1")
    monkeypatch.setattr(routing_client, "_stub", None)
    monkeypatch.delenv("IBM_QUANTUM_TOKEN", raising=False)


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


def test_page_and_own_scripts_are_revalidated_but_libraries_cache():
    assert client.get("/").headers["cache-control"] == "no-cache"
    assert client.get("/static/app.js").headers["cache-control"] == "no-cache"
    assert "cache-control" not in client.get("/static/vendor/leaflet/leaflet.js").headers


def test_routing_reports_an_unreachable_route_service():                      # [US7]
    r = client.get("/api/routing").json()
    assert r["available"] is False and r["assignments"] == [] and r["plans"] == []
    assert client.post("/api/routing/replan", json={"all_active": True}).status_code == 503
    assert client.post("/api/routing/auto", json={"enabled": False}).status_code == 503


def test_quantum_hardware_without_an_ibm_key():
    s = client.get("/api/quantum/status?refresh=true").json()
    assert s["token_configured"] is False and "FakeFez" in s["fake_backends"]
    assert client.post("/api/quantum/run", json={"target": "ibm"}).status_code == 400          # needs the key
    assert client.post("/api/quantum/run", json={"target": "rm -rf"}).status_code == 422
    assert client.post("/api/quantum/run", json={"drones": 9}).status_code == 422


def test_quantum_run_on_the_ideal_simulator_completes():
    import time
    run = client.post("/api/quantum/run", json={"drones": 2, "target": "aer", "shots": 1024}).json()
    for _ in range(120):
        rec = client.get(f"/api/quantum/jobs/{run['run_id']}").json()
        if rec["status"] in ("DONE", "ERROR"):
            break
        time.sleep(0.25)
    assert rec["status"] == "DONE", rec.get("error")
    assert rec["measured"]["found_optimum"] and rec["ideal"]["shots"] == 1024
    assert any(j["run_id"] == run["run_id"] for j in client.get("/api/quantum/jobs").json()["jobs"])


def test_evaluation_without_database_and_benchmark_validation():               # [US9]
    e = client.get("/api/evaluation").json()
    assert e["db"] == "unavailable" and "benchmark" in e
    assert client.post("/api/evaluation/benchmark", json={"sizes": [0, 99]}).status_code == 422
