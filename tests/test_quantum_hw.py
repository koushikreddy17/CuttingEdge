"""Real-quantum-hardware path tests: result decoding, noisy IBM device model, configuration errors.
No IBM account or network needed (the noisy model runs locally)."""

import pytest

from optimization.problem import Solution
from optimization.quantum import ibm
from optimization.quantum.qaoa import solve_qaoa
from optimization.quantum.qubo import brute_force, build_qubo
from optimization.scenarios import synthetic


@pytest.fixture(scope="module")
def small():
    problem = synthetic(2, seed=1, busy_fraction=0.7, clustered=True, t0_epoch=1_793_800_000.0)
    model = build_qubo(problem, 3)
    bits, _ = brute_force(model)
    chosen, _ = model.decode(bits)
    optimum = Solution(chosen, {}, "optimum").total_cost
    tuned = solve_qaoa(problem, max_qubits=18)
    return model, bits, optimum, tuned.details


def test_analyse_decodes_counts_like_qiskit(small):
    model, bits, optimum, _ = small
    key = "".join(str(int(b)) for b in bits)[::-1]            # Qiskit prints qubit 0 rightmost
    counts = {key: 30, "0" * model.n: 70}                     # optimum 30 %, all-zero (invalid) 70 %
    a = ibm.analyse(model, counts, optimum)
    assert a["shots"] == 100 and a["valid_fraction"] == 0.3 and a["optimum_probability"] == 0.3
    assert a["found_optimum"] and a["best_valid_cost"] == round(optimum, 1)
    assert {s["bits"] for s in a["top_samples"]} == {"".join(str(int(b)) for b in bits), "0" * model.n}


def test_noisy_ibm_device_model_runs_the_tuned_circuit(small):
    model, _, optimum, d = small
    job, info = ibm.submit("fake:FakeTorino", model, d["optimal_params"], d["reps"], shots=2048)
    assert not info["real_hardware"] and info["job_id"]
    t = info["transpiled"]
    assert t["two_qubit_gates"] >= d["two_qubit_gates"]       # routing on real connectivity adds gates
    a = ibm.analyse(model, ibm.counts_from_result(job.result()), optimum)
    assert a["shots"] == 2048 and 0 <= a["valid_fraction"] <= 1


def test_ideal_simulator_target(small):
    model, _, optimum, d = small
    job, info = ibm.submit("aer", model, d["optimal_params"], d["reps"], shots=1024)
    assert job is None and sum(info["counts"].values()) == 1024
    assert ibm.analyse(model, info["counts"], optimum)["found_optimum"]


def test_real_hardware_needs_an_api_key(monkeypatch, small):
    model, _, _, d = small
    monkeypatch.delenv("IBM_QUANTUM_TOKEN", raising=False)
    monkeypatch.setattr(ibm, "_service", None)
    assert ibm.status()["token_configured"] is False
    with pytest.raises(ibm.QuantumHardwareError, match="IBM_QUANTUM_TOKEN"):
        ibm.submit("ibm", model, d["optimal_params"], d["reps"])
    with pytest.raises(ibm.QuantumHardwareError, match="unknown"):
        ibm.resolve_backend("fake:FakeMoon", 4)
