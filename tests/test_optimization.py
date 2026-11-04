"""US4 / US5 tests: problem model, classical and quantum optimizers, hybrid fallback.
No Kafka or database needed. The QAOA tests run small circuits on Qiskit Aer (a few seconds)."""

import itertools
import math
import random

import pytest

from optimization.classical.genetic import solve_genetic
from optimization.classical.greedy import solve_greedy
from optimization.hybrid import HybridOptimizer
from optimization.problem import Option, Solution, min_separation, validate
from optimization.quantum import qaoa as qaoa_module
from optimization.quantum.qaoa import ProblemTooLarge, solve_qaoa
from optimization.quantum.qubo import brute_force, build_qubo
from optimization.scenarios import synthetic

T0 = 1_793_800_000.0   # fixed clock so tests are repeatable


def problem(n, seed=0, clustered=False, busy=0.5):
    return synthetic(n, seed=seed, busy_fraction=busy, clustered=clustered, t0_epoch=T0)


# ---- problem model ----------------------------------------------------------------

def test_closest_approach_matches_fine_sampling():
    rng = random.Random(0)
    p = problem(6, seed=1, clustered=True)
    opts = [o for d in p.drones for o in p.options(d.id)[:15]]
    for _ in range(300):
        a, b = rng.sample(opts, 2)
        end = min(a.arrive_s, b.arrive_s)
        from optimization.problem import _position
        sampled = min(math.dist(_position(a, t), _position(b, t))
                      for t in [end * i / 4000 for i in range(4001)])
        assert min_separation(a, b) <= sampled + 1e-6
        assert sampled - min_separation(a, b) < 15      # within one sample step of motion


def test_options_respect_battery_and_windows():
    p = problem(20, seed=2)
    cfg = p.config
    for d in p.drones:
        for o in p.options(d.id):
            assert o.battery_at_arrival >= cfg.battery_reserve_pct
            assert o.slot.start_s <= o.arrive_s <= o.slot.end_s - cfg.land_margin_s
            assert o.depart_s >= 0


def test_validator_catches_violations():
    p = problem(3, seed=4)
    a = p.options("drone-001")[0]
    b_same_slot = next(o for o in p.options("drone-002") if o.slot.slot_id != a.slot.slot_id)
    b_same_slot = Option(**{**b_same_slot.__dict__, "slot": a.slot})            # steal drone-001's slot
    bad = Solution({"drone-001": a, "drone-002": b_same_slot}, {"drone-003": "x"}, "test")
    assert any("already given" in e for e in validate(p, bad))
    missing = Solution({"drone-001": a}, {}, "test")
    assert any("neither assigned" in e for e in validate(p, missing))


# ---- US4: classical ----------------------------------------------------------------

@pytest.mark.parametrize("n, clustered", [(30, False), (60, False), (10, True)])
def test_greedy_and_genetic_give_conflict_free_plans_for_n_drones(n, clustered):
    p = problem(n, seed=5, clustered=clustered, busy=0.6)
    g = solve_greedy(p)
    ga = solve_genetic(p, time_budget_s=1.0)
    assert validate(p, g) == [] and validate(p, ga) == []
    assert len(g.assignments) == len(ga.assignments) == n
    assert ga.total_cost <= g.total_cost + 1e-9          # never worse than its greedy seed


def test_overcrowded_airspace_leaves_drones_out_with_a_reason_but_stays_valid():
    # 30 drones inside 800 m: many start closer than the 150 m minimum, more than 3 layers can separate.
    p = problem(30, seed=5, clustered=True, busy=0.6)
    for sol in (solve_greedy(p), solve_genetic(p, time_budget_s=1.0)):
        assert validate(p, sol) == []
        assert sol.unassigned and all("conflicts" in why for why in sol.unassigned.values())
        assert len(sol.assignments) + len(sol.unassigned) == 30


def test_genetic_improves_on_greedy_when_drones_compete():
    # Clustered drones, few free pads: greedy's first-come choices block cheaper plans.
    gains = []
    for seed in range(6):
        p = problem(12, seed=seed, clustered=True, busy=0.85)
        g, ga = solve_greedy(p), solve_genetic(p, time_budget_s=1.0, seed=seed)
        assert validate(p, ga) == []
        gains.append(g.total_cost - ga.total_cost)
    assert min(gains) >= 0 and max(gains) > 0


def test_unreachable_drone_is_reported_not_crashed():
    p = problem(3, seed=6)
    d = p.drones[0]
    p.drones[0] = type(d)(d.id, d.lat, d.lon, d.speed_mps, 5.0, d.preferred, d.priority)   # 5 % battery
    p.drone_by_id[d.id] = p.drones[0]
    for sol in (solve_greedy(p), solve_genetic(p, time_budget_s=0.3)):
        assert d.id in sol.unassigned and validate(p, sol) == []


# ---- US5: QUBO and QAOA --------------------------------------------------------------

@pytest.mark.parametrize("seed", range(6))
def test_qubo_minimum_is_the_cheapest_valid_plan(seed):
    p = problem(4, seed=seed, clustered=True, busy=0.8)
    m = build_qubo(p, k=3)
    bits, _ = brute_force(m)
    chosen, why = m.decode(bits)
    assert chosen is not None, why
    best = min(sum(o.cost for o in combo)
               for combo in itertools.product(*[[m.variables[i] for i in idx] for idx in m.drone_vars.values()])
               if all(not p.conflict(a, b) for a, b in itertools.combinations(combo, 2)))
    assert sum(o.cost for o in chosen.values()) == pytest.approx(best)


def test_qubo_penalises_every_invalid_assignment():
    p = problem(3, seed=1, clustered=True, busy=0.8)
    m = build_qubo(p, k=3)
    assert m.conflict_pairs > 0
    worst_valid, best_invalid = -math.inf, math.inf
    for bits in itertools.product([0, 1], repeat=m.n):
        e = float(m.energies(list(bits))[0])
        if m.decode(bits)[0] is None:
            best_invalid = min(best_invalid, e)
        else:
            worst_valid = max(worst_valid, e)
    assert best_invalid > worst_valid


def test_ising_form_matches_qubo_energy():
    p = problem(3, seed=2, clustered=True)
    m = build_qubo(p, k=2)
    h, J, const = m.to_ising()
    for bits in itertools.product([0, 1], repeat=m.n):
        z = [1 - 2 * b for b in bits]
        ising = const + sum(hi * zi for hi, zi in zip(h, z)) + sum(w * z[i] * z[j] for (i, j), w in J.items())
        assert ising == pytest.approx(float(m.energies(list(bits))[0]))


@pytest.mark.parametrize("n", [2, 3, 4])
def test_qaoa_returns_valid_routes_for_small_fleets(n):
    p = problem(n, seed=3, clustered=True, busy=0.8)
    sol = solve_qaoa(p, k=3, reps=2, maxiter=40, seed=1)
    assert sol.solver == "qaoa"
    assert validate(p, sol) == []
    assert len(sol.assignments) == n
    assert sol.details["qubits"] == 3 * n


def test_qaoa_refuses_fleets_beyond_the_qubit_budget():
    with pytest.raises(ProblemTooLarge):
        solve_qaoa(problem(10, seed=1), max_qubits=18)


# ---- hybrid: automatic fallback (US4 criterion 2) ---------------------------------------

def test_hybrid_uses_qaoa_for_small_fleets():
    p = problem(3, seed=3, clustered=True)
    sol = HybridOptimizer(quantum_timeout_s=30).solve(p)
    assert sol.solver == "qaoa" and sol.details["fallback_reason"] is None
    assert validate(p, sol) == []


def test_hybrid_falls_back_when_fleet_is_too_large():
    p = problem(12, seed=3)
    sol = HybridOptimizer(max_qubits=18).solve(p)
    assert sol.solver == "genetic" and "too large" in sol.details["fallback_reason"]
    assert validate(p, sol) == []


def test_hybrid_falls_back_on_timeout():
    p = problem(6, seed=3, clustered=True, busy=0.8)
    sol = HybridOptimizer(quantum_timeout_s=0.05).solve(p)
    assert sol.solver == "genetic" and "timed out" in sol.details["fallback_reason"]
    assert validate(p, sol) == [] and len(sol.assignments) == 6


def test_hybrid_falls_back_when_quantum_fails(monkeypatch):
    def broken(*_args, **_kwargs):
        raise RuntimeError("simulator crashed")
    monkeypatch.setattr("optimization.hybrid.solve_qaoa", broken)
    p = problem(3, seed=3)
    sol = HybridOptimizer().solve(p)
    assert sol.solver == "genetic" and "simulator crashed" in sol.details["fallback_reason"]
    assert validate(p, sol) == []


def test_hybrid_falls_back_when_qaoa_finds_no_valid_plan(monkeypatch):
    def empty(*_args, **_kwargs):
        raise qaoa_module.QuantumSolveError("QAOA sampled no valid assignment")
    monkeypatch.setattr("optimization.hybrid.solve_qaoa", empty)
    sol = HybridOptimizer().solve(problem(3, seed=3))
    assert sol.solver == "genetic" and "no valid assignment" in sol.details["fallback_reason"]
