"""QAOA on the Qiskit Aer simulator for the route and slot QUBO  [US5].

1. Build the QUBO (qubo.py) and turn it into an Ising Hamiltonian
       H = sum h_i Z_i + sum J_ij Z_i Z_j          (x_i = (1 - z_i) / 2)
2. QAOA circuit with p layers:   |+>^n  ->  [ exp(-i g_k H)  then  exp(-i b_k sum X_i) ]  x p
       exp(-i g H)      = RZ(2 g h_i) on each qubit, RZZ(2 g J_ij) on each coupled pair
       exp(-i b sum X)  = RX(2 b) on each qubit
3. Sample the circuit on AerSimulator; score parameters by CVaR (the mean energy of
   the best 20 % of samples), which suits optimisation better than the plain mean.
   COBYLA tunes (g, b).
4. Every sampled bitstring is decoded; the cheapest *valid* assignment seen is the
   answer, then re-checked by problem.validate().

Raises QuantumTimeout past the deadline and QuantumSolveError when no valid
assignment was sampled, so the hybrid optimizer can fall back to the classical one.
"""

from __future__ import annotations

import time

import numpy as np
from qiskit import QuantumCircuit, transpile
from qiskit.circuit import ParameterVector
from qiskit_aer import AerSimulator
from scipy.optimize import minimize

from optimization.problem import Problem, Solution, validate
from optimization.quantum.qubo import QuboModel, build_qubo


class QuantumSolveError(RuntimeError):
    """The quantum optimizer could not produce a valid plan."""


class QuantumTimeout(QuantumSolveError):
    """The quantum optimizer ran past its deadline."""


class ProblemTooLarge(QuantumSolveError):
    """More qubits than the simulator budget allows."""


def qaoa_circuit(model: QuboModel, reps: int) -> tuple[QuantumCircuit, ParameterVector, ParameterVector]:
    h, J, _ = model.to_ising()
    scale = max([abs(x) for x in h] + [abs(x) for x in J.values()] + [1e-12])
    h, J = h / scale, {k: v / scale for k, v in J.items()}      # keeps angles in a sensible range
    gamma, beta = ParameterVector("gamma", reps), ParameterVector("beta", reps)
    qc = QuantumCircuit(model.n)
    qc.h(range(model.n))
    for layer in range(reps):
        for i, hi in enumerate(h):
            if abs(hi) > 1e-12:
                qc.rz(2 * gamma[layer] * hi, i)
        for (i, j), jij in J.items():
            if abs(jij) > 1e-12:
                qc.rzz(2 * gamma[layer] * jij, i, j)
        qc.rx(2 * beta[layer], range(model.n))
    qc.measure_all()
    return qc, gamma, beta


def top_samples(model: QuboModel, bits: np.ndarray, energy: np.ndarray, freq: np.ndarray,
                most_frequent: int = 25, lowest_energy: int = 15):
    """Bitstrings of the final sample for the UI histogram: the most frequently measured ones
    plus the lowest-energy ones (the good answers can be rare), with energy and validity."""
    picks = list(dict.fromkeys([*np.argsort(-freq)[:most_frequent], *np.argsort(energy)[:lowest_energy]]))
    out = []
    for i in sorted(picks, key=lambda k: energy[k]):
        chosen, _ = model.decode(bits[i])
        out.append({"bits": "".join(str(int(b)) for b in bits[i]), "count": int(freq[i]),
                    "energy": round(float(energy[i]), 5), "valid": chosen is not None,
                    "cost": round(sum(o.cost for o in chosen.values()), 1) if chosen else None})
    return out


def solve_qaoa(problem: Problem, k: int = 3, reps: int = 2, shots: int = 2048, maxiter: int = 60,
               cvar_alpha: float = 0.2, max_qubits: int = 20, deadline: float | None = None,
               seed: int | None = 7) -> Solution:
    """deadline: time.monotonic() value after which QuantumTimeout is raised."""
    t_start = time.perf_counter()
    model = build_qubo(problem, k)
    if model.n == 0:
        return Solution({}, dict(model.excluded), "qaoa", time.perf_counter() - t_start, {"qubits": 0})
    if model.n > max_qubits:
        raise ProblemTooLarge(f"{model.n} qubits needed ({len(model.drone_vars)} drones x {k} options), "
                              f"budget is {max_qubits}")

    qc, gamma, beta = qaoa_circuit(model, reps)
    sim = AerSimulator(seed_simulator=seed)
    tqc = transpile(qc, sim, optimization_level=1, seed_transpiler=seed)
    best = {"cost": np.inf, "assignment": None, "energy": None}
    stats = {"evaluations": 0, "samples": 0, "valid_samples": 0}
    trace: list[float] = []          # CVaR after each evaluation (convergence, shown in the UI)

    def sample(params: np.ndarray, n_shots: int, keep_bits: bool = False):
        if deadline is not None and time.monotonic() > deadline:
            raise QuantumTimeout(f"QAOA passed its time limit after {stats['evaluations']} evaluations")
        bound = tqc.assign_parameters(dict(zip([*gamma, *beta], params)))
        counts = sim.run(bound, shots=n_shots).result().get_counts()
        keys = list(counts)
        bits = np.array([[int(c) for c in key.replace(" ", "")[::-1]] for key in keys], dtype=np.int8)
        freq = np.array([counts[key] for key in keys], dtype=float)
        energy = model.energies(bits)
        stats["samples"] += n_shots
        for b, e, f in zip(bits, energy, freq):           # remember the best valid plan ever sampled
            chosen, _ = model.decode(b)
            if chosen is None:
                continue
            stats["valid_samples"] += int(f)
            cost = sum(o.cost for o in chosen.values())
            if cost < best["cost"]:
                best.update(cost=cost, assignment=chosen, energy=float(e))
        return (energy, freq, bits) if keep_bits else (energy, freq)

    def cvar(params: np.ndarray) -> float:
        stats["evaluations"] += 1
        energy, freq = sample(params, shots)
        order = np.argsort(energy)
        e, f = energy[order], freq[order]
        cut = cvar_alpha * f.sum()
        take = np.minimum(f, np.maximum(0.0, cut - (np.cumsum(f) - f)))
        value = float((e * take).sum() / take.sum())
        trace.append(value)
        return value

    # linear ramp start: small gamma growing, beta shrinking (a common, robust QAOA initialisation)
    t = (np.arange(reps) + 0.5) / reps
    x0 = np.concatenate([0.8 * t, 0.8 * (1 - t)])
    result = minimize(cvar, x0, method="COBYLA", options={"maxiter": maxiter, "rhobeg": 0.4})
    final_energy, final_freq, final_bits = sample(result.x, shots * 4, keep_bits=True)   # final, larger sample

    if best["assignment"] is None:
        raise QuantumSolveError(f"QAOA sampled no valid assignment in {stats['samples']} shots "
                                f"({model.n} qubits)")
    solution = Solution(best["assignment"], dict(model.excluded), "qaoa", time.perf_counter() - t_start, {
        "qubits": model.n, "options_per_drone": k, "reps": reps, "shots": shots,
        "evaluations": stats["evaluations"], "circuit_depth": tqc.depth(),
        "two_qubit_gates": int(sum(v for g, v in tqc.count_ops().items() if g in ("rzz", "cx", "cz", "ecr"))),
        "conflict_pairs": model.conflict_pairs,
        "valid_sample_fraction": round(stats["valid_samples"] / max(1, stats["samples"]), 4),
        "final_best_energy_probability": round(
            float(final_freq[np.isclose(final_energy, best["energy"])].sum() / final_freq.sum()), 4),
        "optimizer_converged": bool(result.success),
        "cvar_trace": [round(v, 5) for v in trace],
        "top_samples": top_samples(model, final_bits, final_energy, final_freq),
        "optimal_params": [round(float(v), 4) for v in result.x],
    })
    problems = validate(problem, solution)
    if problems:
        raise QuantumSolveError(f"QAOA plan failed validation: {problems[:2]}")
    return solution
