"""Route and slot assignment as a QUBO  [US5].

One binary variable per candidate option:  x[d,o] = 1  <=>  drone d takes option o
(a slot at a vertiport, flown at one altitude layer). Each drone gets K candidates,
so the model has (drones x K) variables = qubits.

    minimise   E(x) =  sum  c'[d,o] x[d,o]                                (route cost)
                     + A sum_d (1 - sum_o x[d,o])^2                      (exactly one option per drone)
                     + B sum_{conflicting pairs} x[d,o] x[d',o']         (same slot, or routes too close)

c' is each option's cost minus the drone's cheapest candidate (a constant under
one-hot), scaled so that a whole plan costs at most 1 (each c' in [0, 1/drones]).
Every broken constraint adds at least A = B = 1.5, so every invalid assignment has
higher energy than every valid one, and the QUBO minimum is the cheapest valid plan.
(Bounding per drone is not enough: dropping one drone can let several others take
cheaper options.) The same QUBO can go to QAOA (gate-based) or a quantum annealer.

Expanding the one-hot term with x^2 = x gives, per drone:
    A - A sum_o x[d,o] + 2A sum_{o<o'} x[d,o] x[d,o']
"""

from __future__ import annotations

from dataclasses import dataclass, field

import numpy as np

from optimization.classical.greedy import NO_OPTION, solve_greedy
from optimization.problem import Option, Problem

PENALTY_ONE_HOT = 1.5
PENALTY_CONFLICT = 1.5


@dataclass
class QuboModel:
    variables: list[Option]                  # variable i <-> option
    drone_vars: dict[str, list[int]]         # drone -> its variable indices
    linear: np.ndarray                       # shape (n,)
    quadratic: dict[tuple[int, int], float]  # i < j
    offset: float
    excluded: dict[str, str] = field(default_factory=dict)   # drones with no candidate at all
    conflict_pairs: int = 0

    @property
    def n(self) -> int:
        return len(self.variables)

    def q_matrix(self) -> np.ndarray:
        """Upper-triangular matrix Q with E(x) = offset + x.diag(Q) + sum_{i<j} Q[i,j] x_i x_j."""
        q = np.diag(self.linear.astype(float))
        for (i, j), w in self.quadratic.items():
            q[i, j] += w
        return q

    def energies(self, bits: np.ndarray) -> np.ndarray:
        """QUBO energy for each row of a 0/1 matrix (samples x n)."""
        b = np.atleast_2d(bits).astype(float)
        e = self.offset + b @ self.linear
        for (i, j), w in self.quadratic.items():
            e = e + w * b[:, i] * b[:, j]
        return e

    def decode(self, bits) -> tuple[dict[str, Option] | None, str]:
        """bits -> {drone: option} if it is a valid assignment, else (None, reason)."""
        chosen: dict[str, Option] = {}
        for d, idx in self.drone_vars.items():
            on = [i for i in idx if bits[i]]
            if len(on) != 1:
                return None, f"{d} has {len(on)} options selected"
            chosen[d] = self.variables[on[0]]
        for (i, j), _ in self._conflict_items():
            if bits[i] and bits[j]:
                return None, f"{self.variables[i].drone_id} and {self.variables[j].drone_id} conflict"
        return chosen, ""

    def _conflict_items(self):
        if getattr(self, "_conflict_cache", None) is None:   # computed once; decode() runs per sample
            same = {(i, j) for idx in self.drone_vars.values() for a, i in enumerate(idx) for j in idx[a + 1:]}
            self._conflict_cache = [(k, w) for k, w in self.quadratic.items() if k not in same]
        return self._conflict_cache

    def to_ising(self):
        """x = (1 - z)/2  ->  E = const + sum h_i z_i + sum J_ij z_i z_j."""
        h = -self.linear / 2.0
        J = {}
        const = self.offset + self.linear.sum() / 2.0
        for (i, j), w in self.quadratic.items():
            J[(i, j)] = w / 4.0
            h[i] -= w / 4.0
            h[j] -= w / 4.0
            const += w / 4.0
        return h, J, const


def candidates(problem: Problem, k: int) -> dict[str, list[Option]]:
    """Up to k options per drone for the quantum model.

    Always includes the drone's greedy choice (so the QUBO has at least one valid
    assignment when greedy finds one), then the cheapest options with distinct
    (vertiport, window, layer). Among equal pads, drones take different pads in
    rotation so they don't all compete for PAD-1.
    """
    greedy = solve_greedy(problem)
    out: dict[str, list[Option]] = {}
    for rank, d in enumerate(sorted(problem.drones, key=lambda d: d.id)):
        opts = problem.options(d.id)
        if not opts:
            continue
        groups: dict[tuple, list[Option]] = {}
        for o in opts:
            groups.setdefault((o.slot.vertiport_id, o.slot.start_s, o.layer), []).append(o)
        picked: list[Option] = []
        if d.id in greedy.assignments:
            picked.append(greedy.assignments[d.id])
        for key, group in groups.items():                      # dict keeps cost order
            if len(picked) >= k:
                break
            if any((p.slot.vertiport_id, p.slot.start_s, p.layer) == key for p in picked):
                continue
            picked.append(group[rank % len(group)])
        out[d.id] = sorted(picked[:k], key=lambda o: o.cost)
    return out


def build_qubo(problem: Problem, k: int = 3) -> QuboModel:
    cands = candidates(problem, k)
    variables: list[Option] = []
    drone_vars: dict[str, list[int]] = {}
    for d_id in sorted(cands):
        drone_vars[d_id] = list(range(len(variables), len(variables) + len(cands[d_id])))
        variables.extend(cands[d_id])
    n = len(variables)
    excluded = {d.id: NO_OPTION for d in problem.drones if d.id not in cands}

    # cost term, shifted per drone (constant under one-hot); a whole plan costs at most 1
    shifted = np.zeros(n)
    for idx in drone_vars.values():
        base = min(variables[i].cost for i in idx)
        for i in idx:
            shifted[i] = variables[i].cost - base
    scale = shifted.max() if n and shifted.max() > 0 else 1.0
    linear = shifted / (scale * max(1, len(drone_vars)))
    quadratic: dict[tuple[int, int], float] = {}
    offset = 0.0

    for idx in drone_vars.values():                           # exactly one option per drone
        offset += PENALTY_ONE_HOT
        for a, i in enumerate(idx):
            linear[i] -= PENALTY_ONE_HOT
            for j in idx[a + 1:]:
                quadratic[(i, j)] = quadratic.get((i, j), 0.0) + 2 * PENALTY_ONE_HOT

    conflicts = 0
    for i in range(n):                                        # slot clashes and route conflicts
        for j in range(i + 1, n):
            a, b = variables[i], variables[j]
            if a.drone_id != b.drone_id and problem.conflict(a, b):
                quadratic[(i, j)] = quadratic.get((i, j), 0.0) + PENALTY_CONFLICT
                conflicts += 1
    return QuboModel(variables, drone_vars, linear, quadratic, offset, excluded, conflicts)


def brute_force(model: QuboModel, chunk: int = 1 << 16) -> tuple[np.ndarray, float]:
    """Exact minimum by enumerating all 2^n assignments (for checking, n <= ~22)."""
    n = model.n
    q = model.q_matrix()
    best_e, best_bits = np.inf, None
    for start in range(0, 1 << n, chunk):
        idx = np.arange(start, min(start + chunk, 1 << n), dtype=np.int64)
        bits = ((idx[:, None] >> np.arange(n)) & 1).astype(float)
        e = model.offset + np.einsum("ki,ij,kj->k", bits, np.triu(q, 1), bits) + bits @ np.diag(q)
        k = int(np.argmin(e))
        if e[k] < best_e:
            best_e, best_bits = float(e[k]), bits[k].astype(int)
    return best_bits, best_e
