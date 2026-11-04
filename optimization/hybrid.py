"""Hybrid optimizer: quantum first, classical fallback  [US4, US5].

    1. QAOA (Qiskit Aer) when the fleet fits the qubit budget (drones x options <= max_qubits).
    2. The genetic algorithm (seeded by greedy) when QAOA is skipped because the fleet is
       too large, raises an error, finds no valid plan, fails validation, or runs past
       its time limit.
    3. Greedy if even the genetic algorithm fails.

Every returned plan has passed problem.validate(). The result records which solver
produced it and, if the classical side took over, why: details["fallback_reason"].

The time limit is enforced twice: QAOA checks the deadline between circuit runs, and
the call itself runs in a daemon thread that is abandoned if it overruns (e.g. a
single simulator run that hangs).
"""

from __future__ import annotations

import queue
import threading
import time
from dataclasses import dataclass

from optimization.classical.genetic import solve_genetic
from optimization.classical.greedy import solve_greedy
from optimization.problem import Problem, Solution, validate
from optimization.quantum.qaoa import ProblemTooLarge, QuantumTimeout, solve_qaoa


@dataclass
class HybridOptimizer:
    quantum_timeout_s: float = 30.0
    max_qubits: int = 18               # 6 drones x 3 options; Aer handles more, but slowly
    options_per_drone: int = 3
    qaoa_reps: int = 2
    classical_budget_s: float = 2.0
    use_quantum: bool = True

    def solve(self, problem: Problem) -> Solution:
        t_start = time.perf_counter()
        reason = "quantum optimizer disabled" if not self.use_quantum else None
        quantum_s = 0.0
        if self.use_quantum:
            t_q = time.perf_counter()
            try:
                solution = self._run_quantum(problem)
                quantum_s = time.perf_counter() - t_q
                problems = validate(problem, solution)
                if problems:
                    raise RuntimeError(f"invalid plan: {problems[0]}")
                solution.details.update(fallback_reason=None, quantum_s=round(quantum_s, 3))
                solution.runtime_s = time.perf_counter() - t_start
                return solution
            except ProblemTooLarge as e:
                reason = f"too large for the quantum optimizer: {e}"
            except QuantumTimeout as e:
                reason = f"quantum optimizer timed out after {self.quantum_timeout_s:g} s ({e})"
            except Exception as e:                         # any failure falls back, never crashes
                reason = f"quantum optimizer failed: {type(e).__name__}: {e}"
            quantum_s = time.perf_counter() - t_q

        try:
            solution = solve_genetic(problem, time_budget_s=self.classical_budget_s)
            if validate(problem, solution):
                raise RuntimeError("genetic plan failed validation")
        except Exception as e:
            reason = f"{reason}; genetic failed ({e})"
            solution = solve_greedy(problem)
        solution.details.update(fallback_reason=reason, quantum_s=round(quantum_s, 3))
        solution.runtime_s = time.perf_counter() - t_start
        return solution

    def _run_quantum(self, problem: Problem) -> Solution:
        deadline = time.monotonic() + self.quantum_timeout_s
        out: queue.Queue = queue.Queue(maxsize=1)

        def work():
            try:
                out.put(("ok", solve_qaoa(problem, k=self.options_per_drone, reps=self.qaoa_reps,
                                          max_qubits=self.max_qubits, deadline=deadline)))
            except BaseException as e:                     # hand every outcome back to the caller
                out.put(("error", e))

        threading.Thread(target=work, name="qaoa", daemon=True).start()
        try:
            kind, value = out.get(timeout=self.quantum_timeout_s + 2.0)   # grace for the last circuit run
        except queue.Empty:
            raise QuantumTimeout("no answer from the simulator thread") from None
        if kind == "error":
            raise value
        return value
