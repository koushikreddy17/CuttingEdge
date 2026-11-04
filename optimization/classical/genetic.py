"""Genetic algorithm for route and slot assignment  —  classical optimizer  [US4].

A genome holds, for each drone, the index of its chosen option in a short list of
that drone's cheapest options (or -1 = no slot). The population starts from the
greedy plan plus mutated copies, then evolves by tournament selection, uniform
crossover and mutation.

Every genome is *repaired* before it is scored: drones are re-checked in priority
order and any choice that conflicts with one already kept is replaced by the
cheapest non-conflicting option (or no slot). So every individual, and therefore the
answer, is conflict-free, and the search only has to minimise cost. The greedy plan
is in the first generation and the best genome is always kept, so the result is
never worse than greedy.
"""

from __future__ import annotations

import random
import time

from optimization.classical.greedy import ALL_BLOCKED, NO_OPTION, plan_order, solve_greedy
from optimization.problem import UNASSIGNED_PENALTY, Option, Problem, Solution


def solve_genetic(problem: Problem, time_budget_s: float = 2.0, population: int = 40,
                  max_generations: int = 300, pool_size: int = 40, stagnation: int = 40,
                  seed: int | None = 0) -> Solution:
    t_start = time.perf_counter()
    rng = random.Random(seed)
    greedy = solve_greedy(problem)
    drones = plan_order(problem)                       # repair order: most urgent first
    pools: list[list[Option]] = []
    for d in drones:
        pool = list(problem.options(d.id)[:pool_size])
        g = greedy.assignments.get(d.id)
        if g is not None and g not in pool:
            pool.append(g)                             # greedy's choice is always reachable
        pools.append(pool)
    n = len(drones)
    if n == 0:
        return Solution({}, {}, "genetic", time.perf_counter() - t_start)

    def repair(genome: list[int]) -> list[int]:
        kept: list[Option] = []
        out = []
        for i, gene in enumerate(genome):
            pool = pools[i]
            order = ([pool[gene]] if gene >= 0 else []) + pool
            pick = -1
            for o in order:
                if not any(problem.conflict(o, k) for k in kept):
                    pick = pool.index(o)
                    kept.append(o)
                    break
            out.append(pick)
        return out

    def cost(genome: list[int]) -> float:
        return sum(pools[i][g].cost if g >= 0 else UNASSIGNED_PENALTY for i, g in enumerate(genome))

    def mutate(genome: list[int], rate: float) -> list[int]:
        g = list(genome)
        for i in range(n):
            if pools[i] and rng.random() < rate:
                # mostly nearby cheap options, sometimes anything in the pool
                g[i] = rng.randrange(min(len(pools[i]), 6)) if rng.random() < 0.8 else rng.randrange(len(pools[i]))
        return g

    greedy_genome = [pools[i].index(greedy.assignments[d.id]) if d.id in greedy.assignments else -1
                     for i, d in enumerate(drones)]
    pop = [greedy_genome] + [repair(mutate(greedy_genome, 0.3)) for _ in range(population - 1)]
    scored = sorted(((cost(g), g) for g in pop), key=lambda x: x[0])
    best_cost, best = scored[0]
    generations, since_improved, evaluations = 0, 0, len(pop)

    while (generations < max_generations and since_improved < stagnation
           and time.perf_counter() - t_start < time_budget_s):
        generations += 1
        nxt = [g for _, g in scored[:2]]                     # elitism
        while len(nxt) < population:
            a = min(rng.sample(scored, 3), key=lambda x: x[0])[1]   # tournament selection
            b = min(rng.sample(scored, 3), key=lambda x: x[0])[1]
            child = [a[i] if rng.random() < 0.5 else b[i] for i in range(n)]   # uniform crossover
            nxt.append(repair(mutate(child, 1.5 / n)))
        evaluations += population - 2
        scored = sorted(((cost(g), g) for g in nxt), key=lambda x: x[0])
        if scored[0][0] < best_cost - 1e-9:
            best_cost, best, since_improved = scored[0][0], scored[0][1], 0
        else:
            since_improved += 1

    assignments, unassigned = {}, {}
    for i, d in enumerate(drones):
        if best[i] >= 0:
            assignments[d.id] = pools[i][best[i]]
        else:
            unassigned[d.id] = ALL_BLOCKED if pools[i] else NO_OPTION
    return Solution(assignments, unassigned, "genetic", time.perf_counter() - t_start, {
        "generations": generations, "evaluations": evaluations, "population": population,
        "greedy_cost": round(greedy.total_cost, 1),
        "improvement_over_greedy_pct": round(100 * (greedy.total_cost - best_cost) / greedy.total_cost, 2)
        if greedy.total_cost else 0.0,
    })
