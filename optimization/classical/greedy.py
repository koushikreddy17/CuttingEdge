"""Greedy route and slot assignment  —  classical baseline  [US4].

Plans drones one at a time, most urgent first (priority, then earliest possible
arrival), and gives each the cheapest option that conflicts with nobody planned so
far. Fast (milliseconds for dozens of drones) and always conflict-free; not always
optimal, because an early choice can block a better plan for a later drone.
"""

from __future__ import annotations

import time

from optimization.problem import Option, Problem, Solution

NO_OPTION = "no reachable slot (battery, distance or no free window in the horizon)"
ALL_BLOCKED = "every reachable slot conflicts with drones planned earlier"


def plan_order(problem: Problem):
    def key(d):
        opts = problem.options(d.id)
        return (-d.priority, opts[0].arrive_s if opts else float("inf"), d.id)
    return sorted(problem.drones, key=key)


def first_fit(problem: Problem, candidates, kept: list[Option]) -> Option | None:
    for o in candidates:
        if not any(problem.conflict(o, k) for k in kept):
            return o
    return None


def solve_greedy(problem: Problem) -> Solution:
    t = time.perf_counter()
    chosen: dict[str, Option] = {}
    unassigned: dict[str, str] = {}
    for d in plan_order(problem):
        opts = problem.options(d.id)
        o = first_fit(problem, opts, list(chosen.values())) if opts else None
        if o is None:
            unassigned[d.id] = ALL_BLOCKED if opts else NO_OPTION
        else:
            chosen[d.id] = o
    return Solution(chosen, unassigned, "greedy", time.perf_counter() - t)
