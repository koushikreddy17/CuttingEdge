"""Plan routes and landing slots from the command line  [US4, US5].

Run from the repo root:
    python -m optimization.run --drones 4 --clustered                  # synthetic fleet, hybrid optimizer
    python -m optimization.run --drones 4 --solver qaoa                # force one solver
    python -m optimization.run --drones 40 --solver hybrid             # too big for QAOA -> genetic fallback
    python -m optimization.run --source db --max-drones 5              # live fleet from PostgreSQL

Solvers: hybrid (QAOA, falling back to genetic), qaoa, genetic, greedy.
The plan is printed and saved as JSON in evaluation/results/.
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

from optimization.classical.genetic import solve_genetic
from optimization.classical.greedy import solve_greedy
from optimization.hybrid import HybridOptimizer
from optimization.problem import Problem, Solution, validate
from optimization.quantum.qaoa import solve_qaoa
from optimization.scenarios import from_database, synthetic

RESULTS_DIR = Path(__file__).resolve().parent.parent / "evaluation" / "results"


def solve(problem: Problem, solver: str, timeout_s: float = 30.0) -> Solution:
    if solver == "greedy":
        return solve_greedy(problem)
    if solver == "genetic":
        return solve_genetic(problem)
    if solver == "qaoa":
        return solve_qaoa(problem)
    return HybridOptimizer(quantum_timeout_s=timeout_s).solve(problem)


def print_plan(problem: Problem, sol: Solution) -> None:
    def clock(s):
        return datetime.fromtimestamp(problem.t0_epoch + s, timezone.utc).strftime("%H:%M:%S")
    print(f"\n{'drone':<11} {'vertiport':<11} {'pad':<6} {'window':<9} {'alt':>4} {'depart':>7} "
          f"{'arrive':>7} {'km':>5} {'batt%':>6}")
    for d_id, o in sorted(sol.assignments.items()):
        print(f"{d_id:<11} {o.slot.vertiport_id:<11} {o.slot.pad_id:<6} {clock(o.slot.start_s):<9} "
              f"{problem.config.layers_m[o.layer]:>4.0f} {f'+{o.depart_s:.0f}s':>7} {f'+{o.arrive_s:.0f}s':>7} "
              f"{o.distance_m / 1000:>5.2f} {o.battery_at_arrival:>6.1f}")
    for d_id, why in sorted(sol.unassigned.items()):
        print(f"{d_id:<11} no slot: {why}")


def main() -> int:
    ap = argparse.ArgumentParser(description="AeroQuanta route and slot optimizer")
    ap.add_argument("--source", choices=["synthetic", "db"], default="synthetic")
    ap.add_argument("--solver", choices=["hybrid", "qaoa", "genetic", "greedy"], default="hybrid")
    ap.add_argument("--drones", type=int, default=4, help="synthetic: fleet size")
    ap.add_argument("--clustered", action="store_true", help="synthetic: drones start close together (more conflicts)")
    ap.add_argument("--busy", type=float, default=0.5, help="synthetic: share of pad windows already taken")
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--max-drones", type=int, default=None, help="db: plan only the N most urgent drones")
    ap.add_argument("--timeout", type=float, default=30.0, help="hybrid: seconds before QAOA is abandoned")
    args = ap.parse_args()

    if args.source == "db":
        import psycopg
        from common import config
        with psycopg.connect(config.PG_DSN) as conn:
            problem = from_database(conn, max_drones=args.max_drones)
        if not problem.drones:
            print("No active drones in fleet_state. Is the drone simulator running?")
            return 2
    else:
        problem = synthetic(args.drones, seed=args.seed, busy_fraction=args.busy, clustered=args.clustered)

    print(f"Planning {len(problem.drones)} drones, {len(problem.vertiports)} vertiports, "
          f"{len(problem.slots)} free slots  (source: {args.source}, solver: {args.solver})")
    sol = solve(problem, args.solver, args.timeout)
    problems = validate(problem, sol)
    print_plan(problem, sol)
    print(f"\nSolver used : {sol.solver}  ({sol.runtime_s:.2f} s)")
    if sol.details.get("fallback_reason"):
        print(f"Fallback    : {sol.details['fallback_reason']}")
    if sol.details.get("reps"):                     # absent when no drone could be planned at all
        d = sol.details
        print(f"QAOA        : {d['qubits']} qubits, p={d['reps']}, depth {d['circuit_depth']}, "
              f"{d['evaluations']} circuit evaluations, {d['conflict_pairs']} conflict pairs")
    print(f"Total cost  : {sol.total_cost:.1f}   assigned {len(sol.assignments)}/{len(problem.drones)}")
    if problem.drones and not sol.assignments:
        low = [d for d in problem.drones
               if d.battery_pct < problem.config.battery_reserve_pct + 5]
        print(f"Note        : no drone could be planned. {len(low)}/{len(problem.drones)} have under "
              f"{problem.config.battery_reserve_pct + 5:.0f}% battery and cannot reach a vertiport above "
              f"the {problem.config.battery_reserve_pct:.0f}% reserve.")
    print(f"Valid       : {'yes, conflict-free' if not problems else problems}")

    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    out = RESULTS_DIR / f"plan_{sol.solver}_{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}.json"
    out.write_text(json.dumps({"source": args.source, "valid": not problems, **sol.to_dict(problem)}, indent=2))
    print(f"Saved       : {out.relative_to(Path.cwd()) if out.is_relative_to(Path.cwd()) else out}")
    return 0 if not problems else 1


if __name__ == "__main__":
    sys.exit(main())
