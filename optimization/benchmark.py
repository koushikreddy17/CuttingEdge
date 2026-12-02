"""Compare greedy, genetic and QAOA on the same fleets  [US4, US5; evidence for US9].

For each fleet size and trial it builds one synthetic problem and runs every solver
on it. For fleets that fit the qubit budget it also finds the exact QUBO optimum by
brute force (the best plan among the same K options per drone QAOA sees), so QAOA's
answer can be judged against the true best.

Run from the repo root:
    python -m optimization.benchmark                          # sizes 2-6 and 10/25/50, 3 trials, clustered
    python -m optimization.benchmark --sizes 3 4 5 --trials 5 --scenario spread

Writes evaluation/results/benchmark_<time>.csv (one row per run) and prints a summary.
"""

from __future__ import annotations

import argparse
import csv
import statistics as st
import time
from datetime import datetime, timezone
from pathlib import Path

from optimization.classical.genetic import solve_genetic
from optimization.classical.greedy import solve_greedy
from optimization.problem import validate
from optimization.quantum.qaoa import QuantumSolveError, solve_qaoa
from optimization.quantum.qubo import brute_force, build_qubo
from optimization.scenarios import synthetic

RESULTS_DIR = Path(__file__).resolve().parent.parent / "evaluation" / "results"
BENCH_T0 = 1_793_800_000.0


FIELDS = ["drones", "trial", "scenario", "solver", "valid", "cost", "vs_greedy_pct", "unassigned", "runtime_s",
          "qubits", "conflict_pairs", "p_best", "hit_optimum", "error"]


def run_benchmark(sizes, trials: int = 3, scenario: str = "clustered", busy: float = 0.7, max_qubits: int = 18,
                  k: int = 3, progress=None) -> list[dict]:
    """One row per (fleet size, trial, solver). progress(n, trial) is called after each problem."""
    rows: list[dict] = []
    for n in sizes:
        for trial in range(trials):
            p = synthetic(n, seed=1000 * n + trial, busy_fraction=busy, clustered=scenario == "clustered",
                          t0_epoch=BENCH_T0)       # fixed clock: same fleets on every run
            base = dict(drones=n, trial=trial, scenario=scenario)
            greedy = solve_greedy(p)
            ref = greedy.total_cost

            def record(solver, sol=None, error="", **extra):
                ok = sol is not None and not validate(p, sol)
                rows.append({**base, "solver": solver, "valid": ok, "error": error,
                             "cost": round(sol.total_cost, 1) if sol else "",
                             "vs_greedy_pct": round(100 * (sol.total_cost - ref) / ref, 2) if sol and ref else "",
                             "unassigned": len(sol.unassigned) if sol else "",
                             "runtime_s": round(sol.runtime_s, 3) if sol else "", **extra})

            record("greedy", greedy)
            record("genetic", solve_genetic(p, time_budget_s=2.0))
            model = build_qubo(p, k)
            if model.n <= max_qubits:
                t = time.perf_counter()
                bits, _ = brute_force(model)
                chosen, _ = model.decode(bits)
                opt = sum(o.cost for o in chosen.values()) if chosen else None
                rows.append({**base, "solver": "qubo_optimum", "valid": chosen is not None, "error": "",
                             "cost": round(opt, 1) if opt is not None else "",
                             "vs_greedy_pct": round(100 * (opt - ref) / ref, 2) if opt is not None and ref else "",
                             "unassigned": len(model.excluded), "runtime_s": round(time.perf_counter() - t, 3),
                             "qubits": model.n})
                try:
                    q = solve_qaoa(p, k=k, max_qubits=max_qubits, seed=trial)
                    record("qaoa", q, qubits=q.details["qubits"], conflict_pairs=q.details["conflict_pairs"],
                           p_best=q.details["final_best_energy_probability"],
                           hit_optimum=opt is not None and abs(q.total_cost - opt) < 1e-6)
                except QuantumSolveError as e:
                    record("qaoa", None, error=str(e)[:80], qubits=model.n)
            else:
                rows.append({**base, "solver": "qaoa", "valid": False, "error": f"skipped: {model.n} qubits",
                             "qubits": model.n})
            if progress:
                progress(n, trial)
    return rows


def summarize(rows: list[dict]) -> list[dict]:
    """Mean per (fleet size, solver): validity, cost vs greedy, runtime, optimum hits."""
    out = []
    for n in sorted({r["drones"] for r in rows}):
        for solver in ("greedy", "genetic", "qubo_optimum", "qaoa"):
            rs = [r for r in rows if r["drones"] == n and r["solver"] == solver]
            if not rs:
                continue
            done = [r for r in rs if r.get("cost", "") != ""]
            hits = [r["hit_optimum"] for r in done if r.get("hit_optimum", "") != ""]
            out.append({
                "drones": n, "solver": solver, "runs": len(rs), "valid": sum(bool(r["valid"]) for r in rs),
                "vs_greedy_pct": round(st.mean(r["vs_greedy_pct"] for r in done if r["vs_greedy_pct"] != ""), 2)
                if done else None,
                "runtime_s": round(st.mean(r["runtime_s"] for r in done), 3) if done else None,
                "qubits": next((r.get("qubits") for r in rs if r.get("qubits", "") != ""), None),
                "hit_optimum": f"{sum(hits)}/{len(hits)}" if hits else None,
                "note": "" if done else (rs[0].get("error") or "")[:60]})
    return out


def main() -> None:
    ap = argparse.ArgumentParser(description="AeroQuanta optimizer benchmark")
    ap.add_argument("--sizes", type=int, nargs="+", default=[2, 3, 4, 5, 6, 10, 25, 50])
    ap.add_argument("--trials", type=int, default=3)
    ap.add_argument("--scenario", choices=["clustered", "spread"], default="clustered")
    ap.add_argument("--busy", type=float, default=0.7)
    ap.add_argument("--max-qubits", type=int, default=18)
    ap.add_argument("--k", type=int, default=3, help="options per drone in the QUBO")
    args = ap.parse_args()

    rows = run_benchmark(args.sizes, args.trials, args.scenario, args.busy, args.max_qubits, args.k,
                         progress=lambda n, t: print(f"  N={n:3d} trial {t} done"))
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    out = RESULTS_DIR / f"benchmark_{args.scenario}_{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}.csv"
    with out.open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=FIELDS, restval="")
        w.writeheader()
        w.writerows(rows)

    print(f"\n{'N':>3} {'solver':<13} {'valid':>6} {'cost vs greedy':>15} {'runtime':>9} {'qubits':>7} {'hit optimum':>12}")
    for r in summarize(rows):
        if r["runtime_s"] is None:
            print(f"{r['drones']:>3} {r['solver']:<13} {'-':>6}  {r['note'][:40]}")
            continue
        print(f"{r['drones']:>3} {r['solver']:<13} {r['valid']}/{r['runs']:<4} {r['vs_greedy_pct']:>+14.2f}% "
              f"{r['runtime_s']:>8.2f}s {str(r['qubits'] or ''):>7} {r['hit_optimum'] or '':>12}")
    print(f"\nSaved {out.relative_to(Path.cwd()) if out.is_relative_to(Path.cwd()) else out}")


if __name__ == "__main__":
    main()
