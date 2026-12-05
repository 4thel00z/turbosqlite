"""Command line: run the designs through the simulator and print what held and what broke."""

from __future__ import annotations

import argparse
import os
import sys
from collections import defaultdict
from concurrent.futures import ProcessPoolExecutor

from synclab.designs import DESIGNS
from synclab.run import Case, Verdict, judge, profiles
from synclab.sim import SECOND

METRICS = ("ops ok", "ops fail", "ops info", "p50 ms", "p99 ms", "messages", "store put", "store get")


def cases(args: argparse.Namespace) -> list[Case]:
    seeds = [args.seed] if args.seed is not None else list(range(args.seeds))
    return [
        Case(design.name, workload, profile, seed, args.bug, args.duration)
        for design in DESIGNS.values()
        if args.design in (None, design.name)
        for workload in design.claims
        if args.workload in (None, workload)
        for profile in ([args.profile] if args.profile else profiles(design))
        for seed in seeds
    ]


def explain(verdict: Verdict) -> None:
    for time, text in verdict.events:
        print(f"  {time / SECOND:7.3f}s  {text}")
    for title, found in (("FAILED", verdict.failed), ("not claimed", verdict.noted)):
        for check, problems in found.items():
            print(f"  {title} {check}: {len(problems)} problems")
            for problem in problems[:5]:
                print(f"    {problem.strip()}")
    print("  " + ", ".join(f"{name} {value:g}" for name, value in sorted(verdict.stats.items())))


def report(verdicts: list[Verdict]) -> int:
    grouped: dict[tuple[str, str, str], list[Verdict]] = defaultdict(list)
    for verdict in verdicts:
        grouped[(verdict.case.design, verdict.case.workload, verdict.case.profile)].append(verdict)
    failures = 0
    summary: list[str] = []
    for design in DESIGNS.values():
        mine = {key: found for key, found in grouped.items() if key[0] == design.name}
        if not mine:
            continue
        print(f"\n{design.name}: {design.summary}")
        columns = list(dict.fromkeys(key[2] for key in mine))
        print("  " + "".join(f"{name:>11}" for name in ["", *columns]))
        for workload in dict.fromkeys(key[1] for key in mine):
            cells = []
            for profile in columns:
                found = mine.get((design.name, workload, profile), [])
                passed = sum(not verdict.failed for verdict in found)
                cells.append(f"{passed}/{len(found)}" if found else "-")
            print("  " + f"{workload:>11}" + "".join(f"{cell:>11}" for cell in cells))
        everything = [verdict for found in mine.values() for verdict in found]
        broken = [verdict for verdict in everything if verdict.failed]
        failures += len(broken)
        for verdict in broken[:6]:
            check, problems = next(iter(verdict.failed.items()))
            print(f"  FAIL {check}: {problems[0].strip().splitlines()[-1][:150]}")
            print(f"       {verdict.case.command}")
        unclaimed: dict[tuple[str, str], int] = defaultdict(int)
        for verdict in everything:
            for check in verdict.noted:
                unclaimed[(verdict.case.workload, check)] += 1
        for (workload, check), count in sorted(unclaimed.items()):
            print(f"  not claimed: {workload} {check} broke in {count} runs")
        mean = {name: sum(verdict.stats.get(name, 0) for verdict in everything) / len(everything) for name in METRICS}
        asked = mean["ops ok"] + mean["ops fail"] + mean["ops info"] or 1
        summary.append(
            f"{design.name:>16} {len(everything):>6} {len(broken):>6} {100 * mean['ops ok'] / asked:>6.1f} "
            f"{mean['p50 ms']:>8.1f} {mean['p99 ms']:>8.1f} {mean['messages'] / (mean['ops ok'] or 1):>9.1f} "
            f"{mean['store put'] / (mean['ops ok'] or 1):>8.2f} {mean['store get'] / (mean['ops ok'] or 1):>8.2f}"
        )
    print(
        f"\n{'design':>16} {'runs':>6} {'failed':>6} {'ok %':>6} {'p50 ms':>8} {'p99 ms':>8} "
        f"{'msgs/op':>9} {'puts/op':>8} {'gets/op':>8}"
    )
    print("\n".join(summary))
    print(f"\n{len(verdicts)} runs, {failures} failed")
    return 1 if failures else 0


def mutants(args: argparse.Namespace) -> int:
    missed = 0
    for design in DESIGNS.values():
        if args.design not in (None, design.name):
            continue
        for name, bug in design.bugs.items():
            caught = None
            for seed in range(args.seeds):
                verdict = judge(Case(design.name, bug.workload, bug.profile, seed, name, args.duration))
                if bug.check in verdict.failed:
                    caught = f"caught at seed {seed} by {', '.join(sorted(verdict.failed))}"
                    break
            missed += not caught
            result = caught or f"NOT caught in {args.seeds} seeds"
            print(f"{design.name:>18} --bug {name:<16} {bug.breaks}: {result}")
    return 1 if missed else 0


def decide(todo: list[Case], args: argparse.Namespace) -> list[Verdict]:
    if len(todo) == 1 or args.strict:
        return [judge(case, args.strict) for case in todo]
    with ProcessPoolExecutor(args.jobs) as pool:
        return list(pool.map(judge, todo, chunksize=1))


def main() -> int:
    parser = argparse.ArgumentParser(prog="synclab", description=__doc__)
    parser.add_argument("--design", choices=sorted(DESIGNS))
    parser.add_argument("--workload")
    parser.add_argument("--profile")
    parser.add_argument("--seed", type=int)
    parser.add_argument("--seeds", type=int, default=5)
    parser.add_argument("--duration", type=int, default=30, help="simulated seconds of client load")
    parser.add_argument("--bug", help="switch on one of a design's deliberate bugs")
    parser.add_argument(
        "--bugs", action="store_true", help="run every deliberate bug and report whether a check catches it"
    )
    parser.add_argument("--jobs", type=int, default=os.cpu_count())
    parser.add_argument("--strict", action="store_true", help="raise the first exception a node throws")
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args()
    if args.bugs:
        return mutants(args)
    verdicts = decide(cases(args), args)
    if args.verbose:
        for verdict in verdicts:
            print(verdict.case.command)
            explain(verdict)
    return report(verdicts)


if __name__ == "__main__":
    sys.exit(main())
