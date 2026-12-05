"""Run one simulated case and judge it against what its design claims."""

from __future__ import annotations

import shutil
import tempfile
from dataclasses import dataclass
from pathlib import Path

from synclab.designs import DESIGNS
from synclab.sim import SECOND, Design, Outcome, Sim, Workload
from synclab.workloads import WORKLOADS

PROFILES: dict[str, frozenset[str]] = {
    "calm": frozenset(),
    "partition": frozenset({"partition"}),
    "crash": frozenset({"crash"}),
    "clock": frozenset({"clock"}),
    "network": frozenset({"network"}),
    "wipe": frozenset({"wipe"}),
    "pause": frozenset({"pause"}),
    "bucket": frozenset({"bucket", "pause", "crash"}),
    "split": frozenset({"split"}),
    "corrupt": frozenset({"corrupt", "partition", "crash"}),
}


@dataclass(frozen=True)
class Case:
    design: str
    workload: str
    profile: str
    seed: int
    bug: str | None = None
    duration: int = 30
    live: bool = False

    @property
    def command(self) -> str:
        bug = f" --bug {self.bug}" if self.bug else ""
        return (
            f"python -m synclab{'.live' * self.live} --design {self.design} --workload {self.workload} "
            f"--profile {self.profile} --seed {self.seed} --duration {self.duration}{bug} -v"
        )


@dataclass
class Verdict:
    case: Case
    failed: dict[str, list[str]]
    noted: dict[str, list[str]]
    stats: dict[str, float]
    events: list[tuple[int, str]]


def active(design: Design, profile: str) -> frozenset[str]:
    if profile == "mix":
        return design.faults
    if profile in PROFILES:
        return PROFILES[profile]
    return frozenset(profile.split("+"))


def profiles(design: Design) -> list[str]:
    return ["calm", *(name for name in PROFILES if PROFILES[name] and PROFILES[name] <= design.faults), "mix"]


def judge(case: Case, strict: bool = False) -> Verdict:
    design = DESIGNS[case.design]
    workload = WORKLOADS[case.workload]()
    faults = active(design, case.profile)
    root = Path(tempfile.mkdtemp(prefix="synclab-"))
    try:
        sim = Sim(
            design, workload, faults, case.seed, root, duration=case.duration * SECOND, bug=case.bug, strict=strict
        )
        outcome = sim.run()
    finally:
        shutil.rmtree(root, ignore_errors=True)
    return weigh(case, design, workload, faults, outcome)


def weigh(case: Case, design: Design, workload: Workload, faults: frozenset[str], outcome: Outcome) -> Verdict:
    problems = workload.check(outcome, design)
    held = outcome.stats["objects"]
    problems["compact"] = [f"{held} objects are left in the bucket, the limit is {design.limit}"] * (
        bool(design.limit) and held > design.limit
    )
    claimed = design.claimed(case.workload, faults)
    latencies = sorted(op.completed - op.invoked for op in outcome.ops if op.status == "ok") or [0]
    stats: dict[str, float] = dict(outcome.stats) | {
        "ops": len(outcome.ops),
        "p50 ms": latencies[len(latencies) // 2] / 1000,
        "p99 ms": latencies[len(latencies) * 99 // 100] / 1000,
    }
    return Verdict(
        case,
        {check: found for check, found in problems.items() if found and check in claimed},
        {check: found for check, found in problems.items() if found and check not in claimed},
        stats,
        outcome.events,
    )
