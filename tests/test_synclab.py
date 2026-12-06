import pytest

from synclab import live
from synclab.designs import DESIGNS
from synclab.run import Case, judge

CLAIMS = [(design.name, workload) for design in DESIGNS.values() for workload in design.claims]
BUGS = [(design.name, name) for design in DESIGNS.values() for name in design.bugs]


@pytest.mark.parametrize(("design", "workload"), CLAIMS)
def test_claims_hold_under_every_claimed_fault(design: str, workload: str) -> None:
    for seed in range(2):
        verdict = judge(Case(design, workload, "mix", seed, duration=10))
        assert not verdict.failed, verdict.case.command


@pytest.mark.parametrize(("design", "bug"), BUGS)
def test_a_deliberate_bug_is_caught(design: str, bug: str) -> None:
    found = DESIGNS[design].bugs[bug]
    verdicts = (judge(Case(design, found.workload, found.profile, seed, bug)) for seed in range(10))
    assert any(found.check in verdict.failed for verdict in verdicts)


@pytest.mark.parametrize("design", ["fenced-writer", "raft-statements", "causal-length"])
def test_real_processes_survive_kills_and_pauses(design: str) -> None:
    verdict = live.judge(Case(design, "set", "crash+pause", 0, duration=6, live=True), quiet=6.0)
    assert not verdict.failed, verdict.failed
