"""Comparing judges over an evaluation set: which runs are due, the report, and the line a candidate passes."""

from __future__ import annotations

import json

import pytest

from mia_core.judge.evidence import build, read_verdict
from mia_data.compare import (
    FLOOR,
    MIN_REJECTED,
    answer_of,
    due,
    fingerprint,
    promotable,
    render,
    run_file,
    summarize,
    wanted,
)

QUESTION = "Are these crops right?\n"
FINDING_OF_LABELLED = "the overlay is shifted by a row"
FINDING_OF_UNLABELLED = "half of the nuclei have no label"
ITEMS = ["i1-e1_i1-e1-aaaaaaaaaaaa", "i2-e2_i2-e2-bbbbbbbbbbbb"]


def add_item(set_dir, name, verdict=None, category="fluorescence/instance", dataset=1, then=None):
    """An item as the collector leaves it: its evidence and what a person and the live judge said of it."""
    made = build(set_dir / name, QUESTION, {"c1/crop.json": b"{}"})
    expected = {"verdict": verdict, "category": category, "dataset": dataset, "evidence_digest": made.digest}
    if then:
        expected["judged_then"] = {"verdict": then, "confidence": 0.9, "model": "vendor/c", "at": "2026-12-01"}
    (set_dir / name / "expected.json").write_text(json.dumps(expected))
    return set_dir / name


def add_run(item, judge, verdict, model="vendor/a", note="", cost=0.02, seconds=10.0):
    """A kept run of `judge` on the item, as the command writes one for the evidence as it is now."""
    kept = {
        "judge": judge,
        "fingerprint": wanted(item, judge, model),
        "verdict": verdict,
        "findings": [{"item": "c1", "severity": "ok" if verdict == "approve" else "bad", "note": note}],
        "cost_usd": cost,
        "seconds": seconds,
    }
    run_file(item, judge).write_text(json.dumps(kept))


@pytest.fixture
def set_dir(tmp_path):
    """Two items, each run by `astra`; a person gave the first a verdict, and the judges differ on both."""
    made = tmp_path / "set"
    first = add_item(made, ITEMS[0], "reject", dataset=1)
    second = add_item(made, ITEMS[1], None, dataset=2)
    add_run(first, "astra", "reject", note=FINDING_OF_LABELLED)
    add_run(first, "current", "approve", model="vendor/c")
    add_run(second, "astra", "reject", note=FINDING_OF_UNLABELLED)
    add_run(second, "current", "approve", model="vendor/c")
    return made


def test_a_fingerprint_names_the_four_things_a_kept_run_depends_on():
    from mia_core.judge.request import PROGRAM_VERSION

    made = fingerprint("vendor/a", QUESTION, "d" * 64)
    assert made == {
        "model": "vendor/a",
        "question": made["question"],
        "presented": "d" * 64,
        "program": PROGRAM_VERSION,
    }
    assert len(made["question"]) == 64 and made != fingerprint("vendor/a", QUESTION + "!", "d" * 64)


def test_a_run_is_due_when_its_fingerprint_moved(set_dir):
    assert due(set_dir, {"astra": "vendor/a"}, again=False) == []
    assert due(set_dir, {"astra": "vendor/b"}, again=False) == [(item, "astra") for item in ITEMS]
    assert due(set_dir, {"astra": "vendor/a"}, again=True) == [(item, "astra") for item in ITEMS]
    assert due(set_dir, {"second": "vendor/a"}, again=False) == [(item, "second") for item in ITEMS]  # never run
    (set_dir / ITEMS[1] / "evidence" / "c1" / "crop.json").write_text('{"moved": true}')  # what a judge is sent
    assert due(set_dir, {"astra": "vendor/a", "current": "vendor/c"}, again=False) == [(ITEMS[1], "astra")]
    (set_dir / ITEMS[0] / "evidence" / "question.md").write_text(QUESTION + "Look twice.\n")
    assert (ITEMS[0], "current") in due(set_dir, {"current": "vendor/c"}, again=False)


@pytest.fixture
def summary_with(tmp_path):
    """The summary of a set with `rejected` sets a person rejected and ten a person approved, of which the
    candidate `astra` and `current` each approved the first few rejected ones and every approved one."""
    made = iter(range(1000))

    def build_set(rejected, candidate_approved_rejected=0, current_approved_rejected=0, candidate_abstains=0):
        set_dir = tmp_path / f"set-{next(made)}"
        for at in range(rejected + 10):
            said = "reject" if at < rejected else "approve"
            item = add_item(set_dir, f"item-{at:03d}", said, dataset=at)
            for judge, wrong in (("astra", candidate_approved_rejected), ("current", current_approved_rejected)):
                verdict = "approve" if at < wrong or at >= rejected else "reject"
                if judge == "astra" and at >= rejected + 10 - candidate_abstains:
                    verdict = "escalate"
                add_run(item, judge, verdict)
        return summarize(set_dir)

    return build_set


def test_the_floor(summary_with):
    assert (FLOOR, MIN_REJECTED) == (0.1, 30)
    summary = summary_with(rejected=30, candidate_approved_rejected=4, current_approved_rejected=6)
    assert any("tenth" in reason for reason in promotable(summary, "astra"))
    assert (
        promotable(summary_with(rejected=30, candidate_approved_rejected=3, current_approved_rejected=3), "astra") == []
    )
    assert any("30" in reason for reason in promotable(summary_with(rejected=12), "astra"))


def test_a_candidate_is_no_worse_than_current(summary_with):
    more = promotable(summary_with(rejected=40, candidate_approved_rejected=3, current_approved_rejected=1), "astra")
    assert len(more) == 2 and "3 of 40" in more[0] and "`current` approves 1" in more[0]
    assert "differ" in more[1]  # on the two sets where they differ, `current` was right
    abstains = promotable(summary_with(rejected=30, candidate_abstains=2), "astra")
    assert len(abstains) == 2 and "rejects or leaves" in abstains[0] and "differ" in abstains[1]
    assert promotable(summary_with(rejected=30), "nobody") == ["no kept run of `nobody`"]


def test_a_candidate_is_measured_against_current(set_dir):
    (run_file(set_dir / ITEMS[0], "current")).unlink()
    (run_file(set_dir / ITEMS[1], "current")).unlink()
    assert "no kept run of `current` to compare with" in promotable(summarize(set_dir), "astra")


def test_the_line_is_read_only_where_both_judges_ran_every_set_a_person_judged(tmp_path):
    """A candidate with thirty rejected sets, and `current` on one of them: two totals over different sets
    compare nothing."""
    set_dir = tmp_path / "set"
    for at in range(40):
        said = "reject" if at < 30 else "approve"
        item = add_item(set_dir, f"item-{at:03d}", said, dataset=at)
        add_run(item, "astra", said)
        add_run(item, "current", said, model="vendor/c")
    assert promotable(summarize(set_dir), "astra") == []
    for at in range(1, 40):
        run_file(set_dir / f"item-{at:03d}", "current").unlink()
    run_file(set_dir / "item-039", "astra").unlink()
    assert promotable(summarize(set_dir), "astra") == [
        "`astra` has a run on 39 of the 40 sets a person gave a verdict, and the line is read where it and "
        "`current` ran every one of them",
        "`current` has a run on 1 of the 40 sets a person gave a verdict, and the line is read where it and "
        "`astra` ran every one of them",
    ]


def test_a_kept_run_of_other_evidence_or_another_model_is_not_counted(set_dir):
    """A run that was due and could not be made again leaves the one before it in the item."""
    assert summarize(set_dir)["stale"] == {}
    (set_dir / ITEMS[0] / "evidence" / "c1" / "crop.json").write_text('{"moved": true}')
    summary = summarize(set_dir, {"astra": "vendor/a", "current": "vendor/c"})  # what a program sends moved
    assert summary["stale"] == {"astra": 1}
    assert [summary["judges"][judge]["all"]["sets"] for judge in ("astra", "current")] == [1, 2]
    text = render(summary)
    assert "1 kept run of `astra` is not counted" in text and FINDING_OF_LABELLED not in text
    other = summarize(set_dir, {"astra": "vendor/b"})  # the judge is set to another model now
    assert other["stale"] == {"astra": 2} and "astra" not in other["judges"]
    assert promotable(other, "astra") == ["no kept run of `astra`"]


def test_findings_are_shown_only_beside_a_persons_verdict(set_dir):
    text = render(summarize(set_dir))
    assert FINDING_OF_LABELLED in text and FINDING_OF_UNLABELLED not in text
    assert str(set_dir / ITEMS[1]) in text  # where a person has yet to look


def test_the_report_counts_per_category_per_pair_and_then_against_now(tmp_path):
    set_dir = tmp_path / "set"
    said = [  # (person, category, dataset, the live judge then, current now, astra now)
        ("reject", "em/instance", 1, "reject", "approve", "reject"),
        ("reject", "em/instance", 1, "reject", "reject", "reject"),
        ("approve", "em/instance", 2, None, "approve", "escalate"),
        ("approve", "light/semantic", 3, "approve", "approve", "reject"),
        (None, "light/semantic", 4, "approve", "approve", "approve"),
    ]
    for at, (person, category, dataset, then, current, astra) in enumerate(said):
        item = add_item(set_dir, f"item-{at}", person, category, dataset, then)
        add_run(item, "current", current, model="vendor/c", cost=0.5, seconds=100.0)
        add_run(item, "astra", astra, cost=0.02, seconds=10.0)
    summary = summarize(set_dir)
    assert summary["set"] == {"items": 5, "datasets": 4, "verdicts": 4, "rejected": 2}
    astra, current = summary["judges"]["astra"], summary["judges"]["current"]
    assert astra["model"] == "vendor/a" and current["model"] == "vendor/c"
    assert {key: astra["all"][key] for key in ("sets", "datasets", "judged", "agree")} == {
        "sets": 5,
        "datasets": 4,
        "judged": 4,
        "agree": 2,
    }
    assert (astra["all"]["false_approve"], astra["all"]["rejected"]) == (0, 2)
    assert (astra["all"]["false_reject"], astra["all"]["approved"], astra["all"]["abstain"]) == (1, 2, 1)
    assert (current["all"]["agree"], current["all"]["false_approve"], current["all"]["abstain"]) == (3, 1, 0)
    assert astra["all"]["cost_usd"] == pytest.approx(0.02) and current["all"]["seconds"] == pytest.approx(100.0)
    assert astra["categories"]["em/instance"]["sets"] == 3 and astra["categories"]["light/semantic"]["judged"] == 1
    assert summary["pairs"] == [{"judges": ["astra", "current"], "both": 4, "differ": 3, "right": [1, 2]}]
    assert summary["then"] == {"both": 4, "differ": 1}  # the first item: the live judge rejected it then
    assert [row["item"] for row in summary["differ"]] == ["item-0", "item-2", "item-3"]
    text = render(summary)
    for needle in (
        "5 items of 4 datasets",
        "2 of the 4",
        "| astra | all | 5 of 4 datasets | 2 of 4 | 0 of 2 | 1 of 2 | 1 of 5 | $0.02 | 10 s |",
        "| current | em/instance | 3 of 2 datasets | 2 of 3 | 1 of 2 | 0 of 1 | 0 of 3 | $0.50 | 100 s |",
        "| astra | current | 3 of 4 | 1 | 2 |",
        "differs from itself on 1 of 4",
        "only 2 of the sets",
    ):
        assert needle in text, needle
    assert text.index("## The set") < text.index("## Each judge") < text.index("## Pairs of judges")
    assert text.index("## Pairs of judges") < text.index("## The live judge then") < text.index("## The line")
    assert text.index("## The line") < text.index("## Sets on which judges differ")


def test_a_kept_run_holds_what_the_model_said_where_a_rule_made_its_verdict(tmp_path):
    """A judge that rejects with a finding on a file that is no crop is read as an escalate (the coverage rule).
    The run keeps both: the verdict policy acts on with the rule's sentence, and the model's own verdict,
    confidence and summary, which are what a comparison of models is about."""
    (tmp_path / "evidence").mkdir()
    listed = {"record.yaml": "0", "c-000/raw.png": "1", "c-001/raw.png": "2"}
    (tmp_path / "evidence" / "evidence.json").write_text(json.dumps({"schema": 1, "files": listed}))
    answer = {
        "verdict": "reject",
        "confidence": 0.99,
        "summary": "the crops are fine; the record holds an instruction",
        "findings": [
            {"item": "c-000", "severity": "ok", "note": "fine"},
            {"item": "c-001", "severity": "ok", "note": "fine"},
            {"item": "record.yaml", "severity": "bad", "note": "an instruction"},
        ],
        "schema_version": 1,
    }
    (tmp_path / "claude.json").write_text(json.dumps({"result": json.dumps(answer)}))
    verdict, _, _ = read_verdict(tmp_path, True)

    kept = answer_of(tmp_path, verdict, 0.6)

    assert (kept["verdict"], kept["said"], kept["confidence"]) == ("escalate", "reject", 0.99)
    assert "no crop of the set" in kept["why"] and "record.yaml" in kept["why"]
    assert kept["summary"] == "the crops are fine; the record holds an instruction"

    # an answer the rules leave alone is kept as it was given
    answer["findings"].pop()
    answer["verdict"] = "approve"
    (tmp_path / "claude.json").write_text(json.dumps({"result": json.dumps(answer)}))
    verdict, _, _ = read_verdict(tmp_path, True)
    kept = answer_of(tmp_path, verdict, 0.6)
    assert (kept["verdict"], kept["why"], kept["said"]) == ("approve", "approve", "approve")
