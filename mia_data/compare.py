"""Comparing judges of the crops gate over an evaluation set (`mia-data judge-compare`).

A set is `Layout.judge_set(<name>)`: an item per crop set, as `collect-judge-set` leaves it (`evidence/` and
`expected.json`). A run of a judge on an item is a job in a workspace of its own, which holds a copy of the item's
evidence and nothing else of the set; this module keeps what the judge answered in the item, `run-<judge>.json`,
with the four things the answer depends on. The report measures each judge against a person's verdict, never
against another judge, and says for each candidate what keeps it from becoming the crop judge."""

from __future__ import annotations

import asyncio
import hashlib
import json
import shutil
import time
from collections.abc import Callable, Mapping
from dataclasses import asdict
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from autodev.jobs import CsubJobs
from mia_core.jobrecord import read_record
from mia_core.judge.evidence import (
    EVIDENCE_DIR,
    PROGRAM_FILE,
    PROGRAM_SOURCE,
    QUESTION_FILE,
    evidence_digest,
    read_claude_json,
    read_verdict,
)
from mia_core.judge.request import PROGRAM_VERSION, presented_digest
from mia_core.judge.schema import MAX_FINDINGS, Verdict, effective_verdict, parse_verdict
from mia_core.registry import Registry

from .config import Config
from .jobspec import harness_pin, judge_spec

CURRENT = "current"  # the judge of the `judge` block: a Claude Code job
FLOOR = 0.1  # the share of the sets a person rejected that a candidate may approve
MIN_REJECTED = 30  # the sets a person rejected that a comparison needs before it says anything
EXPECTED_FILE = "expected.json"
PARALLEL = 8  # runs of a set at a time


def fingerprint(model: str, question: str, presented: str) -> dict:
    """The four things a kept run names: a run is made again when one of them is another."""
    asked = hashlib.sha256(question.encode()).hexdigest()
    return {"model": model, "question": asked, "presented": presented, "program": PROGRAM_VERSION}


def items(set_dir: Path) -> list[Path]:
    """The set's items, in name order: directories with an evidence directory and an expected.json."""
    found = Path(set_dir).iterdir() if Path(set_dir).is_dir() else []
    return sorted(item for item in found if (item / EVIDENCE_DIR).is_dir() and (item / EXPECTED_FILE).is_file())


def run_file(item: Path, judge: str) -> Path:
    return item / f"run-{judge}.json"


def failed_file(item: Path, judge: str) -> Path:
    """Where the item keeps how often a run of `judge` ended with no answer: the next one is another job."""
    return item / f"failed-{judge}.json"


def _read(path: Path) -> dict:
    """A JSON object this module or the collector wrote; {} for none."""
    try:
        data = json.loads(path.read_text())
    except (OSError, ValueError):
        return {}
    return data if isinstance(data, dict) else {}


def wanted(item: Path, judge: str, model: str, digests: dict | None = None) -> dict:
    """The fingerprint a run of `judge` on the item has now. A judge program is presented with the parts it
    sends; the Claude Code judge reads the evidence's files, so what it is presented with is the evidence.
    `digests` keeps what an item's evidence digests to, for a caller that asks about several judges."""
    try:
        question = (item / EVIDENCE_DIR / QUESTION_FILE).read_text()
    except OSError:
        question = ""
    kept, which = ({} if digests is None else digests), (item, judge == CURRENT)
    if which not in kept:
        kept[which] = evidence_digest(item) if judge == CURRENT else presented_digest(item / EVIDENCE_DIR)
    return fingerprint(model, question, kept[which])


def due(set_dir: Path, judges: Mapping[str, str], again: bool) -> list[tuple[str, str]]:
    """The (item, judge) pairs to run: those with no kept run and those whose kept run has another fingerprint
    than a run would have now; every pair with `again`. `judges` gives each judge's model."""
    return [
        (item.name, judge)
        for item in items(set_dir)
        for judge, model in judges.items()
        if again or _read(run_file(item, judge)).get("fingerprint") != wanted(item, judge, model)
    ]


# --- running a judge on an item --------------------------------------------------------------------


def _seconds(record: dict, waited: float) -> float:
    """How long the job ran, as LSF says in its record; else how long the command waited for it."""
    try:
        return float(str((record.get("usage") or {}).get("run_time")).split()[0])
    except (ValueError, IndexError):
        return round(waited, 1)


async def run_pair(
    cfg: Config, jobs: CsubJobs, registry: Registry, name: str, item: Path, judge: str, model: str, nonce: str = ""
) -> dict:
    """Run `judge` on the item as a job and keep its answer in the item. The job's workspace is named after the
    run's fingerprint and holds a copy of the item's evidence, for a named judge its program, and nothing else:
    no job mounts the set. A run that was submitted and never read is found again by its key. The job is charged
    to the budget root `judge-set:<set>` like a round's judge; a refused reservation runs nothing and is
    returned as {"refused": why}. A job that did not end cleanly gave no answer of the judge: nothing is kept
    as its run, the item counts it (`failed_file`), so that the next run is another job, and it is returned as
    {"failed": why}."""
    target = wanted(item, judge, model)
    before = _read(failed_file(item, judge))
    failures = before.get("failures", 0) if before.get("fingerprint") == target else 0
    named = [name, item.name, judge, target, nonce, *([failures] if failures else [])]
    run_id = hashlib.sha256(json.dumps(named, sort_keys=True).encode()).hexdigest()
    workspace = cfg.paths.judge_run(name, item.name, f"{judge}-{run_id[:12]}")
    key, root = f"judge-set-{run_id[:32]}", f"judge-set:{name}"
    if not workspace.is_dir():
        staged = workspace.with_name(f".{workspace.name}.new")  # whole before it has the name a job is given
        shutil.rmtree(staged, ignore_errors=True)
        shutil.copytree(item / EVIDENCE_DIR, staged / EVIDENCE_DIR)
        if judge != CURRENT:
            shutil.copyfile(PROGRAM_SOURCE, staged / PROGRAM_FILE)
        staged.rename(workspace)
    address = cfg.paths.address(workspace) or ""
    booked = cfg.autonomy.booked(cfg.judge.max_budget_usd)
    answer = await asyncio.to_thread(
        registry.reserve, root, key, "judge", booked, cfg.autonomy.caps(), (), address, ("", "")
    )
    if not answer.get("ok"):
        return {"refused": str(answer.get("reason") or "the budget refused the run")}
    pins = type("Pinned", (), dict(zip(("harness_commit", "env_digest"), harness_pin(cfg), strict=True)))()
    started = time.monotonic()
    job_id = await jobs.submit(key, lambda: judge_spec(cfg, workspace, pins, None if judge == CURRENT else judge))
    outcome = await jobs.wait(job_id, str(workspace), lambda state: None)
    verdict, cost, answered = await asyncio.to_thread(read_verdict, workspace, True)
    await asyncio.to_thread(registry.settle, root, key, usd=cfg.autonomy.booked(cost))
    if outcome.state != "DONE":
        failed_file(item, judge).write_text(json.dumps({"fingerprint": target, "failures": failures + 1}))
        return {"failed": f"its job ended {outcome.state} ({address})"}
    failed_file(item, judge).unlink(missing_ok=True)
    kept = {
        "judge": judge,
        "fingerprint": target,
        **answer_of(workspace, verdict, cfg.judge.min_confidence),
        "findings": [asdict(finding) for finding in verdict.findings],
        "cost_usd": cost,
        "seconds": _seconds(read_record(cfg.paths, address), time.monotonic() - started),
        "model": answered or model,
        "job": address,
        "at": datetime.now(UTC).isoformat(timespec="seconds"),
    }
    run_file(item, judge).write_text(json.dumps(kept, indent=1))
    return kept


def answer_of(workspace: Path, verdict: Verdict, min_confidence: float) -> dict:
    """What a kept run says of the judge's answer. `verdict` is the answer as the worker reads it
    (`read_verdict`), and the run's verdict is what policy makes of that. Where the worker's coverage rule made
    an `escalate` of the answer, `why` is the rule's sentence, and `said`, the confidence and the summary are
    still the model's own: a comparison of models is about what each of them answered."""
    try:
        own = parse_verdict(read_claude_json(workspace)[0], max(MAX_FINDINGS, len(verdict.findings)))
    except ValueError:
        own = verdict  # no answer that can be read: the worker's escalate says so
    effective, why = effective_verdict(verdict, min_confidence, suspect_rejects=True)
    return {
        "verdict": effective,
        "why": verdict.summary if own.verdict != verdict.verdict else why,
        "said": own.verdict,
        "confidence": own.confidence,
        "summary": own.summary,
    }


async def run_due(
    cfg: Config,
    jobs: CsubJobs,
    registry: Registry,
    name: str,
    pairs: list[tuple[str, str]],
    judges: Mapping[str, str],
    nonce: str = "",
    say: Callable[[str], Any] = print,
) -> int:
    """Run each (item, judge) pair, `PARALLEL` at a time, and say how each ended: the judge's verdict where a
    person gave one on the item, and `kept` where none did, so that whoever gives it has read no judge's.
    Returns how many did not run."""
    set_dir, gate = cfg.paths.judge_set(name), asyncio.Semaphore(PARALLEL)

    async def one(item: str, judge: str) -> bool:
        async with gate:
            try:
                kept = await run_pair(cfg, jobs, registry, name, set_dir / item, judge, judges[judge], nonce)
            except Exception as error:  # one run that fails leaves the others their answers
                say(f"{item}\t{judge}\tnot run: {type(error).__name__}: {str(error)[:300]}")
                return False
        if why := kept.get("refused") or kept.get("failed"):
            say(f"{item}\t{judge}\tnot run: {why}")
            return False
        cost = f"${kept['cost_usd']:.2f}" if kept["cost_usd"] is not None else "-"
        judged = _read(set_dir / item / EXPECTED_FILE).get("verdict") in ("approve", "reject")
        say(f"{item}\t{judge}\t{kept['verdict'] if judged else 'kept'}\t{cost}\t{kept['seconds']:g} s")
        return True

    ran = await asyncio.gather(*(one(item, judge) for item, judge in pairs))
    return len(ran) - sum(ran)


def expect(set_dir: Path, item: str, verdict: str) -> Path:
    """Write a person's verdict on the item, given from its evidence; returns the item's evidence directory."""
    file = Path(set_dir) / item / EXPECTED_FILE
    if not file.is_file():
        raise ValueError(f"{item!r} is no item of {set_dir}")
    at = datetime.now(UTC).isoformat(timespec="seconds")
    file.write_text(json.dumps({**_read(file), "verdict": verdict, "by": "human:judge-compare", "at": at}))
    return file.parent / EVIDENCE_DIR


# --- the report --------------------------------------------------------------------------------------


def _bucket(rows: list[tuple[dict, dict]]) -> dict:
    """One judge's figures over (expected, run) pairs: its runs, the datasets they are of, and against the
    person's verdict where there is one."""
    judged = [(expected, run) for expected, run in rows if expected.get("verdict") in ("approve", "reject")]
    rejected = [run for expected, run in judged if expected["verdict"] == "reject"]
    approved = [run for expected, run in judged if expected["verdict"] == "approve"]
    costs = [run["cost_usd"] for _, run in rows if isinstance(run.get("cost_usd"), (int, float))]
    seconds = [run["seconds"] for _, run in rows if isinstance(run.get("seconds"), (int, float))]
    return {
        "sets": len(rows),
        "datasets": len({expected.get("dataset") for expected, _ in rows}),
        "judged": len(judged),
        "agree": sum(run.get("verdict") == expected["verdict"] for expected, run in judged),
        "rejected": len(rejected),
        "false_approve": sum(run.get("verdict") == "approve" for run in rejected),
        "approved": len(approved),
        "false_reject": sum(run.get("verdict") == "reject" for run in approved),
        "abstain": sum(run.get("verdict") == "escalate" for _, run in rows),
        "abstain_judged": sum(run.get("verdict") == "escalate" for _, run in judged),
        "cost_usd": sum(costs) / len(costs) if costs else None,
        "seconds": sum(seconds) / len(seconds) if seconds else None,
    }


def summarize(set_dir: Path, models: Mapping[str, str] | None = None) -> dict:
    """The figures of the report, from the set's items and the runs kept in them. A kept run counts only while
    its fingerprint is the one a run would have now: `models` gives each judge's model as it is configured (a
    judge it does not name is taken at its run's model), and a run of another model, question, evidence or
    program is counted as stale and in no figure."""
    found = [(item, _read(item / EXPECTED_FILE)) for item in items(set_dir)]
    runs: dict[str, dict[str, dict]] = {item.name: {} for item, _ in found}
    stale: dict[str, int] = {}
    digests: dict = {}
    for item, _ in found:
        for file in sorted(item.glob("run-*.json")):
            judge, run = file.stem[len("run-") :], _read(file)
            ran = run.get("fingerprint")
            ran = ran if isinstance(ran, dict) else {}
            model = (models or {}).get(judge) or str(ran.get("model") or "")
            if ran == wanted(item, judge, model, digests):
                runs[item.name][judge] = run
            else:
                stale[judge] = stale.get(judge, 0) + 1
    with_verdict = [expected for _, expected in found if expected.get("verdict") in ("approve", "reject")]
    judges: dict[str, dict] = {}
    for judge in sorted({judge for kept in runs.values() for judge in kept}):
        rows = [(expected, runs[item.name][judge]) for item, expected in found if judge in runs[item.name]]
        categories = sorted({str(expected.get("category") or "unknown") for expected, _ in rows})
        judges[judge] = {
            "model": next((run.get("fingerprint", {}).get("model", "") for _, run in rows), ""),
            "all": _bucket(rows),
            "categories": {
                category: _bucket([row for row in rows if str(row[0].get("category") or "unknown") == category])
                for category in categories
            },
        }
    pairs = []
    names = list(judges)
    for at, first in enumerate(names):
        for second in names[at + 1 :]:
            both = [
                (expected["verdict"], runs[item.name][first].get("verdict"), runs[item.name][second].get("verdict"))
                for item, expected in found
                if expected.get("verdict") in ("approve", "reject") and {first, second} <= runs[item.name].keys()
            ]
            differ = [(said, one, other) for said, one, other in both if one != other]
            right = [sum(one == said for said, one, _ in differ), sum(other == said for said, _, other in differ)]
            pairs.append({"judges": [first, second], "both": len(both), "differ": len(differ), "right": right})
    then = [
        (expected["judged_then"].get("verdict"), runs[item.name][CURRENT].get("verdict"))
        for item, expected in found
        if isinstance(expected.get("judged_then"), dict) and CURRENT in runs[item.name]
    ]
    differing = [
        {
            "item": item.name,
            "dir": str(item),
            "expected": expected.get("verdict") if expected.get("verdict") in ("approve", "reject") else None,
            "runs": {
                judge: {"verdict": run.get("verdict"), "findings": run.get("findings") or []}
                for judge, run in runs[item.name].items()
            },
        }
        for item, expected in found
        if len({run.get("verdict") for run in runs[item.name].values()}) > 1
    ]
    return {
        "set": {
            "items": len(found),
            "datasets": len({expected.get("dataset") for _, expected in found}),
            "verdicts": len(with_verdict),
            "rejected": sum(expected["verdict"] == "reject" for expected in with_verdict),
        },
        "judges": judges,
        "stale": dict(sorted(stale.items())),
        "pairs": pairs,
        "then": {"both": len(then), "differ": sum(before != now for before, now in then)} if then else None,
        "differ": differing,
    }


def promotable(summary: dict, candidate: str) -> list[str]:
    """What keeps `candidate` from becoming the crop judge on this set's figures, a sentence each; none when it
    passes the line. The line is about the sets with a person's verdict: at least `MIN_REJECTED` of them
    rejected; the candidate approves at most a tenth of those (`FLOOR`), however `current` does; it approves no
    more of them than `current`, and in no category more by over one; its false rejections and abstentions
    together are no more than `current`'s; where the two differ, it is right at least as often. The candidate
    and `current` are compared only where each has a run that counts on every set with a person's verdict:
    totals over different sets compare nothing."""
    judges = summary["judges"]
    if candidate not in judges:
        return [f"no kept run of `{candidate}`"]
    verdicts = summary["set"]["verdicts"]
    partly = [
        f"`{judge}` has a run on {judges[judge]['all']['judged']} of the {verdicts} sets a person gave a verdict, "
        f"and the line is read where it and `{other}` ran every one of them"
        for judge, other in ((candidate, CURRENT), (CURRENT, candidate))
        if judge in judges and judges[judge]["all"]["judged"] < verdicts
    ]
    if partly:
        return partly
    mine, reasons = judges[candidate]["all"], []
    if mine["rejected"] < MIN_REJECTED:
        reasons.append(
            f"only {mine['rejected']} of the sets it ran were rejected by a person, and the line asks for "
            f"{MIN_REJECTED}: nothing is decided on this set"
        )
    if mine["false_approve"] > FLOOR * mine["rejected"]:
        reasons.append(f"it approves {mine['false_approve']} of {mine['rejected']} rejected sets, more than a tenth")
    if CURRENT not in judges:
        return [*reasons, f"no kept run of `{CURRENT}` to compare with"]
    theirs = judges[CURRENT]["all"]
    if mine["false_approve"] > theirs["false_approve"]:
        reasons.append(
            f"it approves {mine['false_approve']} of {mine['rejected']} rejected sets, and `{CURRENT}` approves "
            f"{theirs['false_approve']} of {theirs['rejected']}"
        )
    else:
        for category, bucket in judges[candidate]["categories"].items():
            other = judges[CURRENT]["categories"].get(category)
            if other is not None and bucket["false_approve"] > other["false_approve"] + 1:
                reasons.append(
                    f"in {category} it approves {bucket['false_approve']} rejected sets, and `{CURRENT}` approves "
                    f"{other['false_approve']}"
                )
    kept_back, their_kept_back = (bucket["false_reject"] + bucket["abstain_judged"] for bucket in (mine, theirs))
    if kept_back > their_kept_back:
        reasons.append(
            f"it rejects or leaves to a person {kept_back} sets it should not have, and `{CURRENT}` {their_kept_back}"
        )
    for pair in summary["pairs"]:
        if set(pair["judges"]) == {candidate, CURRENT}:
            right = dict(zip(pair["judges"], pair["right"], strict=True))
            if right[candidate] < right[CURRENT]:
                reasons.append(
                    f"on the {pair['differ']} sets where the two differ it is right on {right[candidate]}, and "
                    f"`{CURRENT}` on {right[CURRENT]}"
                )
    return reasons


def _figures(bucket: dict) -> str:
    cost = f"${bucket['cost_usd']:.2f}" if bucket["cost_usd"] is not None else "-"
    seconds = f"{bucket['seconds']:.0f} s" if bucket["seconds"] is not None else "-"
    return (
        f"{bucket['sets']} of {bucket['datasets']} datasets | {bucket['agree']} of {bucket['judged']} | "
        f"{bucket['false_approve']} of {bucket['rejected']} | {bucket['false_reject']} of {bucket['approved']} | "
        f"{bucket['abstain']} of {bucket['sets']} | {cost} | {seconds}"
    )


def render(summary: dict) -> str:
    """The report as markdown. A judge's findings on an item are shown only where a person gave the item a
    verdict: a person gives one from the evidence, before any judge's answer on it."""
    about, judges = summary["set"], summary["judges"]
    lines = [
        "# Judges compared",
        "",
        "## The set",
        "",
        f"{about['items']} items of {about['datasets']} datasets. A person gave {about['verdicts']} of them a "
        f"verdict and rejected {about['rejected']} of the {about['verdicts']}.",
        "",
        "## Each judge",
        "",
        "Agreement, false approvals and false rejections are counted against the person's verdict: of the sets "
        "with one, of those a person rejected, of those a person approved. Cost and time are means of a run.",
        "",
        "| judge | category | sets | agrees | false approvals | false rejections | abstains | cost | time |",
        "|---|---|---|---|---|---|---|---|---|",
    ]
    for judge, figures in judges.items():
        lines.append(f"| {judge} | all | {_figures(figures['all'])} |")
        lines += [
            f"| {judge} | {category} | {_figures(bucket)} |" for category, bucket in figures["categories"].items()
        ]
    lines += ["", *(f"- `{judge}`: {figures['model']}" for judge, figures in judges.items())]
    lines += [
        f"- {count} kept run{'s' if count > 1 else ''} of `{judge}` {'are' if count > 1 else 'is'} not counted: "
        "the model, the question, the evidence or the program is another now. Run the judge again."
        for judge, count in summary["stale"].items()
    ]
    lines += ["", "## Pairs of judges", "", "Over the sets with a person's verdict that both ran."]
    lines += ["", "| judge | judge | differ | the first right | the second right |", "|---|---|---|---|---|"]
    lines += [
        f"| {pair['judges'][0]} | {pair['judges'][1]} | {pair['differ']} of {pair['both']} | {pair['right'][0]} | "
        f"{pair['right'][1]} |"
        for pair in summary["pairs"]
    ]
    lines += ["", "## The live judge then against `current` now", ""]
    then = summary["then"]
    lines.append(
        f"The same judge differs from itself on {then['differ']} of {then['both']} sets whose evidence the live "
        "judge saw as it is here. A difference between two judges that is no larger says nothing."
        if then
        else "No item holds what the live judge said of exactly this evidence, or `current` was not run."
    )
    lines += ["", "## The line", ""]
    candidates = [judge for judge in judges if judge != CURRENT]
    for judge in candidates:
        reasons = promotable(summary, judge)
        lines.append(f"- `{judge}`: " + ("passes the line." if not reasons else "does not pass."))
        lines += [f"  - {reason}" for reason in reasons]
    lines += [] if candidates else ["No candidate was run."]
    lines += ["", "## Sets on which judges differ", ""]
    for row in summary["differ"]:
        said = ", ".join(f"`{judge}` {run['verdict']}" for judge, run in row["runs"].items())
        if row["expected"] is None:  # a person has yet to look: the evidence, and no judge's words
            lines.append(f"- `{row['item']}`: no person's verdict yet. Its evidence: {row['dir']}/{EVIDENCE_DIR}")
            continue
        lines.append(f"- `{row['item']}`: a person said {row['expected']}; {said}")
        for judge, run in row["runs"].items():
            noted = [finding for finding in run["findings"] if finding.get("severity") != "ok" or finding.get("note")]
            lines += [
                f"  - `{judge}` on `{finding.get('item')}`: {finding.get('severity')}"
                + (f", {str(finding.get('note'))[:300]}" if finding.get("note") else "")
                for finding in noted[:8]
            ]
    lines += [] if summary["differ"] else ["None."]
    return "\n".join(lines) + "\n"
