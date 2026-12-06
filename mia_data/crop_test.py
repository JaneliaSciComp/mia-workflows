"""Judging a test-crop run, and running one outside Temporal.

`judge` is the single definition of "the test crops passed", shared by the workflow and the `test-pr`
command. `run_crop_test` calls the activity methods in the same order as MiaDataDataset._crop but
synchronously, for `test-pr`, which has no worker. The orchestration exists twice because the workflow
cannot await activity methods directly; what a result means lives once, in `judge`.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from .models import GalleryResult, JobArgs, JobDone, Pins, VerifyResult, job_key

if TYPE_CHECKING:
    from .activities import Activities


def job_succeeded(job: JobDone) -> bool:
    return job.state == "DONE" and job.exit_code in (0, None)


def describe_failure(kind: str, job: JobDone, errors: list[str] | None = None) -> str:
    """The job's end state, LSF's reason when LSF ended it, and, when its own report said why (harness exits 1
    on any error), the first errors."""
    by_lsf = f"; LSF: {job.exit_reason}" if job.exit_reason else ""
    text = f"{kind} job {job.job_id} ended {job.state} (exit {job.exit_code}{by_lsf})"
    return f"{text}: {'; '.join(errors[:5])}" if errors else text


NO_CHANGE_FILE = "no_change.json"  # where the developer says, finding by finding, that nothing needs changing


def rework_request(findings: list[dict], request: str) -> str:
    """What the developer is asked when the crop judge sends a set back (spec judge-decides §4.1, §4.2): the
    request's id on the first line, each finding that is not `ok` on a line of its own, and the two ways the
    developer may end. autodev validates the second way against exactly these lines."""
    lines = [
        f"- {finding['item']} [{finding['severity']}]: {finding.get('note') or ''}".rstrip() for finding in findings
    ]
    return "\n".join(
        [
            f"Request: {request}",
            "",
            "The crop judge looked at the sample crops this reader made and doubts them. Its findings:",
            "",
            *lines,
            "",
            "Look into every finding before you change anything; the crops the judge saw are in the read-only "
            "evidence folder your instructions name, when there is one. Then end in one of two ways:",
            "",
            "1. The reader or its binding reads the data wrong: fix it and commit.",
            f"2. The crops are right as they are: make no commits and write `{NO_CHANGE_FILE}` in the current "
            "directory, uncommitted: "
            '`{"request": "<the id on the first line>", "findings": [{"item": "<as above>", "answer": "<what you '
            'looked at and why it is not a defect>"}]}`, with one entry for every finding above. Do not write a '
            "reader to satisfy a doubt.",
        ]
    )


def review_request(comments: str, request: str) -> str:
    """What the developer is asked when a person rejects a set and no pull request carries the request: the
    request's id, the person's comments, and one finding that stands for them, so that the developer can answer
    "the crops are right as they are" the way it answers the judge (`rework_request`)."""
    return "\n".join(
        [
            f"Request: {request}",
            "",
            "A reviewer rejected the sample crops this reader made. Their comments:",
            "",
            comments,
            "",
            "- the reviewer's comments [bad]: see above",
            "",
            "Fix the reader or its binding and commit. If the crops are right as they are, make no commits and "
            f"write `{NO_CHANGE_FILE}` in the current directory, uncommitted: "
            '`{"request": "<the id on the first line>", "findings": [{"item": "the reviewer\'s comments", '
            '"answer": "<what you looked at and why it is not a defect>"}]}`.',
        ]
    )


def judge(verify: VerifyResult, jobs: list[JobDone], needed: int | None = None) -> tuple[bool, list[str]]:
    """(passed, descriptions of failed jobs). A PR head's test crops (`needed` None) pass when both jobs succeeded
    and every crop verified. The dataset's own set (spec §13) passes when the crop job succeeded and at least
    `needed` crops verified: verify exits 1 whenever one crop fails, so its report is the judge, not its exit."""
    failed = [
        describe_failure(kind, job, verify.crop_errors if kind == "crop" else None)
        for kind, job in zip(("crop", "verify"), jobs, strict=False)
        if not job_succeeded(job)
    ]
    if needed is None:
        return not failed and verify.ok_count > 0 and not verify.errors, failed
    return not failed and verify.ok_count >= max(1, needed), failed


async def run_crop_test(
    activities: Activities,
    *,
    issue: int,
    round_id: str,
    pins: Pins,
    sha: str,
    binding_path: str,
    seed: str,
    trusted: bool,
) -> tuple[VerifyResult, GalleryResult | None, list[JobDone]]:
    """crop (`crops.test_per_round`, batch 0) → verify (+ preview) → read_verify → publish_gallery, in the
    round's crop-<sha> / verify-<sha> workspaces, waiting for each job in turn.

    Returns (verify result, gallery or None, the jobs) so the caller can `judge` them; an uncertain crop job
    skips verify."""

    async def run_job(kind: str, **job_args: Any) -> tuple[str, JobDone]:
        workspace = await activities.prepare_job(issue, round_id, f"{kind}-{sha}", 1, binding_path)
        job_id = await activities.submit(
            job_key(issue, round_id, f"{kind}-{sha}", 1), kind, JobArgs(workspace, round_id, pins, **job_args)
        )
        outcome = await activities.jobs.wait(job_id, workspace, lambda _: None)
        return workspace, JobDone(outcome.job_id, outcome.state, outcome.exit_code, exit_reason=outcome.exit_reason)

    crop_workspace, crop_job = await run_job(
        "crop", sha=sha, n_crops=activities.cfg.crops.test_per_round, seed=seed, trusted=trusted
    )
    if crop_job.state not in ("DONE", "EXIT"):
        return VerifyResult(0, 0, [f"crop job {crop_job.job_id} ended {crop_job.state}"], []), None, [crop_job]
    verify_workspace, verify_job = await run_job("verify", crop_workspace=crop_workspace)
    verify = await activities.read_verify(verify_workspace, crop_workspace)
    gallery = (
        await activities.publish_gallery(issue, round_id, sha, crop_workspace, verify_workspace, verify.crops)
        if verify.crops
        else None
    )
    return verify, gallery, [crop_job, verify_job]
