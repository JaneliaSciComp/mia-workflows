"""The Temporal workflows that drive one GitHub issue from `go` label to merged PR.

Workflow code does no I/O of its own: every GitHub, git and cluster interaction is an activity, called by
name so this module never imports the activity implementations (see activities.py). The workflow keeps
its durable state in an `IssueInput` and hands that to continue_as_new when its history grows long.
"""

from __future__ import annotations

import asyncio
import contextlib
from datetime import timedelta
from typing import Any

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError

with workflow.unsafe.imports_passed_through():
    from mia_core.temporal import slot_wait

    from .decide import CLOSED, DONE, ESCALATE, MERGE, REVISE, WAIT, decide, escalation
    from .models import (
        KEY_RE,
        AwaitInput,
        CommentInput,
        FailureInput,
        Feedback,
        IssueInput,
        JobOutcome,
        JobRef,
        JudgeInput,
        JudgeOutcome,
        MergeInput,
        MergeResult,
        ObserveInput,
        PrRef,
        PrSnapshot,
        PublishInput,
        RoundInput,
        StageInput,
        Status,
        SubmitInput,
        Workspace,
    )

ROUND_DONE_LOG = "issue #%d round %d: job %s ended %s"
MAX_POLLS_PER_EXECUTION = 500
RETRY_MAX_INTERVAL = timedelta(minutes=5)
CUT_OFF_WAIT = timedelta(minutes=5)  # before a round whose agent was cut off runs again: a service comes back
QUEUE_SLACK = timedelta(hours=12)  # ponytail: covers LSF pending time; use schedule-to-start metrics if it bites


class RoundFailed(Exception):
    """An agent round ended without a usable result (job failed, or no commits were made)."""


def _ended(what: str, outcome: JobOutcome) -> str:
    """How a job that did not end well is named: its state, its exit code and LSF's reason when LSF ended it."""
    by_lsf = f"; LSF: {outcome.exit_reason}" if outcome.exit_reason else ""
    return f"{what} {outcome.job_id} ended {outcome.state} (exit {outcome.exit_code}{by_lsf})"


def error_message(error: BaseException) -> str:
    """The message of the innermost cause of an activity failure, for posting to GitHub."""
    while isinstance(error, ActivityError) and error.cause:
        error = error.cause
    return str(error) or type(error).__name__


@workflow.defn
class IssueWorkflow:
    """One workflow per issue: prepare a workspace, run the agent, open a PR, then watch the PR until it
    is merged, closed, or needs a human. Reviewer change requests start another agent round."""

    @workflow.init
    def __init__(self, inp: IssueInput) -> None:
        self.state = inp  # durable: carried into continue_as_new
        self.phase = "STARTING"  # for the status query only
        self.job_id: str | None = None
        self.last_error: str | None = None
        self.workspace: Workspace | None = None
        self.judge_task: asyncio.Task[None] | None = None  # the review judge running beside the PR watch
        self.told_freed = False  # buffer-api said that a slot this round's job waits for was freed

    @workflow.signal
    def slot_freed(self) -> None:
        """buffer-api freed a slot on a host this round's job waits for, and the round comes next there: it asks
        again now and not at its next interval. Nothing is kept for it: the ask can still be refused."""
        self.told_freed = True

    @workflow.query(name="status")
    def status(self) -> Status:
        state = self.state
        return Status(state.issue, self.phase, state.round, state.pr, self.job_id, self.last_error)

    async def _act(
        self,
        name: str,
        arg: Any,
        seconds: int = 60,
        budget: timedelta | None = timedelta(hours=6),
        result_type: type | None = None,
    ) -> Any:
        """Run an activity with a per-attempt timeout and an overall retry budget.

        Transient failures retry until the budget runs out; activities raise a non-retryable
        ApplicationError for failures that a retry cannot fix."""
        return await workflow.execute_activity(
            name,
            arg,
            start_to_close_timeout=timedelta(seconds=seconds),
            schedule_to_close_timeout=budget,
            retry_policy=RetryPolicy(maximum_interval=RETRY_MAX_INTERVAL),
            result_type=result_type,
        )

    async def _comment(self, number: int, body: str, marker: str) -> None:
        await self._act("comment", CommentInput(number, body, marker))

    @workflow.run
    async def execute(self, inp: IssueInput) -> str:
        state = self.state
        if not KEY_RE.fullmatch(state.key):  # unset, or a bad value from a hand-started run: it names directories
            state.key = workflow.info().run_id[:8]
        try:
            if state.pr is None:  # a restarted workflow may already have a PR from an earlier attempt
                state.pr = (await self._act("find_pr", state.issue, result_type=PrRef)).pr
            if state.pr is None:
                await self._act("set_stage", StageInput(state.issue, "working"))
                result = await self._run_round(None)
                if result.pr is None and result.no_change:
                    # the agent looked into the request and found nothing to change (spec judge-decides §4.2):
                    # an answer, not a stop; whoever asked reads it from the round's comment
                    await self._act("set_stage", StageInput(state.issue, "answered"))
                    await self._settle_judge()
                    return "answered"
                if result.pr is None:
                    raise RoundFailed("the agent made no commits; its summary is above")
                state.pr = result.pr
            await self._act("set_stage", StageInput(state.issue, "review"))
            return await self._watch_pr()
        except (ActivityError, RoundFailed) as error:
            self.phase, self.last_error = "FAILED", error_message(error)
            await self._act(
                "report_failure",
                FailureInput(state.issue, state.key, state.round, self.last_error, self.workspace),
                budget=timedelta(hours=24),
            )
            await self._settle_judge()
            return "failed"

    async def _run_round(self, feedback: Feedback | None, again: bool = True) -> PrRef:
        """One agent round: prepare a workspace, submit the agent job, wait for it, publish its commits.

        With `feedback`, the round is a revision of the existing PR; otherwise it is the first attempt. An agent
        whose session Claude Code ended (a login that lapsed, an API error) did not fail at its work: the round
        is run once more (`again`) after CUT_OFF_WAIT, as a round of its own."""
        state = self.state
        state.round += 1
        self.phase, self.job_id = "PREPARING", None
        self.workspace = workspace = await self._act(
            "prepare_round",
            RoundInput(state.issue, state.key, state.round, state.pr, feedback.text if feedback else None),
            seconds=600,
            result_type=Workspace,
        )
        submit = SubmitInput(state.issue, state.key, state.round, workspace)
        self.told_freed = False  # a slot freed before this round asked is no news
        job, refused = await self._act("submit_agent", submit, result_type=JobRef), 0
        while job.waits:  # a host the job is given has no slot free: nothing was submitted
            self.phase = "WAITING"
            # five minutes, doubling up to twenty: a wait of weeks fits. Sooner when buffer-api says that a slot
            # was freed (`slot_freed`), also one freed while the ask before was under way
            with contextlib.suppress(TimeoutError):
                await workflow.wait_condition(lambda: self.told_freed, timeout=slot_wait(refused))
            self.told_freed = False
            job, refused = await self._act("submit_agent", submit, result_type=JobRef), refused + 1
        self.phase, self.job_id = "RUNNING", job.job_id
        await self._comment(
            state.pr or state.issue,
            f"Round {state.round} started: agent job `{job.job_id}`.",
            f"started {state.key}-{state.round}",
        )
        # Waiting on the job runs on its own task queue so long waits don't starve the short activities.
        outcome = await workflow.execute_activity(
            "await_agent",
            AwaitInput(job.job_id, workspace, state.issue),
            result_type=JobOutcome,
            task_queue=workflow.info().task_queue + "-await",
            start_to_close_timeout=timedelta(minutes=job.walltime_min) + QUEUE_SLACK,
            schedule_to_close_timeout=timedelta(minutes=job.walltime_min) + timedelta(hours=24),
            heartbeat_timeout=timedelta(minutes=3),
            retry_policy=RetryPolicy(maximum_interval=RETRY_MAX_INTERVAL),
        )
        workflow.logger.info(ROUND_DONE_LOG, state.issue, state.round, outcome.job_id, outcome.state)
        if outcome.state != "DONE" or outcome.exit_code not in (0, None):
            ended = _ended("agent job", outcome)
            if not outcome.cut_off:
                raise RoundFailed(ended)
            ended += f': Claude Code ended the agent\'s session with "{outcome.cut_off}"'
            if not again:
                raise RoundFailed(ended)
            minutes = CUT_OFF_WAIT.total_seconds() / 60
            await self._comment(
                state.pr or state.issue,
                f"Round {state.round}: {ended}. The agent did not fail at its work: the round runs once more in "
                f"{minutes:g} minutes.",
                f"cut-off {state.key}-{state.round}",
            )
            await workflow.sleep(CUT_OFF_WAIT)
            return await self._run_round(feedback, again=False)
        if state.pr is not None and workflow.patched("judge-decides") and not workflow.patched("no-accept"):
            # ponytail: only a history without the `no-accept` patch asks this, and the answer is always "";
            # delete the call and the activity once no such run is open
            await self._act("accepted_head", state.pr, result_type=str)
        self.phase = "PUBLISHING"
        result = await self._act(
            "publish_round",
            PublishInput(
                state.issue,
                state.key,
                state.round,
                workspace,
                state.pr,
                feedback.id if feedback else None,
                feedback.text if feedback else "",
            ),
            seconds=300,
            result_type=PrRef,
        )
        if result.head_sha:  # pushed: a later observe/merge failure must not attach this round's log tail
            self.workspace = None
            if workflow.patched("m-review-judge"):  # beside the PR watch, never ahead of a human's verdict
                self.judge_task = asyncio.create_task(self._judge_review(result, workspace))
        return result

    async def _settle_judge(self) -> None:
        """Let a running review judge finish before the workflow ends or rolls over; it never fails the run."""
        if self.judge_task is not None:
            await self.judge_task
            self.judge_task = None

    async def _judge_review(self, result: PrRef, workspace: Workspace) -> None:
        """The review judge over the pushed head (spec autonomous-gates §4.1, §9): evidence, a read-only job, the
        assessment and a PR comment. Off: nothing. In shadow nothing here changes the round's course; a failed
        job is an `escalate` on record, any other failure a comment, and the human's review is unaffected."""
        state = self.state
        assert result.head_sha
        subject = JudgeInput(state.issue, state.key, state.round, workspace, result.pr, result.head_sha)
        try:
            judge_dir = await self._act("prepare_judge", subject, seconds=600, result_type=str)
            if not judge_dir:
                return
            job = await self._act(
                "submit_judge", SubmitInput(state.issue, state.key, state.round, workspace), result_type=JobRef
            )
            outcome = await workflow.execute_activity(
                "await_agent",
                AwaitInput(job.job_id, Workspace(judge_dir, workspace.base_sha, workspace.branch)),
                result_type=JobOutcome,
                task_queue=workflow.info().task_queue + "-await",
                start_to_close_timeout=timedelta(minutes=job.walltime_min) + QUEUE_SLACK,
                schedule_to_close_timeout=timedelta(minutes=job.walltime_min) + timedelta(hours=24),
                heartbeat_timeout=timedelta(minutes=3),
                retry_policy=RetryPolicy(maximum_interval=RETRY_MAX_INTERVAL),
            )
            if outcome.state != "DONE" or outcome.exit_code not in (0, None):
                await self._comment(
                    result.pr or state.issue,
                    f"{_ended("The review judge's job", outcome)}; its verdict is recorded as an escalation.",
                    f"judge-failed {result.head_sha}",
                )
            await self._act("read_judge", subject, seconds=300, result_type=JudgeOutcome)  # records the escalate too
        except ActivityError as error:
            await self._comment(
                result.pr or state.issue,
                f"The review judge did not run to the end: {error_message(error)}. A human reviews as before.",
                f"judge-failed {result.head_sha}",
            )

    async def _watch_pr(self) -> str:
        """Watch the PR until it is merged or closed, running revision rounds and escalations as needed. An
        escalation or a failed merge is a comment and the `needs-human` label; the watch goes on, so an approval
        still merges and a failed merge is tried again.

        The wait between polls is observe_pr's retry interval (the activity fails while there is nothing to
        do), so a quiet PR is one activity in the history instead of a poll/timer staircase. The history
        rolls over with continue_as_new when Temporal suggests it or the poll cap is hit."""
        state = self.state
        assert state.pr is not None  # a round opened the PR before _watch_pr runs
        # ponytail: by_retry is False only when replaying a history without the patch; drop those
        # branches (workflow.deprecate_patch) once none is left.
        by_retry = workflow.patched("observe-by-retry")
        for _ in range(MAX_POLLS_PER_EXECUTION):
            self.phase = "REVIEW"
            snapshot = await self._observe(by_retry)
            action, detail = decide(snapshot, state.handled, state.revisions, state.max_revisions, state.escalated)
            if action == DONE:
                await self._act("set_stage", StageInput(state.issue, "done"))
                await self._settle_judge()
                return "merged"
            if action == CLOSED:
                await self._act("set_stage", StageInput(state.issue, None))
                await self._settle_judge()
                return "closed"
            if action == MERGE:
                merge = await self._act(
                    "merge_pr", MergeInput(state.issue, state.pr, snapshot.head_sha), result_type=MergeResult
                )
                if merge.merged:
                    await self._act("set_stage", StageInput(state.issue, "done"))
                    await self._settle_judge()
                    return "merged"
                await self._comment(
                    state.pr, f"Approved, but merging failed: {merge.message}", f"merge-failed {snapshot.head_sha}"
                )
                failed = escalation("merging failed", snapshot)  # raised once per head; the merge is tried again
                if workflow.patched("merge-failure-needs-human") and state.escalated != failed:
                    state.escalated = failed
                    await self._act("set_stage", StageInput(state.issue, "needs-human"))
            elif action == REVISE:
                assert isinstance(detail, Feedback)  # decide() returns the Feedback to act on for REVISE
                state.handled.append(detail.id)
                state.revisions += 1
                await self._act("set_stage", StageInput(state.issue, "working"))
                await self._run_round(detail)
                await self._act("set_stage", StageInput(state.issue, "review"))
                continue
            elif action == ESCALATE:
                assert isinstance(detail, str)  # decide() returns the reason for ESCALATE
                if by_retry:
                    state.escalated = escalation(detail, snapshot)
                await self._comment(state.pr, f"Needs a human: {detail}.", f"escalate {escalation(detail, snapshot)}")
                if workflow.patched("escalate-needs-human"):  # the label says it to whoever follows the issue
                    await self._act("set_stage", StageInput(state.issue, "needs-human"))
            if action in (MERGE, WAIT) or not by_retry:  # a failed merge (or an idle snapshot): look again later
                await workflow.sleep(timedelta(minutes=state.poll_minutes))
            if workflow.info().is_continue_as_new_suggested():
                break
        await self._settle_judge()
        workflow.continue_as_new(state)

    async def _observe(self, by_retry: bool) -> PrSnapshot:
        state = self.state
        assert state.pr is not None  # see _watch_pr
        inp = ObserveInput(state.pr, state.handled, state.revisions, state.max_revisions, state.escalated)
        if not by_retry:  # a history without the patch: the "nothing to do" retries never expire
            return await self._act("observe_pr", inp, budget=None, result_type=PrSnapshot)
        poll = timedelta(minutes=state.poll_minutes)
        return await workflow.execute_activity(
            "observe_pr",
            inp,
            start_to_close_timeout=timedelta(seconds=60),
            retry_policy=RetryPolicy(initial_interval=poll, backoff_coefficient=1.0),  # retries forever
            result_type=PrSnapshot,
        )


@workflow.defn
class PollWorkflow:
    """Run on a schedule: find issues labelled `go` and start an IssueWorkflow for each."""

    @workflow.run
    async def execute(self) -> list[int]:
        return await workflow.execute_activity(
            "poll_issues",
            start_to_close_timeout=timedelta(minutes=5),
            retry_policy=RetryPolicy(maximum_attempts=1),
            result_type=list[int],
        )
