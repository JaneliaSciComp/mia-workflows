"""IssueWorkflow on Temporal's time-skipping server, with every activity mocked."""

import asyncio
import json
import os
import re
import uuid
from pathlib import Path

import pytest
from temporalio import activity
from temporalio.api.enums.v1 import EventType
from temporalio.client import WorkflowHistory
from temporalio.exceptions import ApplicationError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Replayer, UnsandboxedWorkflowRunner, Worker

from autodev import workflows
from autodev.decide import WAIT, decide
from autodev.models import (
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
    SubmitInput,
    Workspace,
)
from autodev.workflows import IssueWorkflow


@pytest.fixture(scope="session")
async def env():
    e = await WorkflowEnvironment.start_time_skipping()
    yield e
    await e.shutdown()


def snap(state="open", sha="h1", approved=False, checks="none", feedback=()):
    return PrSnapshot(5, state, sha, approved, checks, list(feedback))


class Mocks:
    def __init__(
        self,
        snaps,
        existing_pr=None,
        job_state="DONE",
        exit_code=0,
        publish_pr=5,
        await_failures=0,
        merge_ok=True,
        observe_failures=0,
        report_failures=0,
        observe_fatal=False,
        judge=False,
        judge_state="DONE",
        judge_gate=None,
        cut_offs=0,
        no_change="",
        exit_reason="",
        slot_waits=0,
    ):
        self.slot_waits = slot_waits  # how many submits are answered "a host has no slot free" before one goes through
        self.await_issues: list[int] = []  # the issue each await_agent was given
        self.exit_reason = exit_reason  # LSF's own line when LSF ended the agent's job
        self.no_change = no_change  # the request id a first round with no commits answers "nothing to change" to
        self.cut_offs = cut_offs  # how many agent jobs lose their session before one runs to its end
        self.observe_failures, self.report_failures, self.reported = observe_failures, report_failures, 0
        self.observe_fatal = observe_fatal
        self.calls: list[tuple[str, object]] = []
        self.snaps = list(snaps)
        self.existing_pr, self.job_state, self.exit_code = existing_pr, job_state, exit_code
        self.publish_pr, self.await_failures, self.merge_ok = publish_pr, await_failures, merge_ok
        self.judge, self.judge_state = judge, judge_state  # judge.review.mode on, and how its job ends
        self.judge_gate = judge_gate  # an asyncio.Event the judge's await waits on, to hold the judge back

    def acts(self):
        @activity.defn(name="set_stage")
        async def set_stage(a: StageInput) -> None:
            self.calls.append(("set_stage", a.stage))

        @activity.defn(name="comment")
        async def comment(a: CommentInput) -> None:
            self.calls.append(("comment", a))

        @activity.defn(name="find_pr")
        async def find_pr(issue: int) -> PrRef:
            self.calls.append(("find_pr", issue))
            return PrRef(self.existing_pr, "h0" if self.existing_pr else None)

        @activity.defn(name="prepare_round")
        async def prepare(a: RoundInput) -> Workspace:
            self.calls.append(("prepare", a))
            return Workspace(f"/w/round-{a.round}", "base", "autodev/issue-7")

        @activity.defn(name="submit_agent")
        async def submit(a: SubmitInput) -> JobRef:
            self.calls.append(("submit", a))
            if self.slot_waits:
                self.slot_waits -= 1
                return JobRef("", 0, waits="zenodo.org: 3 jobs hold a slot, its limit is 3")
            return JobRef(f"job-{a.round}", 60)

        @activity.defn(name="publish_round")
        async def publish(a: PublishInput) -> PrRef:
            self.calls.append(("publish", a))
            if a.pr is None:
                return PrRef(self.publish_pr, "h1" if self.publish_pr else None, self.no_change)
            return PrRef(a.pr, f"h{a.round}")

        @activity.defn(name="prepare_judge")
        async def prepare_judge(a: JudgeInput) -> str:
            self.calls.append(("prepare_judge", a))
            return f"{a.workspace.dir}/judge-review" if self.judge else ""

        @activity.defn(name="submit_judge")
        async def submit_judge(a: SubmitInput) -> JobRef:
            self.calls.append(("submit_judge", a))
            return JobRef(f"judge-{a.round}", 30)

        @activity.defn(name="read_judge")
        async def read_judge(a: JudgeInput) -> JudgeOutcome:
            self.calls.append(("read_judge", a))
            return JudgeOutcome("approve", "approve", 0.9, "fine", "as-1", 0.5)

        @activity.defn(name="observe_pr")
        async def observe(a: ObserveInput) -> PrSnapshot:
            self.calls.append(("observe", a.pr))
            if self.observe_fatal:
                raise ApplicationError("PR is gone", non_retryable=True)
            if self.observe_failures:
                self.observe_failures -= 1
                raise ApplicationError("github 502")
            s = self.snaps.pop(0) if len(self.snaps) > 1 else self.snaps[0]
            if decide(s, a.handled, a.revisions, a.max_revisions, a.escalated)[0] == WAIT:  # as the real one does
                raise ApplicationError("nothing to do yet")
            return s

        @activity.defn(name="merge_pr")
        async def merge(a: MergeInput) -> MergeResult:
            self.calls.append(("merge", a))
            return MergeResult(self.merge_ok, "merged" if self.merge_ok else "405 not mergeable")

        @activity.defn(name="report_failure")
        async def report(a: FailureInput) -> None:
            self.calls.append(("report_failure", a))
            if self.report_failures:
                self.report_failures -= 1
                raise ApplicationError("github 502")
            self.reported += 1

        return [
            set_stage,
            comment,
            find_pr,
            prepare,
            submit,
            publish,
            observe,
            merge,
            report,
            prepare_judge,
            submit_judge,
            read_judge,
        ]

    def await_act(self):
        @activity.defn(name="await_agent")
        async def await_agent(a: AwaitInput) -> JobOutcome:
            self.calls.append(("await", a.job_id))
            self.await_issues.append(a.issue)
            if self.await_failures:
                self.await_failures -= 1
                raise ApplicationError("worker died mid-await")
            if a.job_id.startswith("judge-"):
                if self.judge_gate is not None:
                    await self.judge_gate.wait()
                return JobOutcome(a.job_id, self.judge_state, 0 if self.judge_state == "DONE" else 1)
            if self.cut_offs:  # Claude Code ended this agent's session
                self.cut_offs -= 1
                return JobOutcome(a.job_id, "EXIT", 1, "Not logged in · Please run /login")
            return JobOutcome(a.job_id, self.job_state, self.exit_code, exit_reason=self.exit_reason)

        return [await_agent]

    def names(self):
        return [c[0] for c in self.calls]

    def of(self, name):
        return [c[1] for c in self.calls if c[0] == name]


async def start(env, m, inp=None, runner=None):
    tq = f"tq-{uuid.uuid4()}"
    kw = {"workflow_runner": runner} if runner else {}
    main = Worker(env.client, task_queue=tq, workflows=[IssueWorkflow], activities=m.acts(), **kw)
    waits = Worker(env.client, task_queue=tq + "-await", activities=m.await_act())
    async with main, waits:
        h = await env.client.start_workflow(
            IssueWorkflow.execute, inp or IssueInput(7), id=f"wf-{uuid.uuid4()}", task_queue=tq
        )
        return await h.result(), h


async def until(cond, timeout=10.0):
    for _ in range(int(timeout / 0.02)):
        if cond():
            return
        await asyncio.sleep(0.02)
    raise AssertionError("timed out")


async def run(env, m, inp=None, runner=None):
    return (await start(env, m, inp, runner))[0]


async def test_issue_to_merge(env):
    m = Mocks([snap(), snap(approved=True, checks="success")])
    assert await run(env, m) == "merged"
    assert m.of("set_stage") == ["working", "review", "done"]
    assert [r.round for r in m.of("prepare")] == [1] and m.of("prepare")[0].pr is None
    assert m.of("merge")[0].sha == "h1" and m.names().count("observe") == 2
    assert any("job-1" in c.body and c.number == 7 for c in m.of("comment"))


async def test_a_round_whose_job_is_refused_a_host_slot_asks_again_after_five_minutes_then_less_often(env):
    """Spec host-slots §5.3: a snippet job that finds a host full is not submitted, and its round asks again
    after five minutes, then after twice as long each time up to twenty: a wait of weeks stays within the
    round's history. The wait that follows names the issue, whose slots it frees when the job has ended."""
    m = Mocks([snap(), snap(approved=True, checks="success")], slot_waits=4)
    result, h = await start(env, m)
    assert result == "merged" and len(m.of("submit")) == 5 and m.of("await") == ["job-1"]
    assert m.await_issues == [7] and "report_failure" not in m.names()
    timers = [
        event.timer_started_event_attributes.start_to_fire_timeout.seconds
        for event in (await h.fetch_history()).events
        if event.event_type == EventType.EVENT_TYPE_TIMER_STARTED
    ]
    assert timers[:4] == [300, 600, 1200, 1200]


async def test_a_round_told_that_a_slot_was_freed_asks_again_at_once(env):
    """Spec host-slots §5.3, the check of 2026-12-19: a snippet round that came first on a host slept until
    its next try, and a free slot went to nobody for up to five minutes. buffer-api tells the round, and the
    round asks again then; a wake that arrives while its ask is still under way counts too."""
    m = Mocks([snap(), snap(approved=True, checks="success")], slot_waits=1)
    tq = f"tq-{uuid.uuid4()}"
    main = Worker(env.client, task_queue=tq, workflows=[IssueWorkflow], activities=m.acts())
    waits = Worker(env.client, task_queue=tq + "-await", activities=m.await_act())
    async with main, waits:
        h = await env.client.start_workflow(
            IssueWorkflow.execute, IssueInput(7), id=f"wf-{uuid.uuid4()}", task_queue=tq
        )
        await until(lambda: m.of("submit"))  # the first ask was refused; no time is skipped while the test looks
        await h.signal("slot_freed")
        await until(lambda: len(m.of("submit")) == 2)
        assert await h.result() == "merged"


async def test_existing_pr_is_resumed_not_redone(env):
    m = Mocks([snap(approved=True)], existing_pr=9)
    assert await run(env, m) == "merged"
    assert "prepare" not in m.names() and m.of("observe") == [9]


async def test_no_commits_reports_failure(env):
    m = Mocks([snap()], publish_pr=None)
    assert await run(env, m) == "failed"
    f = m.of("report_failure")[0]
    assert "no commits" in f.error and f.workspace.dir == "/w/round-1" and "observe" not in m.names()


async def test_a_first_round_that_answers_nothing_needs_changing_ends_answered_not_failed(env):
    m = Mocks([snap()], publish_pr=None, no_change="i7-e1:t1#1")
    assert await run(env, m) == "answered"
    assert m.of("set_stage")[-1] == "answered"
    assert not m.of("report_failure") and "observe" not in m.names()


async def test_an_agent_cut_off_by_its_login_runs_the_round_once_more(env):
    """Incident 2026-11-17 (snippets #95): the login lapsed under a revision agent six minutes into its work; the
    job ended with no commits, and the issue stopped as `needs-human` over "Refusing to create empty bundle"."""
    m = Mocks([snap(), snap(approved=True, checks="success")], cut_offs=1)
    assert await run(env, m) == "merged"
    assert [r.round for r in m.of("prepare")] == [1, 2] and "report_failure" not in m.names()
    assert any("Not logged in" in c.body and "runs once more" in c.body for c in m.of("comment"))
    m = Mocks([snap()], cut_offs=2)  # cut off again: that is a stop, and it says why
    assert await run(env, m) == "failed"
    assert [r.round for r in m.of("prepare")] == [1, 2] and "Not logged in" in m.of("report_failure")[0].error


async def test_failed_job_reports_and_does_not_publish(env):
    m = Mocks([snap()], job_state="EXIT", exit_code=1)
    assert await run(env, m) == "failed"
    f = m.of("report_failure")[0]
    assert "job-1" in f.error and "EXIT" in f.error and f.workspace.dir == "/w/round-1"
    assert "publish" not in m.names()


async def test_a_job_lsf_ended_is_reported_with_lsfs_reason(env):
    # zenodo-10652021, 2026-12-11: two agent jobs hit the run limit and the issue said only "exit 141"
    killed = "TERM_RUNLIMIT: job killed after reaching LSF run time limit"
    m = Mocks([snap()], job_state="EXIT", exit_code=141, exit_reason=killed)
    assert await run(env, m) == "failed"
    assert m.of("report_failure")[0].error == f"agent job job-1 ended EXIT (exit 141; LSF: {killed})"


async def test_worker_death_mid_await_does_not_resubmit(env):
    m = Mocks([snap(state="merged")], await_failures=1)
    assert await run(env, m) == "merged"
    assert m.names().count("submit") == 1 and m.names().count("await") == 2


async def test_feedback_revised_once(env):
    fb = Feedback("review-1", "rename foo")
    m = Mocks([snap(feedback=[fb]), snap(sha="h2", feedback=[fb]), snap(sha="h2", approved=True)])
    assert await run(env, m) == "merged"
    rounds = m.of("prepare")
    assert [r.round for r in rounds] == [1, 2]
    assert rounds[1].feedback == "rename foo" and rounds[1].pr == 5
    assert m.of("publish")[1].feedback_id == "review-1" and m.of("merge")[0].sha == "h2"


async def test_revision_limit_escalates_and_the_requesters_approval_merges(env):
    """`_snapshot` drops a request its author withdrew by approving, so the approving snapshot carries none."""
    f1, f2 = Feedback("review-1", "a"), Feedback("comment-2", "b")
    m = Mocks([snap(feedback=[f1]), snap(feedback=[f1, f2]), snap(approved=True)])
    assert await run(env, m, IssueInput(7, max_revisions=1)) == "merged"
    assert len(m.of("prepare")) == 2
    assert any("revision limit" in c.body for c in m.of("comment"))


async def test_escalation_is_raised_once_then_waits(env):
    """The issue is labelled needs-human with the comment: whoever follows it by its label (a dataset's round
    waiting for a new head) learns that none is coming."""
    f1, f2 = Feedback("review-1", "a"), Feedback("comment-2", "b")
    stuck = snap(feedback=[f1, f2])
    m = Mocks([snap(feedback=[f1]), stuck, stuck, stuck, snap(approved=True)])
    assert await run(env, m, IssueInput(7, max_revisions=1)) == "merged"
    assert m.names().count("observe") == 5
    assert sum("revision limit" in c.body for c in m.of("comment")) == 1
    assert m.of("set_stage")[-2:] == ["needs-human", "done"] and m.of("set_stage").count("needs-human") == 1


async def test_an_outsiders_pending_request_blocks_the_merge_at_the_limit(env):
    """An escalation leaves the PR in a human's hands (the workflow keeps watching); closing it ends the run."""
    f1, f2 = Feedback("review-1", "a", "alice"), Feedback("review-2", "b", "admin")
    m = Mocks([snap(feedback=[f1]), snap(feedback=[f1, f2], approved=True), snap(state="closed")])
    assert await run(env, m, IssueInput(7, max_revisions=1)) == "closed"
    assert any("unaddressed change requests" in c.body for c in m.of("comment")) and "merge" not in m.names()


async def test_closed_pr_stops(env):
    m = Mocks([snap(state="closed")])
    assert await run(env, m) == "closed"
    assert m.of("set_stage")[-1] is None and "merge" not in m.names()


async def test_merge_failure_comments_then_external_merge_finishes(env):
    """A merge that fails (conflicts) is retried at every look, and the issue is labelled needs-human once."""
    m = Mocks([snap(approved=True), snap(approved=True), snap(state="merged")], merge_ok=False)
    assert await run(env, m) == "merged"
    assert any("merging failed" in c.body for c in m.of("comment")) and len(m.of("merge")) == 2
    assert m.of("set_stage").count("needs-human") == 1


async def test_continue_as_new_keeps_handled_feedback(env, monkeypatch):
    monkeypatch.setattr(workflows, "MAX_POLLS_PER_EXECUTION", 1)
    fb = Feedback("review-1", "x")
    m = Mocks([snap(feedback=[fb])] + [snap(sha="h2", feedback=[fb])] * 3 + [snap(sha="h2", approved=True)])
    assert await run(env, m, runner=UnsandboxedWorkflowRunner()) == "merged"
    assert len(m.of("prepare")) == 2


HISTORY = Path(__file__).parent / "fixtures" / "autodev_issue_history.json"


def _scrub(obj):
    """Drop worker/client identities (pid@hostname) from a recorded history."""
    if isinstance(obj, dict):
        return {k: "test" if k == "identity" else _scrub(v) for k, v in obj.items()}
    return [_scrub(v) for v in obj] if isinstance(obj, list) else obj


async def test_replay_recorded_history(env):
    """A run recorded with an earlier IssueWorkflow (round 1, a revision round, merge) must replay on today's.
    This fails when a change to workflow code alters the commands it issues, which breaks in-flight runs. If the
    change is intentional, guard it with workflow.patched() (or Worker Versioning) and give the new path a replay
    test and a fixture of its own. Its fixture was recorded with the command below and is never recorded again
    (docs/development.md):
    AUTODEV_RECORD_HISTORY=1 pixi run pytest tests/test_autodev_workflows.py::test_replay_recorded_history"""
    if os.environ.get("AUTODEV_RECORD_HISTORY"):
        fb = Feedback("review-1", "rename foo")
        _, h = await start(
            env,
            Mocks(
                [snap(feedback=[fb]), snap(sha="h2", feedback=[fb]), snap(sha="h2", approved=True, checks="success")]
            ),
        )
        HISTORY.parent.mkdir(exist_ok=True)
        HISTORY.write_text(json.dumps(_scrub((await h.fetch_history()).to_json_dict()), indent=1) + "\n")
    history = WorkflowHistory.from_json("autodev-recorded", HISTORY.read_text())
    await Replayer(workflows=[IssueWorkflow]).replay_workflow(history)


async def test_transient_observe_failures_do_not_fail_the_workflow(env):
    m = Mocks([snap(approved=True)], observe_failures=8)
    assert await run(env, m) == "merged"
    assert m.names().count("observe") == 9


async def test_report_failure_survives_transient_errors(env):
    m = Mocks([snap()], job_state="EXIT", exit_code=1, report_failures=7)
    assert await run(env, m) == "failed"
    assert m.names().count("report_failure") == 8 and m.reported == 1


async def test_failure_after_publish_has_no_stale_log_tail(env):
    """The round's logs belong to the round; a later observe/merge failure must not attach them."""
    m = Mocks([snap()], observe_fatal=True)
    assert await run(env, m) == "failed"
    f = m.of("report_failure")[0]
    assert "PR is gone" in f.error and f.workspace is None


@pytest.mark.parametrize("key", ["../../etc", "C0FFEE01", "c0ffee0"])
async def test_bad_key_is_replaced_by_run_id(env, key):
    """The key names directories; one sent by a hand-started workflow must not reach the activities."""
    m = Mocks([snap(state="merged")])
    assert await run(env, m, IssueInput(7, key=key)) == "merged"
    used = m.of("prepare")[0].key
    assert re.fullmatch(r"[0-9a-f]{8}", used) and m.of("submit")[0].key == used


# --- the review judge in shadow (spec autonomous-gates §9) -----------------------------------------------------


async def test_review_judge_in_shadow_runs_beside_the_watch_and_never_holds_a_merge(env):
    import asyncio

    gate = asyncio.Event()
    m = Mocks([snap(approved=True)], judge=True, judge_gate=gate)
    tq = f"tq-{uuid.uuid4()}"
    async with (
        Worker(env.client, task_queue=tq, workflows=[IssueWorkflow], activities=m.acts()),
        Worker(env.client, task_queue=tq + "-await", activities=m.await_act()),
    ):
        h = await env.client.start_workflow(
            IssueWorkflow.execute, IssueInput(7), id=f"wf-{uuid.uuid4()}", task_queue=tq
        )
        for _ in range(500):  # the PR is approved and merged while the judge's job is still running
            if "merge" in m.names():
                break
            await asyncio.sleep(0.02)
        assert "merge" in m.names() and "read_judge" not in m.names() and "submit_judge" in m.names()
        gate.set()
        assert await h.result() == "merged"
    names = m.names()
    assert (
        names.index("publish") < names.index("prepare_judge") < names.index("submit_judge") < names.index("read_judge")
    )
    (prepared,) = m.of("prepare_judge")
    assert (prepared.pr, prepared.head_sha, prepared.workspace.dir) == (5, "h1", "/w/round-1")
    assert "judge-1" in m.of("await") and not [c for c in m.of("comment") if "judge" in c.marker]


async def test_review_judge_off_runs_nothing_after_publish(env):
    m = Mocks([snap(approved=True)])
    assert await run(env, m) == "merged"
    assert "prepare_judge" in m.names() and "submit_judge" not in m.names() and "read_judge" not in m.names()


async def test_review_judge_failure_is_a_comment_not_a_stop(env):
    m = Mocks([snap(approved=True)], judge=True, judge_state="EXIT")
    assert await run(env, m) == "merged"
    assert "read_judge" in m.names()  # the failure is an escalate on record
    (note,) = [c for c in m.of("comment") if c.marker == "judge-failed h1"]
    assert note.number == 5 and note.body.startswith("The review judge's job judge-1 ended EXIT (exit 1); its verdict")
