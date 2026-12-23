"""MiaBuffer on Temporal's time-skipping server with every activity mocked, the poller, and a replay test."""

import asyncio
import contextlib
import json
import os
import uuid
from dataclasses import replace
from datetime import datetime, timedelta
from pathlib import Path

import pytest
from temporal_helpers import Held, settled
from temporalio import activity
from temporalio.api.enums.v1 import EventType
from temporalio.client import WorkflowFailureError, WorkflowHistory
from temporalio.exceptions import ApplicationError, CancelledError
from temporalio.service import RPCError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Replayer, UnsandboxedWorkflowRunner, Worker

from mia_buffers import workflows
from mia_buffers.models import (
    BindingInfo,
    BoardAssessed,
    BufferPins,
    BufferState,
    DatasetIssue,
    DatasetPlan,
    DatasetStatus,
    DegradedSignal,
    DropResult,
    PlanResult,
    PrepOutcome,
    PrepPins,
    PrepState,
    QuotaCheck,
    RegisterResult,
    RevokedArtifacts,
    RevokedSignal,
    SourcingLimits,
    StagedSummary,
    StageJobArgs,
    StageResult,
    job_key,
)
from mia_buffers.workflows import BUSY, NO_KEEP, MiaBuffer
from mia_data.models import JobDone, LabelEvent, LockTaken, Reservation

PINS = BufferPins("s" * 64, "c" * 40, "h" * 40, "d" * 64, root="o/buffers#7")
PLAN = PlanResult(
    True,
    [],
    [
        DatasetPlan("u937", "confocal", 0.6, False, {"z": 1.0, "y": 45.0718, "x": 45.0718}),
        DatasetPlan("bcss", "histology-WSI", 0.4, True),
    ],
    10,
    levels=[1, 2, 4],
    patch=256,
)
ONE_GROUP = PlanResult(
    True,
    [],
    [DatasetPlan("a", "TEM", 0.5, False), DatasetPlan("b", "TEM", 0.5, True)],
    10,
    min_fraction=0.5,
    levels=[1, 2, 4],
    patch=256,
)


@pytest.fixture
async def env():
    """One time-skipping server per test. Terminating a workflow with a task or activity still scheduled leaks a
    time-skipping lock on the test server (nothing releases it), and every later env.sleep on that server hangs
    past the client's 30 s RPC deadline; on a slow runner `started()`'s terminate does that often enough."""
    e = await WorkflowEnvironment.start_time_skipping()
    yield e
    await e.shutdown()


@pytest.fixture
async def recorder():
    """The server a replay test records its history on, started only when MIA_BUFFERS_RECORD_HISTORY asks for a
    recording: replaying a recorded history needs none."""
    if not os.environ.get("MIA_BUFFERS_RECORD_HISTORY"):
        yield None
        return
    e = await WorkflowEnvironment.start_time_skipping()
    yield e
    await e.shutdown()


def ev(kind, eid, at="2026-01-01T00:00:00Z"):
    return LabelEvent(kind, eid, "alice", at)


def shift(iso, seconds):
    return (datetime.fromisoformat(iso) + timedelta(seconds=seconds)).isoformat()


class Mocks(Held):
    def __init__(
        self,
        plan=PLAN,
        bindings=None,
        stage=None,
        drops=None,
        states=None,
        refuse=None,
        gate=None,
        gate_on="",
        gates=None,
        unbound=(),
        nudges=None,
        locks=None,
        quotas=None,
        limits=None,
        release_gates=None,
        raw_ready=None,
        quota_after=None,
        lock_first=None,
        missing=None,
        paused=False,
        reservations=None,
        assess_refused=None,
        revoke_targets_answer=None,
        submit_error=None,
        submit_gate=None,
        retire_gate=None,
        short=None,
        live=None,
        kill_error=None,
        lost=None,
        rooms=None,
    ):
        self.rooms = rooms  # slot_room's answers in turn (the last repeats); default: one free under every name
        self.looked: list[dict[str, list[str]]] = []  # each slot_room's reservations, with the hosts each waits for
        self.left: list[tuple[str, list[str]]] = []  # each slot_room's (renew, gone)
        self.asked: list[tuple[str, list[str] | None, str]] = []  # (key, hosts, workspace) of each reserve
        self.lost = lost or {}  # record → whether register_dataset finds its lock lost, in turn (the last repeats)
        self.register_locks: list[list[str] | None] = []  # the lock each register_dataset was given
        self.live = live or []  # the buffers the registry still holds for the issue, beside the round's own
        self.kill_error = kill_error  # a message: every kill_job raises it, non-retryable
        self.submit_gate = submit_gate  # an asyncio.Event: every submit waits for it, as a slow bsub would
        self.retire_gate = retire_gate  # an asyncio.Event: retire_buffer waits for it, as a large archive would
        self.short = short or {}  # record → what register_dataset says came up short of the plan
        self.calls: list[tuple[str, tuple]] = []
        self.plan, self.bindings, self.stage = plan, bindings or {}, stage or {}
        self.drops, self.states, self.refuse = drops or {}, states or {}, refuse or {}
        self.gate, self.gate_on = gate, gate_on
        self.gates = gates or {}  # record -> the asyncio.Event its stage job waits for
        self.unbound, self.bound = set(unbound), set()  # records without a binding until added to `bound`
        self.nudges = nudges or {}  # record -> DatasetIssue
        # record -> answers in turn (the last one repeats): take_lock, check_quota
        self.locks, self.quotas = locks or {}, quotas or {}
        self.limits = limits or SourcingLimits(2, 120, "http://svc:8765")
        self.release_gates = release_gates or {}  # record -> asyncio.Event its release_lock waits for
        self.raw_ready = raw_ready or {}  # record -> raw_ready's answer; default True
        self.board: list[tuple[str, str]] = []  # (record, status) as mark_dataset received them
        self.quota_after = quota_after or {}  # record -> the record whose stage must be submitted before its quota
        self.lock_first = lock_first or {}  # record -> the record whose lock must be tried before its quota
        self.missing = missing  # missing_records' answers in turn (the last repeats); default: every pool record
        # job kind, or a job's workspace name (`stage-<record>`) -> Reservation (default ok)
        self.paused, self.reservations = paused, reservations or {}
        self.assess_refused = assess_refused or {}  # record -> the policy's reason at the gate approve
        self.revoke_targets_answer = revoke_targets_answer or []  # the records a buffer:revoke names
        self.submit_error = submit_error  # a message: every stage submit raises it, non-retryable

    def acts(self):
        rec = lambda name, *a: self.calls.append((name, a))  # noqa: E731

        @activity.defn(name="admit")
        async def admit(issue: int, event_id: str) -> BufferPins:
            rec("admit", event_id)
            return PINS

        @activity.defn(name="plan")
        async def plan(issue: int, round_id: str, pins: BufferPins) -> PlanResult:
            rec("plan", round_id)
            return self.plan

        @activity.defn(name="limits")
        async def limits() -> SourcingLimits:
            rec("limits")
            return self.limits

        @activity.defn(name="set_stage")
        async def set_stage(
            issue: int, stage: str, state: BufferState | None = None, detail: str = "", extra: str = ""
        ) -> None:
            if state and state.pass_stage:  # the write carries the open pass's result (spec job-records §3.6)
                rec("result", state.pass_stage, state.result, stage, list(state.pass_jobs))
            rec("set_stage", stage, detail, extra)

        @activity.defn(name="stage_result")
        async def stage_result(issue: int, state: BufferState) -> None:
            rec("result", state.pass_stage, state.result, None, list(state.pass_jobs))

        @activity.defn(name="comment")
        async def comment(issue: int, body: str, marker: str, jobs: list[str] | None = None) -> str | None:
            rec("comment", body, marker, *([jobs] if jobs else []))
            return None

        @activity.defn(name="comment_plan")
        async def comment_plan(issue: int, round_id: str, dropped: dict[str, str] | None = None) -> None:
            rec("comment_plan", round_id, dropped)

        @activity.defn(name="nudge_dataset")
        async def nudge_dataset(round_id: str, record: str) -> DatasetIssue:
            rec("nudge_dataset", record)
            return self.nudges.get(record, DatasetIssue(5, "new", True, folder=f"lm-{record}"))

        @activity.defn(name="comment_drop")
        async def comment_drop(issue: int, round_id: str, record: str, missing: list[str]) -> None:
            rec("comment_drop", record, missing)

        @activity.defn(name="refuse_label")
        async def refuse_label(issue: int, label: str, reason: str, event_id: str) -> None:
            rec("refuse_label", label, reason, event_id)

        @activity.defn(name="read_binding")
        async def read_binding(round_id: str, record: str) -> BindingInfo:
            rec("read_binding", record)
            if record in self.unbound and record not in self.bound:
                return BindingInfo(False, errors=[f"no prepared dataset at /s/{record}: the dataset is not at `done`"])
            manual = next(d.manual for d in self.plan.pool if d.record == record)
            default = (
                BindingInfo(True, f"/s/{record}.yaml", "bh", [], [[f"manual://{record}/a.zip", "a.zip"]])
                if manual
                else BindingInfo(True, f"/s/{record}.yaml", "bh", ["zenodo.org"])
            )
            return turn(self.bindings, record, default)

        @activity.defn(name="prepare_stage")
        async def prepare_stage(issue: int, round_id: str, record: str, rebuild: int = 0) -> str:
            rec("prepare_stage", record, *([rebuild] if rebuild else []))
            return f"/w/{round_id}/stage-{record}" + (f"-r{rebuild}" if rebuild else "")

        @activity.defn(name="submit")
        async def submit(key: str, args: StageJobArgs) -> str:
            rec("submit", key, args)
            if self.submit_error:
                raise ApplicationError(self.submit_error, non_retryable=True)
            if self.submit_gate:
                await self.hold(self.submit_gate)
            return f"job-{key}"

        @activity.defn(name="read_stage")
        async def read_stage(round_id: str, record: str, rebuild: int = 0) -> StageResult:
            rec("read_stage", record, *([rebuild] if rebuild else []))
            return self.stage.get(record, StageResult(True, 1))

        @activity.defn(name="verify_drop")
        async def verify_drop(round_id: str, record: str) -> DropResult:
            rec("verify_drop", record)
            queue = self.drops.get(record)
            return queue.pop(0) if queue else DropResult(True, ["a.zip"])

        @activity.defn(name="create_buffer")
        async def create_buffer(round_id: str, buffer_id: str) -> None:
            rec("create_buffer", buffer_id)

        @activity.defn(name="register_dataset")
        async def register_dataset(
            round_id: str, record: str, buffer_id: str, lock: list[str] | None = None
        ) -> RegisterResult:
            rec("register_dataset", record, buffer_id)
            self.register_locks.append(lock)
            if lock and turn(self.lost, record, False):
                return RegisterResult(lost=True)
            if self.refuse.get(record) == "__raise__":
                raise ApplicationError("boom: buffer-api answered 502 with an HTML page", non_retryable=True)
            if record in self.refuse:
                return RegisterResult(refused={f"{record}/v0.zarr": self.refuse[record]})
            return RegisterResult([f"{record}/v0.zarr"], short=self.short.get(record, ""))

        @activity.defn(name="assess_board")
        async def assess_board(issue: int, round_id: str, buffer_id: str, verdict: str, by: str) -> BoardAssessed:
            rec("assess_board", buffer_id, verdict, by)
            return BoardAssessed(["as-1"], dict(self.assess_refused))

        @activity.defn(name="unregister_volumes")
        async def unregister_volumes(buffer_id: str, record: str) -> list[str]:
            rec("unregister_volumes", buffer_id, record)
            return [f"{record}/v0.zarr"]

        @activity.defn(name="revoke_targets")
        async def revoke_targets(issue: int, actor: str, until: str) -> list[str]:
            rec("revoke_targets", actor, until)
            return list(self.revoke_targets_answer)

        @activity.defn(name="revoke_artifacts")
        async def revoke_artifacts(
            round_id: str, buffer_id: str, records: list[str], by: str, summary: str
        ) -> RevokedArtifacts:
            rec("revoke_artifacts", buffer_id, list(records), by)
            return RevokedArtifacts(["as-r"], [f"{record}/v0.zarr" for record in records], list(records))

        return [
            admit,
            plan,
            limits,
            set_stage,
            stage_result,
            comment,
            comment_plan,
            nudge_dataset,
            comment_drop,
            refuse_label,
            read_binding,
            prepare_stage,
            submit,
            read_stage,
            verify_drop,
            create_buffer,
            register_dataset,
            assess_board,
            unregister_volumes,
            revoke_targets,
            revoke_artifacts,
            *self.cache_acts(),
        ]

    def cache_acts(self):
        rec = lambda name, *a: self.calls.append((name, a))  # noqa: E731

        @activity.defn(name="take_lock")
        async def take_lock(kind: str, key: str, owner: str, ttl_s: int) -> LockTaken:
            rec("take_lock", kind, key, owner, ttl_s)
            return turn(self.locks, key, LockTaken(True))

        @activity.defn(name="release_lock")
        async def release_lock(kind: str, key: str, owner: str) -> None:
            rec("release_lock", kind, key, owner)
            if gate := self.release_gates.get(key):
                await self.hold(gate)

        @activity.defn(name="check_quota")
        async def check_quota(round_id: str, record: str) -> QuotaCheck:
            if other := self.quota_after.get(record):  # the activities of two datasets race: fix their order
                while not any(args[1].record == other for args in self.of("submit")):
                    await asyncio.sleep(0.01)
            if other := self.lock_first.get(record):  # the same race, where the other record submits no stage
                while not any(args[1] == other for args in self.of("take_lock")):
                    await asyncio.sleep(0.01)
            rec("check_quota", record)
            return turn(self.quotas, record, QuotaCheck(True))

        @activity.defn(name="mark_asset")
        async def mark_asset(kind: str, key: str, fields: dict) -> None:
            rec("mark_asset", kind, key, fields)

        @activity.defn(name="mark_dataset")
        async def mark_dataset(buffer: str, record: str, status: str, reason: str = "", job: str | None = None) -> None:
            rec("mark_dataset", buffer, record, status, reason, job)
            self.board.append((record, status))

        @activity.defn(name="mark_board")
        async def mark_board(buffer: str, rows: list[list[str | None]]) -> None:
            rec("mark_board", buffer, [tuple(row) for row in rows])

        @activity.defn(name="buffer_event")
        async def buffer_event(buffer_id: str, kind: str, detail: str = "") -> None:
            rec("buffer_event", buffer_id, kind, detail)

        @activity.defn(name="staged_summary")
        async def staged_summary(buffer_id: str) -> StagedSummary:
            rec("staged_summary", buffer_id)
            return StagedSummary(servable={"train": 1}, bytes=1000)

        @activity.defn(name="retire_buffer")
        async def retire_buffer(round_id: str, buffer_id: str) -> dict:
            rec("retire_buffer", buffer_id)
            if self.retire_gate:
                await self.hold(self.retire_gate)
            return {"refs": 2, "draws": 5, "archive": f"/state/archive/{buffer_id}.draws.jsonl.gz"}

        @activity.defn(name="missing_records")
        async def missing_records(buffer_id: str) -> list[str]:
            rec("missing_records", buffer_id)
            if self.missing is None:
                return [d.record for d in self.plan.pool]
            return self.missing.pop(0) if len(self.missing) > 1 else self.missing[0]

        @activity.defn(name="paused")
        async def paused() -> bool:
            rec("paused")
            return turn({"p": self.paused}, "p", False)  # a list: answers in turn, the last repeats

        @activity.defn(name="reserve")
        async def reserve(
            root: str, reservation_id: str, kind: str, usd: float, hosts: list[str] | None = None, workspace: str = ""
        ) -> Reservation:
            rec("reserve", root, reservation_id, kind, usd)
            self.asked.append((reservation_id, hosts, workspace))
            named = turn(self.reservations, Path(workspace).name, None)  # a job's own answers, before its kind's
            return named or turn(self.reservations, kind, Reservation(True))

        @activity.defn(name="slot_room")
        async def slot_room(
            root: str,
            names: list[str],
            waiting: dict[str, list[str]] | None = None,
            renew: str = "",
            gone: list[str] | None = None,
        ) -> dict[str, int]:
            rec("slot_room", names)
            self.looked.append(waiting or {})
            self.left.append((renew, gone or []))
            return turn({"rooms": self.rooms}, "rooms", None) or dict.fromkeys(names, 1)

        @activity.defn(name="settle")
        async def settle(root: str, reservation_id: str, usd: float | None = None, fetched_bytes: int = 0) -> None:
            rec("settle", root, reservation_id, usd, fetched_bytes)

        @activity.defn(name="raw_ready")
        async def raw_ready(round_id: str, record: str) -> bool:
            rec("raw_ready", record)
            return self.raw_ready.get(record, True)

        @activity.defn(name="kill_job")
        async def kill_job(job_id: str) -> None:
            rec("kill_job", job_id)
            if self.kill_error:
                raise ApplicationError(self.kill_error, non_retryable=True)

        @activity.defn(name="live_buffers")
        async def live_buffers(issue: int) -> list[str]:
            rec("live_buffers", issue)
            return [buffer for buffer in self.live if (buffer,) not in self.of("retire_buffer")]

        return [
            live_buffers,
            take_lock,
            release_lock,
            check_quota,
            mark_asset,
            mark_dataset,
            mark_board,
            staged_summary,
            buffer_event,
            retire_buffer,
            raw_ready,
            missing_records,
            paused,
            reserve,
            slot_room,
            settle,
            kill_job,
        ]

    def await_act(self):
        @activity.defn(name="await_job")
        async def await_job(job_id: str, ws: str, lock: list[str] | None = None) -> JobDone:
            self.calls.append(("await", (job_id, ws, lock)))
            if self.gate and self.gate_on in ws:
                await self.hold(self.gate)
            if held := self.gates.get(ws.rsplit("/stage-", 1)[-1]):
                await self.hold(held)
            state, code = self.states.get(ws.rsplit("/", 1)[1], ("DONE", 0))  # by stage-<record>
            return JobDone(job_id, state, code)

        return [await_job]

    def names(self):
        return [c[0] for c in self.calls]

    def of(self, name):
        return [c[1] for c in self.calls if c[0] == name]

    @property
    def stages(self):
        return [a[0] for a in self.of("set_stage")]


def turn(answers, record, default):
    """The next of a record's queued answers (a list; its last one repeats), the one answer, or `default`."""
    queued = answers.get(record, default)
    if not isinstance(queued, list):
        return queued
    return queued.pop(0) if len(queued) > 1 else queued[0]


async def until(cond, timeout=10.0, m=None):
    for _ in range(int(timeout / 0.02)):
        if cond():
            return
        await asyncio.sleep(0.02)
    raise AssertionError(f"timed out; calls so far: {m.calls if m else '?'}")


async def idle(h, m, stage):
    """Wait until set_stage(stage) ran and the workflow is blocked again."""
    await until(lambda: m.stages[-1:] == [stage])
    for _ in range(500):
        if (await h.fetch_history()).events[-1].event_type in IDLE_EVENTS:
            return
        await asyncio.sleep(0.02)
    raise AssertionError("workflow never went idle")


# a completed workflow task ends the history, or a command of it that needs no answer: the search attribute upsert
# of a patch marker, a timer cancelled (the round's ticker)
IDLE_EVENTS = (
    EventType.EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
    EventType.EVENT_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES,
    EventType.EVENT_TYPE_TIMER_CANCELED,
)


@contextlib.asynccontextmanager
async def started(env, m, first=None, runner=None, signal="plan", state=None):
    """Start a round; `signal="plan"` starts a `plan` round, which waits at plan-review (spec §15: a `go` round
    skips it and stops at the staged gate only). `state`: the state a run takes over, as after a rollover."""
    tq = f"tq-{uuid.uuid4()}"
    kw = {"workflow_runner": runner} if runner else {}
    async with (
        Worker(env.client, task_queue=tq, workflows=[MiaBuffer], activities=m.acts(), **kw),
        Worker(env.client, task_queue=tq + "-await", activities=m.await_act()),
    ):
        h0 = await env.client.start_workflow(
            MiaBuffer.run,
            state or BufferState(7),
            id=f"wf-{uuid.uuid4()}",
            task_queue=tq,
            start_signal=signal,
            start_signal_args=[first or ev(signal, "11")],
        )
        h = env.client.get_workflow_handle(h0.id)  # follows continue-as-new
        h.first_run_id = h0.result_run_id  # the run this call started; `run_id` is unset on such a handle
        try:
            yield h
        finally:
            await h.terminate()


async def approve(h, m, eid="12", dt=1):
    await idle(h, m, "plan-review")
    planned_at = (await h.query(MiaBuffer.status)).planned_at
    await h.signal(MiaBuffer.approve, ev("approve", eid, shift(planned_at, dt)))


async def approve_staged(h, m, eid="13", dt=1):
    """At the staged gate: an approve newer than the staged comment (spec §15)."""
    await idle(h, m, "staged")
    staged_at = (await h.query(MiaBuffer.status)).staged_at
    await h.signal(MiaBuffer.approve, ev("approve", eid, shift(staged_at, dt)))


READY_IDS = iter(range(130, 199))


async def ready(h, m, eid=None):
    """Through the staged gate to `serving` (a fresh approve event id each call)."""
    await approve_staged(h, m, eid or str(next(READY_IDS)))
    await idle(h, m, "serving")


async def still_serves(h, m, eid="90"):
    """The run is in its serving loop and has read every signal sent before: a `keep` that reaches it there is
    refused with what only that loop says."""
    await h.signal(MiaBuffer.keep, ev("keep", eid))
    await until(lambda: ("buffer:keep", NO_KEEP, eid) in m.of("refuse_label"), m=m)


def dataset(state, record):
    return next(d for d in state.datasets if d.record == record)


async def test_go_plan_approve_sourcing_ready(env):
    m = Mocks()
    async with started(env, m) as h:
        await approve(h, m)
        await until(lambda: m.of("register_dataset") and m.of("comment_drop"))
        await idle(h, m, "staged")  # the gate comes after both; on a slow runner it had not been set yet
        state = await h.query(MiaBuffer.status)
        assert dataset(state, "u937").status == "servable" and dataset(state, "bcss").status == "waiting-drop"
        assert m.stages == ["planning", "plan-review", "sourcing", "staged"]  # at the gate; bcss still waiting
        await h.signal(MiaBuffer.dropped, "bcss")
        await ready(h, m)
        state = await h.query(MiaBuffer.status)
    assert m.stages == ["planning", "plan-review", "sourcing", "staged", "serving"]
    assert m.of("create_buffer") == [("i7-e11",)] and state.buffer_id == "i7-e11" and state.ready
    assert sorted(a[0] for a in m.of("register_dataset")) == ["bcss", "u937"]
    assert [a[0] for a in m.of("comment_drop")] == ["bcss"] and m.of("verify_drop") == [("bcss",)]
    keys = sorted(a[0] for a in m.of("submit"))
    assert len(keys) == 2 and all(k.startswith("buf-7-i7-e11-stage-") for k in keys)
    args = m.of("submit")[0][1]
    assert (args.levels, args.patch, args.pins) == ([1, 2, 4], 256, PINS) and args.out == ""
    assert {a[1].record: a[1].voxel_size_nm for a in m.of("submit")} == {
        "u937": {"z": 1.0, "y": 45.0718, "x": 45.0718},
        "bcss": None,
    }
    assert {d.record: d.status for d in state.datasets} == {"u937": "servable", "bcss": "servable"}
    announced = m.of("set_stage")[-1]
    assert "BufferDataset(" in announced[2] and "i7-e11" in announced[2] and "http://svc:8765" in announced[2]
    assert not m.of("refuse_label")


async def test_lowered_fraction_no_longer_opens_ready_early(env):
    """Spec §15: no progressive ready. With min_fraction 0.5 and `a` servable, the gate still waits while `b`'s
    stage job runs; once quiet the round stops at `staged`, and the approve serves."""
    m = Mocks(plan=ONE_GROUP, gate=asyncio.Event(), gate_on="stage-b")
    async with started(env, m) as h:
        await approve(h, m)
        await h.signal(MiaBuffer.dropped, "b")
        await until(lambda: any("`a` is servable" in a[0] for a in m.of("comment")), m=m)
        await settled(h, m)
        state = await h.query(MiaBuffer.status)
        assert dataset(state, "b").status == "staging" and m.stages == ["planning", "plan-review", "sourcing"]
        m.gate.set()
        await ready(h, m)
        state = await h.query(MiaBuffer.status)
    assert m.stages == ["planning", "plan-review", "sourcing", "staged", "serving"]
    assert dataset(state, "b").status == "servable" and state.accepted == {"TEM": 1.0}


async def test_invalid_plan_is_stopped(env):
    m = Mocks(plan=PlanResult(False, ["patch.c all: channel counts differ"], [], 10))
    async with started(env, m) as h:
        await idle(h, m, "stopped")
    assert m.stages == ["planning", "stopped"] and m.of("comment_plan") == [("i7-e11", None)]
    assert "channel counts differ" in m.of("set_stage")[-1][1] and not m.of("create_buffer")


async def test_redelivered_go_is_ignored(env):
    m = Mocks()
    async with started(env, m) as h:
        await idle(h, m, "plan-review")
        await h.signal(MiaBuffer.plan, ev("plan", "11"))  # redelivered: ignored
        await h.signal(MiaBuffer.plan, ev("plan", "12"))  # a new plan: the spec was edited; plan again
        await until(lambda: len(m.of("admit")) == 2)
        await idle(h, m, "plan-review")
    assert m.of("admit") == [("11",), ("12",)] and not m.of("refuse_label")


async def test_stale_approve_is_refused(env):
    m = Mocks()
    async with started(env, m) as h:
        await approve(h, m, eid="12", dt=-60)
        await until(lambda: m.of("refuse_label"))
        await idle(h, m, "plan-review")
    ((label, reason, eid),) = m.of("refuse_label")
    assert (label, eid) == ("buffer:approve", "12") and "older" in reason and m.stages[-1] == "plan-review"


async def test_approve_outside_plan_review_is_refused(env):
    m = Mocks(plan=PlanResult(False, ["bad"], [], 1))
    async with started(env, m) as h:
        await idle(h, m, "stopped")
        await h.signal(MiaBuffer.approve, ev("approve", "12"))
        await until(lambda: m.of("refuse_label"))
    assert "plan-review" in m.of("refuse_label")[0][1]


async def test_go_while_sourcing_is_refused_busy(env):
    m = Mocks(plan=ONE_GROUP, gate=asyncio.Event(), gate_on="stage-a")
    async with started(env, m) as h:
        await approve(h, m)
        await until(lambda: m.of("await"))
        await h.signal(MiaBuffer.go, ev("go", "13"))  # "12" is the approve's event id: a reused id is a redelivery
        m.gate.set()
        await h.signal(MiaBuffer.dropped, "b")  # both datasets finish: the round reaches the gate; the go was busy
        await until(lambda: m.of("refuse_label"), m=m)
        await idle(h, m, "staged")  # leave the run quiescent: a terminate mid-task wedges the time-skipping server
    ((label, reason, eid),) = m.of("refuse_label")
    assert (label, eid) == ("buffer:go", "13") and "busy" in reason and len(m.of("admit")) == 1


async def test_stage_report_not_ok_fails_dataset_without_registering(env):
    only = PlanResult(True, [], [DatasetPlan("u937", "confocal", 1.0, False)], 1, levels=[1], patch=64)
    m = Mocks(plan=only, stage={"u937": StageResult(False, 0, ["raw 0: voxel size unknown"])})
    async with started(env, m) as h:
        await approve(h, m)
        await idle(h, m, "stopped")
        state = await h.query(MiaBuffer.status)
    assert not m.of("register_dataset") and dataset(state, "u937").status == "failed"
    assert "voxel size unknown" in dataset(state, "u937").reason
    assert "nothing to serve" in m.of("set_stage")[-1][1] and "u937" in m.of("set_stage")[-1][1]


async def test_job_exit_failure_fails_dataset_with_the_reports_errors(env):
    only = PlanResult(True, [], [DatasetPlan("u937", "confocal", 1.0, False)], 1, levels=[1], patch=64)
    report = StageResult(False, 0, ["host 'zenodo.org' is not allowed (requests: https://zenodo.org/a.zip)"])
    m = Mocks(plan=only, states={"stage-u937": ("EXIT", 1)}, stage={"u937": report})
    async with started(env, m) as h:
        await approve(h, m)
        await idle(h, m, "stopped")
        state = await h.query(MiaBuffer.status)
    reason = dataset(state, "u937").reason
    assert dataset(state, "u937").status == "failed" and "exited with code 1" in reason and "zenodo.org" in reason
    assert len(m.of("read_stage")) == 1 and not m.of("register_dataset")


async def test_drop_with_missing_files_keeps_waiting(env):
    only = PlanResult(True, [], [DatasetPlan("bcss", "histology-WSI", 1.0, True)], 1, levels=[1], patch=64)
    m = Mocks(plan=only, drops={"bcss": [DropResult(False, [], ["a.zip"]), DropResult(True, ["a.zip"])]})
    async with started(env, m) as h:
        await approve(h, m)
        await until(lambda: m.of("comment_drop"))
        await h.signal(MiaBuffer.dropped, "bcss")
        await until(lambda: len(m.of("comment_drop")) == 2)
        state = await h.query(MiaBuffer.status)
        assert dataset(state, "bcss").status == "waiting-drop" and m.of("comment_drop")[1] == ("bcss", ["a.zip"])
        await h.signal(MiaBuffer.dropped, "bcss")
        await ready(h, m)
    assert m.of("verify_drop") == [("bcss",), ("bcss",)] and m.stages[-1] == "serving"


# a real-time day limit of ~5 s (a long env.sleep on the shared time-skipping server can hang it)
SHORT_DAYS = 6e-5


async def test_timeout_without_ready_is_stopped(env):
    only = PlanResult(
        True, [], [DatasetPlan("bcss", "histology-WSI", 1.0, True)], 1, levels=[1], patch=64, timeout_days=SHORT_DAYS
    )
    m = Mocks(plan=only)
    async with started(env, m) as h:
        await approve(h, m)
        await until(lambda: m.of("comment_drop"))
        await idle(h, m, "stopped")
    detail = m.of("set_stage")[-1][1]
    assert "after 6e-05 days" in detail and "bcss" in detail and not m.of("verify_drop")


async def test_timeout_after_ready_changes_nothing(env):
    m = Mocks(plan=replace(ONE_GROUP, timeout_days=SHORT_DAYS))  # a and b share one group with min_fraction 0.5:
    async with started(env, m) as h:  # a alone makes the buffer ready
        await approve(h, m)
        await ready(h, m)
        await env.sleep(timedelta(seconds=SHORT_DAYS * 86400 + 1))  # b still waits for its drop past the day limit
        await settled(h, m)
        state = await h.query(MiaBuffer.status)
    assert m.stages == ["planning", "plan-review", "sourcing", "staged", "serving"] and state.ready
    assert dataset(state, "b").status == "waiting-drop" and not m.of("verify_drop")


async def test_rollover_in_plan_review_then_approve(env, monkeypatch):
    from temporalio import workflow

    monkeypatch.setattr(workflows, "_rollover_due", lambda: workflow.info().continued_run_id is None)  # once
    only = PlanResult(True, [], [DatasetPlan("u937", "confocal", 1.0, False)], 1, levels=[1], patch=64)
    m = Mocks(plan=only)
    async with started(env, m, runner=UnsandboxedWorkflowRunner()) as h:
        await until(lambda: m.stages[-1:] == ["plan-review"])
        for _ in range(500):
            if (await h.describe()).run_id != h.first_run_id:
                break
            await asyncio.sleep(0.02)
        await approve(h, m)
        await ready(h, m)
    assert (await h.describe()).run_id != h.first_run_id
    assert m.stages == ["planning", "plan-review", "sourcing", "staged", "serving"] and len(m.of("admit")) == 1


async def test_a_pyramid_staged_earlier_is_registered_without_a_stage_job(env):
    """read_binding found this binding's pyramid in the registry (an earlier round or buffer staged it): no
    workspace, no job; read_stage re-reads it and registration proceeds."""
    m = Mocks(bindings={"u937": BindingInfo(True, "/s/u937.yaml", "bh", ["zenodo.org"], staged=True)})
    async with started(env, m) as h:
        await approve(h, m)
        await until(lambda: m.of("comment_drop"))
        await h.signal(MiaBuffer.dropped, "bcss")
        await ready(h, m)
        state = await h.query(MiaBuffer.status)
    assert [a[0] for a in m.of("prepare_stage")] == ["bcss"] and [a[1].record for a in m.of("submit")] == ["bcss"]
    assert sorted(a[0] for a in m.of("read_stage")) == ["bcss", "u937"]
    assert dataset(state, "u937").status == "servable" and dataset(state, "u937").volumes == 1
    servable = [c[0] for c in m.of("comment") if c[1].endswith("u937 servable")]
    assert len(servable) == 1 and "staged earlier" in servable[0]


# --- the staged gate (spec §15) ---------------------------------------------------------

TWO_GROUPS = PlanResult(
    True, [], [DatasetPlan("a", "TEM", 0.5, False), DatasetPlan("b", "SEM", 0.5, False)], 1, levels=[1], patch=64
)
NOT_GATE_TEXT = "an approve counts only while the spec is at `plan-review` or `staged`"


def staged_comments(m):
    return [c for c in m.of("comment") if c[1].startswith("staged i7-e11")]


async def test_go_stages_then_waits_at_staged_and_approve_serves(env):
    """A `go` round skips the plan gate, sources, stops at `staged` with the board, and the approve serves it with
    no further job (spec §15)."""
    m = Mocks()
    async with started(env, m, signal="go") as h:
        await idle(h, m, "staged")  # opens as soon as nothing runs: u937 servable, bcss waiting for its drop
        staged = m.of("set_stage")[-1]
        assert m.stages == ["planning", "sourcing", "staged"]
        assert "`u937` | servable" in staged[2] and "approve to serve it as it is" in staged[1]
        await h.signal(MiaBuffer.dropped, "bcss")
        await until(lambda: any("`bcss` | servable" in c[0] for c in staged_comments(m)), m=m)  # the drop landed
        await idle(h, m, "staged")
        submits = len(m.of("submit"))
        await approve_staged(h, m)
        await idle(h, m, "serving")
        state = await h.query(MiaBuffer.status)
    assert m.stages == ["planning", "sourcing", "staged", "serving"] and state.ready
    assert state.accepted == {"confocal": 1.0, "histology-WSI": 1.0} and state.staged_at
    assert not m.of("buffer_event") and len(m.of("submit")) == submits  # `serving` is the stage write's event
    assert m.of("staged_summary") == [("i7-e11",)] * 2 and not m.of("refuse_label")  # the board, then the board again


async def test_partial_approve_sets_the_floor_and_a_rebuild_respects_it(env):
    """A short group is shown at the gate; the approve accepts it and records the fraction as the floor, so a later
    degraded rebuild of the other group is judged against what was accepted, not ready.min_fraction."""
    m = Mocks(plan=TWO_GROUPS, stage={"b": StageResult(False, 0, ["raw 0: voxel size unknown"])})
    async with started(env, m, signal="go") as h:
        await idle(h, m, "staged")
        assert "`SEM` 0/1 **below**" in m.of("set_stage")[-1][2]
        await approve_staged(h, m)
        await idle(h, m, "serving")
        state = await h.query(MiaBuffer.status)
        assert state.accepted == {"TEM": 1.0, "SEM": 0.0}
        assert "below ready.min_fraction 1: SEM 0/1, approved" in m.of("set_stage")[-1][2]
        await h.signal(MiaBuffer.degraded, DegradedSignal(["a"], "pyramid missing", "i7-e11"))
        await until(lambda: any(c[0] == "rebuilt 1 dataset" for c in m.of("comment")), m=m)
        state = await h.query(MiaBuffer.status)
    assert state.stage == "serving" and "stopped" not in m.stages and dataset(state, "a").rebuilds == 1


async def test_auto_approve_full_set_reaches_ready_without_a_label(env):
    m = Mocks(plan=replace(ONLY_U937, auto_approve=True))
    async with started(env, m, signal="go") as h:
        await idle(h, m, "serving")
        state = await h.query(MiaBuffer.status)
    assert m.stages == ["planning", "sourcing", "staged", "serving"] and state.accepted == {"confocal": 1.0}
    assert not m.of("buffer_event")


async def test_auto_approve_short_set_waits_at_staged(env):
    m = Mocks(plan=replace(TWO_GROUPS, auto_approve=True), stage={"b": StageResult(False, 0, ["bad"])})
    async with started(env, m, signal="go") as h:
        await idle(h, m, "staged")
        await settled(h, m)
    assert m.stages == ["planning", "sourcing", "staged"] and not m.of("buffer_event")


async def test_auto_approve_fires_when_a_late_dataset_completes_the_set(env):
    """Review fix: the gate opens with a dataset still waiting for its drop (short set, no auto-approve); when the
    drop lands and every group meets the fraction, auto_approve approves without a label."""
    m = Mocks(plan=replace(PLAN, auto_approve=True))
    async with started(env, m, signal="go") as h:
        await idle(h, m, "staged")
        await settled(h, m)
        assert m.stages == ["planning", "sourcing", "staged"] and not m.of("buffer_event")
        await h.signal(MiaBuffer.dropped, "bcss")
        await idle(h, m, "serving")
        state = await h.query(MiaBuffer.status)
    assert not m.of("buffer_event") and state.accepted == {
        "confocal": 1.0,
        "histology-WSI": 1.0,
    }


# --- the gate opens on the finished share of the weight in play (spec finished-weight) -----------------

HEAVY_LIGHT = PlanResult(
    True,
    [],
    [DatasetPlan("a", "TEM", 0.95, False), DatasetPlan("b", "TEM", 0.05, False)],
    2,
    levels=[1],
    patch=64,
    finished_weight=0.9,
)


async def test_the_gate_opens_once_the_finished_datasets_carry_enough_of_the_weight(env):
    """Spec finished-weight §5.1, §5.3: `a` holds 95% of the weight and is servable while `b`'s stage job runs,
    so the round is offered at `staged` with `b` on the board as still running; the approve serves, and `b` is
    registered with the serving version when it lands."""
    m = Mocks(plan=HEAVY_LIGHT, gate=asyncio.Event(), gate_on="stage-b")
    async with started(env, m, signal="go") as h:
        await idle(h, m, "staged")
        board = m.of("set_stage")[-1][2]
        assert dataset(await h.query(MiaBuffer.status), "b").status == "staging"
        assert "Still running: 1 dataset." in board
        assert "Of the weight in play: 95% servable, 0% failed, 5% unfinished (ready.finished_weight 0.9)." in board
        await approve_staged(h, m)
        await idle(h, m, "serving")
        registered = len(m.of("register_dataset"))
        m.gate.set()
        await until(lambda: len(m.of("register_dataset")) == registered + 1, m=m)
        await until(lambda: ("b", "servable") in m.board, m=m)
        state = await h.query(MiaBuffer.status)
    assert m.stages == ["planning", "sourcing", "staged", "serving"] and state.ready
    assert dataset(state, "b").status == "servable" and not m.of("refuse_label")


async def test_buffer_api_starting_has_the_whole_board_written_again(env):
    """`write_board` (buffer-api sends it at its start): the run writes every row of its status board again, in
    one write and as it holds them, so a row the board lost or holds wrongly is the workflow's again."""
    m = Mocks()
    async with started(env, m, signal="go") as h:
        await idle(h, m, "staged")
        await h.signal(MiaBuffer.write_board)
        await until(lambda: m.of("mark_board"), m=m)
        state = await h.query(MiaBuffer.status)
    [(buffer, rows)] = m.of("mark_board")
    last = {record: status for record, status in m.board}  # each row as its own last write left it
    assert buffer == "i7-e11" and {row[0]: row[1] for row in rows} == last
    assert last == {"u937": "servable", "bcss": "waiting-drop"}
    assert {row[0]: row[2] for row in rows} == {d.record: d.reason for d in state.datasets}
    assert {row[0]: row[3] for row in rows} == {"u937": "/w/i7-e11/stage-u937", "bcss": None}  # a settled row's job


async def at(m, stage):
    """Wait until set_stage(stage) ran. Unlike `idle` it holds when another dataset's job was submitted after
    that write: its pending wait keeps the history from ever looking idle."""
    await until(lambda: m.stages[-1:] == [stage], m=m)


def weights(finished_weight=0.9, **pool) -> PlanResult:
    """A plan of one weighting group over `pool` (record -> weight) with the gate's setting."""
    datasets = [DatasetPlan(record, "TEM", weight, False) for record, weight in pool.items()]
    return PlanResult(True, [], datasets, len(pool), levels=[1], patch=64, finished_weight=finished_weight)


THREE_SLOTS = SourcingLimits(3, 120, "http://svc:8765")  # a held job never keeps another dataset from a stage slot


async def test_a_dataset_that_lands_at_an_open_gate_gets_a_fresh_board_while_another_still_runs(env):
    m = Mocks(
        plan=weights(a=0.9, b=0.05, c=0.05), gates={"b": asyncio.Event(), "c": asyncio.Event()}, limits=THREE_SLOTS
    )
    async with started(env, m, signal="go"):
        await at(m, "staged")
        m.gates["b"].set()
        await until(lambda: any("`b` | servable" in c[0] for c in staged_comments(m)), m=m)
        (board,) = [c[0] for c in staged_comments(m) if "`b` | servable" in c[0]]
    assert "Still running: 1 dataset." in board and "95% servable, 0% failed, 5% unfinished" in board
    assert m.stages == ["planning", "sourcing", "staged"]


async def test_a_buffer_that_approves_itself_serves_when_a_landing_at_the_gate_completes_its_groups(env):
    """Spec finished-weight §5.3: the gate opens with the group below ready.min_fraction (1 of 3), so the round
    waits; `b` lands while `c` still runs, the group meets the fraction, and the buffer serves with no approve."""
    plan = replace(weights(a=0.9, b=0.05, c=0.05), auto_approve=True, min_fraction=0.6)
    m = Mocks(plan=plan, gates={"b": asyncio.Event(), "c": asyncio.Event()}, limits=THREE_SLOTS)
    async with started(env, m, signal="go") as h:
        await at(m, "staged")
        await settled(h, m)
        assert m.stages == ["planning", "sourcing", "staged"]
        m.gates["b"].set()
        await idle(h, m, "serving")
        state = await h.query(MiaBuffer.status)
    assert dataset(state, "c").status == "staging" and not state.approved_by


async def test_weight_that_waits_for_space_is_on_neither_side_of_the_share(env):
    """Spec finished-weight §5.2, §5.7 (the window's case): `big` holds most of the plan's weight and waits for
    raw quota, so it is not in play; `a` is 95% of what is, and the gate opens while `c` runs."""
    plan = weights(big=0.895, a=0.1, c=0.005)
    blocked = {"big": QuotaCheck(False, over_by=5)}
    m = Mocks(plan=plan, quotas=blocked, gates={"c": asyncio.Event()}, limits=THREE_SLOTS)
    async with started(env, m, signal="go") as h:
        await at(m, "staged")
        board = m.of("set_stage")[-1][2]
        state = await h.query(MiaBuffer.status)
    assert dataset(state, "big").status == "blocked" and dataset(state, "c").status == "staging"
    assert "Waiting: 1 dataset." in board and "Still running: 1 dataset." in board
    assert "95% servable, 0% failed, 5% unfinished" in board


async def test_a_failed_dataset_counts_as_finished(env):
    """Spec finished-weight §5.1: a failure is an outcome. `a` servable (50%) and `f` failed (45%) are 95% of the
    weight in play, so the gate opens while `c` runs."""
    m = Mocks(
        plan=weights(a=0.5, f=0.45, c=0.05),
        stage={"f": StageResult(False, 0, ["raw 0: voxel size unknown"])},
        gates={"c": asyncio.Event()},
        limits=THREE_SLOTS,
    )
    async with started(env, m, signal="go"):
        await at(m, "staged")
        board = m.of("set_stage")[-1][2]
    assert "`f` | failed" in board and "50% servable, 45% failed, 5% unfinished" in board


async def test_the_gate_stays_shut_below_the_finished_weight(env):
    """`a` is 85% of the weight in play: under 0.9 the round stays at `sourcing` until `b` lands."""
    m = Mocks(plan=weights(a=0.85, b=0.15), gates={"b": asyncio.Event()})
    async with started(env, m, signal="go") as h:
        await until(lambda: ("a", "servable") in m.board, m=m)
        await settled(h, m)
        assert m.stages == ["planning", "sourcing"]
        m.gates["b"].set()
        await idle(h, m, "staged")
    assert "Still running" not in m.of("set_stage")[-1][2]


async def test_a_go_at_an_open_gate_is_refused_while_a_stage_job_runs(env):
    m = Mocks(plan=weights(a=0.95, b=0.05), gates={"b": asyncio.Event()})
    async with started(env, m, signal="go") as h:
        await idle(h, m, "staged")
        await h.signal(MiaBuffer.go, ev("go", "12"))
        await until(lambda: m.of("refuse_label"), m=m)
        await idle(h, m, "staged")
    assert m.of("refuse_label") == [("buffer:go", BUSY, "12")] and len(m.of("admit")) == 1


async def test_a_go_after_the_approve_is_refused_at_once_while_a_late_stage_job_runs(env):
    """The buffer serves and `b` still stages: a go would write the same staged directories, and it is told so
    when it is sent, not when `b` lands."""
    m = Mocks(plan=weights(a=0.95, b=0.05), gates={"b": asyncio.Event()})
    async with started(env, m, signal="go") as h:
        await approve_staged(h, m)
        await at(m, "serving")
        await h.signal(MiaBuffer.go, ev("go", "14"))
        await until(lambda: m.of("refuse_label"), m=m)
        state = await h.query(MiaBuffer.status)
        assert dataset(state, "b").status == "staging" and m.of("refuse_label") == [("buffer:go", BUSY, "14")]
        m.gates["b"].set()
        await until(lambda: ("b", "servable") in m.board, m=m)
        # `b` is sourcing until its lock is released, and a `keep` sent before that is refused as one of a round
        await settled(h, m)
        await still_serves(h, m)
    assert m.stages[-1] == "serving" and len(m.of("admit")) == 1


async def test_a_cancel_at_an_open_gate_kills_the_job_that_still_runs(env):
    m = Mocks(plan=weights(a=0.95, b=0.05), gates={"b": asyncio.Event()})
    async with started(env, m, signal="go") as h:
        await idle(h, m, "staged")
        await h.signal(MiaBuffer.cancel, ev("cancel", "12"))
        await idle(h, m, "cancelled")
        state = await h.query(MiaBuffer.status)
    (job,) = [a[0] for a in m.of("await") if a[1].endswith("stage-b")]
    assert m.of("kill_job") == [(job,)] and m.of("retire_buffer") == [("i7-e11",)]
    assert dataset(state, "a").status == "servable"
    assert (dataset(state, "b").status, dataset(state, "b").reason) == ("failed", "abandoned: the round was cancelled")


async def test_go_at_the_gate_spares_a_dataset_still_releasing_its_lock(env):
    """Review fix: the gate opens as soon as every dataset is settled or waiting, even while a servable one is still
    releasing its lock; a go then abandons only the waiting ones, the servable dataset keeps its status."""
    release = asyncio.Event()
    m = Mocks(release_gates={"u937": release})  # PLAN: u937 servable (its release blocked), bcss waiting for a drop
    async with started(env, m, signal="go") as h:
        await idle(h, m, "staged")
        await h.signal(MiaBuffer.go, ev("go", "15"))
        await settled(h, m)
        assert m.stages.count("planning") == 1  # the new round waits for u937's release to finish
        release.set()
        await until(lambda: m.stages.count("staged") == 2, m=m)
        state = await h.query(MiaBuffer.status)
    first = (
        next(c for c in m.of("mark_dataset") if c[1] == "u937" and c[2] == "failed")
        if any(c[1] == "u937" and c[2] == "failed" for c in m.of("mark_dataset"))
        else None
    )
    assert first is None, first  # u937 was never marked failed
    assert state.round_id == "i7-e15" and m.of("retire_buffer") == [("i7-e11",)]


async def test_approve_while_sourcing_is_refused_and_not_reused(env):
    """Review focus 1: an approve given while a go round still has a job running is refused naming the gates, and
    the staged gate waits for a new one."""
    m = Mocks(plan=ONLY_U937, gate=asyncio.Event(), gate_on="stage-u937")
    async with started(env, m, signal="go") as h:
        await until(lambda: m.of("submit"), m=m)
        await h.signal(MiaBuffer.approve, ev("approve", "12", "2026-01-02T00:00:00Z"))
        await until(lambda: m.of("refuse_label"), m=m)
        assert NOT_GATE_TEXT in " ".join(map(str, m.of("refuse_label")[-1]))
        m.gate.set()
        await idle(h, m, "staged")
        await settled(h, m)
        assert m.stages == ["planning", "sourcing", "staged"]
        await ready(h, m)
    assert m.stages[-1] == "serving"


async def test_gate_waits_while_a_drop_is_pending(env):
    """Review focus 2: a dataset waiting for a drop keeps its place at the gate; its drop lands, a fresh staged
    comment follows, the gate stays open, and the approve serves both."""
    m = Mocks()
    async with started(env, m, signal="go") as h:
        await idle(h, m, "staged")
        assert "Waiting: 1 dataset." in m.of("set_stage")[-1][2]
        await h.signal(MiaBuffer.dropped, "bcss")
        await until(lambda: len(m.of("register_dataset")) == 2, m=m)
        await until(lambda: staged_comments(m), m=m)
        await settled(h, m)
        assert m.stages == ["planning", "sourcing", "staged"] and "`bcss` | servable" in staged_comments(m)[-1][0]
        await ready(h, m)
        state = await h.query(MiaBuffer.status)
    assert {d.status for d in state.datasets} == {"servable"} and state.accepted == {
        "confocal": 1.0,
        "histology-WSI": 1.0,
    }


async def test_go_at_staged_starts_a_new_round_and_retires_the_staged_buffer(env):
    m = Mocks(plan=ONLY_U937)
    async with started(env, m, signal="go") as h:
        await idle(h, m, "staged")
        await h.signal(MiaBuffer.go, ev("go", "15"))
        await until(lambda: m.stages.count("staged") == 2, m=m)
        state = await h.query(MiaBuffer.status)
    assert m.of("retire_buffer") == [("i7-e11",)] and state.round_id == "i7-e15" and state.buffer_id == "i7-e15"
    assert ("failed round's buffer `i7-e11` retired: refs released", "retired i7-e11") in m.of("comment")
    assert ("staged", workflows.NEW_ROUND, None, []) in m.of("result")  # the gate the go left says how it ended


async def test_stale_approve_at_staged_is_refused(env):
    m = Mocks(plan=ONLY_U937)
    async with started(env, m, signal="go") as h:
        await idle(h, m, "staged")
        staged_at = (await h.query(MiaBuffer.status)).staged_at
        await h.signal(MiaBuffer.approve, ev("approve", "12", shift(staged_at, -60)))
        await until(lambda: m.of("refuse_label"), m=m)
        await settled(h, m)
    assert "older than the staged board" in " ".join(map(str, m.of("refuse_label")[-1]))
    assert m.stages[-1] == "staged"


async def test_keeper_retire_at_the_gate_retires_the_round(env):
    """Review focus 3: the keeper's retire of a staged buffer nobody approved ends the round `retired`."""
    m = Mocks(plan=ONLY_U937)
    async with started(env, m, signal="go") as h:
        await idle(h, m, "staged")
        await h.signal(MiaBuffer.retire, args=[None, "i7-e11"])
        await idle(h, m, "retired")
        state = await h.query(MiaBuffer.status)
    assert m.of("retire_buffer") == [("i7-e11",)] and state.retired and m.stages[-2:] == ["staged", "retired"]


async def test_timeout_at_the_gate_drops_waiting_and_keeps_the_gate(env):
    m = Mocks(plan=replace(PLAN, timeout_days=SHORT_DAYS))
    async with started(env, m, signal="go") as h:
        await idle(h, m, "staged")
        await until(lambda: staged_comments(m), timeout=20, m=m)
        state = await h.query(MiaBuffer.status)
    assert dataset(state, "bcss").status == "dropped" and m.stages == ["planning", "sourcing", "staged"]
    assert "`bcss` | dropped" in staged_comments(m)[-1][0]


# --- a stage pass writes its start and its result (spec job-records §3.6) ---------------------------


async def test_each_pass_result_is_carried_by_the_stage_write_that_ends_it(env):
    m = Mocks(plan=ONLY_U937)
    async with started(env, m) as h:
        await approve(h, m)
        await ready(h, m)
    # a round started with `plan` waits twice, at the plan and at the staged gate, and refuses nothing on the way
    assert m.stages == ["planning", "plan-review", "sourcing", "staged", "serving"] and not m.of("refuse_label")
    planned, reviewed, sourced, staged = m.of("result")
    assert [(r[0], r[2]) for r in m.of("result")] == [
        ("planning", "plan-review"),
        ("plan-review", "sourcing"),
        ("sourcing", "staged"),
        ("staged", "serving"),  # `serving` is where the spec rests: the gate's result is the entry that says so
    ]
    assert planned[1].startswith("Planned: 1 dataset(s) in the pool") and planned[3] == []
    assert reviewed[1] == "Approved by alice: sourcing starts." and reviewed[3] == []
    assert sourced[1] == "Datasets of the pool: 1 servable."
    assert sourced[3] == ["/w/i7-e11/stage-u937"]  # the stage job's record
    assert staged[1] == "Approved by human:alice: the buffer serves what is staged." and staged[3] == []
    assert m.of("set_stage")[3][1] == workflows.STAGED_NEXT and "BufferDataset(" in m.of("set_stage")[4][2]


async def test_a_round_that_fails_while_sourcing_says_so_in_that_pass_result(env):
    m = Mocks(plan=ONLY_U937, stage={"u937": StageResult(False, 0, ["unreadable"])})
    async with started(env, m, signal="go") as h:
        await idle(h, m, "stopped")
    assert m.stages == ["planning", "sourcing", "stopped"]
    stage, found, rests_at, jobs = m.of("result")[-1]  # the write that sets `stopped` carries the failed pass
    assert (stage, rests_at, jobs) == ("sourcing", "stopped", ["/w/i7-e11/stage-u937"])
    assert found == "Datasets of the pool: 1 failed." and m.of("set_stage")[-1][1].startswith("nothing to serve")


async def test_a_go_at_the_plan_gate_writes_the_open_pass_result_before_the_new_round(env):
    m = Mocks(plan=ONLY_U937)
    async with started(env, m) as h:
        await idle(h, m, "plan-review")
        await h.signal(MiaBuffer.go, ev("go", "15"))
        await idle(h, m, "staged")
        state = await h.query(MiaBuffer.status)
    assert m.stages == ["planning", "plan-review", "planning", "sourcing", "staged"] and state.round_id == "i7-e15"
    assert [(r[0], r[2]) for r in m.of("result")] == [
        ("planning", "plan-review"),
        ("plan-review", None),  # no stage write follows the gate the go left: its result is written by itself
        ("planning", "sourcing"),
        ("sourcing", "staged"),
    ]
    assert m.of("result")[1][1] == workflows.NEW_ROUND
    flushed = m.calls.index(("result", ("plan-review", workflows.NEW_ROUND, None, [])))
    assert flushed < m.calls.index(("admit", ("15",)))  # under the round it belongs to, before the next is admitted
    assert state.passes == {"planning": 1, "sourcing": 1, "staged": 1} and state.pass_stage == "staged"
    assert m.of("result")[-1][3] == ["/w/i7-e15/stage-u937"]


async def test_a_run_that_takes_over_a_round_with_no_pass_open_writes_its_stage_as_before(env):
    """A run that rolled over at `plan-review` before rounds kept their passes: no result is due, so the next
    stage write carries none; the passes are kept from that write on."""
    planned = "2026-01-01T00:00:00+00:00"
    state = BufferState(
        7,
        round_id="i7-e11",
        stage="plan-review",
        pins=PINS,
        planned_at=planned,
        datasets=[DatasetStatus("u937", "confocal", False, weight=1.0)],
        levels=[1],
        patch=64,
    )
    m = Mocks(plan=ONLY_U937)
    async with started(env, m, first=ev("approve", "12", shift(planned, 5)), signal="approve", state=state) as h:
        await idle(h, m, "staged")
    assert m.stages == ["sourcing", "staged"] and not m.of("admit")
    assert m.of("result") == [("sourcing", "Datasets of the pool: 1 servable.", "staged", ["/w/i7-e11/stage-u937"])]


# --- replay -------------------------------------------------------------------------------------

HISTORY = Path(__file__).parent / "fixtures" / "buffers" / "buffer_history.json"
CACHE_HISTORY = HISTORY.with_name("buffer_history_c.json")
LIFECYCLE_HISTORY = HISTORY.with_name("buffer_history_d.json")
REBUILD_HISTORY = HISTORY.with_name("buffer_history_d_rebuild.json")
GATE_HISTORY = HISTORY.with_name("buffer_history_k.json")
RESULTS_HISTORY = HISTORY.with_name("buffer_history_r.json")
SERVING_HISTORY = HISTORY.with_name("buffer_history_serving.json")
SOURCES_HISTORY = HISTORY.with_name("buffer_history_m.json")
SLOT_FIRST_HISTORY = HISTORY.with_name("buffer_history_s.json")
REUSE_HISTORY = HISTORY.with_name("buffer_history_reuse.json")
SLOT_GATE_HISTORY = HISTORY.with_name("buffer_history_slot_gate.json")
SLOTS_IN_PLAY_HISTORY = HISTORY.with_name("buffer_history_slots_in_play.json")
PREP_RESULTS_HISTORY = HISTORY.with_name("prep_history_r.json")


def _scrub(obj):
    if isinstance(obj, dict):
        return {k: "test" if k == "identity" else _scrub(v) for k, v in obj.items()}
    return [_scrub(v) for v in obj] if isinstance(obj, list) else obj


async def test_replay_buffer_history(recorder):
    """The recorded go → plan → approve → sourcing → ready run (with a manual drop) must replay on today's
    MiaBuffer. An intended change is guarded by workflow.patched() and gets a replay test and a fixture of its own.
    Its fixture was recorded with the command below and is never recorded again (docs/development.md):
    MIA_BUFFERS_RECORD_HISTORY=1 pixi run pytest tests/test_buffers_workflows.py::test_replay_buffer_history"""
    if os.environ.get("MIA_BUFFERS_RECORD_HISTORY"):
        m = Mocks()
        async with started(recorder, m) as h:
            await approve(h, m)
            await until(lambda: m.of("comment_drop"))
            await h.signal(MiaBuffer.dropped, "bcss")
            await ready(h, m)
            HISTORY.write_text(json.dumps(_scrub((await h.fetch_history()).to_json_dict()), indent=1) + "\n")
    history = WorkflowHistory.from_json("buffers-recorded", HISTORY.read_text())
    await Replayer(workflows=[MiaBuffer]).replay_workflow(history)


async def test_replay_buffer_history_c(recorder):
    """The go → ready run under the `c-cache` patch: u937 waits once for its raw lock and stages online,
    bcss is dropped by hand; as test_replay_buffer_history.
    Its fixture was recorded with the command below and is never recorded again (docs/development.md):
    MIA_BUFFERS_RECORD_HISTORY=1 pixi run pytest tests/test_buffers_workflows.py::test_replay_buffer_history_c"""
    if os.environ.get("MIA_BUFFERS_RECORD_HISTORY"):
        m = Mocks(locks={"u937": [HELD, LockTaken(True)]})
        async with started(recorder, m) as h:
            await approve(h, m)
            await waits_on_lock(h, "u937")
            await recorder.sleep(timedelta(minutes=3))
            await until(lambda: m.of("comment_drop"), m=m)
            await h.signal(MiaBuffer.dropped, "bcss")
            await ready(h, m)
            CACHE_HISTORY.write_text(json.dumps(_scrub((await h.fetch_history()).to_json_dict()), indent=1) + "\n")
    history = WorkflowHistory.from_json("buffers-c-cache", CACHE_HISTORY.read_text())
    await Replayer(workflows=[MiaBuffer]).replay_workflow(history)


async def test_replay_buffer_history_k(recorder):
    """The staged gate (spec §15): a `go` round stages u937, stops at `staged`, and the approve serves it.
    Its fixture was recorded with the command below and is never recorded again (docs/development.md):
    MIA_BUFFERS_RECORD_HISTORY=1 pixi run pytest tests/test_buffers_workflows.py::test_replay_buffer_history_k"""
    if os.environ.get("MIA_BUFFERS_RECORD_HISTORY"):
        m = Mocks(plan=ONLY_U937)
        async with started(recorder, m, signal="go") as h:
            await ready(h, m)
            GATE_HISTORY.write_text(json.dumps(_scrub((await h.fetch_history()).to_json_dict()), indent=1) + "\n")
    history = WorkflowHistory.from_json("buffers-staged-gate", GATE_HISTORY.read_text())
    await Replayer(workflows=[MiaBuffer]).replay_workflow(history)


async def test_replay_buffer_history_serving(recorder):
    """A run under `serving-state` and `keeper-retires-serving` (spec buffer-states): a `go` round stages u937 and
    is approved to `serving` with no event beside its stage write, an `idle` is dropped, a `keep` is refused, and
    the keeper's retire of the serving version retires it.
    Its fixture was recorded with the command below and is never recorded again (docs/development.md):
    MIA_BUFFERS_RECORD_HISTORY=1 pixi run pytest tests/test_buffers_workflows.py::test_replay_buffer_history_serving"""
    if os.environ.get("MIA_BUFFERS_RECORD_HISTORY"):
        m = Mocks(plan=ONLY_U937)
        async with started(recorder, m, signal="go") as h:
            await ready(h, m)
            await h.signal(MiaBuffer.idle, args=[None, "i7-e11"])
            await still_serves(h, m)
            await h.signal(MiaBuffer.retire, args=[None, "i7-e11"])  # as the keeper sends it
            await idle(h, m, "retired")
            SERVING_HISTORY.write_text(json.dumps(_scrub((await h.fetch_history()).to_json_dict()), indent=1) + "\n")
    history = WorkflowHistory.from_json("buffers-serving-state", SERVING_HISTORY.read_text())
    await Replayer(workflows=[MiaBuffer]).replay_workflow(history)


async def test_replay_buffer_history_r():
    """A run under the `stage-results` patch (each stage pass writes a start and a result) and without
    `serving-state`: a `go` round stages u937 and is approved to `ready`, the keeper says `idle` and the run
    writes that stage, and a new go writes the idle pass's result before its own round stages again. Today's
    MiaBuffer replays it and records no such run: the keeper's `idle` is dropped (spec buffer-states §3.6)."""
    history = WorkflowHistory.from_json("buffers-stage-results", RESULTS_HISTORY.read_text())
    await Replayer(workflows=[MiaBuffer]).replay_workflow(history)


def two_sources() -> Mocks:
    """Three datasets, two of them on one host, one job per source: the jobs of the two wait at the gate."""
    three = [DatasetPlan(name, "TEM", weight, False) for name, weight in (("z1", 0.5), ("z2", 0.3), ("fig", 0.2))]
    on = lambda host: BindingInfo(True, "/s/x.yaml", "bh", [host], sources=[host])  # noqa: E731
    return Mocks(
        plan=PlanResult(True, [], three, 1, levels=[1], patch=64),
        bindings={"z1": on("zenodo.org"), "z2": on("zenodo.org"), "fig": on("figshare.com")},
        limits=SourcingLimits(20, 120, "http://svc:8765", per_source=1),
        gate=asyncio.Event(),
        gate_on="stage-z",  # whichever zenodo dataset got its source first holds it here
    )


async def test_replay_buffer_history_m(recorder):
    """A run under the `m-sources` patch (stage slots by source): two datasets of one host are staged one after
    the other beside a third of another host.
    Its fixture was recorded with the command below and is never recorded again (docs/development.md):
    MIA_BUFFERS_RECORD_HISTORY=1 pixi run pytest tests/test_buffers_workflows.py::test_replay_buffer_history_m"""
    if os.environ.get("MIA_BUFFERS_RECORD_HISTORY"):
        m = two_sources()
        async with started(recorder, m) as h:
            await approve(h, m)
            await until(lambda: len(m.of("submit")) == 2, m=m)
            m.gate.set()
            await ready(h, m)
            SOURCES_HISTORY.write_text(json.dumps(_scrub((await h.fetch_history()).to_json_dict()), indent=1) + "\n")
    history = WorkflowHistory.from_json("buffers-sources", SOURCES_HISTORY.read_text())
    await Replayer(workflows=[MiaBuffer]).replay_workflow(history)


async def test_replay_buffer_history_s(recorder):
    """A run under the `slot-lock` patch (the stage slot before the record's lock): a `go` round finds u937's raw
    lock held with its slot in hand, gives the slot back for one tick, then stages it.
    Its fixture was recorded with the command below and is never recorded again (docs/development.md):
    MIA_BUFFERS_RECORD_HISTORY=1 pixi run pytest tests/test_buffers_workflows.py::test_replay_buffer_history_s"""
    if os.environ.get("MIA_BUFFERS_RECORD_HISTORY"):
        m = Mocks(plan=ONLY_U937, locks={"u937": [HELD, LockTaken(True)]})
        async with started(recorder, m, signal="go") as h:
            await until(lambda: m.of("take_lock"), m=m)
            await waits_on_lock(h, "u937")
            await recorder.sleep(timedelta(minutes=3))
            await ready(h, m)
            history = _scrub((await h.fetch_history()).to_json_dict())
            SLOT_FIRST_HISTORY.write_text(json.dumps(history, indent=1) + "\n")
    history = WorkflowHistory.from_json("buffers-slot-lock", SLOT_FIRST_HISTORY.read_text())
    await Replayer(workflows=[MiaBuffer]).replay_workflow(history)


async def test_replay_buffer_history_reuse(recorder):
    """A run under the `reuse-lock` patch (a pyramid on disk is registered under the record's lock): a `go` round
    finds u937's pyramid staged and its lock held, waits a tick, registers under the lock, is told the lock was
    lost, waits as a lock waiter does, and looks and registers again.
    Its fixture was recorded with the command below and is never recorded again (docs/development.md):
    MIA_BUFFERS_RECORD_HISTORY=1 pixi run pytest tests/test_buffers_workflows.py::test_replay_buffer_history_reuse"""
    if os.environ.get("MIA_BUFFERS_RECORD_HISTORY"):
        on_disk = BindingInfo(True, "/s/u937.yaml", "bh", ["zenodo.org"], sources=["zenodo.org"], staged=True)
        m = Mocks(
            plan=ONLY_U937,
            bindings={"u937": on_disk},
            locks={"u937": [HELD, LockTaken(True)]},
            lost={"u937": [True, False]},
        )
        async with started(recorder, m, signal="go") as h:
            await until(lambda: m.of("take_lock"), m=m)
            await waits_on_lock(h, "u937")
            await recorder.sleep(timedelta(minutes=3))
            await until(lambda: m.of("register_dataset"), m=m)  # lost: the next look is a poll wait away
            await recorder.sleep(timedelta(minutes=31))
            await ready(h, m)
            history = _scrub((await h.fetch_history()).to_json_dict())
            REUSE_HISTORY.write_text(json.dumps(history, indent=1) + "\n")
    history = WorkflowHistory.from_json("buffers-reuse-lock", REUSE_HISTORY.read_text())
    await Replayer(workflows=[MiaBuffer]).replay_workflow(history)


# --- review fix pass -----------------------------------------------------------------------------


async def test_activity_failure_fails_only_that_dataset(env):
    m = Mocks(plan=ONE_GROUP, refuse={"a": "__raise__"})  # register_dataset raises a non-retryable error for a
    async with started(env, m) as h:
        await approve(h, m)
        await h.signal(MiaBuffer.dropped, "b")
        await ready(h, m)  # b alone is half the group
        state = await h.query(MiaBuffer.status)
    assert dataset(state, "a").status == "failed" and "boom" in dataset(state, "a").reason
    assert dataset(state, "b").status == "servable" and "stopped" not in m.stages


async def test_go_after_ready_with_a_straggler_starts_a_new_round(env):
    m = Mocks(plan=ONE_GROUP)
    async with started(env, m) as h:
        await approve(h, m)
        await ready(h, m)  # a servable, b waiting for its drop
        await h.signal(MiaBuffer.approve, ev("approve", "14"))
        await until(lambda: m.of("refuse_label"), m=m)
        await h.signal(MiaBuffer.plan, ev("plan", "15"))
        await until(lambda: len(m.of("admit")) == 2, m=m)
        await idle(h, m, "plan-review")
        state = await h.query(MiaBuffer.status)
    assert m.of("refuse_label")[0][0] == "buffer:approve" and "plan-review" in m.of("refuse_label")[0][1]
    assert m.stages[-3:] == ["serving", "planning", "plan-review"] and state.round_id == "i7-e15"
    assert not m.of("verify_drop")  # the straggler was abandoned, not dropped


# --- datasets without a binding -----------------------------------------------------


async def test_timeout_drops_waiting_datasets_and_may_reach_ready(env):
    """The day limit at the staged gate drops the waiting dataset (a fresh board says so); the approve then serves
    the rest. After the approve nothing is dropped any more (test_timeout_after_ready_changes_nothing)."""
    m = Mocks(plan=replace(PLAN, timeout_days=SHORT_DAYS))  # bcss waits for a manual drop that never comes
    async with started(env, m) as h:
        await approve(h, m)
        await until(lambda: m.of("register_dataset") and m.of("comment_drop"), m=m)
        await idle(h, m, "staged")
        await until(lambda: staged_comments(m), timeout=20, m=m)  # the day limit: bcss dropped, the board again
        await ready(h, m)
        state = await h.query(MiaBuffer.status)
    bcss = dataset(state, "bcss")
    assert bcss.status == "dropped" and "after 6e-05 days" in bcss.reason and "waiting-drop" in bcss.reason
    assert m.of("comment_plan")[-1][1] == {"bcss": bcss.reason} and "stopped" not in m.stages
    assert state.ready and dataset(state, "u937").status == "servable"


async def test_timeout_lets_a_staging_job_finish_then_announces_ready(env):
    """Review Focus 5: at the timeout the waiters are dropped, a stage job still running finishes, and ready
    follows from the groups that remain."""
    # a real-time timeout of ~5 s: the test server cannot skip time while await_job is blocked on the gate
    short = PlanResult(True, [], PLAN.pool, 10, levels=[1, 2, 4], patch=256, timeout_days=6e-5)
    m = Mocks(plan=short, gate=asyncio.Event(), gate_on="stage-u937")
    async with started(env, m) as h:
        await approve(h, m)
        await until(lambda: m.of("comment_drop") and m.of("await"), m=m)  # bcss waits on a drop, u937's job runs
        for _ in range(400):
            state = await h.query(MiaBuffer.status)
            if dataset(state, "bcss").status == "dropped":
                break
            await asyncio.sleep(0.05)
        assert dataset(state, "bcss").status == "dropped" and dataset(state, "u937").status == "staging"
        assert "stopped" not in m.stages
        m.gate.set()
        await ready(h, m)
        state = await h.query(MiaBuffer.status)
    assert dataset(state, "u937").status == "servable" and state.ready and m.stages[-1] == "serving"


# --- the raw-cache lock, the quota wait, the stage ---------------------------------------

ONLY_U937 = PlanResult(True, [], [DatasetPlan("u937", "confocal", 1.0, False)], 1, levels=[1], patch=64)
OWNER = "mia-buffers i7-e11 u937"
HELD = LockTaken(False, "mia-buffers i9-e9 rec")


async def waits_on_lock(h, record, status="waiting-lock"):
    """Poll the status query until `record` shows `status`; returns that dataset."""
    for _ in range(400):
        found = dataset(await h.query(MiaBuffer.status), record)
        if found.status == status:
            return found
        await asyncio.sleep(0.05)
    raise AssertionError(f"{record} never showed {status}")


def order(m, *names, record=None):
    """The calls among `names`, in the order they ran; only those naming `record` among their arguments if given."""
    return [name for name, args in m.calls if name in names and (record is None or record in args)]


async def poll_timers(h) -> list[float]:
    """The minutes of every timer the run started, but the day limit's."""
    events = (await h.fetch_history()).events
    seconds = [
        e.timer_started_event_attributes.start_to_fire_timeout.ToTimedelta().total_seconds()
        for e in events
        if e.event_type == EventType.EVENT_TYPE_TIMER_STARTED
    ]
    return [value / 60 for value in seconds if value < 3600]


async def scheduled(h, name) -> list[list]:
    """The arguments of every `name` activity the run scheduled, in history order."""
    return [
        [json.loads(payload.data) for payload in e.activity_task_scheduled_event_attributes.input.payloads]
        for e in (await h.fetch_history()).events
        if e.event_type == EventType.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED
        and e.activity_task_scheduled_event_attributes.activity_type.name == name
    ]


async def test_two_buffers_one_record_second_waits_then_reuses(env):
    """Another buffer holds u937's raw lock and stages it meanwhile: this one waits, then registers that pyramid."""
    staged_after = BindingInfo(True, "/s/u937.yaml", "bh", ["zenodo.org"], staged=True)
    m = Mocks(
        plan=ONLY_U937,
        locks={"u937": [HELD, HELD, LockTaken(True)]},
        bindings={"u937": [BindingInfo(True, "/s/u937.yaml", "bh", ["zenodo.org"]), staged_after]},
    )
    async with started(env, m) as h:
        await approve(h, m)
        waiting = await waits_on_lock(h, "u937")
        assert "raw cache held by mia-buffers i9-e9 rec" in waiting.reason
        await env.sleep(timedelta(minutes=3))
        await until(lambda: len(m.of("take_lock")) == 2, m=m)
        await env.sleep(timedelta(minutes=5))
        await ready(h, m)
        state = await h.query(MiaBuffer.status)
        assert await poll_timers(h) == [2, 4]  # poll_minutes, doubling
    assert m.of("take_lock") == [("raw", "u937", OWNER, 900)] * 3
    assert not m.of("submit") and not m.of("prepare_stage")
    assert order(m, "take_lock", "read_binding", "read_stage", "register_dataset", "release_lock") == [
        "read_binding",
        "take_lock",
        "take_lock",
        "take_lock",
        "read_binding",  # re-read once the lock is ours: the holder staged it
        "read_stage",  # the reuse
        "register_dataset",
        "release_lock",
    ]
    assert m.of("release_lock") == [("raw", "u937", OWNER)] and dataset(state, "u937").status == "servable"
    (servable,) = [c[0] for c in m.of("comment") if c[1].endswith("u937 servable")]
    assert "staged by mia-buffers i9-e9 rec while this buffer waited and reused" in servable


async def test_a_round_stages_online_with_no_fetch(env):
    """The stage job has the binding's hosts and the raw cache read-write: its readers decide what is transferred."""
    m = Mocks(plan=ONLY_U937)
    async with started(env, m) as h:
        await approve(h, m)
        await ready(h, m)
    ((key, stage),) = m.of("submit")
    assert key == job_key(7, "i7-e11", "u937") and stage.hosts == ["zenodo.org"] and stage.cache_writable is True
    assert [a[2] for a in m.of("await")] == [["raw", "u937", OWNER]]  # the stage job's wait keeps the lock alive
    assert m.board == [("u937", "pending"), ("u937", "staging"), ("u937", "servable")]
    # the board's row names the job once the dataset is settled: no row of a running stage links an older job
    assert [a[4] for a in m.of("mark_dataset")] == [None, None, "/w/i7-e11/stage-u937"]
    (servable,) = [c for c in m.of("comment") if c[1].endswith("u937 servable")]
    assert servable[2] == ["/w/i7-e11/stage-u937"]  # the dataset's entry links its job
    assert order(m, "take_lock", "check_quota", "submit", "register_dataset", "release_lock") == [
        "check_quota",  # room: on to the stage slot
        "take_lock",  # once the slot is ours
        "submit",
        "register_dataset",
        "release_lock",
    ]


async def test_a_stage_over_its_byte_cap_fails_the_dataset_with_the_harness_message(env):
    over = "https://zenodo.org/u937.zip: 6000000000 more bytes would pass the cap (0 of 5000000000 used)"
    m = Mocks(plan=ONLY_U937, stage={"u937": StageResult(False, errors=[over])}, states={"stage-u937": ("EXIT", 1)})
    async with started(env, m) as h:
        await approve(h, m)
        await idle(h, m, "stopped")
        state = await h.query(MiaBuffer.status)
    assert dataset(state, "u937").status == "failed" and over in dataset(state, "u937").reason
    assert len(m.of("submit")) == 1 and m.of("release_lock") == [("raw", "u937", OWNER)]
    (failed,) = [c for c in m.of("comment") if c[1].endswith("u937 failed")]
    assert failed[2] == ["/w/i7-e11/stage-u937"]  # the entry that reports the job links it


async def test_blocked_waits_for_quota_then_stages(env):
    m = Mocks(plan=ONLY_U937, quotas={"u937": [QuotaCheck(False, over_by=5)] * 3 + [QuotaCheck(True)]})
    async with started(env, m) as h:
        await approve(h, m)
        blocked = await waits_on_lock(h, "u937", "blocked")
        assert blocked.reason == "raw cache over its quota by 5 bytes" and not m.of("submit")
        await env.sleep(timedelta(minutes=15))  # the polls back off: 2, 4, 8 minutes
        await ready(h, m)
        assert await poll_timers(h) == [2, 4, 8]
    (said,) = [c[0] for c in m.of("comment") if c[1] == "dataset i7-e11 u937 blocked"]
    assert said.endswith("It is staged once the keeper frees space or the quota is raised.")
    assert len(m.of("check_quota")) == 4 and len(m.of("submit")) == 1
    assert order(m, "check_quota", "take_lock", "submit", "release_lock") == [
        "check_quota",  # before the stage slot and the lock: a blocked dataset holds neither
        "check_quota",
        "check_quota",
        "check_quota",
        "take_lock",  # once the stage slot is ours (it was free: the quota is not asked again)
        "submit",
        "release_lock",
    ]


async def test_a_dataset_that_waited_for_a_stage_slot_is_checked_again_and_waits_again(env):
    """Jobs that passed the check together can fill the cache: with one stage slot `second` waits behind `first`'s
    job, the quota asked again in the slot is over, so it gives the slot back and waits, and stages once the
    cache has room."""
    two = [DatasetPlan("first", "TEM", 0.6, False), DatasetPlan("second", "TEM", 0.4, False)]
    over = QuotaCheck(False, over_by=5)
    m = Mocks(
        plan=PlanResult(True, [], two, 1, levels=[1], patch=64),
        quotas={"second": [QuotaCheck(True), over, over, QuotaCheck(True)]},  # room, until first's stage filled it
        limits=SourcingLimits(1, 120, "http://svc:8765"),
        gate=asyncio.Event(),
        gate_on="stage-first",
        quota_after={"second": "first"},
    )
    async with started(env, m) as h:
        await approve(h, m)
        await until(lambda: m.of("await") and len(m.of("check_quota")) == 2, m=m)  # second waits for the slot
        m.gate.set()
        blocked = await waits_on_lock(h, "second", "blocked")
        assert blocked.reason == "raw cache over its quota by 5 bytes"
        await env.sleep(timedelta(minutes=3))
        await ready(h, m)
    assert [args[1].record for args in m.of("submit")] == ["first", "second"]
    assert order(m, "take_lock", "check_quota", "release_lock", record="second") == [
        "check_quota",  # room: on to the stage slot, which first holds
        "take_lock",  # after the slot wait
        "check_quota",  # asked again in the slot: over
        "release_lock",  # the lock and the slot are given back
        "check_quota",  # outside the slot: over, blocked
        "check_quota",  # room again
        "take_lock",  # the slot is free this time: no further check
        "release_lock",
    ]


ZENODO_FULL = Reservation(False, "zenodo.org: 3 jobs hold a slot, its limit is 3", wait=True, host="zenodo.org")


async def test_a_dataset_refused_a_host_gives_back_its_lock_and_its_slot_and_asks_again(env):
    """Spec host-slots §5.2, §5.3: the reservation names the hosts the job is given and is asked for last and
    once. Told to wait, the dataset gives back the record's lock and its stage slot and says why; the round
    looks for room after five minutes, and the dataset starts over from the lock."""
    m = Mocks(plan=ONLY_U937, reservations={"stage": [ZENODO_FULL, Reservation(True)]})
    async with started(env, m, signal="go") as h:
        await until(lambda: m.of("release_lock"), m=m)
        await settled(h, m)
        waiting = dataset(await h.query(MiaBuffer.status), "u937")
        assert (waiting.status, waiting.reason) == ("waiting-slot", ZENODO_FULL.reason)
        assert not m.of("submit") and not m.of("slot_room") and len(m.of("reserve")) == 1  # nothing in hand, no poll
        await env.sleep(timedelta(minutes=5))
        await idle(h, m, "staged")
    key = m.of("submit")[0][0]
    assert m.asked == [(key, ["zenodo.org"], "/w/i7-e11/stage-u937")] * 2
    assert m.of("slot_room") == [(["zenodo.org"],)]  # one look, at the host that refused
    assert m.looked == [{key: ["zenodo.org"]}]  # for the job that waits: the ledger notes that it still does
    steps = [name for name in m.names() if name in ("take_lock", "reserve", "release_lock", "slot_room", "submit")]
    assert steps == [
        "take_lock",
        "reserve",
        "release_lock",
        "slot_room",
        "take_lock",
        "reserve",
        "submit",
        "release_lock",
    ]
    assert [args[1] for args in m.of("settle")] == [key]


async def test_a_round_told_that_a_slot_was_freed_looks_at_once(env):
    """Spec host-slots §5.3: on dev a third of a host's slots stood empty while rounds slept until their next
    look, a buffer round also after a job of its own ended. buffer-api tells the round that comes next when a
    slot is freed, and the round looks then."""
    m = Mocks(plan=ONLY_U937, reservations={"stage": [ZENODO_FULL, Reservation(True)]})
    async with started(env, m, signal="go") as h:
        await until(lambda: m.of("release_lock"), m=m)
        await settled(h, m)
        assert not m.of("slot_room")
        await h.signal("slot_freed")
        await until(lambda: m.of("submit"), m=m)  # no time has passed: the look found the slot
        await idle(h, m, "staged")
    assert m.of("slot_room") == [(["zenodo.org"],)]


async def test_a_round_cancelled_while_a_dataset_waits_for_a_slot_gives_up_the_wait(env):
    """Spec host-slots §5.3: a buffer round that ended while datasets waited for a host kept their wait notes
    for 25 minutes, and its root kept the turn on the host that long. The pass that ends names every job that
    waited as waiting no longer, and buffer-api tells the round that comes next."""
    m = Mocks(plan=ONLY_U937, reservations={"stage": [ZENODO_FULL]})
    async with started(env, m, signal="go") as h:
        await until(lambda: m.of("release_lock"), m=m)
        await settled(h, m)
        await h.signal(MiaBuffer.cancel, ev("cancel", "12"))
        await idle(h, m, "cancelled")
    key = m.asked[0][0]
    assert m.of("slot_room") == [([],)] and m.left == [("", [key])] and m.looked == [{}]


async def test_a_look_that_found_nothing_free_is_followed_by_one_after_twice_as_long(env):
    """A round whose host stays full looked every five minutes for up to its day limit, some 44,000 events of a
    history Temporal ends at 51,200. Each look that finds nothing free doubles the time to the next, up to
    twenty minutes."""
    full = {"zenodo.org": 0}
    m = Mocks(
        plan=ONLY_U937,
        reservations={"stage": [ZENODO_FULL, Reservation(True)]},
        rooms=[full, full, full, {"zenodo.org": 1}],
    )
    async with started(env, m, signal="go") as h:
        await until(lambda: m.of("release_lock"), m=m)
        await settled(h, m)
        await env.sleep(timedelta(minutes=55))  # looks after 5, 15, 35 and 55 minutes
        await idle(h, m, "staged")
        timers = [
            event.timer_started_event_attributes.start_to_fire_timeout.seconds
            for event in (await h.fetch_history()).events
            if event.event_type == EventType.EVENT_TYPE_TIMER_STARTED
        ]
    assert len(m.of("slot_room")) == 4 and len(m.of("submit")) == 1
    # the look that found a slot is followed by one five minutes later: the dataset took the slot it found
    assert [seconds for seconds in timers if seconds < 3600] == [300, 600, 1200, 1200, 300]


async def test_one_look_serves_every_dataset_that_waits_and_only_as_many_ask_as_it_found_room_for(env):
    """Spec host-slots §5.3: a round's wait costs one look every five minutes, however many of its datasets
    wait for a host, and no dataset asks for a slot the look did not find."""
    five = [DatasetPlan(f"z{number}", "TEM", 0.2, False) for number in range(5)]
    m = Mocks(
        plan=PlanResult(True, [], five, 1, levels=[1], patch=64),
        limits=SourcingLimits(20, 120, "http://svc:8765"),
        reservations={"stage": [ZENODO_FULL] * 5 + [Reservation(True)]},
        rooms=[{"zenodo.org": 2}, {"zenodo.org": 3}],
    )
    async with started(env, m, signal="go") as h:
        await until(lambda: len(m.of("release_lock")) == 5, m=m)  # no limit by source in the round: all five asked
        await settled(h, m)
        assert len(m.of("reserve")) == 5 and not m.of("submit")
        await env.sleep(timedelta(minutes=5))
        await until(lambda: len(m.of("submit")) == 2, m=m)
        await settled(h, m)
        assert len(m.of("reserve")) == 7 and len(m.of("slot_room")) == 1  # room for two: two asked
        assert len(m.looked[0]) == 5 and set(map(tuple, m.looked[0].values())) == {("zenodo.org",)}
        await env.sleep(timedelta(minutes=5))
        await idle(h, m, "staged")
    assert len(m.of("reserve")) == 10 and len(m.of("submit")) == 5
    assert m.of("slot_room") == [(["zenodo.org"],), (["zenodo.org"],)]
    # the three that still wait are said no second time: the ledger keeps the round's notes, less the two served
    assert m.looked[1] == {} and [renew for renew, _ in m.left] == ["buf-7-i7-e11-"] * 2
    assert m.left[0][1] == [] and len(m.left[1][1]) == 2 and not set(m.left[1][1]) - set(m.looked[0])


async def test_a_dataset_refused_a_host_its_first_binding_did_not_name_waits_for_that_host(env):
    """A host can become the dataset's between the round's first read of its binding and the read under the
    lock: an approved redirect target, say. Refused under it, the dataset waits for a look at that host and
    does not go round with its lock and its reservation."""
    late = Reservation(False, "cdn.example.net: 3 jobs hold a slot, its limit is 3", wait=True, host="cdn.example.net")
    m = Mocks(plan=ONLY_U937, reservations={"stage": [late, Reservation(True)]})
    async with started(env, m, signal="go") as h:
        await until(lambda: m.of("release_lock"), m=m)
        await settled(h, m)
        assert len(m.of("reserve")) == 1 and len(m.of("take_lock")) == 1  # it waits: no second try
        assert dataset(await h.query(MiaBuffer.status), "u937").status == "waiting-slot"
        await env.sleep(timedelta(minutes=5))
        await idle(h, m, "staged")
    assert m.of("slot_room") == [(["cdn.example.net"],)] and len(m.of("submit")) == 1
    assert list(m.looked[0].values()) == [["cdn.example.net"]]


def one_waits_for_a_slot(heavy=0.6, **plan) -> Mocks:
    """Two datasets, `first` with the share `heavy` of the weight: `second` is refused a host slot once and
    waits, and gets one at the round's next look."""
    two = [DatasetPlan("first", "TEM", heavy, False), DatasetPlan("second", "TEM", 1 - heavy, False)]
    plan = PlanResult(True, [], two, 1, levels=[1], patch=64, **plan)
    return Mocks(plan=plan, reservations={"stage-second": [ZENODO_FULL, Reservation(True)]})


async def test_a_dataset_that_waits_for_a_slot_keeps_the_gate_shut(env):
    """A dataset that waits for a slot is work the round still has to do: it is in play and unfinished, so the
    round stays at `sourcing` over it and is offered at `staged` once a look found room and it landed."""
    m = one_waits_for_a_slot()
    async with started(env, m, signal="go") as h:
        await until(lambda: len(m.of("register_dataset")) == 1, m=m)
        await settled(h, m)
        state = await h.query(MiaBuffer.status)
        assert sorted(d.status for d in state.datasets) == ["servable", "waiting-slot"]
        assert m.stages == ["planning", "sourcing"]
        await env.sleep(timedelta(minutes=5))
        await idle(h, m, "staged")
        assert {d.status for d in (await h.query(MiaBuffer.status)).datasets} == {"servable"}
    assert "Waiting" not in m.of("set_stage")[-1][2] and "Still running" not in m.of("set_stage")[-1][2]


async def test_a_slot_wait_is_unfinished_weight_at_an_open_gate(env):
    """`second` holds 5% of the weight and waits for a slot: under `ready.finished_weight` 0.9 the gate opens,
    and the board counts it with the datasets that still run, not with those that wait for something outside
    the round."""
    m = one_waits_for_a_slot(heavy=0.95, finished_weight=0.9)
    async with started(env, m, signal="go") as h:
        await idle(h, m, "staged")
        state = await h.query(MiaBuffer.status)
        board = m.of("set_stage")[-1][2]
    assert sorted(d.status for d in state.datasets) == ["servable", "waiting-slot"]
    assert "Still running: 1 dataset." in board and "Waiting:" not in board
    assert "Of the weight in play: 95% servable, 0% failed, 5% unfinished (ready.finished_weight 0.9)." in board


async def test_replay_buffer_history_slot_gate(recorder):
    """A run from before `slots-in-play`: its gate opened over a dataset that waited for a host slot, which
    joined at the round's next look. It replays as it ran.
    Its fixture was recorded with the command below and is never recorded again (docs/development.md):
    MIA_BUFFERS_RECORD_HISTORY=1 pixi run pytest tests/test_buffers_workflows.py::test_replay_buffer_history_slot_gate"""
    if os.environ.get("MIA_BUFFERS_RECORD_HISTORY"):
        m = one_waits_for_a_slot()
        async with started(recorder, m, signal="go") as h:
            await idle(h, m, "staged")
            await recorder.sleep(timedelta(minutes=5))
            await until(lambda: len(m.of("register_dataset")) == 2, m=m)
            await settled(h, m)
            SLOT_GATE_HISTORY.write_text(json.dumps(_scrub((await h.fetch_history()).to_json_dict()), indent=1) + "\n")
    history = WorkflowHistory.from_json("buffers-slot-gate", SLOT_GATE_HISTORY.read_text())
    await Replayer(workflows=[MiaBuffer]).replay_workflow(history)


async def test_replay_buffer_history_slots_in_play(recorder):
    """A run under `slots-in-play`: the round stays at `sourcing` while a dataset waits for a host slot and is
    offered at `staged` once it landed.
    Its fixture was recorded with the command below and is never recorded again (docs/development.md):
    MIA_BUFFERS_RECORD_HISTORY=1 pixi run pytest tests/test_buffers_workflows.py::test_replay_buffer_history_slots_in_play"""
    if os.environ.get("MIA_BUFFERS_RECORD_HISTORY"):
        m = one_waits_for_a_slot()
        async with started(recorder, m, signal="go") as h:
            await until(lambda: len(m.of("register_dataset")) == 1, m=m)
            await settled(h, m)
            await recorder.sleep(timedelta(minutes=5))
            await idle(h, m, "staged")
            text = json.dumps(_scrub((await h.fetch_history()).to_json_dict()), indent=1)
            SLOTS_IN_PLAY_HISTORY.write_text(text + "\n")
    history = WorkflowHistory.from_json("buffers-slots-in-play", SLOTS_IN_PLAY_HISTORY.read_text())
    await Replayer(workflows=[MiaBuffer]).replay_workflow(history)


async def test_a_dataset_that_would_start_to_wait_for_a_slot_after_the_timeout_is_dropped(env):
    """With one stage slot, one dataset waits for it (behind the other's stage job) past the timeout; its own
    job is then refused a host. Nothing drops a waiter after the day limit, so it is dropped where it would
    have begun to wait, and the round ends."""
    two = [DatasetPlan("first", "TEM", 0.6, False), DatasetPlan("second", "TEM", 0.4, False)]
    m = Mocks(
        plan=PlanResult(True, [], two, 1, levels=[1], patch=64, timeout_days=SHORT_DAYS),
        limits=SourcingLimits(1, 120, "http://svc:8765"),
        reservations={"stage": [Reservation(True), ZENODO_FULL]},
        gate=asyncio.Event(),  # the stage job that got the slot is held
    )
    async with started(env, m, signal="go") as h:
        await until(lambda: m.of("await"), m=m)
        for _ in range(400):  # until the day limit fired
            if any(e.event_type == EventType.EVENT_TYPE_TIMER_FIRED for e in (await h.fetch_history()).events):
                break
            await asyncio.sleep(0.05)
        m.gate.set()
        await ready(h, m)
        await until(lambda: len(m.of("release_lock")) == 2, m=m)
        await settled(h, m)
        state = await h.query(MiaBuffer.status)
    assert sorted((d.status, d.reason) for d in state.datasets) == [
        ("dropped", "still waiting-slot after 6e-05 days"),
        ("servable", ""),
    ]
    assert len(m.of("reserve")) == 2 and len(m.of("submit")) == 1
    # no look for room; the pass that ends names the dropped dataset's job as waiting no longer
    assert m.of("slot_room") == [([],)] and m.left == [("", [m.of("reserve")[1][1]])]


async def test_a_job_over_the_roots_jobs_at_once_waits_with_nothing_in_hand(env):
    """The concurrency cap's wait is the same answer to the same call: the lock and the slot go back, and the
    look asks how many more jobs the root may run."""
    over = Reservation(False, "root o/buffers#7: 20 jobs running, max_concurrent_jobs 20", wait=True)
    m = Mocks(plan=ONLY_U937, reservations={"stage": [over, Reservation(True)]})
    async with started(env, m, signal="go") as h:
        await until(lambda: m.of("release_lock"), m=m)
        await settled(h, m)
        assert dataset(await h.query(MiaBuffer.status), "u937").reason == over.reason and not m.of("submit")
        await env.sleep(timedelta(minutes=5))
        await idle(h, m, "staged")
    assert m.of("slot_room") == [([""],)] and len(m.of("submit")) == 1


async def test_dropped_files_mark_the_raw_row_and_stage_offline_without_a_quota_wait(env):
    """Files a person dropped are read from the cache alone and add nothing to it: no hosts, and a cache over its
    quota does not hold the record up."""
    only = PlanResult(True, [], [DatasetPlan("bcss", "histology-WSI", 1.0, True)], 1, levels=[1], patch=64)
    m = Mocks(plan=only, quotas={"bcss": QuotaCheck(False, over_by=5)})
    async with started(env, m) as h:
        await approve(h, m)
        await until(lambda: m.of("comment_drop"), m=m)
        await h.signal(MiaBuffer.dropped, "bcss")
        await ready(h, m)
    assert m.of("mark_asset") == [("raw", "bcss", {"state": "waiting-drop"})]
    assert m.names().index("mark_asset") < m.names().index("comment_drop") and not m.of("check_quota")
    ((_, stage),) = m.of("submit")
    assert stage.cache_writable is False and stage.hosts == []


async def test_heaviest_dataset_is_sourced_first(env):
    pool = [DatasetPlan("light", "TEM", 0.2, False), DatasetPlan("heavy", "TEM", 0.8, False)]
    m = Mocks(plan=PlanResult(True, [], pool, 2, levels=[1], patch=64))
    async with started(env, m) as h:
        await approve(h, m)
        await ready(h, m)
        state = await h.query(MiaBuffer.status)
        bindings = await scheduled(h, "read_binding")
    assert [args[1] for args in bindings[:2]] == ["heavy", "light"]
    assert [(d.record, d.weight) for d in state.datasets] == [("light", 0.2), ("heavy", 0.8)]


async def test_timeout_drops_a_blocked_dataset_that_holds_no_lock(env):
    """`blocked` is waiting: the timeout cancels the dataset, which never took its record's lock."""
    # a real-time timeout of ~5 s, as test_timeout_lets_a_staging_job_finish_then_announces_ready
    short = PlanResult(True, [], ONLY_U937.pool, 1, levels=[1], patch=64, timeout_days=6e-5)
    m = Mocks(plan=short, quotas={"u937": QuotaCheck(False, over_by=5)})
    async with started(env, m) as h:
        await approve(h, m)
        await idle(h, m, "stopped")
        state = await h.query(MiaBuffer.status)
    assert dataset(state, "u937").status == "dropped" and "still blocked" in dataset(state, "u937").reason
    assert not m.of("take_lock") and not m.of("release_lock") and not m.of("submit")


async def test_a_dataset_blocked_after_the_timeout_is_dropped_too(env):
    """With one stage slot, `second` waits for it (behind `first`'s stage job) past the timeout; the quota asked
    again in the slot is then over, so it is dropped rather than blocked forever, and the round ends."""
    two = [DatasetPlan("first", "TEM", 0.6, False), DatasetPlan("second", "TEM", 0.4, False)]
    short = PlanResult(True, [], two, 1, levels=[1], patch=64, timeout_days=SHORT_DAYS)
    m = Mocks(
        plan=short,
        quotas={"second": [QuotaCheck(True), QuotaCheck(False, over_by=5)]},  # room, until first's stage filled it
        limits=SourcingLimits(1, 120, "http://svc:8765"),
        gate=asyncio.Event(),
        gate_on="stage-first",
        quota_after={"second": "first"},
    )
    async with started(env, m) as h:
        await approve(h, m)
        await until(lambda: m.of("await") and len(m.of("check_quota")) == 2, m=m)  # second waits for the slot
        for _ in range(400):  # until the day limit fired
            if any(e.event_type == EventType.EVENT_TYPE_TIMER_FIRED for e in (await h.fetch_history()).events):
                break
            await asyncio.sleep(0.05)
        m.gate.set()
        await ready(h, m)
        await until(lambda: len(m.of("release_lock")) == 2, m=m)
        state = await h.query(MiaBuffer.status)
    assert {d.record: (d.status, d.reason) for d in state.datasets} == {
        "first": ("servable", ""),
        "second": ("dropped", "still blocked after 6e-05 days"),
    }
    assert order(m, "take_lock", "check_quota", "release_lock", record="second") == [
        "check_quota",  # room: on to the stage slot, which first holds
        "take_lock",  # after the slot wait
        "check_quota",  # asked again in the slot: over
        "release_lock",
        "check_quota",  # outside the slot: over, and the day limit has fired
    ]
    assert [args[1].record for args in m.of("submit")] == ["first"]


async def test_a_blocked_dataset_leaves_its_stage_slot_to_others(env):
    """The quota wait comes before the stage slot, so with one slot a blocked dataset does not hold up another
    dataset's stage."""
    two = [DatasetPlan("first", "TEM", 0.6, False), DatasetPlan("second", "TEM", 0.4, False)]
    m = Mocks(
        plan=PlanResult(True, [], two, 1, levels=[1], patch=64),
        quotas={"first": [QuotaCheck(False, over_by=5), QuotaCheck(True)]},
        limits=SourcingLimits(1, 120, "http://svc:8765"),
    )
    async with started(env, m) as h:
        await approve(h, m)
        await until(lambda: m.of("submit"), m=m)
        assert [args[1].record for args in m.of("submit")] == ["second"]  # while first is blocked
        assert dataset(await h.query(MiaBuffer.status), "first").status == "blocked"
        await env.sleep(timedelta(minutes=3))
        await ready(h, m)
    assert [args[1].record for args in m.of("submit")] == ["second", "first"]


async def test_a_dataset_that_waits_for_a_lock_leaves_its_stage_slot_to_others(env):
    """Another buffer holds `first`'s raw lock and stages the record meanwhile. With one stage slot, `first` gives
    the slot back while it waits, so `second` is staged; `first` then registers the other buffer's pyramid: the
    record is staged once."""
    two = [DatasetPlan("first", "TEM", 0.6, False), DatasetPlan("second", "TEM", 0.4, False)]
    unstaged = BindingInfo(True, "/s/first.yaml", "bh", ["zenodo.org"])
    m = Mocks(
        plan=PlanResult(True, [], two, 1, levels=[1], patch=64),
        locks={"first": [HELD, HELD, LockTaken(True)]},
        bindings={"first": [unstaged, replace(unstaged, staged=True)]},
        limits=SourcingLimits(1, 120, "http://svc:8765"),
        lock_first={"second": "first"},
    )
    async with started(env, m) as h:
        await approve(h, m)
        await until(lambda: m.of("register_dataset"), m=m)  # second is staged with the only slot
        assert dataset(await h.query(MiaBuffer.status), "first").status == "waiting-lock"
        await env.sleep(timedelta(minutes=10))
        await ready(h, m)
        state = await h.query(MiaBuffer.status)
    assert [args[1].record for args in m.of("submit")] == ["second"]  # first's record was staged by the other buffer
    assert {d.record: d.status for d in state.datasets} == {"first": "servable", "second": "servable"}
    assert order(m, "take_lock", "read_binding", "read_stage", "release_lock", record="first") == [
        "read_binding",
        "take_lock",  # held: the slot goes back
        "take_lock",
        "take_lock",
        "read_binding",  # with the lock: staged meanwhile
        "read_stage",
        "release_lock",
    ]
    (servable,) = [c[0] for c in m.of("comment") if c[1].endswith("first servable")]
    assert "staged by mia-buffers i9-e9 rec while this buffer waited" in servable


ON_DISK = BindingInfo(True, "/s/u937.yaml", "bh", ["zenodo.org"], sources=["zenodo.org"], staged=True)
REUSE_ORDER = ("read_binding", "take_lock", "check_quota", "read_stage", "submit", "register_dataset", "release_lock")


async def test_a_reuse_registers_under_the_lock_whatever_the_raw_quota_and_the_source(env):
    """The registry holds `second`'s pyramid. The round registers it under the record's lock, which the keeper
    takes before it evicts one, and the registration is given the lock to renew. A reuse reads no source and adds
    nothing to the raw cache: a raw cache over its quota does not hold it up, nor does the job of `first`, which
    has the only slot of their host."""
    two = [DatasetPlan("first", "TEM", 0.6, False), DatasetPlan("second", "TEM", 0.4, False)]
    m = Mocks(
        plan=PlanResult(True, [], two, 1, levels=[1], patch=64),
        bindings={"first": replace(ON_DISK, staged=False), "second": ON_DISK},
        quotas={"second": QuotaCheck(False, over_by=5)},
        limits=SourcingLimits(20, 120, "http://svc:8765", per_source=1),
        gate=asyncio.Event(),
        gate_on="stage-first",
    )
    async with started(env, m) as h:
        await approve(h, m)
        await until(lambda: m.of("submit") and m.of("register_dataset"), m=m)  # while first's job is at the gate
        assert [args[0] for args in m.of("register_dataset")] == ["second"]
        m.gate.set()
        await ready(h, m)
        state = await h.query(MiaBuffer.status)
    assert {d.record: d.status for d in state.datasets} == {"first": "servable", "second": "servable"}
    assert order(m, *REUSE_ORDER, record="second") == [
        "read_binding",
        "take_lock",
        "read_binding",  # with the lock: still there
        "read_stage",
        "register_dataset",
        "release_lock",
    ]
    assert ["raw", "second", "mia-buffers i7-e11 second"] in m.register_locks


async def test_a_pyramid_evicted_after_the_first_look_is_staged_again(env):
    """The keeper evicts u937's pyramid between the round's first look and its lock. The look under the lock
    finds it gone, and the record is staged as any other: after the quota wait, with one stage job."""
    m = Mocks(plan=ONLY_U937, bindings={"u937": [ON_DISK, replace(ON_DISK, staged=False)]})
    async with started(env, m) as h:
        await approve(h, m)
        await ready(h, m)
        state = await h.query(MiaBuffer.status)
    assert dataset(state, "u937").status == "servable" and len(m.of("submit")) == 1
    assert order(m, *REUSE_ORDER) == [
        "read_binding",
        "take_lock",
        "read_binding",  # with the lock: gone
        "release_lock",
        "check_quota",
        "take_lock",
        "read_binding",
        "submit",
        "read_stage",
        "register_dataset",
        "release_lock",
    ]
    (servable,) = [c[0] for c in m.of("comment") if c[1].endswith("u937 servable")]
    assert "reused" not in servable


async def test_a_reuse_gives_its_slot_back_while_another_owner_holds_the_lock(env):
    """Another owner (a stage job of the record, or the keeper) holds `first`'s lock. With one stage slot, the
    reuse gives the slot back while it waits, so `second` is staged; `first` is then registered from disk."""
    two = [DatasetPlan("first", "TEM", 0.6, False), DatasetPlan("second", "TEM", 0.4, False)]
    m = Mocks(
        plan=PlanResult(True, [], two, 1, levels=[1], patch=64),
        locks={"first": [HELD, HELD, LockTaken(True)]},
        bindings={"first": replace(ON_DISK, path="/s/first.yaml")},
        limits=SourcingLimits(1, 120, "http://svc:8765"),
    )
    async with started(env, m) as h:
        await approve(h, m)
        await until(lambda: m.of("register_dataset"), m=m)  # second is staged with the only slot
        assert dataset(await h.query(MiaBuffer.status), "first").status == "waiting-lock"
        await env.sleep(timedelta(minutes=10))
        await ready(h, m)
        state = await h.query(MiaBuffer.status)
    assert [args[1].record for args in m.of("submit")] == ["second"]
    assert {d.record: d.status for d in state.datasets} == {"first": "servable", "second": "servable"}
    assert not [args for args in m.of("check_quota") if "first" in args]


async def test_a_lock_lost_before_the_volumes_are_registered_is_looked_at_again(env):
    """The registration finds the record's lock no longer the round's (it lapsed under a slow registry and the
    keeper may have had it). Nothing is settled on that answer: after a lock waiter's wait the round takes the
    lock again, looks again and registers what is there."""
    m = Mocks(plan=ONLY_U937, bindings={"u937": ON_DISK}, lost={"u937": [True, False]})
    async with started(env, m) as h:
        await approve(h, m)
        found = await waits_on_lock(h, "u937")
        assert "lapsed" in found.reason and len(m.of("register_dataset")) == 1 and len(m.of("release_lock")) == 1
        await env.sleep(timedelta(minutes=10))
        await ready(h, m)
        state = await h.query(MiaBuffer.status)
    assert dataset(state, "u937").status == "servable" and not m.of("submit") and not m.of("check_quota")
    assert order(m, *REUSE_ORDER) == [
        "read_binding",
        "take_lock",
        "read_binding",
        "read_stage",
        "register_dataset",  # lost
        "release_lock",
        "take_lock",
        "read_binding",
        "read_stage",
        "register_dataset",
        "release_lock",
    ]


async def test_a_dataset_that_waits_for_a_stage_slot_holds_no_lock(env):
    """With one stage slot, `second` waits behind `first`'s job without its record's lock: nothing lapses, and no
    other buffer waits on a record nobody is staging. It takes the lock once the slot is its own."""
    two = [DatasetPlan("first", "TEM", 0.6, False), DatasetPlan("second", "TEM", 0.4, False)]
    m = Mocks(
        plan=PlanResult(True, [], two, 1, levels=[1], patch=64),
        limits=SourcingLimits(1, 120, "http://svc:8765"),
        gate=asyncio.Event(),
        gate_on="stage-first",
        quota_after={"second": "first"},
    )
    async with started(env, m) as h:
        await approve(h, m)
        await until(lambda: m.of("await") and len(m.of("check_quota")) == 2, m=m)  # second waits for the slot
        await settled(h, m)  # a take, were there one, is made by now
        assert [args[1] for args in m.of("take_lock")] == ["first"]
        m.gate.set()
        await ready(h, m)
    assert [args[1] for args in m.of("take_lock")] == ["first", "second"]
    assert [args[1].record for args in m.of("submit")] == ["first", "second"]


async def test_a_go_while_blocked_stops_the_blocked_dataset(env):
    """A new go abandons a blocked straggler: its task ends, so it neither asks the quota again nor takes the lock
    and stages once the cache has room."""
    two = [DatasetPlan("a", "TEM", 0.5, False), DatasetPlan("b", "TEM", 0.5, False)]
    m = Mocks(
        plan=PlanResult(True, [], two, 1, min_fraction=0.5, levels=[1], patch=64),
        quotas={"b": [QuotaCheck(False, over_by=5), QuotaCheck(True)]},
    )
    async with started(env, m) as h:
        await approve(h, m)
        await ready(h, m)  # a servable; b blocked
        await waits_on_lock(h, "b", "blocked")
        await h.signal(MiaBuffer.plan, ev("plan", "15"))
        await idle(h, m, "plan-review")
        before = order(m, "check_quota", "take_lock", record="b")
        await env.sleep(timedelta(minutes=10))
        await settled(h, m)
        state = await h.query(MiaBuffer.status)
    assert order(m, "check_quota", "take_lock", record="b") == before == ["check_quota"]
    assert [args[1].record for args in m.of("submit")] == ["a"] and state.round_id == "i7-e15"


async def test_cache_keeper_runs_one_keep_pass(env):
    from mia_buffers.models import KeeperReport
    from mia_buffers.workflows import MiaCacheKeeper

    passes = []

    @activity.defn(name="keep")
    async def keep(dry_run: bool = False) -> KeeperReport:
        passes.append(dry_run)
        return KeeperReport(scanned=2, evicted=["staged a"], over_quota={"raw": 5})

    tq = f"tq-{uuid.uuid4()}"
    async with Worker(env.client, task_queue=tq, workflows=[MiaCacheKeeper], activities=[keep]):
        report = await env.client.execute_workflow(MiaCacheKeeper.run, id=f"wf-{uuid.uuid4()}", task_queue=tq)
    assert report == KeeperReport(scanned=2, evicted=["staged a"], over_quota={"raw": 5}) and passes == [False]


# --- auto-approve, the status board, the shared ticker, the ready-state loop -----------------------

TWO = PlanResult(
    True,
    [],
    [DatasetPlan("a", "TEM", 0.5, False), DatasetPlan("b", "TEM", 0.5, False)],
    1,
    min_fraction=0.5,
    levels=[1],
    patch=64,
)


def ticker_timers_pending(events) -> list[int]:
    """The ids of the poll timers (under an hour) started and neither fired nor cancelled."""
    started_ids = {
        e.event_id
        for e in events
        if e.event_type == EventType.EVENT_TYPE_TIMER_STARTED
        and e.timer_started_event_attributes.start_to_fire_timeout.ToTimedelta() < timedelta(hours=1)
    }
    for e in events:
        if e.event_type == EventType.EVENT_TYPE_TIMER_FIRED:
            started_ids.discard(e.timer_fired_event_attributes.started_event_id)
        elif e.event_type == EventType.EVENT_TYPE_TIMER_CANCELED:
            started_ids.discard(e.timer_canceled_event_attributes.started_event_id)
    return sorted(started_ids)


async def test_auto_approve_does_not_skip_the_plan_gate_of_a_plan_round(env):
    """Spec §15: `buffer:plan` is the request to look at the plan, so it waits there even with auto_approve; the
    staged gate is then approved without a label."""
    m = Mocks(plan=replace(ONLY_U937, auto_approve=True))
    async with started(env, m) as h:  # a plan round
        await approve(h, m)
        await idle(h, m, "serving")  # the staged gate is auto-approved
    assert m.stages == ["planning", "plan-review", "sourcing", "staged", "serving"] and not m.of("refuse_label")
    assert not m.of("buffer_event")


async def test_board_is_written_on_every_status_change(env):
    m = Mocks(plan=ONLY_U937)
    async with started(env, m) as h:
        await approve(h, m)
        await ready(h, m)
        await until(lambda: len(m.board) == 3, m=m)
    assert m.board == [("u937", "pending"), ("u937", "staging"), ("u937", "servable")]
    assert {args[0] for args in m.of("mark_dataset")} == {"i7-e11"}


async def test_a_version_nobody_draws_from_stays_serving_until_it_is_retired(env):
    """spec buffer-states §3.3: `serving` is the one state a version serves in. An `idle` that still arrives is
    dropped and a `keep` is refused: neither writes a stage. A person's retire ends it."""
    m = Mocks(plan=ONLY_U937)
    async with started(env, m) as h:
        await approve(h, m)
        await ready(h, m)
        await h.signal(MiaBuffer.idle)
        await h.signal(MiaBuffer.idle, args=[None, "i7-e11"])
        await still_serves(h, m, "31")
        state = await h.query(MiaBuffer.status)
        assert state.idle_since is None and state.stage == "serving"
        await h.signal(MiaBuffer.retire, ev("retire", "32"))
        await idle(h, m, "retired")
        state = await h.query(MiaBuffer.status)
    assert m.stages == ["planning", "plan-review", "sourcing", "staged", "serving", "retired"]
    assert m.of("retire_buffer") == [("i7-e11",)] and state.retired and state.stage == "retired"
    assert not m.of("buffer_event")  # no event of the workflow's beside its stage writes
    # a buffer at `serving` rests: no pass is open, so `retired` is an entry of its own
    assert m.of("set_stage")[-1][1] == f"Retired by alice: released `i7-e11` (draws archived to {archive('i7-e11')})."
    assert m.of("refuse_label") == [("buffer:keep", NO_KEEP, "31")]


async def test_a_lifecycle_label_without_a_serving_version_is_refused(env):
    """`buffer:revoke` on an issue whose workflow had finished starts a fresh run with that signal: refused. (A
    retire is not: it is acted on wherever the buffer is.)"""
    m = Mocks()
    async with started(env, m, first=ev("revoke", "21"), signal="revoke") as h:
        await until(lambda: m.of("refuse_label"), m=m)
        await h.signal(MiaBuffer.revoke, ev("revoke", "22"))
        await until(lambda: len(m.of("refuse_label")) == 2, m=m)
        assert (await h.describe()).status.name == "RUNNING"
    assert m.of("refuse_label") == [
        ("buffer:revoke", "this buffer has no serving version", "21"),
        ("buffer:revoke", "this buffer has no serving version", "22"),
    ]
    assert not m.of("admit") and not m.of("retire_buffer")


async def test_degraded_rebuilds_from_the_raw_cache(env):
    """The zarr is gone but stage.json is still there, so the registry says the binding is staged: the rebuild must
    stage anyway (no reuse of the broken paths), with its own key, workspace and build dir (read_stage replaces)."""
    unstaged = BindingInfo(True, "/s/u937.yaml", "bh", ["zenodo.org"])
    m = Mocks(
        plan=ONLY_U937,
        bindings={"u937": [unstaged, unstaged, replace(unstaged, staged=True)]},  # sourcing reads it twice
        missing=[["u937"], ["u937"], []],  # asked again under the lock; the re-send comes after the rebuild
    )
    async with started(env, m) as h:
        await approve(h, m)
        await ready(h, m)
        await h.signal(MiaBuffer.degraded, DegradedSignal(["u937"], "pyramid missing: u937/v0.zarr", "i7-e11"))
        await until(lambda: any(c[0] == "rebuilt 1 dataset" for c in m.of("comment")), m=m)
        await h.signal(MiaBuffer.degraded, DegradedSignal(["u937"], "pyramid missing: u937/v0.zarr", "i7-e11"))
        await until(lambda: len(m.of("missing_records")) == 3, m=m)
        await settled(h, m)
        state = await h.query(MiaBuffer.status)
    assert len(m.of("read_binding")) == 4  # staged=True on both of the rebuild's reads, and staged anyway
    u937 = dataset(state, "u937")
    assert (u937.status, u937.rebuilds) == ("servable", 1) and state.stage == "serving"
    assert m.stages == ["planning", "plan-review", "sourcing", "staged", "serving"]
    assert not m.of("raw_ready") and m.of("prepare_stage") == [("u937",), ("u937", 1)]  # it reads upstream again
    assert [args[0] for args in m.of("submit")] == [job_key(7, "i7-e11", "u937"), job_key(7, "i7-e11", "u937", 1)]
    assert m.of("submit")[1][1].rebuild == 1 and m.of("read_stage") == [("u937",), ("u937", 1)]
    assert len(m.of("register_dataset")) == 2
    assert m.board[-4:] == [("u937", "servable"), ("u937", "pending"), ("u937", "staging"), ("u937", "servable")]


async def test_degraded_manual_dataset_rebuilds_without_a_new_drop(env):
    """The dropped files are in the raw cache (raw_ready): the rebuild stages from them, it asks no human again."""
    only = PlanResult(True, [], [DatasetPlan("bcss", "histology-WSI", 1.0, True)], 1, levels=[1], patch=64)
    m = Mocks(plan=only)
    async with started(env, m) as h:
        await approve(h, m)
        await until(lambda: m.of("comment_drop"), m=m)
        await h.signal(MiaBuffer.dropped, "bcss")
        await ready(h, m)
        await h.signal(MiaBuffer.degraded, DegradedSignal(["bcss"], "pyramid missing: bcss/v0.zarr"))
        await until(lambda: any(c[0] == "rebuilt 1 dataset" for c in m.of("comment")), m=m)
        state = await h.query(MiaBuffer.status)
    assert len(m.of("comment_drop")) == 1 and m.of("verify_drop") == [("bcss",)]
    assert dataset(state, "bcss").rebuilds == 1 and m.of("prepare_stage") == [("bcss",), ("bcss", 1)]


async def test_a_rebuild_reads_upstream_and_does_not_ask_for_the_raw_cache(env):
    m = Mocks(plan=ONLY_U937, missing=[["u937"]], raw_ready={"u937": False})
    async with started(env, m) as h:
        await approve(h, m)
        await ready(h, m)
        await h.signal(MiaBuffer.degraded, DegradedSignal(["u937"], "pyramid missing: u937/v0.zarr", "i7-e11"))
        await until(lambda: any(c[0] == "rebuilt 1 dataset" for c in m.of("comment")), m=m)
        state = await h.query(MiaBuffer.status)
    assert not m.of("raw_ready") and dataset(state, "u937").status == "servable"
    rebuild = m.of("submit")[1][1]
    assert rebuild.rebuild == 1 and rebuild.hosts == ["zenodo.org"] and rebuild.cache_writable is True


async def test_a_rebuild_follows_the_binding_not_the_plans_manual_mark(env):
    """A plan in a recorded history may mark a record `manual`; what the stage does is decided by the binding.
    A record so marked whose binding is reachable is staged online, and its rebuild reads upstream."""
    marked = replace(ONLY_U937, pool=[replace(ONLY_U937.pool[0], manual=True)])
    reachable = BindingInfo(True, "/s/u937.yaml", "bh", ["zenodo.org"])
    m = Mocks(plan=marked, bindings={"u937": reachable}, missing=[["u937"]], raw_ready={"u937": False})
    async with started(env, m) as h:
        await approve(h, m)
        await ready(h, m)
        await h.signal(MiaBuffer.degraded, DegradedSignal(["u937"], "pyramid missing: u937/v0.zarr", "i7-e11"))
        await until(lambda: any(c[0] == "rebuilt 1 dataset" for c in m.of("comment")), m=m)
        state = await h.query(MiaBuffer.status)
    assert not m.of("raw_ready") and not m.of("comment_drop") and dataset(state, "u937").status == "servable"
    assert [args[1].hosts for args in m.of("submit")] == [["zenodo.org"]] * 2


async def test_a_rebuild_of_a_record_dropped_for_its_host_is_raw_gone_once_its_files_left(env):
    """A record the plan does not mark, dropped by hand because the policy refuses its host: the stage is offline,
    so a rebuild whose files left the raw cache fails as `raw cache gone` and submits no job that could only fail."""
    refused_host = BindingInfo(True, "/s/u937.yaml", "bh", [], [["https://refused.example.org/a.zip", "a.zip"]])
    m = Mocks(plan=ONLY_U937, bindings={"u937": refused_host}, missing=[["u937"]], raw_ready={"u937": False})
    async with started(env, m) as h:
        await approve(h, m)
        await until(lambda: m.of("comment_drop"), m=m)
        await h.signal(MiaBuffer.dropped, "u937")
        await ready(h, m)
        await h.signal(MiaBuffer.degraded, DegradedSignal(["u937"], "pyramid missing: u937/v0.zarr", "i7-e11"))
        await idle(h, m, "stopped")
        state = await h.query(MiaBuffer.status)
    assert dataset(state, "u937").status == "failed" and dataset(state, "u937").reason == workflows.RAW_GONE
    assert m.of("raw_ready") == [("u937",)] and len(m.of("submit")) == 1


async def test_degraded_without_dropped_files_is_stopped_only_below_the_floor(env):
    """Files a person dropped exist nowhere else: once they left the raw cache, a pyramid that vanished cannot be
    staged again."""
    dropped = replace(TWO, pool=[replace(planned, manual=True) for planned in TWO.pool])
    m = Mocks(plan=dropped, raw_ready={"a": False, "b": False})
    async with started(env, m) as h:
        await approve(h, m)
        await until(lambda: len(m.of("comment_drop")) == 2, m=m)
        await h.signal(MiaBuffer.dropped, "a")
        await h.signal(MiaBuffer.dropped, "b")
        await ready(h, m)
        await h.signal(MiaBuffer.degraded, DegradedSignal(["a"], "pyramid missing: a/v0.zarr"))
        await until(lambda: any("`a` failed" in c[0] for c in m.of("comment")), m=m)
        await h.signal(MiaBuffer.degraded, DegradedSignal(["a"], "pyramid missing: a/v0.zarr"))  # the next keeper pass
        await settled(h, m)
        state = await h.query(MiaBuffer.status)
        assert (
            dataset(state, "a").status == "failed"
            and dataset(state, "a").reason == "pyramid missing and raw cache gone"
        )
        assert state.stage == "serving" and m.of("raw_ready") == [("a",)]
        await h.signal(MiaBuffer.degraded, DegradedSignal(["a", "b"], "pyramid missing: a/v0.zarr, b/v0.zarr"))
        await idle(h, m, "stopped")
        state = await h.query(MiaBuffer.status)
    assert m.of("raw_ready") == [("a",), ("b",)] and dataset(state, "b").status == "failed"
    detail = m.of("set_stage")[-1][1]
    assert "): 2 datasets;" in detail and "TEM" in detail


async def test_waiters_share_one_ticker(env):
    """Three datasets wait for their raw locks: one timer per tick, doubling while no status changes; a change (w's
    drop staged meanwhile) resets it to poll_minutes."""
    pool = [DatasetPlan(record, "TEM", 0.2, False) for record in ("x", "y", "z")] + [DatasetPlan("w", "TEM", 0.4, True)]
    m = Mocks(plan=PlanResult(True, [], pool, 4, levels=[1], patch=64), locks={r: HELD for r in ("x", "y", "z")})
    async with started(env, m) as h:
        await approve(h, m)
        for record in ("x", "y", "z"):
            await waits_on_lock(h, record)
        await until(lambda: m.of("comment_drop"), m=m)
        for _ in range(40):  # quiet: the ticks back off until the 16-minute timer
            if (await poll_timers(h))[-1:] == [16]:
                break
            await env.sleep(timedelta(minutes=1))
        await h.signal(MiaBuffer.dropped, "w")
        for _ in range(400):
            if dataset(await h.query(MiaBuffer.status), "w").status == "servable":
                break
            await asyncio.sleep(0.05)
        await env.sleep(timedelta(minutes=17))  # the 16 fires; w changed status meanwhile
        for _ in range(200):  # until the timer after the 16 started
            if (timers := await poll_timers(h)).index(16) < len(timers) - 1:
                break
            await asyncio.sleep(0.05)
        await settled(h, m)
        events = (await h.fetch_history()).events
    timers = [
        e.timer_started_event_attributes.start_to_fire_timeout.ToTimedelta() / timedelta(minutes=1)
        for e in events
        if e.event_type == EventType.EVENT_TYPE_TIMER_STARTED
        and e.timer_started_event_attributes.start_to_fire_timeout.ToTimedelta() < timedelta(hours=1)
    ]
    # one leading 2 more when a status changed during the first tick (the four datasets settle in any order)
    assert timers[: timers.index(16) + 2] in ([2, 4, 8, 16, 2], [2, 2, 4, 8, 16, 2])
    assert len(ticker_timers_pending(events)) <= 1
    fired = len(timers) - len(ticker_timers_pending(events))
    takes = [args[1] for args in m.of("take_lock")]
    assert [takes.count(record) for record in ("x", "y", "z")] == [fired + 1] * 3  # each tries once per tick


async def test_ticker_stops_with_the_round(env):
    """b is blocked on quota (it waits on the ticker) when a go abandons it: the ticker is cancelled with the
    round and no further timers fire."""
    m = Mocks(plan=TWO, quotas={"b": QuotaCheck(False, over_by=5)})
    async with started(env, m) as h:
        await approve(h, m)
        await ready(h, m)
        await waits_on_lock(h, "b", "blocked")
        await env.sleep(timedelta(minutes=3))
        await until(lambda: len(m.of("check_quota")) >= 2, m=m)
        await h.signal(MiaBuffer.plan, ev("plan", "15"))
        await idle(h, m, "plan-review")
        events = (await h.fetch_history()).events
        timers, checks = await poll_timers(h), len(m.of("check_quota"))
        await env.sleep(timedelta(hours=1))
        await settled(h, m)
        assert await poll_timers(h) == timers and len(m.of("check_quota")) == checks
    assert len(timers) >= 2 and ticker_timers_pending(events) == []


async def test_replay_buffer_history_d():
    """The run under `d-lifecycle` and `d-tick` and without `serving-state`: the plan auto-approves, u937 waits
    one tick for its raw lock, the buffer goes `ready`, `idle` when the keeper says so, back to `ready` on a keep
    and is retired. Today's MiaBuffer replays it and records no such run: it drops the keeper's `idle` and
    refuses a keep (spec buffer-states §3.6)."""
    history = WorkflowHistory.from_json("buffers-d-lifecycle", LIFECYCLE_HISTORY.read_text())
    await Replayer(workflows=[MiaBuffer]).replay_workflow(history)


async def test_a_keeper_signal_about_another_buffer_is_ignored(env):
    """After a go from the serving loop the earlier version stays registered and serving; the keeper's signals
    about it carry its id and must not retire or rebuild this round's version."""
    m = Mocks(plan=ONLY_U937)
    async with started(env, m) as h:
        await approve(h, m)
        await ready(h, m)
        await h.signal(MiaBuffer.retire, args=[None, "i7-e3"])
        await h.signal(MiaBuffer.degraded, DegradedSignal(["u937"], "pyramid missing: u937/v0.zarr", "i7-e3"))
        await still_serves(h, m)
    assert m.stages[-1] == "serving" and not m.of("retire_buffer") and not m.of("missing_records")


async def test_retire_abandons_a_rebuild_that_waits(env):
    """A rebuild whose raw lock is held elsewhere waits on the ticker; a retire does not wait for it."""
    m = Mocks(plan=ONLY_U937, locks={"u937": [LockTaken(True), HELD]})  # sourcing takes it once
    async with started(env, m) as h:
        await approve(h, m)
        await ready(h, m)
        await h.signal(MiaBuffer.degraded, DegradedSignal(["u937"], "pyramid missing: u937/v0.zarr", "i7-e11"))
        await waits_on_lock(h, "u937")
        await h.signal(MiaBuffer.retire, ev("retire", "32"))
        await idle(h, m, "retired")
        takes = len(m.of("take_lock"))
        await env.sleep(timedelta(hours=1))
        await settled(h, m)
        state = await h.query(MiaBuffer.status)
        events = (await h.fetch_history()).events
    assert m.of("retire_buffer") == [("i7-e11",)] and len(m.of("take_lock")) == takes
    assert dataset(state, "u937").reason == "abandoned: the buffer was retired" and ticker_timers_pending(events) == []


async def test_go_abandons_a_rebuild_that_waits(env):
    m = Mocks(plan=ONLY_U937, locks={"u937": [LockTaken(True), HELD]})  # sourcing takes it once
    async with started(env, m) as h:
        await approve(h, m)
        await ready(h, m)
        await h.signal(MiaBuffer.degraded, DegradedSignal(["u937"], "pyramid missing: u937/v0.zarr", "i7-e11"))
        await waits_on_lock(h, "u937")
        await h.signal(MiaBuffer.plan, ev("plan", "15"))
        await idle(h, m, "plan-review")
        state = await h.query(MiaBuffer.status)
    assert state.round_id == "i7-e15" and m.stages[-3:] == ["serving", "planning", "plan-review"]


async def test_lifecycle_labels_outside_the_serving_loop_are_refused_at_once(env):
    """In plan-review (where a rollover would lose them) and while stragglers still source after the approve."""
    m = Mocks(plan=ONE_GROUP)
    async with started(env, m) as h:
        await idle(h, m, "plan-review")
        await h.signal(MiaBuffer.revoke, ev("revoke", "21"))
        await until(lambda: m.of("refuse_label"), m=m)
        await approve(h, m)
        await ready(h, m)  # a servable, b waits for its drop
        await h.signal(MiaBuffer.revoke, ev("revoke", "22"))
        await until(lambda: len(m.of("refuse_label")) == 2, m=m)
    assert [(a[0], a[2]) for a in m.of("refuse_label")] == [("buffer:revoke", "21"), ("buffer:revoke", "22")]
    assert not m.of("retire_buffer")


# --- edge cases of a rebuild --------------------------------------------------------------------


async def test_a_rebuild_another_buffer_finished_while_this_one_waited_is_reused(env):
    """Two buffers share the artifact: the other one holds the raw lock while rebuilding it. Once the lock is ours
    the record is no longer missing, so the pyramid is registered as it is: no second stage job."""
    m = Mocks(
        plan=ONLY_U937,
        locks={"u937": [LockTaken(True), HELD, LockTaken(True)]},  # sourcing takes it once
        missing=[["u937"], []],  # missing when the keeper says so, back on disk once the lock is ours
    )
    async with started(env, m) as h:
        await approve(h, m)
        await ready(h, m)
        await h.signal(MiaBuffer.degraded, DegradedSignal(["u937"], "pyramid missing: u937/v0.zarr", "i7-e11"))
        await waits_on_lock(h, "u937")
        await env.sleep(timedelta(minutes=3))
        await until(lambda: any(c[0] == "rebuilt 1 dataset" for c in m.of("comment")), m=m)
        state = await h.query(MiaBuffer.status)
    assert len(m.of("submit")) == 1 and m.of("prepare_stage") == [("u937",)]
    assert m.of("read_stage") == [("u937",), ("u937", 1)] and len(m.of("register_dataset")) == 2
    servable = [c[0] for c in m.of("comment") if c[1] == "dataset i7-e11 u937 servable"]
    assert servable[-1].endswith("rebuilt by mia-buffers i9-e9 rec while this buffer waited and reused.")
    assert dataset(state, "u937").status == "servable" and state.stage == "serving"


async def test_the_keepers_retire_of_a_serving_version_retires_it(env):
    """spec buffer-states §3.3: the keeper retires a version nobody drew from for idle.hours and then
    retire_after_days. It says nothing first, and the run acts on its retire from `serving`."""
    m = Mocks(plan=ONLY_U937)
    async with started(env, m) as h:
        await approve(h, m)
        await ready(h, m)
        await h.signal(MiaBuffer.retire, args=[None, "i7-e11"])
        await idle(h, m, "retired")
        state = await h.query(MiaBuffer.status)
    assert m.of("retire_buffer") == [("i7-e11",)] and m.stages[-2:] == ["serving", "retired"]
    assert (
        state.retired and m.of("set_stage")[-1][1] == f"Retired: refs released; draws archived to {archive('i7-e11')}"
    )


async def test_a_go_after_a_stopped_round_retires_the_failed_rounds_buffer(env):
    """A round that ended stopped leaves its buffer registered; the next go retires it before planning, with a
    comment, so an issue has one live buffer. A round that never created a buffer has nothing to retire."""
    m = Mocks(plan=ONLY_U937, stage={"u937": StageResult(False, 0, ["raw 0: voxel size unknown"])})
    async with started(env, m) as h:
        await approve(h, m)
        await idle(h, m, "stopped")
        assert (await h.query(MiaBuffer.status)).buffer_id == "i7-e11"
        await h.signal(MiaBuffer.plan, ev("plan", "15"))
        await idle(h, m, "plan-review")
        state = await h.query(MiaBuffer.status)
    assert m.of("retire_buffer") == [("i7-e11",)] and state.round_id == "i7-e15" and state.buffer_id is None
    assert ("failed round's buffer `i7-e11` retired: refs released", "retired i7-e11") in m.of("comment")
    assert m.stages[-3:] == ["stopped", "planning", "plan-review"]


async def test_a_superseded_buffer_is_retired_by_the_keeper(env):
    """A go from the serving loop leaves the version registered and serving: the keeper's retire about it releases
    it and says so; the new round is untouched."""
    m = Mocks(plan=ONLY_U937)
    async with started(env, m) as h:
        await approve(h, m)
        await ready(h, m)
        await h.signal(MiaBuffer.plan, ev("plan", "15"))
        await idle(h, m, "plan-review")
        assert (await h.query(MiaBuffer.status)).superseded == ["i7-e11"]
        await h.signal(MiaBuffer.idle, args=[None, "i7-e11"])  # what a keeper of before sent: dropped
        await h.signal(MiaBuffer.retire, args=[None, "i7-e11"])  # nobody drew from it for long enough
        await until(lambda: m.of("retire_buffer"), m=m)
        await h.signal(MiaBuffer.retire, args=[None, "i7-e11"])  # the next keeper pass, before it saw the event
        await until(lambda: any(c[1] == "retired i7-e11" for c in m.of("comment")), m=m)
        await settled(h, m)
        state = await h.query(MiaBuffer.status)
    assert m.of("retire_buffer") == [("i7-e11",)] and state.superseded == [] and state.round_id == "i7-e15"
    assert ("superseded buffer `i7-e11` retired: refs released", "retired i7-e11") in m.of("comment")
    assert m.stages[-2:] == ["planning", "plan-review"] and not m.of("refuse_label") and not m.of("buffer_event")


async def test_a_lifecycle_label_while_sourcing_is_refused_at_once(env):
    m = Mocks(plan=ONLY_U937, gate=asyncio.Event(), gate_on="stage-u937")
    async with started(env, m) as h:
        await approve(h, m)
        await until(lambda: m.of("await"), m=m)  # the stage job runs: sourcing, not ready
        await h.signal(MiaBuffer.revoke, ev("revoke", "31"))
        await until(lambda: m.of("refuse_label"), m=m)
        m.gate.set()
        await ready(h, m)
    assert m.of("refuse_label") == [
        ("buffer:revoke", "1 datasets still sourcing; ask for `buffer:revoke` again once they settle", "31")
    ]


async def test_replay_buffer_history_d_rebuild(recorder):
    """The degraded path under `d-lifecycle` and `d-tick`: ready, the keeper finds u937's pyramid gone, it is still
    missing when asked again under the raw lock, so it is staged again with a job of its own and the buffer stays
    ready; as test_replay_buffer_history.
    Its fixture was recorded with the command below and is never recorded again (docs/development.md):
    MIA_BUFFERS_RECORD_HISTORY=1 pixi run pytest tests/test_buffers_workflows.py::test_replay_buffer_history_d_rebuild"""
    if os.environ.get("MIA_BUFFERS_RECORD_HISTORY"):
        m = Mocks(plan=ONLY_U937, missing=[["u937"]])
        async with started(recorder, m) as h:
            await approve(h, m)
            await ready(h, m)
            await h.signal(MiaBuffer.degraded, DegradedSignal(["u937"], "pyramid missing: u937/v0.zarr", "i7-e11"))
            await until(lambda: any(c[0] == "rebuilt 1 dataset" for c in m.of("comment")), m=m)
            await until(lambda: m.board.count(("u937", "servable")) == 2, m=m)  # the rebuild is on the board
            assert len(m.of("submit")) == 2 and len(m.of("missing_records")) == 2
            REBUILD_HISTORY.write_text(json.dumps(_scrub((await h.fetch_history()).to_json_dict()), indent=1) + "\n")
    history = WorkflowHistory.from_json("buffers-d-rebuild", REBUILD_HISTORY.read_text())
    await Replayer(workflows=[MiaBuffer]).replay_workflow(history)


# --- preparation requests: a buffer never waits on mia-data -------------------------

PREP_HISTORY = HISTORY.with_name("prep_history.json")
PREP_E_HISTORY = HISTORY.with_name("buffer_history_e.json")
NOT_PREPARED = "not prepared: prepare it first (Prepare these datasets, on the page)"


class PrepMocks(Held):
    """The activities MiaPrep calls, recorded; `statuses` gives each record's prep_status answers in turn (the last
    repeats; default `unprepared`)."""

    def __init__(
        self,
        records=("a", "b", "c"),
        outcomes=None,
        statuses=None,
        admit_error="",
        status_error="",
        days=1,
        nudge_errors=None,
        comment_error="",
        slow=(),
    ):
        self.slow, self.gate = set(slow), asyncio.Event()  # records whose nudge waits for the gate
        self.calls: list[tuple[str, tuple]] = []
        self.days = days  # the request's timeout_days
        self.records, self.outcomes, self.statuses = list(records), outcomes or {}, statuses or {}
        self.admit_error, self.status_error = admit_error, status_error
        self.nudge_errors, self.comment_error = nudge_errors or {}, comment_error  # record -> its nudge's error

    def acts(self):
        rec = lambda name, *a: self.calls.append((name, a))  # noqa: E731

        @activity.defn(name="prep_admit")
        async def prep_admit(issue: int, event_id: str) -> PrepPins:
            rec("prep_admit", event_id)
            if self.admit_error:
                raise ApplicationError(self.admit_error, non_retryable=True)
            return PrepPins(f"p{issue}-e{event_id}", "c" * 40, self.records, self.days, issue)

        @activity.defn(name="limits")
        async def limits() -> SourcingLimits:
            return SourcingLimits(2, 120, "http://svc:8765")

        @activity.defn(name="set_prep_stage")
        async def set_prep_stage(issue: int, stage: str, state: PrepState | None = None, detail: str = "") -> None:
            if state and state.pass_stage:  # the write carries the open pass's result (spec job-records §3.6)
                rec("result", state.pass_stage, state.result, stage)
            rec("set_prep_stage", stage, detail)

        @activity.defn(name="prep_stage_result")
        async def prep_stage_result(issue: int, state: PrepState) -> None:
            rec("result", state.pass_stage, state.result, None)

        @activity.defn(name="prep_nudge")
        async def prep_nudge(round_id: str, record: str) -> PrepOutcome:
            rec("prep_nudge", round_id, record)
            if record in self.slow:
                await self.hold(self.gate)
            if record in self.nudge_errors:
                raise ApplicationError(self.nudge_errors[record], non_retryable=True)
            return self.outcomes.get(record, PrepOutcome(record, "nudged", 5))

        @activity.defn(name="comment_prep")
        async def comment_prep(issue: int, round_id: str, outcomes: list[PrepOutcome]) -> None:
            rec("comment_prep", round_id, outcomes)
            if self.comment_error:
                raise ApplicationError(self.comment_error, non_retryable=True)

        @activity.defn(name="prep_status")
        async def prep_status(records: list[str]) -> dict[str, str]:
            rec("prep_status", list(records))
            if self.status_error:
                raise ApplicationError(self.status_error, non_retryable=True)
            return {record: turn(self.statuses, record, "unprepared") for record in records}

        @activity.defn(name="refuse_label")
        async def refuse_label(issue: int, label: str, reason: str, event_id: str) -> None:
            rec("refuse_label", label, reason, event_id)

        @activity.defn(name="paused")
        async def paused() -> bool:
            return False

        @activity.defn(name="prep_cancel")
        async def prep_cancel(issue: int, records: list[str]) -> list[str]:
            rec("prep_cancel", issue, list(records))
            return list(records)

        return [
            prep_admit,
            limits,
            set_prep_stage,
            prep_stage_result,
            prep_nudge,
            comment_prep,
            prep_status,
            refuse_label,
            paused,
            prep_cancel,
        ]

    def of(self, name):
        return [c[1] for c in self.calls if c[0] == name]

    @property
    def stages(self):
        return [a[0] for a in self.of("set_prep_stage")]


@contextlib.asynccontextmanager
async def prep_started(env, m, state=None, signal="go"):
    """Start a request's round; `state` and `signal`: the state a run takes over and what it is told first."""
    tq = f"tq-{uuid.uuid4()}"
    async with Worker(env.client, task_queue=tq, workflows=[workflows.MiaPrep], activities=m.acts()):
        h = await env.client.start_workflow(
            workflows.MiaPrep.run,
            state or PrepState(8),
            id=f"wf-{uuid.uuid4()}",
            task_queue=tq,
            start_signal=signal,
            start_signal_args=[ev("go", "21")] if signal == "go" else [],
        )
        try:
            yield h
        finally:
            with contextlib.suppress(RPCError):  # a test may have cancelled it already
                await h.terminate()


async def prep_settled(h, m, stage):
    """Wait until set_prep_stage(stage) ran and the workflow is blocked again."""
    await until(lambda: m.stages[-1:] == [stage], m=m)
    for _ in range(500):
        if (await h.fetch_history()).events[-1].event_type in IDLE_EVENTS:
            return
        await asyncio.sleep(0.02)
    raise AssertionError("workflow never went idle")


async def polled(env, m, count):
    """Skip time until prep_status ran `count` times (the poll's timer may start after a skip, so skip again)."""
    for _ in range(50):
        if len(m.of("prep_status")) >= count:
            return
        await env.sleep(timedelta(minutes=5))
        await asyncio.sleep(0.05)
    raise AssertionError(f"prep_status never ran {count} times; calls so far: {m.calls}")


def prep_round():
    """a opened, b already prepared, c in progress; a and c turn prepared on the second poll."""
    return PrepMocks(
        outcomes={
            "a": PrepOutcome("a", "opened", 4),
            "b": PrepOutcome("b", "prepared"),
            "c": PrepOutcome("c", "in-progress", 6),
        },
        statuses={"a": ["unprepared", "prepared"], "b": "prepared", "c": ["in-progress", "prepared"]},
    )


async def test_prep_round_opens_nudges_and_closes_done(env):
    m = prep_round()
    async with prep_started(env, m) as h:
        await until(lambda: m.of("comment_prep"), m=m)
        await h.signal(workflows.MiaPrep.go, ev("go", "22"))  # a round is running: busy
        await h.signal(workflows.MiaPrep.go, ev("go", "21"))  # a redelivery of the round's own go: ignored
        await polled(env, m, 2)
        await prep_settled(h, m, "done")
        state = await h.query(workflows.MiaPrep.status)
    assert m.of("prep_admit") == [("21",)] and m.stages == ["requested", "done"]
    assert [a[1] for a in m.of("prep_nudge")] == ["a", "b", "c"] and m.of("prep_nudge")[0][0] == "p8-e21"
    ((round_id, outcomes),) = m.of("comment_prep")
    assert round_id == "p8-e21" and [o.outcome for o in outcomes] == ["opened", "prepared", "in-progress"]
    # b settled at the nudge; every record is looked at once more before the request ends
    assert m.of("prep_status") == [(["a", "c"],), (["a", "c"],), (["a", "b", "c"],)]
    assert m.of("set_prep_stage")[-1][0] == "done" and "requested datasets are prepared" in m.of("result")[-1][1]
    assert m.of("refuse_label") == [("prep:go", workflows.BUSY, "22")]
    assert state.settled == {"a": "prepared", "b": "prepared", "c": "prepared"} and state.stage == "done"
    # `requested` is the request's one pass: the write that sets `done` carries its result
    assert m.of("result") == [("requested", "3 of 3 requested datasets are prepared.", "done")]
    assert (state.passes, state.pass_stage) == ({"requested": 1}, "")


async def test_prep_stopped_on_timeout(env):
    m = PrepMocks(
        outcomes={"c": PrepOutcome("c", "done-unpublished", 6)},
        statuses={"a": "prepared", "b": "working"},
        days=SHORT_DAYS,
    )  # b never settles: still preparing at the day limit
    async with prep_started(env, m) as h:
        await prep_settled(h, m, "stopped")
        state = await h.query(workflows.MiaPrep.status)
    detail = m.of("set_prep_stage")[-1][1]
    assert m.stages == ["requested", "stopped"] and "says why: 1 dataset; not prepared after" in detail
    assert detail.endswith("days: 1 dataset") and state.settled == {"a": "prepared", "c": "needs human"}
    # the write that sets `stopped` carries the pass that ended there, with what it came to
    assert m.of("result") == [("requested", "1 of 3 requested datasets are prepared.", "stopped")]


async def test_prep_is_done_when_each_dataset_is_prepared_or_shelved(env):
    """A shelved dataset settles like a prepared one: a person set it aside, so the request does not wait for it."""
    statuses = {"a": "prepared", "b": "shelved", "c": "shelved"}
    m = PrepMocks(outcomes={"c": PrepOutcome("c", "shelved")}, statuses=statuses)
    async with prep_started(env, m) as h:
        await polled(env, m, 1)
        await prep_settled(h, m, "done")
    assert m.stages == ["requested", "done"] and m.of("set_prep_stage")[-1][1] == ""
    assert m.of("result") == [("requested", "1 of 3 requested datasets are prepared, 2 shelved.", "done")]


async def test_prep_looks_at_every_dataset_once_more_before_it_rests(env):
    """c stopped at once and a person shelved it while b was still preparing: the request polled b alone, so it
    asks about every record once more before resting and finds nothing left for a human."""
    m = PrepMocks(
        outcomes={"c": PrepOutcome("c", "done-unpublished", 6)},
        statuses={"a": "prepared", "b": ["working", "prepared"], "c": "shelved"},
    )
    async with prep_started(env, m) as h:
        await polled(env, m, 2)
        await prep_settled(h, m, "done")
        state = await h.query(workflows.MiaPrep.status)
    assert m.of("prep_status") == [(["a", "b"],), (["b"],), (["a", "b", "c"],)]
    assert m.stages == ["requested", "done"] and state.settled == {"a": "prepared", "b": "prepared", "c": "shelved"}


def revoked_meanwhile(**more):
    """a was prepared when the request started and its saved set is rejected while b is still preparing; its
    rework then prepares it again."""
    return PrepMocks(
        outcomes={"a": PrepOutcome("a", "prepared"), "c": PrepOutcome("c", "shelved")},
        statuses={"a": ["revoked", "working", "prepared"], "b": ["working", "prepared"], "c": "shelved"},
        **more,
    )


async def test_prep_follows_a_dataset_that_was_revoked_after_it_settled(env):
    """The request does not end `done` on what it saw of a when it started: the look at every record finds a
    revoked, and a is followed like any dataset that is not prepared, until its rework prepares it again."""
    m = revoked_meanwhile()
    async with prep_started(env, m) as h:
        await polled(env, m, 6)
        await prep_settled(h, m, "done")
        state = await h.query(workflows.MiaPrep.status)
    looks = [(["b"],), (["b"],), (["a", "b", "c"],), (["a"],), (["a"],), (["a", "b", "c"],)]
    assert m.of("prep_status") == looks and m.stages == ["requested", "done"]
    assert state.settled == {"a": "prepared", "b": "prepared", "c": "shelved"}


async def test_prep_stops_on_a_dataset_that_stays_revoked(env):
    """Every dataset had settled when the request started, and a's saved set was rejected since with no rework
    that prepares it: the request rests at `stopped` counting a, never at `done`."""
    statuses = {"a": "revoked", "b": "prepared", "c": "shelved"}
    outcomes = {"a": PrepOutcome("a", "prepared"), "b": PrepOutcome("b", "prepared"), "c": PrepOutcome("c", "shelved")}
    m = PrepMocks(outcomes=outcomes, statuses=statuses, days=SHORT_DAYS)
    async with prep_started(env, m) as h:
        await prep_settled(h, m, "stopped")
        state = await h.query(workflows.MiaPrep.status)
    assert m.stages == ["requested", "stopped"] and m.of("set_prep_stage")[-1][1].endswith("days: 1 dataset")
    assert state.settled == {"b": "prepared", "c": "shelved"}


async def test_a_stopped_request_moves_to_done_when_told_its_datasets_settled(env):
    """A request whose round ended `stopped` looks at its datasets once as it rests (one may have settled between
    its last look and the stage write buffer-api watches) and is told (`recheck`) when one of them is shelved or
    becomes prepared: it stays while any is neither, and is done once each is."""
    m = PrepMocks(
        outcomes={"a": PrepOutcome("a", "prepared"), "b": PrepOutcome("b", "prepared")},
        statuses={"a": "prepared", "b": "prepared", "c": ["needs human"] * 4 + ["shelved"]},
    )
    async with prep_started(env, m) as h:
        await polled(env, m, 1)
        await prep_settled(h, m, "stopped")
        await until(lambda: len(m.of("prep_status")) == 3, m=m)  # the last look of the round, the look at rest
        await h.signal(workflows.MiaPrep.recheck)  # c still needs a human
        await until(lambda: len(m.of("prep_status")) == 4, m=m)
        assert m.stages == ["requested", "stopped"]
        await h.signal(workflows.MiaPrep.recheck)  # c was shelved
        await prep_settled(h, m, "done")
        state = await h.query(workflows.MiaPrep.status)
        await h.signal(workflows.MiaPrep.recheck)  # done already: nothing is read
        await h.signal(workflows.MiaPrep.go, ev("go", "21"))  # a redelivery, sent to see the recheck was handled
        await settled(h, m)
    assert m.of("prep_status") == [(["c"],), *[(["a", "b", "c"],)] * 4]
    detail = "2 of 3 requested datasets are prepared, 1 shelved."
    assert m.of("set_prep_stage")[-1] == ("done", detail)
    assert state.stage == "done" and state.settled == {"a": "prepared", "b": "prepared", "c": "shelved"}


async def test_prep_registry_outage_ends_stopped(env):
    m = PrepMocks(status_error="RegistryError: buffer-api unreachable")
    async with prep_started(env, m) as h:
        await polled(env, m, 1)
        await prep_settled(h, m, "stopped")
    assert m.stages == ["requested", "stopped"] and "buffer-api unreachable" in m.of("set_prep_stage")[-1][1]


async def test_prep_admit_error_is_stopped(env):
    m = PrepMocks(admit_error="ValueError: records not in the catalog at cccc: nope")
    async with prep_started(env, m) as h:
        await prep_settled(h, m, "stopped")
    assert m.stages == ["stopped"] and "records not in the catalog" in m.of("set_prep_stage")[0][1]
    assert not m.of("prep_nudge") and not m.of("comment_prep")


async def test_prep_a_failed_nudge_settles_that_record_alone(env):
    """b's nudge fails and c is done but unpublished: both need a human, while a is still followed to prepared."""
    m = PrepMocks(
        outcomes={"c": PrepOutcome("c", "done-unpublished", 6, "no binding.yaml")},
        statuses={"a": "prepared"},
        nudge_errors={"b": "ValueError: record b: unclear modality"},
    )
    async with prep_started(env, m) as h:
        await polled(env, m, 1)
        await prep_settled(h, m, "stopped")
        await until(lambda: len(m.of("prep_status")) == 3, m=m)
        state = await h.query(workflows.MiaPrep.status)
    ((_, outcomes),) = m.of("comment_prep")
    assert [(o.record, o.outcome) for o in outcomes] == [("a", "nudged"), ("b", "unknown"), ("c", "done-unpublished")]
    assert "unclear modality" in outcomes[1].note
    # the poll, the last look at every record, the look as it rests
    assert m.of("prep_status") == [(["a"],), (["a", "b", "c"],), (["a", "b", "c"],)]
    detail = m.of("set_prep_stage")[-1][1]
    assert (
        "says why: 2 datasets" in detail and "unclear modality" not in detail
    )  # the outcomes table has each one's reason
    assert "`a`" not in detail and state.settled == {"a": "prepared", "b": "needs human", "c": "needs human"}


async def test_prep_follows_a_dataset_until_its_status_says_a_human_is_needed(env):
    """spec overview §3.4: a dataset the repair agent works on, or whose set the judge looks at, is followed; the
    request settles it once its status says `needs human`, and one whose round a person ended (its row says
    `stopped`, its status asks for nobody) is named apart."""
    m = PrepMocks(
        statuses={
            "a": ["working", "in repair", "working", "needs human"],
            "b": ["in-progress", "stopped"],
            "c": "prepared",
        }
    )
    async with prep_started(env, m) as h:
        await polled(env, m, 4)
        await prep_settled(h, m, "stopped")
        state = await h.query(workflows.MiaPrep.status)
    assert m.of("prep_status")[:4] == [(["a", "b", "c"],), (["a", "b"],), (["a"],), (["a"],)]
    assert state.settled == {"a": "needs human", "b": "stopped", "c": "prepared"}
    detail = m.of("set_prep_stage")[-1][1]
    assert "needs a human, the outcomes table or its dataset's page says why: 1 dataset" in detail
    assert "its round was ended and it is not prepared: 1 dataset" in detail and "not prepared after" not in detail


async def test_prep_cancel_stops_opening_issues(env):
    """A cancel during the nudges ends the workflow cancelled: no further record is nudged, no stage is set."""
    m = PrepMocks(slow={"b"})
    # its own server: a cancelled workflow leaves the shared time-skipping server unable to skip time afterwards
    async with await WorkflowEnvironment.start_time_skipping() as own, prep_started(own, m) as h:
        await until(lambda: len(m.of("prep_nudge")) == 2, m=m)
        await h.cancel()
        with pytest.raises(WorkflowFailureError) as error:
            await h.result()
        m.gate.set()  # the nudge in flight completes against the finished workflow
    assert isinstance(error.value.cause, CancelledError)
    assert [a[1] for a in m.of("prep_nudge")] == ["a", "b"] and m.stages == ["requested"] and not m.of("comment_prep")


async def test_prep_a_failed_outcomes_comment_keeps_polling(env):
    m = PrepMocks(records=["a"], statuses={"a": "prepared"}, comment_error="GitHubError: 502")
    async with prep_started(env, m) as h:
        await polled(env, m, 1)
        await prep_settled(h, m, "done")
        state = await h.query(workflows.MiaPrep.status)
    assert m.stages == ["requested", "done"] and [o.outcome for o in state.outcomes] == ["nudged"]


async def test_buffer_fails_an_unprepared_record_instead_of_waiting(env):
    """e-prep: a record without a binding fails at once; mia-data is not nudged and nothing waits on it."""
    m = Mocks(plan=ONE_GROUP, unbound={"b"})  # a alone is half the group: ready
    async with started(env, m) as h:
        await approve(h, m)
        await ready(h, m)
        state = await h.query(MiaBuffer.status)
    assert dataset(state, "b").status == "failed" and dataset(state, "b").reason == NOT_PREPARED
    assert not m.of("nudge_dataset") and not m.of("comment_drop") and state.ready
    assert any(a[0] == f"`b` failed: {NOT_PREPARED}" for a in m.of("comment"))


async def test_replay_prep_history(recorder):
    """The recorded prep:go → requested → polls → done run must replay on today's MiaPrep.
    Its fixture was recorded with the command below and is never recorded again (docs/development.md):
    MIA_BUFFERS_RECORD_HISTORY=1 pixi run pytest tests/test_buffers_workflows.py::test_replay_prep_history"""
    if os.environ.get("MIA_BUFFERS_RECORD_HISTORY"):
        m = prep_round()
        async with prep_started(recorder, m) as h:
            await polled(recorder, m, 2)
            await prep_settled(h, m, "done")
            PREP_HISTORY.write_text(json.dumps(_scrub((await h.fetch_history()).to_json_dict()), indent=1) + "\n")
    history = WorkflowHistory.from_json("prep-recorded", PREP_HISTORY.read_text())
    await Replayer(workflows=[workflows.MiaPrep]).replay_workflow(history)


async def test_replay_prep_history_r(recorder):
    """The prep:go → requested → polls → done run under the `stage-results` patch, as test_replay_prep_history.
    Its fixture was recorded with the command below and is never recorded again (docs/development.md):
    MIA_BUFFERS_RECORD_HISTORY=1 pixi run pytest tests/test_buffers_workflows.py::test_replay_prep_history_r"""
    if os.environ.get("MIA_BUFFERS_RECORD_HISTORY"):
        m = prep_round()
        async with prep_started(recorder, m) as h:
            await polled(recorder, m, 2)
            await prep_settled(h, m, "done")
            history = (await h.fetch_history()).to_json_dict()
            PREP_RESULTS_HISTORY.write_text(json.dumps(_scrub(history), indent=1) + "\n")
    history = WorkflowHistory.from_json("prep-stage-results", PREP_RESULTS_HISTORY.read_text())
    await Replayer(workflows=[workflows.MiaPrep]).replay_workflow(history)


async def test_replay_buffer_history_e(recorder):
    """The run under `e-prep`: b has no binding and fails at once, a alone makes the buffer ready; as
    test_replay_buffer_history.
    Its fixture was recorded with the command below and is never recorded again (docs/development.md):
    MIA_BUFFERS_RECORD_HISTORY=1 pixi run pytest tests/test_buffers_workflows.py::test_replay_buffer_history_e"""
    if os.environ.get("MIA_BUFFERS_RECORD_HISTORY"):
        m = Mocks(plan=ONE_GROUP, unbound={"b"})
        async with started(recorder, m) as h:
            await approve(h, m)
            await ready(h, m)
            PREP_E_HISTORY.write_text(json.dumps(_scrub((await h.fetch_history()).to_json_dict()), indent=1) + "\n")
    history = WorkflowHistory.from_json("buffers-e-prep", PREP_E_HISTORY.read_text())
    await Replayer(workflows=[MiaBuffer]).replay_workflow(history)


# --- budgets and the pause ---------------------------------------------------------


async def test_a_stage_job_is_reserved_and_settled_once_with_what_it_transferred(env):
    m = Mocks(plan=ONLY_U937, stage={"u937": StageResult(True, 1, bytes_fetched=4096)})
    async with started(env, m, signal="go") as h:
        await idle(h, m, "staged")
    assert [(a[0], a[2]) for a in m.of("reserve")] == [("o/buffers#7", "stage")]
    assert m.of("reserve")[0][1] == m.of("submit")[0][0]
    assert [(a[1], a[3]) for a in m.of("settle")] == [(m.of("submit")[0][0], 4096)]


async def test_a_failed_stage_settles_what_its_report_says(env):
    failed = StageResult(False, errors=["boom"], bytes_fetched=1234)  # the harness writes the count in a failed report
    m = Mocks(plan=ONLY_U937, stage={"u937": failed}, states={"stage-u937": ("EXIT", 1)})
    async with started(env, m, signal="go") as h:
        await idle(h, m, "stopped")
    assert [(a[1], a[3]) for a in m.of("settle")] == [(m.of("submit")[0][0], 1234)]


async def test_a_stage_killed_with_no_report_fails_the_dataset_and_settles_zero(env):
    m = Mocks(plan=ONLY_U937, states={"stage-u937": ("KILLED", None)})
    async with started(env, m, signal="go") as h:
        await idle(h, m, "stopped")
        state = await h.query(MiaBuffer.status)
    assert dataset(state, "u937").status == "failed" and "ended in state KILLED" in dataset(state, "u937").reason
    assert not m.of("read_stage") and [(a[1], a[3]) for a in m.of("settle")] == [(m.of("submit")[0][0], 0)]


async def test_a_refused_reservation_fails_the_dataset_with_the_reason(env):
    refused = Reservation(False, "root o/buffers#7: 200 jobs launched, max_jobs 200")
    m = Mocks(plan=ONLY_U937, reservations={"stage": refused})
    async with started(env, m, signal="go") as h:
        await idle(h, m, "stopped")
        state = await h.query(MiaBuffer.status)
    assert dataset(state, "u937").status == "failed" and "max_jobs 200" in dataset(state, "u937").reason
    assert "submit" not in m.names()


async def test_paused_stops_a_buffer_round_and_a_prep_round(env):
    m = Mocks(plan=ONLY_U937, paused=True)
    async with started(env, m, signal="go") as h:
        await idle(h, m, "stopped")
    assert m.of("set_stage")[-1][1].startswith("paused by the operator") and "plan" not in m.names()


# --- the gate approve is assessed per artifact ------------------------------------


async def test_the_gate_approve_is_assessed_per_artifact_before_the_version_serves(env):
    m = Mocks()
    async with started(env, m, signal="go") as h:
        await idle(h, m, "staged")
        await h.signal(MiaBuffer.dropped, "bcss")
        await until(lambda: any("`bcss` | servable" in c[0] for c in staged_comments(m)), m=m)
        await idle(h, m, "staged")
        await approve_staged(h, m)
        await idle(h, m, "serving")
        state = await h.query(MiaBuffer.status)
    assert m.of("assess_board") == [("i7-e11", "approve", "human:alice")] and state.approved_by == "human:alice"
    serving = len(m.names()) - 1 - m.names()[::-1].index("set_stage")  # the stage write that lets consumers draw
    assert m.stages[-1] == "serving" and m.names().index("assess_board") < serving and not m.of("buffer_event")


async def test_a_refused_artifact_is_unregistered_and_its_dataset_fails_at_the_approve(env):
    m = Mocks(plan=TWO, assess_refused={"a": "rejected by human:bob at t: revoked"})
    async with started(env, m, signal="go") as h:
        await idle(h, m, "staged")
        await approve_staged(h, m)
        await idle(h, m, "serving")  # TWO's min_fraction is 0.5: b alone keeps the group at its floor
        state = await h.query(MiaBuffer.status)
    assert m.of("unregister_volumes") == [("i7-e11", "a")]
    assert dataset(state, "a").status == "failed"
    assert dataset(state, "a").reason == "refused: rejected by human:bob at t: revoked"
    assert state.accepted == {"TEM": 0.5}


async def test_every_artifact_refused_is_stopped_not_ready(env):
    m = Mocks(plan=ONLY_U937, assess_refused={"u937": "rejected by human:bob at t: revoked"})
    async with started(env, m, signal="go") as h:
        await idle(h, m, "staged")
        await approve_staged(h, m)
        await idle(h, m, "stopped")
    assert "buffer_event" not in m.names() and "refused" in m.of("set_stage")[-1][1]


async def test_auto_approve_writes_no_assessment(env):
    m = Mocks(plan=replace(ONLY_U937, auto_approve=True))
    async with started(env, m, signal="go") as h:
        await idle(h, m, "serving")
        state = await h.query(MiaBuffer.status)
    assert "assess_board" not in m.names() and state.approved_by == ""


async def test_a_refused_staged_artifact_is_not_reused(env):
    staged = BindingInfo(
        True, "/s/u937.yaml", "bh", ["zenodo.org"], staged=True, artifact="art-u", refused="human:bob at t: revoked"
    )
    m = Mocks(plan=ONLY_U937, bindings={"u937": staged})
    async with started(env, m, signal="go") as h:
        await idle(h, m, "stopped")
        state = await h.query(MiaBuffer.status)
    assert dataset(state, "u937").status == "failed"
    assert dataset(state, "u937").reason == "staged artifact art-u is refused: human:bob at t: revoked"
    assert "read_stage" not in m.names() and "submit" not in m.names()


# --- the keeper's revoked signal ---------------------------------------------------


async def test_a_revoked_signal_unregisters_the_record_and_serves_on_at_the_floor(env):
    m = Mocks(plan=TWO)
    async with started(env, m) as h:
        await approve(h, m)
        await ready(h, m)
        signal = RevokedSignal(["a"], ["a/v0.zarr"], "quarantined: a/v0.zarr", "i7-e11")
        await h.signal(MiaBuffer.revoked, signal)
        await until(lambda: any("serving without" in c[0] for c in m.of("comment")), m=m)
        state = await h.query(MiaBuffer.status)
    assert m.of("unregister_volumes") == [("i7-e11", "a")]
    assert dataset(state, "a").status == "failed" and dataset(state, "a").reason == "revoked: quarantined: a/v0.zarr"
    assert state.stage == "serving" and any("serving without 1 dataset" in c[0] for c in m.of("comment"))


async def test_a_revoked_signal_below_the_floor_is_stopped(env):
    m = Mocks(plan=ONLY_U937)
    async with started(env, m) as h:
        await approve(h, m)
        await ready(h, m)
        signal = RevokedSignal(["u937"], ["u937/v0.zarr"], "quarantined: u937/v0.zarr", "i7-e11")
        await h.signal(MiaBuffer.revoked, signal)
        await idle(h, m, "stopped")
    assert "revoked" in m.of("set_stage")[-1][1] and m.of("unregister_volumes") == [("i7-e11", "u937")]


# --- revoking records of a serving buffer ------------------------------------------


async def test_buffer_revoke_label_quarantines_the_named_records_and_degrades_the_buffer(env):
    m = Mocks(plan=TWO, revoke_targets_answer=["a", "zz"])
    async with started(env, m) as h:
        await approve(h, m)
        await ready(h, m)
        await h.signal(MiaBuffer.revoke, ev("revoke", "77", "2030-01-01T00:00:00Z"))
        await until(lambda: any("serving without" in c[0] for c in m.of("comment")), m=m)
        state = await h.query(MiaBuffer.status)
    assert m.of("revoke_targets") == [("alice", "2030-01-01T00:00:00Z")]
    assert m.of("revoke_artifacts") == [("i7-e11", ["a"], "human:alice")]  # zz is not in the pool: dropped
    assert m.of("unregister_volumes") == [("i7-e11", "a")] and dataset(state, "a").status == "failed"
    assert dataset(state, "a").reason == "revoked: buffer:revoke by alice" and state.stage == "serving"


async def test_buffer_revoke_without_revoke_lines_is_refused(env):
    m = Mocks(plan=TWO)
    async with started(env, m) as h:
        await approve(h, m)
        await ready(h, m)
        await h.signal(MiaBuffer.revoke, ev("revoke", "77", "2030-01-01T00:00:00Z"))
        await until(lambda: m.of("refuse_label"), m=m)
    assert m.of("refuse_label")[-1][:2] == ("buffer:revoke", workflows.NO_REVOKE_LINES)
    assert "revoke_artifacts" not in m.names()


async def test_buffer_revoke_outside_the_ready_loop_is_refused(env):
    m = Mocks(plan=ONLY_U937)
    async with started(env, m) as h:
        await idle(h, m, "plan-review")
        await h.signal(MiaBuffer.revoke, ev("revoke", "77", "2030-01-01T00:00:00Z"))
        await until(lambda: m.of("refuse_label"), m=m)
    assert m.of("refuse_label")[-1][0] == "buffer:revoke" and "revoke_targets" not in m.names()


# --- edge cases of the pause, budgets and revokes ------------------------------------------------


async def test_a_pause_mid_round_stops_the_round_without_failing_its_datasets(env):
    m = Mocks(plan=TWO, paused=[False, True])
    async with started(env, m, signal="go") as h:
        await idle(h, m, "stopped")
        state = await h.query(MiaBuffer.status)
    assert m.of("set_stage")[-1][1].startswith("paused by the operator") and "submit" not in m.names()
    assert {d.status for d in state.datasets} == {"pending"}  # mia resume, then buffer:go: nothing is marked failed


async def test_a_failed_stage_submit_settles_its_reservation(env):
    m = Mocks(plan=ONLY_U937, submit_error="csub refused the job")
    async with started(env, m, signal="go") as h:
        await idle(h, m, "stopped")
    assert [a[1] for a in m.of("settle")] == [a[1] for a in m.of("reserve")] == [m.of("submit")[0][0]]


async def test_a_superseded_buffer_still_unregisters_a_revoked_record(env):
    m = Mocks(plan=ONLY_U937)
    async with started(env, m) as h:
        await approve(h, m)
        await ready(h, m)
        await h.signal(MiaBuffer.plan, ev("plan", "15"))
        await idle(h, m, "plan-review")
        signal = RevokedSignal(["u937"], ["u937/v0.zarr"], "quarantined: u937/v0.zarr", "i7-e11")
        await h.signal(MiaBuffer.revoked, signal)
        await until(lambda: m.of("unregister_volumes"), m=m)
    assert m.of("unregister_volumes") == [("i7-e11", "u937")] and m.stages[-1] == "plan-review"
    await until(lambda: any(a[:3] == ("i7-e11", "u937", "failed") for a in m.of("mark_dataset")), m=m)
    assert any(a[3] == "revoked: quarantined: u937/v0.zarr" for a in m.of("mark_dataset"))  # the old board says why


# --- cancel: a round in progress is ended before anything else is asked (spec webapp-actions §5) ---

CANCEL_HISTORY = HISTORY.with_name("buffer_history_cancel.json")
PREP_CANCEL_HISTORY = HISTORY.with_name("prep_history_cancel.json")
PREP_FINAL_HISTORY = HISTORY.with_name("prep_history_final.json")


async def cancelled_while_sourcing(h, m):
    """A go round with u937's stage job running and bcss waiting for its files; cancel it."""
    await until(lambda: m.of("await") and m.of("comment_drop"), m=m)
    await h.signal(MiaBuffer.cancel, ev("cancel", "12"))
    await idle(h, m, "cancelled")
    m.gate.set()  # let the abandoned wait end


async def test_cancel_while_sourcing_kills_the_jobs_releases_what_the_round_held_and_retires_its_buffer(env):
    m = Mocks(gate=asyncio.Event(), gate_on="stage-u937")
    async with started(env, m, signal="go") as h:
        await cancelled_while_sourcing(h, m)
        state = await h.query(MiaBuffer.status)
        assert m.of("kill_job") == [(m.of("await")[0][0],)]  # the one job in flight, by its id
        assert m.of("retire_buffer") == [("i7-e11",)] and state.retired  # nothing serves a cancelled round
        assert [a[1] for a in m.of("settle")] == [a[0] for a in m.of("submit")]  # no reservation left open
        names = m.names()
        assert names.index("kill_job") < names.index("release_lock")  # one writer per raw cache
        taken = {a[2] for a in m.of("take_lock")}  # a lock is re-taken after a slot wait: owners, not calls
        assert {a[2] for a in m.of("release_lock")} == taken and taken  # every raw lock is released
        assert {d.record: (d.status, d.reason) for d in state.datasets} == {
            "u937": ("failed", "abandoned: the round was cancelled"),
            "bcss": ("failed", "abandoned: the round was cancelled"),
        }
        assert m.of("set_stage")[-1][:2] == ("cancelled", "cancelled by alice") and not m.of("register_dataset")
        # the cancelled pass writes its own result: the write that sets `cancelled` carries it, with the killed job
        assert m.of("result")[-1] == ("sourcing", "", "cancelled", ["/w/i7-e11/stage-u937"])
        await h.signal(MiaBuffer.go, ev("go", "13"))  # from `cancelled` a go starts over
        await until(lambda: m.stages[-1:] == ["sourcing"] and m.of("create_buffer")[-1:] == [("i7-e13",)], m=m)
    assert m.stages == ["planning", "sourcing", "cancelled", "planning", "sourcing"]
    assert m.of("retire_buffer") == [("i7-e11",)] and not m.of("refuse_label")  # retired once, at the cancel


async def test_cancel_at_the_plan_gate_ends_the_round_before_anything_was_staged(env):
    m = Mocks()
    async with started(env, m) as h:
        await idle(h, m, "plan-review")
        await h.signal(MiaBuffer.cancel, ev("cancel", "12"))
        await idle(h, m, "cancelled")
        planned_at = (await h.query(MiaBuffer.status)).planned_at
        await h.signal(MiaBuffer.approve, ev("approve", "13", shift(planned_at, 5)))  # no plan under review now
        await until(lambda: m.of("refuse_label"), m=m)
    assert m.stages == ["planning", "plan-review", "cancelled"]
    assert not m.of("kill_job") and not m.of("retire_buffer") and not m.of("create_buffer")
    assert m.of("refuse_label")[0][0] == "buffer:approve"


async def test_a_cancel_that_reaches_a_serving_buffer_is_refused_and_it_keeps_serving(env):
    m = Mocks(plan=ONLY_U937)  # one dataset, no straggler: after the gate the run is in its serving loop
    async with started(env, m, signal="go") as h:
        await until(lambda: m.of("register_dataset"), m=m)
        await ready(h, m)
        await h.signal(MiaBuffer.cancel, ev("cancel", "50"))
        await until(lambda: m.of("refuse_label"), m=m)
        assert m.of("refuse_label")[0][0] == "buffer:cancel" and "no round" in m.of("refuse_label")[0][1]
        await still_serves(h, m)  # the buffer is still served by this run
    assert "cancelled" not in m.stages and not m.of("kill_job") and not m.of("retire_buffer")


async def test_cancel_inside_a_best_effort_step_still_ends_the_round(env):
    """A go at `staged` starts a new round whose first step retires the staged buffer, best effort; the stage
    still reads `staged`, so a cancel is accepted. It must not be caught there as a failed retire, which would let
    the new round run on with no later cancel heard."""
    m = Mocks(plan=ONLY_U937, retire_gate=asyncio.Event())
    async with started(env, m, signal="go") as h:
        await idle(h, m, "staged")
        await h.signal(MiaBuffer.go, ev("go", "15"))
        await until(lambda: m.of("retire_buffer"), m=m)
        await h.signal(MiaBuffer.cancel, ev("cancel", "16"))
        await settled(h, m)
        m.retire_gate.set()
        await idle(h, m, "cancelled")
        state = await h.query(MiaBuffer.status)
    assert state.round_id == "i7-e15" and m.stages[-1] == "cancelled" and m.stages.count("staged") == 1


async def test_cancel_while_a_stage_job_is_being_submitted_kills_the_job_that_was_submitted(env):
    m = Mocks(plan=ONLY_U937, submit_gate=asyncio.Event(), gate=asyncio.Event(), gate_on="stage-u937")
    async with started(env, m, signal="go") as h:
        await until(lambda: m.of("submit"), m=m)
        await h.signal(MiaBuffer.cancel, ev("cancel", "12"))
        await settled(h, m)
        assert "cancelled" not in m.stages  # not cancelled while the job's fate is unknown
        m.submit_gate.set()  # the cluster has the job now
        await idle(h, m, "cancelled")
        m.gate.set()
    key = m.of("submit")[0][0]
    assert m.of("kill_job") == [(f"job-{key}",)] and [a[1] for a in m.of("settle")] == [key]
    names = m.names()
    assert names.index("kill_job") < names.index("release_lock")  # the lock outlives the job, never the reverse


async def test_replay_buffer_history_cancel(recorder):
    """A go round cancelled while a stage job ran and a dataset waited for its files.
    Its fixture was recorded with the command below and is never recorded again (docs/development.md):
    MIA_BUFFERS_RECORD_HISTORY=1 pixi run pytest tests/test_buffers_workflows.py::test_replay_buffer_history_cancel"""
    if os.environ.get("MIA_BUFFERS_RECORD_HISTORY"):
        m = Mocks(gate=asyncio.Event(), gate_on="stage-u937")
        async with started(recorder, m, signal="go") as h:
            await cancelled_while_sourcing(h, m)
            CANCEL_HISTORY.write_text(json.dumps(_scrub((await h.fetch_history()).to_json_dict()), indent=1) + "\n")
    history = WorkflowHistory.from_json("buffers-cancelled", CANCEL_HISTORY.read_text())
    await Replayer(workflows=[MiaBuffer]).replay_workflow(history)


# --- retire: a person's retire is acted on wherever the buffer is (spec retire-anywhere) ---

RETIRE_HISTORY = HISTORY.with_name("buffer_history_retire.json")


def archive(buffer):
    return f"/state/archive/{buffer}.draws.jsonl.gz"


async def retired_while_sourcing(h, m):
    """A go round with u937's stage job running and bcss waiting for its files; retire the buffer."""
    await until(lambda: m.of("await") and m.of("comment_drop"), m=m)
    await h.signal(MiaBuffer.retire, ev("retire", "12"))
    await idle(h, m, "retired")
    m.gate.set()  # let the abandoned wait end


async def test_retire_at_rest_releases_what_the_registry_holds(env):
    """A retire that starts the run itself (none was open): the state knows no buffer, the registry holds two
    versions an earlier run registered. A second retire finds a retired buffer and is refused."""
    m = Mocks(live=["i7-e5", "i7-e9"])
    async with started(env, m, signal="retire") as h:
        await idle(h, m, "retired")
        state = await h.query(MiaBuffer.status)
        await h.signal(MiaBuffer.retire, ev("retire", "22"))
        await until(lambda: m.of("refuse_label"), m=m)
    assert m.stages == ["retired"] and state.retired and m.of("retire_buffer") == [("i7-e5",), ("i7-e9",)]
    said = (
        f"Retired by alice: released `i7-e5` (draws archived to {archive('i7-e5')}), "
        f"`i7-e9` (draws archived to {archive('i7-e9')})."
    )
    # a run with no round: the stage write carries no entry, so the sentence is an entry of its own
    assert m.of("set_stage")[-1][1] == said and m.of("comment") == [(said, "retired by 11")]
    assert m.of("refuse_label") == [("buffer:retire", "the buffer is already retired", "22")]


async def test_retire_with_nothing_registered_still_ends_retired_and_a_go_plans_again(env):
    m = Mocks()
    async with started(env, m, signal="retire") as h:
        await idle(h, m, "retired")
        await h.signal(MiaBuffer.go, ev("go", "13"))
        await until(lambda: m.stages[-1:] == ["sourcing"], m=m)
    assert m.of("set_stage")[0][:2] == ("retired", "Retired by alice: nothing was registered to release.")
    assert not m.of("retire_buffer") and m.stages[:2] == ["retired", "planning"] and not m.of("refuse_label")


async def test_retire_at_stopped_releases_the_failed_rounds_buffer(env):
    m = Mocks(plan=ONLY_U937, stage={"u937": StageResult(False, 0, ["raw 0: voxel size unknown"])})
    async with started(env, m) as h:
        await approve(h, m)
        await idle(h, m, "stopped")
        await h.signal(MiaBuffer.retire, ev("retire", "21"))
        await idle(h, m, "retired")
        state = await h.query(MiaBuffer.status)
    assert m.of("retire_buffer") == [("i7-e11",)] and state.retired and not m.of("refuse_label")
    assert m.stages[-2:] == ["stopped", "retired"]


async def test_retire_after_a_cancel_ends_retired_with_nothing_left_to_release(env):
    m = Mocks(gate=asyncio.Event(), gate_on="stage-u937")
    async with started(env, m, signal="go") as h:
        await cancelled_while_sourcing(h, m)
        await h.signal(MiaBuffer.retire, ev("retire", "21"))
        await idle(h, m, "retired")
    assert m.of("retire_buffer") == [("i7-e11",)]  # by the cancel: the retire found nothing registered
    assert m.of("set_stage")[-1][:2] == ("retired", "Retired by alice: nothing was registered to release.")
    assert m.stages[-2:] == ["cancelled", "retired"] and not m.of("refuse_label")


async def test_retire_while_sourcing_ends_the_round_as_a_cancel_does_and_rests_at_retired(env):
    m = Mocks(gate=asyncio.Event(), gate_on="stage-u937", live=["i7-e5"])
    async with started(env, m, signal="go") as h:
        await retired_while_sourcing(h, m)
        state = await h.query(MiaBuffer.status)
    assert m.of("kill_job") == [(m.of("await")[0][0],)]  # the one job in flight, by its id
    names = m.names()
    assert names.index("kill_job") < names.index("release_lock")  # one writer per raw cache
    taken = {a[2] for a in m.of("take_lock")}
    assert {a[2] for a in m.of("release_lock")} == taken and taken  # every raw lock is released
    assert [a[1] for a in m.of("settle")] == [a[0] for a in m.of("submit")]  # no reservation left open
    # the version an earlier plan had left registered, then the round's own: one entry names both
    assert m.of("retire_buffer") == [("i7-e5",), ("i7-e11",)] and state.retired and state.superseded == []
    assert m.stages == ["planning", "sourcing", "retired"] and not m.of("refuse_label")
    assert m.of("set_stage")[-1][1] == (
        f"Retired by alice: released `i7-e5` (draws archived to {archive('i7-e5')}), "
        f"`i7-e11` (draws archived to {archive('i7-e11')})."
    )
    assert {d.record: d.reason for d in state.datasets} == {
        "u937": "abandoned: the buffer was retired",
        "bcss": "abandoned: the buffer was retired",
    }
    assert not any(marker.startswith("retired i7") for _, marker in m.of("comment"))  # no "cancelled round" entry
    # the pass the retire ended writes its own result: the write that sets `retired` carries it, with the killed job
    assert m.of("result")[-1] == ("sourcing", "", "retired", ["/w/i7-e11/stage-u937"])


async def test_retire_at_the_staged_gate_ends_the_round_at_retired(env):
    m = Mocks(plan=ONLY_U937)
    async with started(env, m, signal="go") as h:
        await idle(h, m, "staged")
        await h.signal(MiaBuffer.retire, ev("retire", "21"))
        await idle(h, m, "retired")
    assert m.stages == ["planning", "sourcing", "staged", "retired"] and not m.of("refuse_label")
    assert m.of("retire_buffer") == [("i7-e11",)] and not m.of("kill_job")


async def test_retire_at_the_plan_gate_drops_the_plan_and_rests_at_retired(env):
    m = Mocks()
    async with started(env, m) as h:
        await idle(h, m, "plan-review")
        await h.signal(MiaBuffer.retire, ev("retire", "21"))
        await idle(h, m, "retired")
    assert m.stages == ["planning", "plan-review", "retired"] and not m.of("refuse_label")
    assert not m.of("kill_job") and not m.of("retire_buffer") and not m.of("create_buffer")


async def test_a_retire_that_arrives_as_a_rollover_falls_due_is_not_lost(env, monkeypatch):
    """A run that continues as new drops its queued signals: none does while a person's retire waits."""
    from temporalio import workflow

    due = {"now": False}
    monkeypatch.setattr(workflows, "_rollover_due", lambda: due["now"] and workflow.info().continued_run_id is None)
    m = Mocks()
    async with started(env, m, runner=UnsandboxedWorkflowRunner()) as h:
        await idle(h, m, "plan-review")
        due["now"] = True  # the retire's own event is what makes the rollover due
        await h.signal(MiaBuffer.retire, ev("retire", "21"))
        await idle(h, m, "retired")
    assert m.stages == ["planning", "plan-review", "retired"]


async def test_retire_of_a_serving_buffer_releases_the_version_an_earlier_plan_left_serving(env):
    m = Mocks(plan=ONLY_U937, live=["i7-e11", "i7-e15"])
    async with started(env, m, signal="go") as h:
        await ready(h, m)
        await h.signal(MiaBuffer.go, ev("go", "15"))
        await until(lambda: m.stages[-1:] == ["sourcing"], m=m)
        await ready(h, m)
        assert (await h.query(MiaBuffer.status)).superseded == ["i7-e11"]
        await h.signal(MiaBuffer.retire, ev("retire", "21"))
        await idle(h, m, "retired")
        state = await h.query(MiaBuffer.status)
    assert m.of("retire_buffer") == [("i7-e11",), ("i7-e15",)] and state.superseded == [] and state.retired
    assert not m.of("refuse_label")


async def test_a_retire_that_cannot_kill_a_job_stops_at_stopped_and_a_second_one_ends_retired(env):
    m = Mocks(gate=asyncio.Event(), gate_on="stage-u937", kill_error="the job is not this user's")
    async with started(env, m, signal="go") as h:
        await until(lambda: m.of("await") and m.of("comment_drop"), m=m)
        await h.signal(MiaBuffer.retire, ev("retire", "12"))
        await idle(h, m, "stopped")
        m.gate.set()
        said = m.of("set_stage")[-1][1]
        assert said.startswith("retire by alice ended the round, but a job could not be killed") and "retired" not in (
            m.stages
        )
        await h.signal(MiaBuffer.retire, ev("retire", "13"))
        await idle(h, m, "retired")
    assert m.stages[-2:] == ["stopped", "retired"]


async def test_retire_of_a_ready_buffer_whose_late_dataset_still_waits_ends_that_too(env):
    """Approved at the gate while bcss waits for its files: the buffer is ready and the round's task still waits
    for the straggler. A retire ends it as a cancel ends a round, at once, not when the files arrive."""
    m = Mocks()
    async with started(env, m, signal="go") as h:
        await until(lambda: m.of("register_dataset") and m.of("comment_drop"), m=m)
        await ready(h, m)
        await h.signal(MiaBuffer.retire, ev("retire", "21"))
        await idle(h, m, "retired")
        state = await h.query(MiaBuffer.status)
    assert m.of("retire_buffer") == [("i7-e11",)] and state.retired and not m.of("refuse_label")
    assert dataset(state, "bcss").reason == "abandoned: the buffer was retired"
    assert dataset(state, "u937").status == "servable" and m.stages[-2:] == ["serving", "retired"]


async def test_a_redelivered_retire_does_not_end_a_later_round(env):
    """The retire that retired the buffer is sent again (a stale Retry) while a new round sources: the round
    goes on, no job is killed."""
    m = Mocks(gate=asyncio.Event(), gate_on="stage-u937")
    async with started(env, m, first=ev("retire", "21"), signal="retire") as h:
        await idle(h, m, "retired")
        await h.signal(MiaBuffer.go, ev("go", "22"))
        await until(lambda: m.of("await") and m.of("comment_drop"), m=m)
        await h.signal(MiaBuffer.retire, ev("retire", "21"))
        await settled(h, m)
        assert (await h.describe()).status.name == "RUNNING" and not m.of("kill_job")
        m.gate.set()
        await idle(h, m, "staged")
    assert m.stages == ["retired", "planning", "sourcing", "staged"] and not m.of("retire_buffer")


async def test_a_redelivered_retire_is_dropped(env):
    """The retire that retired the buffer arrives again once a new round serves: that round is not retired."""
    m = Mocks(plan=ONLY_U937)
    async with started(env, m, signal="go") as h:
        await ready(h, m)
        await h.signal(MiaBuffer.retire, ev("retire", "21"))
        await idle(h, m, "retired")
        await h.signal(MiaBuffer.go, ev("go", "22"))
        await until(lambda: m.stages[-1:] == ["sourcing"], m=m)
        await ready(h, m)
        await h.signal(MiaBuffer.retire, ev("retire", "21"))
        await still_serves(h, m)
    assert m.of("retire_buffer") == [("i7-e11",)] and m.stages[-2:] == ["staged", "serving"]


async def test_replay_buffer_history_retire(recorder):
    """A go round retired while a stage job ran and a dataset waited for its files, then a retire of the retired
    buffer.
    Its fixture was recorded with the command below and is never recorded again (docs/development.md):
    MIA_BUFFERS_RECORD_HISTORY=1 pixi run pytest tests/test_buffers_workflows.py::test_replay_buffer_history_retire"""
    if os.environ.get("MIA_BUFFERS_RECORD_HISTORY"):
        m = Mocks(gate=asyncio.Event(), gate_on="stage-u937", live=["i7-e5"])
        async with started(recorder, m, signal="go") as h:
            await retired_while_sourcing(h, m)
            await h.signal(MiaBuffer.retire, ev("retire", "14"))
            await until(lambda: m.of("refuse_label"), m=m)
            await idle(h, m, "retired")
            RETIRE_HISTORY.write_text(json.dumps(_scrub((await h.fetch_history()).to_json_dict()), indent=1) + "\n")
    history = WorkflowHistory.from_json("buffers-retired", RETIRE_HISTORY.read_text())
    await Replayer(workflows=[MiaBuffer]).replay_workflow(history)


async def prep_cancelled(h, m):
    """A request cancelled while it hands its second record to mia-data. That hand-over still sends its go, so
    the cancel waits for it to answer: the dataset round it started is then one `prep_cancel` knows of."""
    await until(lambda: len(m.of("prep_nudge")) == 2, m=m)
    await h.signal(workflows.MiaPrep.cancel, ev("cancel", "22"))
    await settled(h, m)
    assert m.stages == ["requested"] and not m.of("prep_cancel")  # not while a go is on its way
    m.gate.set()
    await prep_settled(h, m, "cancelled")


async def test_cancelling_a_request_cancels_the_dataset_rounds_it_started_and_a_go_runs_it_again(env):
    m = PrepMocks(records=["a", "b"], slow=("b",))
    async with prep_started(env, m) as h:
        await prep_cancelled(h, m)
        assert m.of("prep_cancel") == [(8, ["a", "b"])]  # the activity cancels only what this request started
        assert m.of("set_prep_stage")[-1] == ("cancelled", "cancelled by alice")
        assert m.of("result") == [("requested", "", "cancelled")]  # the cancelled pass writes its own result
        await h.signal(workflows.MiaPrep.cancel, ev("cancel", "23"))  # nothing in progress now: refused
        await until(lambda: m.of("refuse_label"), m=m)
        assert m.of("refuse_label")[0][0] == "prep:cancel"
        m.slow.clear()
        await h.signal(workflows.MiaPrep.go, ev("go", "24"))
        await until(lambda: m.stages[-1:] == ["requested"] and len(m.of("prep_admit")) == 2, m=m)
    assert m.stages[:3] == ["requested", "cancelled", "requested"]


async def test_replay_prep_history_final(recorder):
    """A request that looks at every record before it ends (`prep-final-look`) and follows one that was revoked
    meanwhile, as test_prep_follows_a_dataset_that_was_revoked_after_it_settled.
    Its fixture was recorded with the command below and is never recorded again (docs/development.md):
    MIA_BUFFERS_RECORD_HISTORY=1 pixi run pytest tests/test_buffers_workflows.py::test_replay_prep_history_final"""
    if os.environ.get("MIA_BUFFERS_RECORD_HISTORY"):
        m = revoked_meanwhile()
        async with prep_started(recorder, m) as h:
            await polled(recorder, m, 6)
            await prep_settled(h, m, "done")
            history = (await h.fetch_history()).to_json_dict()
            PREP_FINAL_HISTORY.write_text(json.dumps(_scrub(history), indent=1) + "\n")
    history = WorkflowHistory.from_json("prep-final-look", PREP_FINAL_HISTORY.read_text())
    await Replayer(workflows=[workflows.MiaPrep]).replay_workflow(history)


async def test_replay_prep_history_cancel(recorder):
    """A request cancelled mid-round.
    Its fixture was recorded with the command below and is never recorded again (docs/development.md):
    MIA_BUFFERS_RECORD_HISTORY=1 pixi run pytest tests/test_buffers_workflows.py::test_replay_prep_history_cancel"""
    if os.environ.get("MIA_BUFFERS_RECORD_HISTORY"):
        m = PrepMocks(records=["a", "b"], slow=("b",))
        async with prep_started(recorder, m) as h:
            await prep_cancelled(h, m)
            history = (await h.fetch_history()).to_json_dict()
            PREP_CANCEL_HISTORY.write_text(json.dumps(_scrub(history), indent=1) + "\n")
    history = WorkflowHistory.from_json("prep-cancelled", PREP_CANCEL_HISTORY.read_text())
    await Replayer(workflows=[workflows.MiaPrep]).replay_workflow(history)


async def test_the_servable_line_says_what_came_up_short(env):
    short = " Short of its plan: v0.zarr train 2 of 8 (labelled 2000)."
    m = Mocks(short={"u937": short})
    async with started(env, m) as h:
        await approve(h, m)
        await until(lambda: any("`u937` is servable" in a[0] for a in m.of("comment")), m=m)
    line = next(a[0] for a in m.of("comment") if "`u937` is servable" in a[0])
    assert short in line


# --- the stage `stopped` is `stopped` (spec overview §3.3) ------------------------------------

# Recorded on the code before the rename, so they hold the word `needs-human`; a new recording would not. They
# go, with these tests, once no run that began before the rename can be open.
OLD_WORD_HISTORY = HISTORY.with_name("buffer_history_needs_human.json")
PREP_OLD_WORD_HISTORY = HISTORY.with_name("prep_history_needs_human.json")


async def test_replay_a_buffer_history_that_holds_the_old_stage_word():
    """A round that ended `needs-human` and a go after it, which retires the failed round's buffer: the run
    replays on today's MiaBuffer, which takes the same branch on `stopped`."""
    history = WorkflowHistory.from_json("buffers-needs-human", OLD_WORD_HISTORY.read_text())
    await Replayer(workflows=[MiaBuffer]).replay_workflow(history)


async def test_replay_a_request_history_that_holds_the_old_stage_word():
    """A request that rested at `needs-human`, was told twice to look again and ended `done`: the run replays on
    today's MiaPrep, which looks again at `stopped`."""
    history = WorkflowHistory.from_json("prep-needs-human", PREP_OLD_WORD_HISTORY.read_text())
    await Replayer(workflows=[workflows.MiaPrep]).replay_workflow(history)


@pytest.mark.parametrize(("stage", "idle_since"), [("ready", None), ("idle", "2026-12-01T00:00:00+00:00")])
async def test_a_run_that_carries_an_old_serving_word_serves(env, stage, idle_since):
    """spec buffer-states §3.6: a run continued from one that began before a buffer had one list of states has
    `ready` or `idle` in the state it takes over. Either is `serving`: the run comes up in its serving loop, where
    a keep is refused and the keeper's retire is acted on. An `idle` pass it takes over open ends with a result."""
    m = Mocks(plan=ONLY_U937)
    carried = BufferState(7, round_id="i7-e11", stage=stage, buffer_id="i7-e11", pins=PINS, idle_since=idle_since)
    if stage == "idle":
        carried.passes, carried.pass_stage = {"sourcing": 1, "staged": 1, "idle": 1}, "idle"
    async with started(env, m, first=ev("keep", "21"), signal="keep", state=carried) as h:
        await until(lambda: m.of("refuse_label") == [("buffer:keep", NO_KEEP, "21")], m=m)
        state = await h.query(MiaBuffer.status)
        assert (state.stage, state.pass_stage, state.idle_since) == ("serving", "", None) and not m.stages
        assert m.of("result") == ([("idle", workflows.STAYS_SERVING, None, [])] if stage == "idle" else [])
        await h.signal(MiaBuffer.retire, args=[None, "i7-e11"])
        await idle(h, m, "retired")
    assert m.of("retire_buffer") == [("i7-e11",)]


async def test_a_run_that_carries_the_old_stage_word_reads_it_as_stopped(env):
    """A run continued from one that began before the rename has `needs-human` in the state it takes over. A
    buffer's next round retires the stopped round's buffer, and a request that is told to look again looks: each
    is what the run does at `stopped`."""
    m = Mocks(plan=ONLY_U937)
    carried = BufferState(7, round_id="i7-e11", stage="needs-human", buffer_id="i7-e11", pins=PINS)
    async with started(env, m, first=ev("plan", "15"), state=carried) as h:
        await idle(h, m, "plan-review")
    assert m.of("retire_buffer") == [("i7-e11",)]
    m = PrepMocks(statuses={"a": "prepared", "b": "shelved"})
    pins = PrepPins("p8-e21", "c" * 40, ["a", "b"], 1.0, 8)
    async with prep_started(env, m, PrepState(8, round_id="p8-e21", stage="needs-human", pins=pins), "recheck") as h:
        await prep_settled(h, m, "done")
        assert (await h.query(workflows.MiaPrep.status)).stage == "done"
    # what the request held for each dataset is carried too (spec overview §3.4)
    carried = PrepState(8, stage="needs-human", settled={"a": "needs-human", "b": "shelved"})
    assert workflows.MiaPrep(carried).state.settled == {"a": "needs human", "b": "shelved"}
