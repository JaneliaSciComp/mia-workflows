"""MiaBuffer on Temporal's time-skipping server with every activity mocked, the poller, and a replay test."""

import asyncio
import contextlib
import dataclasses
import itertools
import json
import os
import time
import uuid
from dataclasses import asdict, replace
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
    BACK_ON_DISK,
    CAP_WAITS,
    GAVE_UP,
    HOLDING,
    HOST_RESTS,
    LOCK_HELD,
    LOCK_LAPSED,
    NO_HOST_SLOT,
    NO_JOB_SLOT,
    NOT_PREPARED,
    OVER_QUOTA_BY,
    PAUSED,
    RAW_GONE,
    REBOUND,
    REFUSED_ARTIFACT,
    REUSED,
    SIGNAL_RECORDS,
    BindingInfo,
    BoardAssessed,
    BoardRows,
    Bound,
    BufferPins,
    BufferState,
    DatasetIssue,
    DatasetPlan,
    DatasetStatus,
    DegradedSignal,
    DropResult,
    Finished,
    PlanResult,
    PoolAssessed,
    PoolPage,
    PrepOutcome,
    PrepPins,
    PrepState,
    QuotaCheck,
    RegisterResult,
    Reused,
    RevokedArtifacts,
    RevokedAt,
    RevokedSignal,
    SourcingLimits,
    StagedSummary,
    StageJobArgs,
    StageOf,
    StageResult,
    Started,
    TurnList,
    Turns,
    TurnsAt,
    Waiter,
    clock,
    failed_marker,
    job_key,
    lock_owner,
    retry_minutes,
    turn_key,
    unpack,
)
from mia_buffers.plan import MAX_POOL
from mia_buffers.workflows import BUSY, NO_KEEP, MiaBuffer
from mia_data.models import JobDone, LabelEvent, LockTaken, Reservation

PLAN_HASH = "p" * 64  # the hash the mock plan's receipt names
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
        at_once=0,
        raw_ready=None,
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
        unfinished=None,
        retries=False,
        resting=(),
    ):
        self.retries = retries  # the round's pinned harness keeps blocks and reports a failure: datasets retry
        self.resting = set(resting)  # the hosts that rest: a round that retries is told so, and given no job there
        self.read_hash: dict[str, str | None] = {}  # record → the hash of the binding its round read
        self.asked: list[tuple[str, None, str]] = []  # (reservation, None, `stage-<record>`) of each ask for one
        self.lost = lost or {}  # record → whether register_dataset finds its lock lost, in turn (the last repeats)
        self.register_locks: list[list[str] | None] = []  # the lock each register_dataset was given
        self.live = live or []  # the buffers the registry still holds for the issue, beside the round's own
        self.unfinished = unfinished or []  # those of them a run that is gone left at `sourcing` or `staged`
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
        self.raw_ready = raw_ready or {}  # record -> raw_ready's answer; default True
        self.board: list[tuple[str, str]] = []  # (record, status) as mark_dataset received them
        self.rows: dict[str, tuple[str, str, str | None]] = {}  # record → (status, reason, job) as the board holds it
        self.fat: list[str] = []  # what a state of a round in steps held that grows with its history (`fat`)
        self.missing = missing  # missing_records' answers in turn (the last repeats); default: every pool record
        # job kind, or a job's workspace name (`stage-<record>`) -> Reservation (default ok)
        self.paused, self.reservations = paused, reservations or {}
        self.assess_refused = assess_refused or {}  # record -> the policy's reason at the gate approve
        self.revoke_targets_answer = revoke_targets_answer or []  # the records a buffer:revoke names
        self.submit_error = submit_error  # a message: every stage submit raises it, non-retryable
        # what the ledger holds for a round that works in steps
        self.lists: dict[str, dict[str, Waiter]] = {}  # waiting list → reservation → the dataset that waits
        self.generations: dict[str, int] = {}  # waiting list → the highest generation it was written with
        self.closed_lists: set[str] = set()
        self.reserved: dict[str, str] = {}  # reservation → `given` (no job yet) | `started` | `ended`
        self.jobs: dict[str, str] = {}  # job key → the id of the job submitted under it
        self.said: dict[str, tuple[str, str]] = {}  # record → the wait its board row was last written with
        self.asking: set[tuple[str, str]] = set()  # the waits for a turn that found nothing and ask again
        self.hosts: dict[str, list[str]] = {}  # record → the hosts its binding named when the round read it
        self.pool_gate: asyncio.Event | None = None  # every read_pool waits for it
        self.at_once = at_once  # the root's jobs at once (`max_concurrent_jobs`); 0: no such cap
        self.freed = asyncio.Event()  # a reservation ended or was given back: a capped wait asks again
        self.pool_error = ""  # a message: every read_pool raises it, non-retryable

    def row(self, buffer, record, status, reason="", job=None):
        """A board row an activity of a round's steps writes, recorded as the row `mark_dataset` writes."""
        self.calls.append(("mark_dataset", (buffer, record, status, reason, job)))
        self.put_row(record, status, reason, job)

    def put_row(self, record, status, reason, job):
        """A board write as the ledger takes it: one with no reason keeps the row's reason and job while its
        status is the one written."""
        self.board.append((record, status))
        held = self.rows.get(record)
        kept = held is not None and reason is None and held[0] == status
        self.rows[record] = (status, held[1], held[2]) if kept else (status, reason or "", job)

    def reason(self, record):
        """The reason the board holds for a dataset: a row of a round that works in steps holds none."""
        return self.rows[record][1]

    def give_turns(self, name, buffer, outside, known, parks=False, now=0.0):
        """One ask for the turn of the waiting list `name`, as the ledger and `await_turn` answer it together: a
        dataset whose lock is held or whose quota is full is left out, the others are given their reservations
        heaviest first (`reservations`, by `stage-<record>` or for every `stage`), at most `at_once` that have
        not ended. A dataset whose next attempt is not due at `now` is asked for nothing and keeps its row; with
        `parks`, one on a host that rests (`resting`) is `waiting-host` and gets no job."""
        turns = Turns()
        held = sum(state != "ended" for state in self.reserved.values())
        full = Reservation(False, wait=True)
        manual = {d.record for d in self.plan.pool if d.manual}
        for key, waiter in sorted(self.lists.get(name, {}).items(), key=lambda item: (-item[1].weight, item[0])):
            record = waiter.record
            if self.reserved.get(key) == "given":
                if record not in known:
                    turns.open.append(record)
                continue
            if self.reserved.get(key) == "ended":
                if record not in known:
                    turns.closed.append(record)
                continue
            if waiter.due > now:
                if outside.get(record, "waiting-slot") != "waiting-retry":
                    turns.waits[record] = ["waiting-retry", ""]
                continue
            lock = turn(self.locks, record, LockTaken(True))
            rests = sorted(set(self.hosts.get(record, [])) & self.resting) if parks else []
            if not lock.ok:
                kind = ("waiting-lock", LOCK_HELD.format(holder=lock.holder), lock.holder)
            elif record not in manual and not (quota := turn(self.quotas, record, QuotaCheck(True))).ok:
                kind = ("blocked", OVER_QUOTA_BY.format(over_by=quota.over_by), "")
            elif rests:
                kind = ("waiting-host", HOST_RESTS.format(host=rests[0], since=clock(0)), rests[0])
            else:
                answer = turn(self.reservations, f"stage-{record}", None) or turn(
                    self.reservations, "stage", Reservation(True)
                )
                answer = full if answer.ok and self.at_once and held >= self.at_once else answer
                self.asked.append((key, None, f"stage-{record}"))
                if answer.ok:
                    held += 1
                    self.reserved[key] = "given"
                    turns.open.append(record)
                    continue
                if not answer.wait:
                    turns.refused[record] = answer.reason
                    continue
                reason = NO_HOST_SLOT.format(host=answer.host) if answer.host else answer.reason or NO_JOB_SLOT
                kind = ("waiting-slot", reason, answer.host)
            if self.said.get(record) != (kind[0], kind[2]):
                self.row(buffer, record, kind[0], kind[1])
                self.said[record] = (kind[0], kind[2])
            if outside.get(record, "waiting-slot") != kind[0]:
                turns.waits[record] = [kind[0], kind[1]]
        return turns

    def turn_act(self):
        @activity.defn(name="await_turn")
        async def await_turn(
            root: str,
            name: str,
            generation: int,
            round_id: str,
            buffer_id: str,
            outside: dict[str, str] | None = None,
            known: list[str] | None = None,
            parks: bool = False,
        ) -> Turns:
            """One ask per attempt. A wait that has nothing to say fails, and Temporal runs it again thirty
            seconds later by the server's clock: no activity is open while a test skips time (the test server
            skips none while one runs), and nothing happens until it does. `held` counts such a wait. Under a
            cap of jobs at once (`at_once`) the wait stays open as the worker's does, and asks again when a
            reservation ended."""
            info = activity.info()
            mine = (info.workflow_run_id, info.activity_id)
            if mine in self.asking:
                self.asking.discard(mine)
                self.runs.remove(info.workflow_run_id)
            else:
                self.calls.append(("await_turn", (name, generation, dict(outside or {}), list(known or []))))
            if name in self.closed_lists or generation < self.generations.get(name, 0):
                return Turns(stale=True)
            while True:
                self.freed.clear()
                now = info.current_attempt_scheduled_time.timestamp()  # the server's clock, which a test skips
                turns = self.give_turns(name, buffer_id, outside or {}, set(known or []), parks, now)
                news = turns.waits and (info.attempt == 1 or info.attempt > 20)  # at once, then after ten minutes
                if turns.open or turns.closed or turns.refused or news or not self.lists.get(name):
                    return turns
                if not self.at_once or all(state == "ended" for state in self.reserved.values()):
                    break  # no reservation is held whose end would free a place
                await self.freed.wait()
                if name in self.closed_lists or generation < self.generations.get(name, 0):
                    return Turns(stale=True)
            self.asking.add(mine)
            self.keep()
            raise ApplicationError("no turn yet")

        @activity.defn(name="await_turns")
        async def await_turns(
            root: str,
            name: str,
            generation: int,
            round_id: str,
            buffer_id: str,
            outside: dict[str, list[int]] | None = None,
            known: list[int] | None = None,
            parks: bool = False,
        ) -> TurnsAt:
            """By position, as the worker's: asked and recorded as the `await_turn` it comes to."""
            pool = [dataset.record for dataset in self.plan.pool]
            named = {pool[at]: status for status, places in (outside or {}).items() for at in places}
            turns = await await_turn(
                root, name, generation, round_id, buffer_id, named, [pool[at] for at in known or []], parks
            )
            answer = TurnsAt(
                [pool.index(r) for r in turns.open], [pool.index(r) for r in turns.closed], stale=turns.stale
            )
            for record, reason in turns.refused.items():
                answer.refused.setdefault(reason, []).append(pool.index(record))
            for record, (status, _) in turns.waits.items():
                answer.waits.setdefault(status, []).append(pool.index(record))
            return answer

        return [await_turn, await_turns]

    def step_acts(self, inner):
        """The activities of a round's steps, composed as the worker composes them (`mia_buffers/activities.py`)
        from the mocks of what they call: each inner call is recorded under its own name, so a test reads what
        a round did whichever shape the round has."""
        rec = lambda name, *a: self.calls.append((name, a))  # noqa: E731

        def workspace_of(stage):
            return workspace(stage.round_id, stage.record, stage.rebuild, stage.attempt)

        def keys(stage):
            key = job_key(stage.issue, stage.round_id, stage.record, stage.rebuild, stage.attempt)
            reservation = turn_key(stage.issue, stage.round_id, stage.record, stage.rebuild, stage.tries, stage.attempt)
            return key, reservation, ["raw", stage.record, lock_owner(stage.round_id, stage.record)]

        def release(stage):
            _, reservation, _ = keys(stage)
            if self.reserved.pop(reservation, None) == "given":
                rec("release", reservation)
            self.lists.get(stage.turns, {}).pop(reservation, None)
            self.freed.set()

        async def failed(stage, reason, workspace=""):
            self.row(stage.buffer_id, stage.record, "failed", reason, workspace or None)
            marker = failed_marker(stage.round_id, stage.record, stage.attempt)
            await inner["comment"](
                stage.issue, f"`{stage.record}` failed: {reason}", marker, [workspace] if workspace else None
            )
            return reason

        async def stage_failed(stage, staged, why, workspace):
            """A stage job ran and failed: where the round's datasets retry, one that gave up on a host is
            `waiting-retry`, and the attempt has an entry of its own that links its job."""
            if not (stage.retries and staged.unserved):
                return Finished("failed", await failed(stage, why, workspace))
            host, outcome = staged.unserved
            tried = stage.attempt + 1
            reason = GAVE_UP.format(tried=tried, host=host, outcome=outcome, next=tried + 1, due="later")
            self.row(stage.buffer_id, stage.record, "waiting-retry", reason, workspace)
            await inner["comment"](
                stage.issue,
                f"`{stage.record}`: attempt {tried} failed: {why}",
                f"dataset {stage.round_id} {stage.record} attempt {stage.attempt}",
                [workspace],
            )
            return Finished("waiting-retry", reason)

        async def on_disk(stage, binding):
            if not stage.rebuild:
                return binding.staged
            return stage.record not in await inner["missing_records"](stage.buffer_id)

        async def register(stage, staged, note, workspace, lock):
            if not staged.ok:
                why = "; ".join(staged.errors) or "no errors reported"
                if staged.host_not_allowed:
                    why += f" (host not allowed: {staged.host_not_allowed})"
                return await stage_failed(stage, staged, f"stage failed: {why}", workspace)
            registered = await inner["register_dataset"](stage.round_id, stage.record, stage.buffer_id, lock)
            if registered.lost:
                return Finished("lost", LOCK_LAPSED)
            if not registered.registered:
                refused = "; ".join(f"{volume}: {why}" for volume, why in registered.refused.items())
                why = f"buffer-api refused every volume: {refused or 'none staged'}"
                return Finished("failed", await failed(stage, why, workspace))
            volumes = len(registered.registered)
            self.row(stage.buffer_id, stage.record, "servable", "", workspace or None)
            await inner["comment"](
                stage.issue,
                f"`{stage.record}` is servable: {volumes} volume(s) registered with buffer `{stage.buffer_id}`."
                f"{note}{registered.short}",
                f"dataset {stage.round_id} {stage.record} servable",
                [workspace] if workspace else None,
            )
            return Finished("servable", volumes=volumes)

        async def unbound(stage, binding):
            """What a binding that cannot be staged fails its dataset with, or None."""
            if not binding.found:
                return await failed(stage, NOT_PREPARED)
            if binding.refused:
                return await failed(stage, REFUSED_ARTIFACT.format(artifact=binding.artifact, why=binding.refused))
            return None

        @activity.defn(name="read_bindings")
        async def read_bindings(
            issue: int,
            round_id: str,
            buffer_id: str,
            records: list[str],
            rebuild: bool = False,
            attempts: dict[str, int] | None = None,
        ) -> list[Bound]:
            rec("read_bindings", list(records), rebuild)
            found = []
            for record in records:
                stage = StageOf(issue, round_id, buffer_id, "", record, attempt=(attempts or {}).get(record, 0))
                binding = await inner["read_binding"](round_id, record)
                self.hosts[record] = list(binding.hosts)
                self.read_hash[record] = binding.hash
                if why := await unbound(stage, binding):
                    found.append(Bound(record, "failed", binding.artifact, why))
                elif rebuild:
                    found.append(Bound(record, "stage", binding.artifact))
                elif binding.staged:
                    found.append(Bound(record, "reuse", binding.artifact))
                elif binding.manual:
                    await inner["mark_asset"]("raw", record, {"state": "waiting-drop"})
                    await inner["comment_drop"](issue, round_id, record, [])
                    self.row(buffer_id, record, "waiting-drop")
                    found.append(Bound(record, "drop", binding.artifact))
                else:
                    found.append(Bound(record, "stage", binding.artifact))
            return found

        @activity.defn(name="reuse_stages")
        async def reuse_stages(
            issue: int,
            round_id: str,
            buffer_id: str,
            records: list[str],
            rebuilds: dict[str, int] | None = None,
            attempts: dict[str, int] | None = None,
        ) -> list[Reused]:
            rec("reuse_stages", list(records), dict(rebuilds or {}))
            out = []
            for record in records:
                rebuild, attempt = (rebuilds or {}).get(record, 0), (attempts or {}).get(record, 0)
                stage = StageOf(issue, round_id, buffer_id, "", record, rebuild, attempt=attempt)
                lock = ["raw", record, lock_owner(round_id, record)]
                taken = await inner["take_lock"](*lock, 900)
                if not taken.ok:
                    reason = LOCK_HELD.format(holder=taken.holder)
                    self.row(buffer_id, record, "waiting-lock", reason)
                    out.append(Reused(record, "held", reason))
                    continue
                try:
                    binding = await inner["read_binding"](round_id, record)
                    if why := await unbound(stage, binding):
                        out.append(Reused(record, "failed", why))
                    elif not await on_disk(stage, binding):
                        out.append(Reused(record, "gone"))
                    else:
                        staged = await inner["read_stage"](round_id, record, stage.rebuild, stage.attempt, True)
                        done = await register(stage, staged, BACK_ON_DISK if stage.rebuild else REUSED, "", lock)
                        if done.status == "lost":
                            self.row(buffer_id, record, "waiting-lock", done.reason)
                            out.append(Reused(record, "held", done.reason))
                        else:
                            out.append(Reused(record, done.status, done.reason, done.volumes))
                finally:
                    await inner["release_lock"](*lock)
            return out

        @activity.defn(name="open_turns")
        async def open_turns(
            root: str,
            name: str,
            generation: int,
            issue: int,
            round_id: str,
            joined: list[Waiter],
            left: list[str] | None = None,
            whole: bool = False,
            closed: bool = False,
        ) -> TurnList:
            rec("open_turns", name, generation, [waiter.record for waiter in joined], list(left or []), whole, closed)
            if name in self.closed_lists or generation < self.generations.get(name, 0):
                return TurnList(stale=True)
            self.generations[name] = generation
            entries = self.lists.setdefault(name, {})
            was = set(entries)
            if whole or closed:
                entries.clear()
            for key in left or []:
                entries.pop(key, None)
            for waiter in [] if closed else joined:
                key = turn_key(issue, round_id, waiter.record, waiter.rebuild, waiter.tries, waiter.attempt)
                entries[key] = waiter
            given = [key for key in was - set(entries) if closed or key in (left or [])]
            released = [key for key in given if self.reserved.get(key) == "given"]
            for key in released:
                del self.reserved[key]
                rec("release", key)
            if closed:
                self.closed_lists.add(name)
            self.freed.set()
            return TurnList(False, len(released))

        @activity.defn(name="write_turns")
        async def write_turns(
            root: str,
            name: str,
            generation: int,
            issue: int,
            round_id: str,
            joined: list[list[int]],
            left: list[list[int]] | None = None,
            whole: bool = False,
            closed: bool = False,
        ) -> TurnList:
            """By position, as the worker's: written and recorded as the `open_turns` it comes to."""
            pool = self.plan.pool
            waiters = [
                Waiter(pool[at].record, pool[at].weight, tries, rebuild, *more) for at, tries, rebuild, *more in joined
            ]
            gone = [
                turn_key(issue, round_id, pool[at].record, rebuild, tries, *more[:1])
                for at, tries, rebuild, *more in left or []
            ]
            return await open_turns(root, name, generation, issue, round_id, waiters, gone, whole, closed)

        async def may_start(stage):
            """The dataset's binding, with the record's lock taken, or what keeps its job, with the lock released."""
            record, round_id = stage.record, stage.round_id
            lock = keys(stage)[2]
            if await inner["paused"]():
                return Started(kept="paused", reason=PAUSED)
            taken = await inner["take_lock"](*lock, 900)
            if not taken.ok:
                return Started(kept="lock", reason=LOCK_HELD.format(holder=taken.holder))
            binding = await inner["read_binding"](round_id, record)
            online = not binding.manual
            read = self.read_hash.setdefault(record, binding.hash)
            if not stage.attempt:  # a first attempt stages the binding as it is now, and its round has read that
                self.read_hash[record] = binding.hash
            if why := await unbound(stage, binding):
                kept = Started(kept="failed", reason=why)
            elif stage.attempt and binding.hash != read:
                kept = Started(kept="failed", reason=await failed(stage, REBOUND))
            elif await on_disk(stage, binding):
                kept = Started(kept="reuse")
            elif not online and stage.rebuild and not await inner["raw_ready"](round_id, record):
                kept = Started(kept="failed", reason=await failed(stage, RAW_GONE))
            elif online and set(binding.hosts) - set(self.hosts.get(record, binding.hosts)):
                self.hosts[record] = list(binding.hosts)
                kept = Started(kept="hosts")
            elif online and not (quota := await inner["check_quota"](round_id, record)).ok:
                kept = Started(kept="quota", reason=OVER_QUOTA_BY.format(over_by=quota.over_by))
            else:
                return binding
            await inner["release_lock"](*lock)
            return kept

        @activity.defn(name="start_stage")
        async def start_stage(stage: StageOf) -> Started:
            rec("start_stage", stage.record, stage.tries)
            key, reservation, _ = keys(stage)
            if key not in self.jobs:
                if self.reserved.get(reservation) != "given":
                    return Started(kept="gone")
                kept = await may_start(stage)
                if isinstance(kept, Started):
                    release(stage)
                    return kept
                workspace = await inner["prepare_stage"](
                    stage.issue, stage.round_id, stage.record, stage.rebuild, stage.attempt
                )
                online = not kept.manual
                hosts = list(kept.hosts) if online else []
                args = StageJobArgs(
                    workspace,
                    stage.round_id,
                    PINS,
                    stage.record,
                    hosts,
                    [],
                    0,
                    cache_writable=online,
                    rebuild=stage.rebuild,
                    attempt=stage.attempt,
                )
                self.jobs[key] = await inner["submit"](key, args)
            self.reserved[reservation] = "started"
            self.lists.get(stage.turns, {}).pop(reservation, None)
            self.row(stage.buffer_id, stage.record, "staging")
            return Started(self.jobs[key], workspace_of(stage))

        @activity.defn(name="finish_stage")
        async def finish_stage(
            stage: StageOf,
            job_id: str = "",
            state: str = "",
            exit_code: int | None = None,
            error: str = "",
            silent: bool = False,
        ) -> Finished:
            rec("finish_stage", stage.record, job_id, state, error, silent)
            key, reservation, lock = keys(stage)
            round_id, record, workspace = stage.round_id, stage.record, workspace_of(stage)
            if error:
                job_id = job_id or self.jobs.get(key, "")
                if job_id:
                    await inner["kill_job"](job_id)
            if not job_id:
                release(stage)
                await inner["release_lock"](*lock)
                why = error or "no job was started"
                return Finished("failed", why if silent else await failed(stage, why))
            ended = state in ("DONE", "EXIT") and not error
            staged = await inner["read_stage"](round_id, record, stage.rebuild, stage.attempt) if ended else None
            fetched = staged.bytes_fetched - staged.bytes_kept if staged else 0
            await inner["settle"](PINS.root, reservation, None, fetched)
            self.reserved[reservation] = "ended"
            self.freed.set()
            if error:
                done = Finished("failed", error if silent else await failed(stage, error, workspace))
            elif staged is None:
                done = Finished("failed", await failed(stage, f"stage job {job_id} ended in state {state}", workspace))
            elif state == "EXIT" and exit_code not in (0, None):
                errors = "; ".join(staged.errors) or "no errors in stage.json"
                why = f"stage job {job_id} exited with code {exit_code}: {errors}"
                done = await stage_failed(stage, staged, why, workspace)
            else:
                done = await register(stage, staged, "", workspace, lock)
            await inner["release_lock"](*lock)
            return done

        return [read_bindings, reuse_stages, open_turns, write_turns, start_stage, finish_stage]

    def acts(self):
        rec = lambda name, *a: self.calls.append((name, a))  # noqa: E731

        @activity.defn(name="admit")
        async def admit(issue: int, event_id: str) -> BufferPins:
            rec("admit", event_id)
            return dataclasses.replace(PINS, retries=self.retries)

        @activity.defn(name="plan")
        async def plan(issue: int, round_id: str, pins: BufferPins) -> PlanResult:
            rec("plan", round_id)
            return self.plan

        @activity.defn(name="write_plan")
        async def write_plan(issue: int, round_id: str, pins: BufferPins) -> PlanResult:
            rec("plan", round_id)
            return dataclasses.replace(self.plan, pool=[], plan_hash=PLAN_HASH, pool_size=len(self.plan.pool))

        @activity.defn(name="read_pool")
        async def read_pool(round_id: str, plan_hash: str, first: int, count: int) -> PoolPage:
            rec("read_pool", round_id, first, count)
            assert plan_hash == PLAN_HASH
            if self.pool_error:
                raise ApplicationError(self.pool_error, non_retryable=True)
            if self.pool_gate:
                await self.hold(self.pool_gate)
            page = self.plan.pool[first : first + count]
            return PoolPage(
                [dataset.record for dataset in page],
                ["" if dataset.group == dataset.record else dataset.group for dataset in page],
                [dataset.weight for dataset in page],
            )

        @activity.defn(name="limits")
        async def limits() -> SourcingLimits:
            rec("limits")
            return self.limits

        @activity.defn(name="set_stage")
        async def set_stage(
            issue: int, stage: str, state: BufferState | None = None, detail: str = "", extra: str = ""
        ) -> None:
            if state and state.pass_stage:  # the write carries the open pass's result (spec job-records §3.6)
                rec("result", state.pass_stage, state.result, stage, shown(state, self.plan.pool))
            self.fat += fat(state)
            rec("set_stage", stage, detail, extra)

        @activity.defn(name="stage_result")
        async def stage_result(issue: int, state: BufferState) -> None:
            rec("result", state.pass_stage, state.result, None, shown(state, self.plan.pool))
            self.fat += fat(state)

        @activity.defn(name="comment")
        async def comment(issue: int, body: str, marker: str, jobs: list[str] | None = None) -> str | None:
            rec("comment", body, marker, *([jobs] if jobs else []))
            return None

        @activity.defn(name="comment_plan")
        async def comment_plan(issue: int, round_id: str, dropped: dict[str, str] | None = None) -> None:
            rec("comment_plan", round_id, dropped)

        @activity.defn(name="comment_plan_at")
        async def comment_plan_at(issue: int, round_id: str, dropped: dict[str, list[int]]) -> None:
            """By position, as the worker's: recorded as the `comment_plan` it comes to."""
            days = f"{self.plan.timeout_days:g} days"
            pool = self.plan.pool
            rec(
                "comment_plan",
                round_id,
                {pool[at].record: f"still {wait} after {days}" for wait in dropped for at in dropped[wait]},
            )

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
        async def prepare_stage(issue: int, round_id: str, record: str, rebuild: int = 0, attempt: int = 0) -> str:
            rec("prepare_stage", record, *([rebuild] if rebuild else []))
            return workspace(round_id, record, rebuild, attempt)

        @activity.defn(name="submit")
        async def submit(key: str, args: StageJobArgs) -> str:
            rec("submit", key, args)
            if self.submit_error:
                raise ApplicationError(self.submit_error, non_retryable=True)
            if self.submit_gate:
                await self.hold(self.submit_gate)
            return f"job-{key}"

        @activity.defn(name="read_stage")
        async def read_stage(
            round_id: str, record: str, rebuild: int = 0, attempt: int = 0, on_disk: bool = False
        ) -> StageResult:
            """A record's reports answer in turn, one a job that ended; a pyramid on disk has the last."""
            rec("read_stage", record, *([rebuild] if rebuild else []))
            queued = self.stage.get(record, StageResult(True, 1))
            return queued[-1] if on_disk and isinstance(queued, list) else turn(self.stage, record, queued)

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

        @activity.defn(name="assess_pool")
        async def assess_pool(issue: int, round_id: str, buffer_id: str, verdict: str, by: str) -> PoolAssessed:
            """By position, as the worker's: asked and recorded as the `assess_board` it comes to, with the row
            and the entry of each refused dataset."""
            board = await assess_board(issue, round_id, buffer_id, verdict, by)
            for record, reason in sorted(board.refused.items()):
                self.put_row(record, "failed", f"refused: {reason}", None)
                await comment(issue, f"`{record}` failed: refused: {reason}", f"dataset {round_id} {record} failed")
            return PoolAssessed(len(board.assessments), sorted(place(record) for record in board.refused))

        @activity.defn(name="fail_positions")
        async def fail_positions(
            issue: int,
            round_id: str,
            buffer_id: str,
            positions: list[int],
            reason: str,
            unregister: bool = True,
            attempt: int = 0,
        ) -> None:
            """By position, as the worker's: recorded as the `unregister_volumes` and the entries it comes to."""
            rec("fail_positions", len(positions), reason)
            for at in positions:
                record = self.plan.pool[at].record
                if unregister:
                    await unregister_volumes(buffer_id, record)
                if reason:
                    self.put_row(record, "failed", reason, None)
                    await comment(issue, f"`{record}` failed: {reason}", failed_marker(round_id, record, attempt))

        @activity.defn(name="fail_superseded")
        async def fail_superseded(buffer_id: str, records: list[str], reason: str) -> None:
            """Recorded as the `unregister_volumes` and the `mark_dataset` of each record it comes to."""
            for record in records:
                await unregister_volumes(buffer_id, record)
                rec("mark_dataset", buffer_id, record, "failed", reason, None)

        @activity.defn(name="revoke_places")
        async def revoke_places(issue: int, round_id: str, actor: str, until: str) -> list[int]:
            """By position, as the worker's: asked and recorded as the `revoke_targets` it comes to."""
            pool = [dataset.record for dataset in self.plan.pool]
            return sorted({place(record) for record in await revoke_targets(issue, actor, until) if record in pool})

        @activity.defn(name="revoke_positions")
        async def revoke_positions(
            round_id: str, buffer_id: str, positions: list[int], by: str, summary: str
        ) -> RevokedAt:
            """By position, as the worker's: asked and recorded as the `revoke_artifacts` it comes to."""
            records = [self.plan.pool[at].record for at in positions]
            out = await revoke_artifacts(round_id, buffer_id, records, by, summary)
            return RevokedAt(len(out.assessments), len(out.volumes), sorted(place(record) for record in out.records))

        def place(record: str) -> int:
            return [dataset.record for dataset in self.plan.pool].index(record)

        own = [
            admit,
            plan,
            write_plan,
            read_pool,
            limits,
            set_stage,
            stage_result,
            comment,
            comment_plan,
            comment_plan_at,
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
            assess_pool,
            fail_positions,
            fail_superseded,
            revoke_places,
            revoke_positions,
            *self.cache_acts(),
        ]
        return [*own, *self.step_acts({mock.__name__: mock for mock in own})]

    def cache_acts(self):
        rec = lambda name, *a: self.calls.append((name, a))  # noqa: E731

        @activity.defn(name="take_lock")
        async def take_lock(kind: str, key: str, owner: str, ttl_s: int) -> LockTaken:
            rec("take_lock", kind, key, owner, ttl_s)
            return turn(self.locks, key, LockTaken(True))

        @activity.defn(name="release_lock")
        async def release_lock(kind: str, key: str, owner: str) -> None:
            rec("release_lock", kind, key, owner)

        @activity.defn(name="check_quota")
        async def check_quota(round_id: str, record: str) -> QuotaCheck:
            rec("check_quota", record)
            return turn(self.quotas, record, QuotaCheck(True))

        @activity.defn(name="mark_asset")
        async def mark_asset(kind: str, key: str, fields: dict) -> None:
            rec("mark_asset", kind, key, fields)

        @activity.defn(name="mark_dataset")
        async def mark_dataset(buffer: str, record: str, status: str, reason: str = "", job: str | None = None) -> None:
            rec("mark_dataset", buffer, record, status, reason, job)
            self.put_row(record, status, reason, job)

        @activity.defn(name="mark_board")
        async def mark_board(buffer: str, rows: list[list[str | None]]) -> None:
            rec("mark_board", buffer, [tuple(row) for row in rows])
            for row in rows:
                self.put_row(*row)

        @activity.defn(name="mark_positions")
        async def mark_positions(issue: int, round_id: str, buffer: str, rows: list[BoardRows]) -> None:
            """By position, as the worker's: recorded as the `mark_board` it comes to."""
            named = []
            for group in rows:
                for at in group.positions:
                    record = self.plan.pool[at].record
                    job = workspace(round_id, record, max(group.rebuild, 0), group.attempt)
                    named.append([record, group.status, group.reason, job if group.rebuild >= 0 else None])
            await mark_board(buffer, named)

        @activity.defn(name="buffer_event")
        async def buffer_event(buffer_id: str, kind: str, detail: str = "") -> None:
            rec("buffer_event", buffer_id, kind, detail)

        @activity.defn(name="staged_summary")
        async def staged_summary(buffer_id: str, reasons: bool = False) -> StagedSummary:
            rec("staged_summary", buffer_id)
            told = {record: [row[0], row[1]] for record, row in self.rows.items() if row[1]} if reasons else {}
            return StagedSummary(servable={"train": 1}, bytes=1000, reasons=told)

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

        @activity.defn(name="missing_places")
        async def missing_places(round_id: str, buffer_id: str) -> list[int]:
            """By position, as the worker's: asked and recorded as the `missing_records` it comes to."""
            pool = [dataset.record for dataset in self.plan.pool]
            return sorted(pool.index(record) for record in await missing_records(buffer_id) if record in pool)

        @activity.defn(name="paused")
        async def paused() -> bool:
            rec("paused")
            return turn({"p": self.paused}, "p", False)  # a list: answers in turn, the last repeats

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
        async def live_buffers(issue: int, states: list[str] | None = None) -> list[str]:
            rec("live_buffers", issue, *([states] if states else []))
            versions = self.unfinished if states else self.live
            return [buffer for buffer in versions if (buffer,) not in self.of("retire_buffer")]

        return [
            live_buffers,
            take_lock,
            release_lock,
            check_quota,
            mark_asset,
            mark_dataset,
            mark_board,
            mark_positions,
            staged_summary,
            buffer_event,
            retire_buffer,
            raw_ready,
            missing_records,
            missing_places,
            paused,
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


def fat(state) -> list[str]:
    """What the state of a round that works in steps holds beyond what comes next: a row's text, its artifact
    and voxel size, more than its one job, a list of the pass's jobs; and of a round that reads its pool from
    its plan anything that names a dataset, but for those that hold a reservation or a job. Every stage write
    of every test is looked at (`started`), so the state's size follows the number of datasets and nothing a
    round does."""
    if not state.steps:
        return []
    held = state.datasets + state.active
    rows = [d.record for d in held if d.reason or d.artifact or d.voxel_size_nm or len(d.jobs) > 1]
    named = ["datasets"] * bool(state.datasets) + ["accepted"] * bool(state.accepted) if state.pool_size else []
    named += [d.record for d in state.active if d.step not in HOLDING]
    return [f"{state.stage}: {name}" for name in rows + named + (["pass_jobs"] if state.pass_jobs else [])]


def rows_of(state, pool) -> list[DatasetStatus]:
    """The rows of a state as it left the workflow: its own, or of a round that reads its pool from its plan
    the pool's (`pool`: the mock plan's) with what the state says of each position."""
    if not state.pool_size:
        return state.datasets
    fresh = [DatasetStatus(d.record, d.group, False, weight=d.weight, position=at) for at, d in enumerate(pool)]
    rows = unpack(state.rows, fresh)
    for dataset in state.active:
        rows[dataset.position] = dataset
    return rows


def named(state, pool):
    """A state as it left the workflow, with its datasets and groups by name again, as a run holds it."""
    if not state.pool_size:
        return state
    rows = rows_of(state, pool)
    groups = dict.fromkeys(row.group for row in rows)
    return dataclasses.replace(
        state,
        datasets=rows,
        accepted=dict(zip(groups, state.floors, strict=True)) if state.floors else {},
        rebuilding=[rows[at].record for at in state.rebuilding_at],
        queued_drops=[rows[at].record for at in state.drops_at],
    )


class Handle:
    """A workflow handle whose status query answers the state by name (`named`): the tests read rows."""

    def __init__(self, handle, m):
        self.handle, self.m = handle, m

    def __getattr__(self, name):
        return getattr(self.handle, name)

    async def query(self, query, *args, **kwargs):
        answer = await self.handle.query(query, *args, **kwargs)
        return named(answer, self.m.plan.pool) if query is MiaBuffer.status else answer


def shown(state, pool) -> list[str]:
    """The jobs the result of the pass open in `state` links, as `Activities._shown` picks them: a round that
    works in steps names them on its rows, and one that reads its pool from its plan by their workspaces'
    names."""
    if state.pool_size:
        return [workspace(state.round_id, d.record, d.rebuilds, d.attempts) for d in rows_of(state, pool) if d.in_pass]
    if state.steps:
        return [d.jobs[-1] for d in state.datasets if d.in_pass and d.jobs]
    return list(state.pass_jobs)


def workspace(round_id, record, rebuild=0, attempt=0) -> str:
    """The workspace of a dataset's stage job, named by its rebuild and its attempt as the worker names it."""
    return f"/w/{round_id}/stage-{record}" + (f"-r{rebuild}" if rebuild else "") + (f"-a{attempt}" if attempt else "")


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
    """Wait until set_stage(stage) ran and the workflow can do nothing more by itself."""
    await until(lambda: m.stages[-1:] == [stage], m=m)
    await settled(h, m)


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
        Worker(env.client, task_queue=tq + "-turns", activities=m.turn_act()),
    ):
        h0 = await env.client.start_workflow(
            MiaBuffer.run,
            state or BufferState(7),
            id=f"wf-{uuid.uuid4()}",
            task_queue=tq,
            start_signal=signal,
            start_signal_args=[first or ev(signal, "11")],
        )
        h = Handle(env.client.get_workflow_handle(h0.id), m)  # follows continue-as-new
        h.first_run_id = h0.result_run_id  # the run this call started; `run_id` is unset on such a handle
        try:
            yield h
        finally:
            await h.terminate()
        assert not m.fat, m.fat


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
    assert args.pins == PINS and args.out == ""  # the levels, the patch and the voxel size are the plan's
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
    assert "voxel size unknown" in m.reason("u937")
    assert m.of("set_stage")[-1][1] == "nothing to serve: 1 failed"  # the board and the dataset's entry say why


async def test_job_exit_failure_fails_dataset_with_the_reports_errors(env):
    only = PlanResult(True, [], [DatasetPlan("u937", "confocal", 1.0, False)], 1, levels=[1], patch=64)
    report = StageResult(False, 0, ["host 'zenodo.org' is not allowed (requests: https://zenodo.org/a.zip)"])
    m = Mocks(plan=only, states={"stage-u937": ("EXIT", 1)}, stage={"u937": report})
    async with started(env, m) as h:
        await approve(h, m)
        await idle(h, m, "stopped")
        state = await h.query(MiaBuffer.status)
    reason = m.reason("u937")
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
    assert detail == "nothing to serve: 1 dropped" and not m.of("verify_drop")  # the board and the entries say why
    assert "after 6e-05 days" in m.reason("bcss")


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
    one write, so a row the board lost or holds wrongly is the workflow's again. The run holds statuses and no
    text: a row whose status the board has keeps the reason and the job the board holds."""
    m = Mocks()
    async with started(env, m, signal="go") as h:
        await idle(h, m, "staged")
        last = dict(m.board)  # each row as its own last write left it
        held = m.rows["bcss"]
        writes = len(m.of("mark_board"))
        await h.signal(MiaBuffer.write_board)
        await until(lambda: len(m.of("mark_board")) > writes, m=m)
        await settled(h, m)
        state = await h.query(MiaBuffer.status)
    assert len(m.of("mark_board")) == writes + 1
    buffer, rows = m.of("mark_board")[-1]
    assert buffer == "i7-e11" and {row[0]: row[1] for row in rows} == last
    assert last == {"u937": "servable", "bcss": "waiting-drop"}
    assert {(row[2], row[3]) for row in rows} == {(None, None)} and not any(d.reason for d in state.datasets)
    assert m.rows["u937"] == ("servable", "", "/w/i7-e11/stage-u937")  # the job its own write named
    assert m.rows["bcss"] == held


async def test_a_board_written_again_keeps_what_the_board_holds_of_a_failure(env):
    """A row holds no text, so the whole-board write names none: the reason and the job of a failed dataset are
    the board's, and stay."""
    m = Mocks(plan=ONE_GROUP, refuse={"a": "__raise__"})  # register_dataset raises a non-retryable error for a
    async with started(env, m, signal="go") as h:
        await until(lambda: m.of("comment_drop"), m=m)
        await h.signal(MiaBuffer.dropped, "b")
        await idle(h, m, "staged")
        held = m.rows["a"]
        writes = len(m.of("mark_board"))
        await h.signal(MiaBuffer.write_board)
        await until(lambda: len(m.of("mark_board")) > writes, m=m)
        await settled(h, m)
        state = await h.query(MiaBuffer.status)
    assert held[0] == "failed" and "boom" in held[1] and held[2] == "/w/i7-e11/stage-a"
    assert ("a", "failed", None, None) in m.of("mark_board")[-1][1] and m.rows["a"] == held
    assert not dataset(state, "a").jobs  # the result of its pass linked the job, and the board names it
    (gate,) = [args for args in m.of("set_stage") if args[0] == "staged"]
    assert "boom" in gate[2]  # the gate's entry says why, in the board's words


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
    assert (dataset(state, "b").status, m.reason("b")) == ("failed", "abandoned: the round was cancelled")
    assert dataset(state, "b").why == "cancelled"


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
        steps=True,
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
    assert dataset(state, "a").status == "failed" and "boom" in m.reason("a")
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
    assert (bcss.status, bcss.why, bcss.reason) == ("dropped", "waiting-drop", "")  # the row says what it waited for
    assert m.reason("bcss") == "still waiting-drop after 6e-05 days"
    assert m.of("comment_plan")[-1][1] == {"bcss": m.reason("bcss")} and "stopped" not in m.stages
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
        found = [row for row in (await h.query(MiaBuffer.status)).datasets if row.record == record]
        if found and found[0].status == status:
            return found[0]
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
    """Another buffer holds u937's raw lock and stages it meanwhile: this one waits with nothing in hand, and
    registers that pyramid once the lock is free. The reservation it was given for a job goes back unused."""
    staged_after = BindingInfo(True, "/s/u937.yaml", "bh", ["zenodo.org"], staged=True)
    m = Mocks(
        plan=ONLY_U937,
        locks={"u937": HELD},
        bindings={"u937": [BindingInfo(True, "/s/u937.yaml", "bh", ["zenodo.org"]), staged_after]},
    )
    async with started(env, m) as h:
        await approve(h, m)
        waiting = await waits_on_lock(h, "u937")
        await settled(h, m)
        assert "raw cache held by mia-buffers i9-e9 rec" in m.reason("u937") and not waiting.reason
        assert not m.of("take_lock") and not m.asked  # the wait looks at the lock's holder and asks for no slot
        m.locks["u937"] = LockTaken(True)
        await env.sleep(timedelta(minutes=1))
        await ready(h, m)
        state = await h.query(MiaBuffer.status)
    assert not m.of("submit") and not m.of("prepare_stage")
    assert m.of("release") == [(turn_key(7, "i7-e11", "u937", 0, 0),)]
    assert order(m, "take_lock", "read_binding", "read_stage", "register_dataset", "release_lock") == [
        "read_binding",
        "take_lock",  # its turn: the start takes the lock
        "read_binding",  # read again under it: the holder staged the record
        "release_lock",
        "take_lock",  # the reuse
        "read_binding",
        "read_stage",
        "register_dataset",
        "release_lock",
    ]
    assert dataset(state, "u937").status == "servable"
    (servable,) = [c[0] for c in m.of("comment") if c[1].endswith("u937 servable")]
    assert REUSED.strip() in servable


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
    assert [a[4] for a in m.of("mark_dataset")] == [None, "/w/i7-e11/stage-u937"]
    (servable,) = [c for c in m.of("comment") if c[1].endswith("u937 servable")]
    assert servable[2] == ["/w/i7-e11/stage-u937"]  # the dataset's entry links its job
    # the reservation is the first thing the dataset holds: the lock and the quota are asked for under it
    assert [key for key, _, _ in m.asked] == [turn_key(7, "i7-e11", "u937", 0, 0)]
    assert order(m, "take_lock", "check_quota", "submit", "register_dataset", "release_lock") == [
        "take_lock",
        "check_quota",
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
    assert dataset(state, "u937").status == "failed" and over in m.reason("u937")
    assert len(m.of("submit")) == 1 and m.of("release_lock") == [("raw", "u937", OWNER)]
    (failed,) = [c for c in m.of("comment") if c[1].endswith("u937 failed")]
    assert failed[2] == ["/w/i7-e11/stage-u937"]  # the entry that reports the job links it


async def test_blocked_waits_for_quota_then_stages(env):
    """A dataset whose raw cache is over its quota waits with nothing in hand: its row says so, no entry of the
    timeline does, and no slot is asked for it until the cache has room."""
    m = Mocks(plan=ONLY_U937, quotas={"u937": QuotaCheck(False, over_by=5)})
    async with started(env, m) as h:
        await approve(h, m)
        blocked = await waits_on_lock(h, "u937", "blocked")
        await settled(h, m)
        assert m.reason("u937") == "raw cache over its quota by 5 bytes" and not blocked.reason
        assert not m.asked and not m.of("take_lock") and not m.of("submit")
        m.quotas["u937"] = QuotaCheck(True)
        await env.sleep(timedelta(minutes=1))
        await ready(h, m)
    assert ("u937", "blocked") in m.board and not [c for c in m.of("comment") if c[1].endswith("blocked")]
    assert len(m.asked) == 1 and len(m.of("submit")) == 1


async def test_a_cache_that_filled_before_the_start_gives_the_reservation_back_and_the_dataset_waits_again(env):
    """Jobs that were given their turn together can fill the cache. The start asks the quota again under the
    record's lock: over, the dataset gives back its lock and its reservation, waits under its next try, and
    is staged once the cache has room."""
    over = QuotaCheck(False, over_by=5)
    m = Mocks(plan=ONLY_U937, quotas={"u937": [QuotaCheck(True), over]})  # room at its turn, none at its start
    first, second = turn_key(7, "i7-e11", "u937", 0, 0), turn_key(7, "i7-e11", "u937", 0, 1)
    async with started(env, m) as h:
        await approve(h, m)
        await until(lambda: m.of("release"), m=m)
        blocked = await waits_on_lock(h, "u937", "blocked")
        await settled(h, m)
        assert (m.reason("u937"), blocked.tries) == ("raw cache over its quota by 5 bytes", 1)
        assert m.of("release") == [(first,)] and not m.of("submit")
        assert order(m, "take_lock", "release_lock") == ["take_lock", "release_lock"]  # nothing in hand
        m.quotas["u937"] = QuotaCheck(True)
        await env.sleep(timedelta(minutes=1))
        await ready(h, m)
    assert m.of("start_stage") == [("u937", 0), ("u937", 1)]
    assert [key for key, _, _ in m.asked] == [first, second]  # a reservation is asked for once and never again
    assert len(m.of("submit")) == 1 and [args[1] for args in m.of("settle")] == [second]


ZENODO_FULL = Reservation(False, "zenodo.org: 3 jobs hold a slot, its limit is 3", wait=True, host="zenodo.org")


async def test_a_dataset_refused_a_host_waits_with_nothing_in_hand_and_is_started_at_its_turn(env):
    """Spec host-slots §5.2: the reservation names the hosts the job is given and is the first thing a dataset
    holds. Told to wait, it holds no lock; it is started once the same reservation is given."""
    m = Mocks(plan=ONLY_U937, reservations={"stage": ZENODO_FULL})
    key = turn_key(7, "i7-e11", "u937", 0, 0)
    async with started(env, m, signal="go") as h:
        waiting = await waits_on_lock(h, "u937", "waiting-slot")
        await settled(h, m)
        assert m.reason("u937") == NO_HOST_SLOT.format(host="zenodo.org") and not waiting.reason
        assert not m.of("take_lock") and not m.of("submit")
        m.reservations["stage"] = Reservation(True)
        await env.sleep(timedelta(minutes=1))
        await idle(h, m, "staged")
    assert len(m.asked) >= 2 and set(m.asked) == {(key, None, "stage-u937")}
    assert order(m, "take_lock", "submit", "release_lock") == ["take_lock", "submit", "release_lock"]
    assert [args[1] for args in m.of("settle")] == [key] and not m.of("release")


async def test_a_round_cancelled_while_a_dataset_waits_for_a_slot_closes_its_waiting_list(env):
    """Spec host-slots §5.3: a round that ended while datasets waited for a host kept its root's turn there.
    The pass that ends closes its waiting list: the ledger drops its wait notes and refuses whatever still
    asks for it."""
    m = Mocks(plan=ONLY_U937, reservations={"stage": ZENODO_FULL})
    async with started(env, m, signal="go") as h:
        await waits_on_lock(h, "u937", "waiting-slot")
        await h.signal(MiaBuffer.cancel, ev("cancel", "12"))
        await idle(h, m, "cancelled")
        state = await h.query(MiaBuffer.status)
    name, _, joined, _, _, closed = m.of("open_turns")[-1]
    assert closed and joined == [] and name in m.closed_lists and state.turns == ""
    assert not m.of("kill_job") and not m.of("take_lock") and not m.of("release")  # it held nothing


async def test_a_round_whose_datasets_wait_for_a_host_writes_nothing_to_its_history_meanwhile(env):
    """A round on prod whose host stayed full looked for room until Temporal ended its run at 51,200 events.
    The wait for a turn is one activity, however many datasets wait and however long: hours of it add no
    event to the round's history."""
    five = [DatasetPlan(f"z{number}", "TEM", 0.2, False) for number in range(5)]
    m = Mocks(plan=PlanResult(True, [], five, 1, levels=[1], patch=64), reservations={"stage": ZENODO_FULL})
    async with started(env, m, signal="go") as h:
        for number in range(5):
            await waits_on_lock(h, f"z{number}", "waiting-slot")
        await settled(h, m)
        before = len((await h.fetch_history()).events)
        asked = len(m.asked)
        await env.sleep(timedelta(hours=6))
        await settled(h, m)
        events = (await h.fetch_history()).events
    assert len(m.asked) > asked + 5 * 100  # the wait went on asking
    assert len(events) == before and before < 150
    assert not m.of("mark_dataset") or all(args[2] == "waiting-slot" for args in m.of("mark_dataset"))


async def test_a_dataset_whose_binding_names_a_new_host_at_its_start_asks_again_for_its_turn(env):
    """A host can become the dataset's between the round's first read of its binding and the read under the
    lock: an approved redirect target, say. Its reservation holds no slot there, so the start gives it back,
    and the dataset waits under its next try, whose reservation names the hosts the binding names now."""
    named = BindingInfo(True, "/s/u937.yaml", "bh", ["zenodo.org"])
    m = Mocks(plan=ONLY_U937, bindings={"u937": [named, replace(named, hosts=["zenodo.org", "cdn.example.net"])]})
    async with started(env, m, signal="go") as h:
        await idle(h, m, "staged")
    assert m.of("start_stage") == [("u937", 0), ("u937", 1)]
    assert m.of("release") == [(turn_key(7, "i7-e11", "u937", 0, 0),)]
    ((_, job),) = m.of("submit")
    assert job.hosts == ["zenodo.org", "cdn.example.net"]
    assert [args[1] for args in m.of("settle")] == [turn_key(7, "i7-e11", "u937", 0, 1)]


def one_waits_for_a_slot(heavy=0.6, **plan) -> Mocks:
    """Two datasets, `first` with the share `heavy` of the weight: `second` is refused a host slot and waits
    until the test gives it one (`reservations["stage-second"]`)."""
    two = [DatasetPlan("first", "TEM", heavy, False), DatasetPlan("second", "TEM", 1 - heavy, False)]
    plan = PlanResult(True, [], two, 1, levels=[1], patch=64, **plan)
    return Mocks(plan=plan, reservations={"stage-second": ZENODO_FULL})


async def test_a_dataset_that_waits_for_a_slot_keeps_the_gate_shut(env):
    """A dataset that waits for a slot is work the round still has to do: it is in play and unfinished, so the
    round stays at `sourcing` over it and is offered at `staged` once it had its turn and landed."""
    m = one_waits_for_a_slot()
    async with started(env, m, signal="go") as h:
        await until(lambda: len(m.of("register_dataset")) == 1, m=m)
        await waits_on_lock(h, "second", "waiting-slot")
        await settled(h, m)
        state = await h.query(MiaBuffer.status)
        assert sorted(d.status for d in state.datasets) == ["servable", "waiting-slot"]
        assert m.stages == ["planning", "sourcing"]
        m.reservations["stage-second"] = Reservation(True)
        await env.sleep(timedelta(minutes=1))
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


async def test_a_dataset_that_comes_to_wait_for_the_quota_after_the_day_limit_is_dropped(env):
    """The day limit drops what waits for the quota or a slot and spares what waits for a lock, which another
    buffer stages under. A dataset that comes to wait for the quota afterwards is dropped then: nothing else
    would drop it, and the round would never end."""
    two = [DatasetPlan("first", "TEM", 0.6, False), DatasetPlan("second", "TEM", 0.4, False)]
    m = Mocks(plan=PlanResult(True, [], two, 1, levels=[1], patch=64, timeout_days=SHORT_DAYS), locks={"second": HELD})
    async with started(env, m, signal="go") as h:
        await idle(h, m, "staged")  # first is servable, second waits for its lock
        for _ in range(400):  # until the day limit fired
            if any(e.event_type == EventType.EVENT_TYPE_TIMER_FIRED for e in (await h.fetch_history()).events):
                break
            await asyncio.sleep(0.05)
        await settled(h, m)
        assert dataset(await h.query(MiaBuffer.status), "second").status == "waiting-lock"
        m.locks["second"], m.quotas["second"] = LockTaken(True), QuotaCheck(False, over_by=5)
        await env.sleep(timedelta(minutes=15))  # a wait says that what a dataset waits for changed within ten
        await waits_on_lock(h, "second", "dropped")
        await settled(h, m)
        state = await h.query(MiaBuffer.status)
    assert sorted((d.status, m.reason(d.record)) for d in state.datasets) == [
        ("dropped", "still blocked after 6e-05 days"),
        ("servable", ""),
    ]
    assert [args[1].record for args in m.of("submit")] == ["first"] and not m.of("release")
    assert [c[1] for c in m.of("comment") if c[1].endswith("dropped")] == ["dataset i7-e11 second dropped"]


async def test_a_job_over_the_roots_jobs_at_once_waits_with_nothing_in_hand(env):
    """The concurrency cap's wait is the same answer to the same ask: the dataset waits for its turn and holds
    no lock meanwhile."""
    over = Reservation(False, "root o/buffers#7: 20 jobs running, max_concurrent_jobs 20", wait=True)
    m = Mocks(plan=ONLY_U937, reservations={"stage": over})
    async with started(env, m, signal="go") as h:
        await waits_on_lock(h, "u937", "waiting-slot")
        await settled(h, m)
        assert m.reason("u937") == over.reason and not m.of("take_lock") and not m.of("submit")
        m.reservations["stage"] = Reservation(True)
        await env.sleep(timedelta(minutes=1))
        await idle(h, m, "staged")
    assert len(m.of("submit")) == 1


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
    assert m.of("read_bindings") == [(["heavy", "light"], False)]  # one read for the round, heaviest first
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
    assert dataset(state, "u937").status == "dropped" and "still blocked" in m.reason("u937")
    assert not m.of("take_lock") and not m.of("release_lock") and not m.of("submit")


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
    finds it gone, and the record is staged as any other: at its turn, with one stage job."""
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
        "take_lock",  # its turn
        "read_binding",
        "check_quota",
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
        await waits_on_lock(h, "u937")
        assert "lapsed" in m.reason("u937") and len(m.of("register_dataset")) == 1 and len(m.of("release_lock")) == 1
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


async def test_a_go_while_blocked_stops_the_blocked_dataset(env):
    """A new go abandons a blocked straggler: the pass closes its waiting list, so nothing asks for the
    dataset's turn again and it is not staged once the cache has room."""
    two = [DatasetPlan("a", "TEM", 0.5, False), DatasetPlan("b", "TEM", 0.5, False)]
    m = Mocks(
        plan=PlanResult(True, [], two, 1, min_fraction=0.5, levels=[1], patch=64),
        quotas={"b": QuotaCheck(False, over_by=5)},
    )
    async with started(env, m) as h:
        await approve(h, m)
        await ready(h, m)  # a servable; b blocked
        await waits_on_lock(h, "b", "blocked")
        await h.signal(MiaBuffer.plan, ev("plan", "15"))
        await idle(h, m, "plan-review")
        name, _, _, _, _, closed = m.of("open_turns")[-1]
        waits = len(m.of("await_turn"))
        m.quotas["b"] = QuotaCheck(True)
        await env.sleep(timedelta(minutes=10))
        await settled(h, m)
        state = await h.query(MiaBuffer.status)
        events = (await h.fetch_history()).events
    assert closed and name in m.closed_lists and len(m.of("await_turn")) == waits and not m.asked[1:]
    assert [args[1].record for args in m.of("submit")] == ["a"] and state.round_id == "i7-e15"
    assert ticker_timers_pending(events) == []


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
    # a row holds no history: once its dataset is settled it names no job, and the board names the newest
    assert not u937.jobs and m.rows["u937"] == ("servable", "", "/w/i7-e11/stage-u937-r1")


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
    assert dataset(state, "u937").status == "failed" and m.reason("u937") == workflows.RAW_GONE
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
        assert dataset(state, "a").status == "failed" and m.reason("a") == "pyramid missing and raw cache gone"
        assert state.stage == "serving" and m.of("raw_ready") == [("a",)]
        await h.signal(MiaBuffer.degraded, DegradedSignal(["a", "b"], "pyramid missing: a/v0.zarr, b/v0.zarr"))
        await idle(h, m, "stopped")
        state = await h.query(MiaBuffer.status)
    assert m.of("raw_ready") == [("a",), ("b",)] and dataset(state, "b").status == "failed"
    detail = m.of("set_stage")[-1][1]
    assert "): 2 datasets;" in detail and "TEM" in detail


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
    """A rebuild whose raw lock is held elsewhere waits for its turn; a retire does not wait for it."""
    m = Mocks(plan=ONLY_U937)
    async with started(env, m) as h:
        await approve(h, m)
        await ready(h, m)
        m.locks["u937"] = HELD
        await h.signal(MiaBuffer.degraded, DegradedSignal(["u937"], "pyramid missing: u937/v0.zarr", "i7-e11"))
        await waits_on_lock(h, "u937")
        await h.signal(MiaBuffer.retire, ev("retire", "32"))
        await idle(h, m, "retired")
        waits = len(m.of("await_turn"))
        m.locks["u937"] = LockTaken(True)
        await env.sleep(timedelta(hours=1))
        await settled(h, m)
        events = (await h.fetch_history()).events
    assert m.of("retire_buffer") == [("i7-e11",)] and len(m.of("await_turn")) == waits and len(m.of("submit")) == 1
    assert m.reason("u937") == "abandoned: the buffer was retired" and ticker_timers_pending(events) == []


async def test_go_abandons_a_rebuild_that_waits(env):
    m = Mocks(plan=ONLY_U937)
    async with started(env, m) as h:
        await approve(h, m)
        await ready(h, m)
        m.locks["u937"] = HELD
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
    m = Mocks(plan=ONLY_U937, missing=[["u937"], []])  # missing when the keeper says so, back once the lock is ours
    async with started(env, m) as h:
        await approve(h, m)
        await ready(h, m)
        m.locks["u937"] = HELD
        await h.signal(MiaBuffer.degraded, DegradedSignal(["u937"], "pyramid missing: u937/v0.zarr", "i7-e11"))
        await waits_on_lock(h, "u937")
        m.locks["u937"] = LockTaken(True)
        await env.sleep(timedelta(minutes=1))
        await until(lambda: any(c[0] == "rebuilt 1 dataset" for c in m.of("comment")), m=m)
        state = await h.query(MiaBuffer.status)
    assert len(m.of("submit")) == 1 and m.of("prepare_stage") == [("u937",)]
    assert m.of("read_stage") == [("u937",), ("u937", 1)] and len(m.of("register_dataset")) == 2
    servable = [c[0] for c in m.of("comment") if c[1] == "dataset i7-e11 u937 servable"]
    assert BACK_ON_DISK.strip() in servable[-1]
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
    assert dataset(state, "b").status == "failed" and m.reason("b") == NOT_PREPARED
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
    key = turn_key(7, "i7-e11", "u937", 0, 0)
    assert m.asked == [(key, None, "stage-u937")] and not m.of("release")
    assert [(a[0], a[1], a[3]) for a in m.of("settle")] == [("o/buffers#7", key, 4096)]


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
    assert dataset(state, "u937").status == "failed" and "ended in state KILLED" in m.reason("u937")
    assert not m.of("read_stage") and [(a[1], a[3]) for a in m.of("settle")] == [(m.of("submit")[0][0], 0)]


async def test_a_refused_reservation_fails_the_dataset_with_the_reason(env):
    refused = Reservation(False, "root o/buffers#7: 200 jobs launched, max_jobs 200")
    m = Mocks(plan=ONLY_U937, reservations={"stage": refused})
    async with started(env, m, signal="go") as h:
        await idle(h, m, "stopped")
        state = await h.query(MiaBuffer.status)
    assert dataset(state, "u937").status == "failed" and "max_jobs 200" in m.reason("u937")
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
    assert m.reason("a") == "refused: rejected by human:bob at t: revoked"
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
    assert m.reason("u937") == "staged artifact art-u is refused: human:bob at t: revoked"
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
    assert dataset(state, "a").status == "failed" and m.reason("a") == "revoked: quarantined: a/v0.zarr"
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
    assert m.reason("a") == "revoked: buffer:revoke by alice" and state.stage == "serving"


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


async def test_a_failed_stage_submit_gives_its_reservation_back(env):
    m = Mocks(plan=ONLY_U937, submit_error="csub refused the job")
    async with started(env, m, signal="go") as h:
        await idle(h, m, "stopped")
    key = turn_key(7, "i7-e11", "u937", 0, 0)
    assert [asked for asked, _, _ in m.asked] == [key] and m.of("release") == [(key,)] and not m.of("settle")
    assert "csub refused the job" in m.reason("u937")
    assert order(m, "take_lock", "release_lock") == ["take_lock", "release_lock"]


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
        assert {d.record: (d.status, m.reason(d.record)) for d in state.datasets} == {
            "u937": ("failed", "abandoned: the round was cancelled"),
            "bcss": ("failed", "abandoned: the round was cancelled"),
        }
        assert {d.why for d in state.datasets} == {"cancelled"}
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
    assert {d.record: m.reason(d.record) for d in state.datasets} == {
        "u937": "abandoned: the buffer was retired",
        "bcss": "abandoned: the buffer was retired",
    }
    assert {d.why for d in state.datasets} == {"retired"}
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
    assert m.reason("bcss") == "abandoned: the buffer was retired"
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


# --- a round goes on in a new run, and every round begins in one (spec buffer-round-history §5.5, §5.6) ---


def hands_over(monkeypatch) -> dict:
    """Let a test say which run hands its round over: the run named under `run` in the answer is due. The
    workflow has to run unsandboxed to see it."""
    from temporalio import workflow

    due = {"run": ""}
    monkeypatch.setattr(
        MiaBuffer,
        "_hand_due",
        lambda self: bool(self.state.steps and not self.cancelling and workflow.info().run_id == due["run"]),
    )
    return due


async def run_of(h) -> str:
    return (await h.describe()).run_id


async def next_run(h, run: str) -> str:
    """Wait until a run other than `run` works the workflow; its id."""
    for _ in range(500):
        if (now := await run_of(h)) != run:
            return now
        await asyncio.sleep(0.02)
    raise AssertionError("the run never handed over")


async def hand(h, due: dict) -> str:
    """Make the run that works now due to hand over, and wake it; the id of that run."""
    run = due["run"] = await run_of(h)
    await h.signal(MiaBuffer.slot_freed)  # any signal: the run looks at its history when it wakes
    return run


def scheduled_in(events, name: str) -> int:
    """How many `name` activities the history schedules."""
    return sum(
        event.event_type == EventType.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED
        and event.activity_task_scheduled_event_attributes.activity_type.name == name
        for event in events
    )


async def test_a_round_is_taken_over_with_its_jobs_running(env, monkeypatch):
    """A run whose history is long hands its round to a new run and waits for no job. The new run writes no
    stage and creates no version: it waits for each running job again, by the job's id, and finishes each
    once. No job is killed, submitted twice or left without its registration."""
    due = hands_over(monkeypatch)
    m = Mocks(plan=weights(a=0.5, b=0.5), gates={"a": asyncio.Event(), "b": asyncio.Event()})
    async with started(env, m, runner=UnsandboxedWorkflowRunner(), signal="go") as h:
        await until(lambda: len(m.of("await")) == 2, m=m)
        await settled(h, m)
        first = await next_run(h, await hand(h, due))
        await until(lambda: len(m.of("await")) == 4, m=m)
        await settled(h, m)
        assert m.stages == ["planning", "sourcing"] and len(m.of("create_buffer")) == 1
        assert len(m.of("submit")) == 2 and not m.of("kill_job") and not m.of("release_lock")
        events = (await h.fetch_history()).events
        assert scheduled_in(events, "await_job") == 2 and not scheduled_in(events, "set_stage")
        for gate in m.gates.values():
            gate.set()
        await idle(h, m, "staged")
        state = await h.query(MiaBuffer.status)
        assert await run_of(h) == first
    assert {d.record: (d.status, d.step, d.job_id) for d in state.datasets} == {
        "a": ("servable", "", ""),
        "b": ("servable", "", ""),
    }
    jobs = sorted(args[0] for args in m.of("await"))
    assert jobs == sorted([f"job-{key}" for key, _ in m.of("submit")] * 2)  # each run waited for both, by id
    assert len(m.of("finish_stage")) == len(m.of("register_dataset")) == len(m.of("settle")) == 2
    assert m.stages == ["planning", "sourcing", "staged"]


def names_scheduled(events) -> list[str]:
    """The activities a history schedules, in its order."""
    wanted = EventType.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED
    return [e.activity_task_scheduled_event_attributes.activity_type.name for e in events if e.event_type == wanted]


async def handed(h) -> dict:
    """The state the run that works now was started with, as Temporal holds it."""
    run = h.handle._client.get_workflow_handle(h.id, run_id=await run_of(h))
    first = (await run.fetch_history()).events[0]
    return json.loads(first.workflow_execution_started_event_attributes.input.payloads[0].data)


EVERY_STEP = PlanResult(
    True,
    [],
    [
        DatasetPlan("job", "TEM", 0.3, False),
        DatasetPlan("lock", "TEM", 0.2, False),
        DatasetPlan("drop", "SEM", 0.2, True),
        DatasetPlan("done", "SEM", 0.2, False),
        DatasetPlan("bad", "LM", 0.1, False),
    ],
    5,
    levels=[1],
    patch=64,
)


async def test_a_run_that_takes_a_round_over_watches_its_jobs_before_it_reads_the_pool(env, monkeypatch):
    """The state a run hands over names no dataset but the one that holds a job: the rows are numbers by
    position. The new run asks for that job's wait before it asks for the pool, and while the pool cannot be
    read the wait runs on. With the pool read it has the rows the run before had, in every step."""
    due = hands_over(monkeypatch)
    m = Mocks(plan=EVERY_STEP, gates={"job": asyncio.Event()}, locks={"lock": HELD}, states={"stage-bad": ("EXIT", 1)})
    async with started(env, m, runner=UnsandboxedWorkflowRunner(), signal="go") as h:
        await waits_on_lock(h, "lock")
        await until(lambda: m.rows.get("done", ("",))[0] == "servable" and m.rows.get("bad", ("",))[0] == "failed")
        await settled(h, m)
        before = (await h.query(MiaBuffer.status)).datasets
        m.pool_gate = asyncio.Event()
        await next_run(h, await hand(h, due))
        await until(lambda: len(m.of("await")) == 4 and len(m.of("read_pool")) == 2, m=m)  # the job's, again
        await settled(h, m)
        state = await handed(h)
        assert state["datasets"] == [] and [row["record"] for row in state["active"]] == ["job"]
        # staging in its job; waiting for a lock in the list; waiting for a drop; servable with a volume; failed:
        # the three that ran a job in the pass that is open are marked for its result
        ran = [0, 0, 0, 1]  # no rebuild, no try that came to nothing, no `why`, a job the pass has yet to link
        assert state["rows"] == [[6, 5, 0, *ran], [3, 3], [2, 1], [7, 0, 1, *ran], [8, 0, 0, *ran]]
        assert state["pool_size"] == 5
        assert names_scheduled((await h.fetch_history()).events) == ["limits", "await_job", "read_pool"]
        m.pool_gate.set()
        m.pool_gate = None
        await until(lambda: m.of("open_turns")[-1][4], m=m)  # the whole list, from the run that took it over
        await settled(h, m)
        assert (await h.query(MiaBuffer.status)).datasets == before
        assert {row.record: row.step for row in before} == {
            "job": "job",
            "lock": "wait",
            "drop": "drop",
            "done": "",
            "bad": "",
        }
        m.gates["job"].set()
        await h.signal(MiaBuffer.dropped, "drop")
        await until(lambda: m.rows["job"][0] == m.rows["drop"][0] == "servable", m=m)
        await settled(h, m)
        state = await h.query(MiaBuffer.status)
    # the job the run was handed is finished once, the files a person dropped are staged, and what waits waits on
    assert {row.record: row.status for row in state.datasets} == {
        "job": "servable",
        "lock": "waiting-lock",
        "drop": "servable",
        "done": "servable",
        "bad": "failed",
    }
    assert len(m.of("submit")) == 4 and not m.of("kill_job") and len(m.of("finish_stage")) == 4


async def test_a_round_whose_plan_cannot_be_read_stops_and_gives_up_what_it_held(env, monkeypatch):
    """A run that takes a round over and cannot read its pool ends the round `stopped`: the job it was
    handed is killed and its reservation settled, from the dataset the state holds in full."""
    due = hands_over(monkeypatch)
    m = Mocks(plan=weights(a=0.5, b=0.5), gates={"a": asyncio.Event()})
    async with started(env, m, runner=UnsandboxedWorkflowRunner(), signal="go") as h:
        await until(lambda: m.rows.get("b", ("",))[0] == "servable" and len(m.of("await")) == 2, m=m)
        await settled(h, m)
        m.pool_error = "round i7-e11's plan.json is not the plan the round wrote"
        await next_run(h, await hand(h, due))
        await idle(h, m, "stopped")
    assert len(m.of("kill_job")) == 1 and m.rows["a"][:2] == ("failed", "the round's plan could not be read")
    assert "the round's plan could not be read" in m.of("set_stage")[-1][1]


async def test_a_round_taken_over_while_a_dataset_waits_goes_on_waiting_under_the_next_generation(env, monkeypatch):
    """The waiting list is the round's, in whichever run: the run that takes the round over writes the whole
    list under the next generation, which ends the wait of the run before, and the dataset is started at its
    turn."""
    due = hands_over(monkeypatch)
    m = Mocks(plan=ONLY_U937, reservations={"stage": ZENODO_FULL})
    async with started(env, m, runner=UnsandboxedWorkflowRunner(), signal="go") as h:
        await waits_on_lock(h, "u937", "waiting-slot")
        await settled(h, m)
        name, before = m.of("open_turns")[-1][:2]
        await next_run(h, await hand(h, due))
        await until(lambda: m.of("open_turns")[-1][1] > before, m=m)
        await settled(h, m)
        assert m.of("open_turns")[-1] == (name, before + 1, ["u937"], [], True, False)
        assert m.of("await_turn")[-1][:2] == (name, before + 1) and m.stages == ["planning", "sourcing"]
        m.reservations["stage"] = Reservation(True)
        await env.sleep(timedelta(minutes=1))
        await ready(h, m)
    assert len(m.of("submit")) == 1 and m.of("start_stage") == [("u937", 0)]
    assert m.of("open_turns")[-1][0] == name and m.of("open_turns")[-1][5]  # the pass closed the list it had


async def test_the_day_limit_is_the_rounds_and_not_the_runs(env, monkeypatch):
    """A round that was handed over drops what still waits when its own days are over, counted from when it
    began to source: the new run's timer is the rest of them."""
    due = hands_over(monkeypatch)
    m = Mocks(plan=replace(PLAN, timeout_days=SHORT_DAYS))  # u937 is staged, bcss waits for its files
    async with started(env, m, runner=UnsandboxedWorkflowRunner(), signal="go") as h:
        await idle(h, m, "staged")
        await asyncio.sleep(1)
        await next_run(h, await hand(h, due))
        for _ in range(400):  # until the day limit fired, in the run that took the round over
            events = (await h.fetch_history()).events
            if any(event.event_type == EventType.EVENT_TYPE_TIMER_FIRED for event in events):
                break
            await asyncio.sleep(0.05)
        await waits_on_lock(h, "bcss", "dropped")
        await settled(h, m)
        state = await h.query(MiaBuffer.status)
    (timer,) = [
        event.timer_started_event_attributes.start_to_fire_timeout.ToTimedelta().total_seconds()
        for event in events
        if event.event_type == EventType.EVENT_TYPE_TIMER_STARTED
    ]
    assert 0 < timer < SHORT_DAYS * 86400 - 0.9
    assert m.reason("bcss") == "still waiting-drop after 6e-05 days" and state.timed_out
    assert m.stages == ["planning", "sourcing", "staged"]  # the gate is where the round stood: not written again


async def test_an_approve_and_a_go_that_arrive_while_a_run_hands_over_are_answered_once_by_the_next(env, monkeypatch):
    """A run that hands over issues no step and waits for the short activity in flight, here a job's start.
    What arrives meanwhile is in the queues the next run reads: it refuses the approve (no gate yet) and the
    go (jobs run) once each, and waits for the job the first run started."""
    due = hands_over(monkeypatch)
    m = Mocks(plan=ONLY_U937, submit_gate=asyncio.Event(), gate=asyncio.Event(), gate_on="stage-u937")
    async with started(env, m, runner=UnsandboxedWorkflowRunner(), signal="go") as h:
        await until(lambda: m.of("submit"), m=m)
        run = await hand(h, due)
        await h.signal(MiaBuffer.approve, ev("approve", "21"))
        await h.signal(MiaBuffer.go, ev("go", "22"))
        await settled(h, m)
        assert await run_of(h) == run and not m.of("refuse_label")  # it waits for the start to answer
        m.submit_gate.set()
        await next_run(h, run)
        await until(lambda: len(m.of("refuse_label")) == 2, m=m)
        await settled(h, m)
        assert len(m.of("await")) == 1  # the run that handed over began no wait for the job it had started
        m.gate.set()
        await idle(h, m, "staged")
    assert sorted(args[-1] for args in m.of("refuse_label")) == ["21", "22"]
    assert len(m.of("submit")) == 1 and m.stages == ["planning", "sourcing", "staged"]


@pytest.mark.parametrize(("action", "rests"), [("cancel", "cancelled"), ("retire", "retired")])
async def test_a_cancel_or_a_retire_that_arrives_while_a_run_hands_over_ends_the_round_there(
    env, monkeypatch, action, rests
):
    """A cancel or a person's retire ends the handover: the round is ended in the run that has it, and the
    job it had started is killed."""
    due = hands_over(monkeypatch)
    m = Mocks(plan=ONLY_U937, submit_gate=asyncio.Event(), gate=asyncio.Event(), gate_on="stage-u937")
    async with started(env, m, runner=UnsandboxedWorkflowRunner(), signal="go") as h:
        await until(lambda: m.of("submit"), m=m)
        run = await hand(h, due)
        await h.signal(getattr(MiaBuffer, action), ev(action, "21"))
        await settled(h, m)
        m.submit_gate.set()
        await idle(h, m, rests)
        assert await run_of(h) == run
    key = m.of("submit")[0][0]
    assert m.of("kill_job") == [(f"job-{key}",)] and not m.of("await")
    assert m.stages == ["planning", "sourcing", rests]


async def test_a_rebuild_is_taken_over_like_a_pass(env, monkeypatch):
    """A serving buffer that stages a missing pyramid again hands the rebuild to a new run, which takes it up
    from the rows: the dataset waits on, is rebuilt at its turn, and the buffer serves throughout."""
    due = hands_over(monkeypatch)
    m = Mocks(plan=ONLY_U937)
    async with started(env, m, runner=UnsandboxedWorkflowRunner()) as h:
        await approve(h, m)
        await ready(h, m)
        m.locks["u937"] = HELD
        await h.signal(MiaBuffer.degraded, DegradedSignal(["u937"], "pyramid missing: u937/v0.zarr", "i7-e11"))
        await waits_on_lock(h, "u937")
        await settled(h, m)
        await next_run(h, await hand(h, due))
        await until(lambda: m.of("open_turns")[-1][4], m=m)  # the whole list, from the run that took it over
        await settled(h, m)
        assert (await h.query(MiaBuffer.status)).stage == "serving"
        m.locks["u937"] = LockTaken(True)
        await env.sleep(timedelta(minutes=1))
        await until(lambda: any(c[0] == "rebuilt 1 dataset" for c in m.of("comment")), m=m)
        await settled(h, m)
        state = await h.query(MiaBuffer.status)
    assert len(m.of("submit")) == 2 and dataset(state, "u937").status == "servable" and state.rebuilding == []
    assert m.stages == ["planning", "plan-review", "sourcing", "staged", "serving"]


async def test_keeper_signals_that_wait_for_the_next_run_are_handed_on_by_position(env, monkeypatch):
    """A run that hands over while keeper signals wait hands on those about its own buffer as positions:
    the `degraded` signals as one, with the newest reason. One about a buffer an earlier round left serving
    is left to the keeper's next pass. The next run names the records again and stages them."""
    due = hands_over(monkeypatch)
    m = Mocks(plan=weights(a=0.4, b=0.3, c=0.3))
    async with started(env, m, runner=UnsandboxedWorkflowRunner()) as h:
        await approve(h, m)
        await ready(h, m)
        m.submit_gate = asyncio.Event()
        await h.signal(MiaBuffer.degraded, DegradedSignal(["a"], "pyramid missing: 1 volume of 1 dataset", "i7-e11"))
        await until(lambda: len(m.of("submit")) == 4, m=m)  # the start of its rebuild is in flight
        run = await hand(h, due)
        await h.signal(MiaBuffer.degraded, DegradedSignal(["c"], "pyramid missing: 2 volumes of 2 datasets", "i7-e11"))
        await h.signal(MiaBuffer.revoked, RevokedSignal(["a"], [], "quarantined: 1 volume of 1 dataset", "i7-e3"))
        newest = "pyramid missing: 3 volumes of 3 datasets"
        await h.signal(MiaBuffer.degraded, DegradedSignal(["b", "c", "not-in-the-pool"], newest, "i7-e11"))
        await settled(h, m)
        assert await run_of(h) == run  # it waits for the start to answer
        m.submit_gate.set()
        await next_run(h, run)
        queued = [
            {key: value for key, value in signal.items() if value} for signal in (await handed(h))["queued_lifecycle"]
        ]
        assert queued == [{"kind": "degraded", "buffer": "i7-e11", "reason": newest, "positions": [1, 2]}]
        await until(lambda: len(m.of("submit")) == 6, m=m)
        await until(lambda: sum(c[0].startswith("rebuilt ") for c in m.of("comment")), m=m)
        await settled(h, m)
        state = await h.query(MiaBuffer.status)
    assert {row.record: (row.status, row.rebuilds) for row in state.datasets} == dict.fromkeys("abc", ("servable", 1))
    assert not m.of("unregister_volumes") and state.rebuilding == [] and state.stage == "serving"


async def test_a_large_round_runs_over_several_runs_and_settles_every_dataset_once(env, monkeypatch):
    """With a history limit a round of forty datasets passes several times, the round goes from run to run
    and ends with every dataset servable: no job submitted twice, no registration lost, no reservation left
    open, one version, each stage written once."""
    monkeypatch.setattr(workflows, "HAND_EVENTS", 150)
    forty = {f"d{number:02d}": 1 / 40 for number in range(40)}
    m = Mocks(plan=weights(**forty))
    async with started(env, m, runner=UnsandboxedWorkflowRunner(), signal="go") as h:
        await idle(h, m, "staged")
        state = await h.query(MiaBuffer.status)
        runs = await run_of(h) != h.first_run_id
    assert runs and {d.status for d in state.datasets} == {"servable"}
    assert sorted(args[1].record for args in m.of("submit")) == sorted(forty)
    assert len(m.of("register_dataset")) == len(m.of("settle")) == 40 and not m.of("release")
    assert set(m.reserved.values()) == {"ended"} and len(m.reserved) == 40
    assert m.stages == ["planning", "sourcing", "staged"] and len(m.of("create_buffer")) == 1


async def test_every_round_begins_in_a_run_of_its_own(env):
    """A go starts its round in a new run wherever the buffer rests and however short the run's history is:
    at plan-review, at the staged gate, while it serves and after a cancel. Only the workflow's first round
    runs where it was started, and no run's history holds a round before its own."""
    m = Mocks(plan=ONLY_U937)
    runs = []
    async with started(env, m) as h:
        await idle(h, m, "plan-review")
        runs.append(await run_of(h))
        assert runs == [h.first_run_id]
        await h.signal(MiaBuffer.plan, ev("plan", "15"))  # at plan-review
        runs.append(await next_run(h, runs[-1]))
        await approve(h, m, eid="16")
        await idle(h, m, "staged")
        await h.signal(MiaBuffer.go, ev("go", "17"))  # at the staged gate
        runs.append(await next_run(h, runs[-1]))
        await ready(h, m)
        await h.signal(MiaBuffer.go, ev("go", "18"))  # while it serves
        runs.append(await next_run(h, runs[-1]))
        await idle(h, m, "staged")
        await h.signal(MiaBuffer.cancel, ev("cancel", "19"))
        await idle(h, m, "cancelled")
        await h.signal(MiaBuffer.go, ev("go", "20"))  # after a cancel
        runs.append(await next_run(h, runs[-1]))
        await idle(h, m, "staged")
        events = (await h.fetch_history()).events
        state = await h.query(MiaBuffer.status)
    assert len(set(runs)) == 5 and state.round_id == "i7-e20" and state.own_go == ""
    assert scheduled_in(events, "admit") == 1 and scheduled_in(events, "write_plan") == 1
    assert [args[0] for args in m.of("admit")] == ["11", "15", "17", "18", "20"]
    assert not m.of("refuse_label")


async def test_a_round_that_holds_no_version_retires_the_versions_a_lost_run_left(env):
    """Temporal ended a run on prod while it sourced, and its version stayed at `sourcing` with nothing to end
    it. A workflow that starts anew holds no version: its first round releases what the registry still holds
    at `sourcing` or `staged` for the buffer, before it plans. A round that has a version asks for none."""
    m = Mocks(plan=ONLY_U937, unfinished=["i7-e5"])
    async with started(env, m, signal="go") as h:
        await idle(h, m, "staged")
        await h.signal(MiaBuffer.go, ev("go", "15"))
        await until(lambda: m.stages.count("staged") == 2, m=m)
        await settled(h, m)
    assert m.of("live_buffers") == [(7, ["sourcing", "staged"])]
    assert m.of("retire_buffer") == [("i7-e5",), ("i7-e11",)]  # the lost one, then the staged round the go ended
    assert ("unfinished round's buffer `i7-e5` retired: refs released", "retired i7-e5") in [
        args[:2] for args in m.of("comment")
    ]
    names = m.names()
    assert names.index("retire_buffer") < names.index("admit")


async def test_a_row_holds_no_text_and_the_board_and_the_entry_say_all_of_it(env):
    """The state is one payload whose size follows the number of datasets and nothing else: a row holds no
    reason, whatever its length or its script. The board's row and the dataset's entry say the whole."""
    long = "原因🙂" * 400
    m = Mocks(plan=ONLY_U937, reservations={"stage": Reservation(False, long)})
    async with started(env, m, signal="go") as h:
        await idle(h, m, "stopped")
        state = await h.query(MiaBuffer.status)
    row = dataset(state, "u937")
    assert (row.status, row.reason, row.why, row.artifact, row.voxel_size_nm) == ("failed", "", "", "", None)
    assert long not in json.dumps(asdict(state), ensure_ascii=False)
    assert long in m.reason("u937")
    (failed,) = [args[0] for args in m.of("comment") if args[1].endswith("u937 failed")]
    assert long in failed and m.of("set_stage")[-1][1] == "nothing to serve: 1 failed"


# --- replay of rounds that work in steps ---------------------------------------------------------

STEPS_HISTORY = HISTORY.with_name("buffer_history_steps.json")
OWN_RUN_HISTORY = HISTORY.with_name("buffer_history_own_run.json")
HANDING_HISTORY = HISTORY.with_name("buffer_history_handing.json")
HANDED_HISTORY = HISTORY.with_name("buffer_history_handed.json")


async def history_of(env, h, run: str) -> str:
    """The history of one run of the workflow, as a fixture holds it."""
    history = await env.client.get_workflow_handle(h.id, run_id=run).fetch_history()
    return json.dumps(_scrub(history.to_json_dict()), indent=1) + "\n"


async def test_replay_buffer_history_steps(recorder):
    """A go round that works its datasets in steps, in one run: it retires the version a lost run left, reuses
    `a`'s pyramid from disk, starts `b` at its turn after a wait for a host and drops bcss by hand; it is
    approved at the staged gate, stages `b` again while it serves, and a second go ends the run.
    Its fixture was recorded with the command below and is never recorded again (docs/development.md):
    MIA_BUFFERS_RECORD_HISTORY=1 pixi run pytest tests/test_buffers_workflows.py::test_replay_buffer_history_steps"""
    if os.environ.get("MIA_BUFFERS_RECORD_HISTORY"):
        on_disk = BindingInfo(True, "/s/a.yaml", "bh", ["zenodo.org"], sources=["zenodo.org"], staged=True)
        pool = [
            DatasetPlan("a", "TEM", 0.3, False),
            DatasetPlan("b", "TEM", 0.3, False),
            DatasetPlan("bcss", "histology-WSI", 0.4, True),
        ]
        m = Mocks(
            plan=PlanResult(True, [], pool, 3, levels=[1], patch=64),
            bindings={"a": on_disk},
            reservations={"stage-b": ZENODO_FULL},
            unfinished=["i7-e5"],
        )
        async with started(recorder, m, signal="go") as h:
            await waits_on_lock(h, "b", "waiting-slot")
            await until(lambda: m.of("comment_drop"), m=m)
            m.reservations["stage-b"] = Reservation(True)
            await recorder.sleep(timedelta(minutes=1))
            await h.signal(MiaBuffer.dropped, "bcss")
            await ready(h, m)
            await h.signal(MiaBuffer.degraded, DegradedSignal(["b"], "pyramid missing: b/v0.zarr", "i7-e11"))
            await until(lambda: any(c[0] == "rebuilt 1 dataset" for c in m.of("comment")), m=m)
            await settled(h, m)
            await h.signal(MiaBuffer.go, ev("go", "15"))
            await next_run(h, h.first_run_id)
            assert sorted(args[1].record for args in m.of("submit")) == ["b", "b", "bcss"]  # `a` never
            assert m.of("retire_buffer")[0] == ("i7-e5",)
            STEPS_HISTORY.write_text(await history_of(recorder, h, h.first_run_id))
    history = WorkflowHistory.from_json("buffers-steps", STEPS_HISTORY.read_text())
    await Replayer(workflows=[MiaBuffer]).replay_workflow(history)


async def test_replay_buffer_history_own_run(recorder):
    """The run a second go began: it starts with the go in its state, retires the round before it and works
    its own to the staged gate.
    Its fixture was recorded with the command below and is never recorded again (docs/development.md):
    MIA_BUFFERS_RECORD_HISTORY=1 pixi run pytest tests/test_buffers_workflows.py::test_replay_buffer_history_own_run"""
    if os.environ.get("MIA_BUFFERS_RECORD_HISTORY"):
        m = Mocks(plan=ONLY_U937)
        async with started(recorder, m, signal="go") as h:
            await idle(h, m, "staged")
            await h.signal(MiaBuffer.go, ev("go", "15"))
            run = await next_run(h, h.first_run_id)
            await until(lambda: m.stages.count("staged") == 2, m=m)
            await settled(h, m)
            OWN_RUN_HISTORY.write_text(await history_of(recorder, h, run))
    history = WorkflowHistory.from_json("buffers-own-run", OWN_RUN_HISTORY.read_text())
    await Replayer(workflows=[MiaBuffer]).replay_workflow(history)


def woken_at(history: WorkflowHistory) -> int:
    """The number of the event that woke a recorded run to hand its round over: its `slot_freed` signal."""
    return next(
        event.event_id
        for event in history.events
        if event.workflow_execution_signaled_event_attributes.signal_name == "slot_freed"
    )


async def test_replay_buffer_history_handover(recorder, monkeypatch):
    """A round that goes from one run to the next: the first run hands over while `a`'s job runs and `b` waits
    for a host, the second waits for the job again, starts `b` at its turn and reaches the staged gate. The
    first run is due at the event its recording woke it with, so its history replays under that length as its
    limit, and the second under the limit of the code.
    The fixtures were recorded with the command below and are never recorded again (docs/development.md):
    MIA_BUFFERS_RECORD_HISTORY=1 pixi run pytest tests/test_buffers_workflows.py::test_replay_buffer_history_handover"""
    limit = workflows.HAND_EVENTS
    if os.environ.get("MIA_BUFFERS_RECORD_HISTORY"):
        m = Mocks(plan=weights(a=0.5, b=0.5), gates={"a": asyncio.Event()}, reservations={"stage-b": ZENODO_FULL})
        async with started(recorder, m, runner=UnsandboxedWorkflowRunner(), signal="go") as h:
            await until(lambda: m.of("await"), m=m)
            await waits_on_lock(h, "b", "waiting-slot")
            await settled(h, m)
            monkeypatch.setattr(workflows, "HAND_EVENTS", len((await h.fetch_history()).events) + 1)
            m.reservations["stage-b"] = Reservation(True)  # the host has room: the next ask is the next run's
            await h.signal(MiaBuffer.slot_freed)
            run = await next_run(h, h.first_run_id)
            monkeypatch.setattr(workflows, "HAND_EVENTS", limit)
            await until(lambda: len(m.of("await")) == 3 and m.of("open_turns")[-1][4], m=m)  # a, a again, b
            m.gates["a"].set()
            await idle(h, m, "staged")
            assert await run_of(h) == run and len(m.of("submit")) == 2 and len(m.of("create_buffer")) == 1
            HANDING_HISTORY.write_text(await history_of(recorder, h, h.first_run_id))
            HANDED_HISTORY.write_text(await history_of(recorder, h, run))
    handing = WorkflowHistory.from_json("buffers-handing", HANDING_HISTORY.read_text())
    monkeypatch.setattr(workflows, "HAND_EVENTS", woken_at(handing))
    await Replayer(workflows=[MiaBuffer], workflow_runner=UnsandboxedWorkflowRunner()).replay_workflow(handing)
    monkeypatch.setattr(workflows, "HAND_EVENTS", limit)
    handed = WorkflowHistory.from_json("buffers-handed", HANDED_HISTORY.read_text())
    await Replayer(workflows=[MiaBuffer]).replay_workflow(handed)


# --- scale (spec round-state-from-the-plan §4.7, §7.9) ---------------------------------------------------------

MIB = 2**20


def one_group_each(count: int) -> PlanResult:
    """A plan of `count` datasets with names of 80 characters, each a weighting group of its own."""
    names = [f"{at:05d}".ljust(80, "r") for at in range(count)]
    pool = [DatasetPlan(name, name, 1 / count, False) for name in names]
    return PlanResult(True, [], pool, count, levels=[1], patch=64)


async def test_a_start_that_failed_leaves_its_dataset_holding_nothing(env):
    """A dataset whose start found it unprepared has failed with nothing in hand: its row names no step, so
    the state a run hands on carries no row of it (`BufferState.active`)."""
    m = Mocks(plan=ONLY_U937, bindings={"u937": [BindingInfo(True, hosts=["zenodo.org"]), BindingInfo(False)]})
    async with started(env, m, signal="go") as h:
        await idle(h, m, "stopped")
        carried = await h.handle.query(MiaBuffer.status)
        state = await h.query(MiaBuffer.status)
    assert [(row.status, row.step) for row in state.datasets] == [("failed", "")] and carried.active == []


async def test_a_dataset_that_waits_for_a_lock_past_the_day_limit_is_spared_by_the_next_run_too(env, monkeypatch):
    """The day limit spares a dataset that waits for the record's lock: another buffer stages under it. A run
    that takes the round over after the limit spares it as the run before did."""
    due = hands_over(monkeypatch)
    m = Mocks(plan=replace(weights(a=0.6, b=0.4), timeout_days=SHORT_DAYS), locks={"b": HELD})
    async with started(env, m, runner=UnsandboxedWorkflowRunner(), signal="go") as h:
        await idle(h, m, "staged")
        await env.sleep(timedelta(seconds=SHORT_DAYS * 86400 + 1))
        await settled(h, m)
        spared = await h.query(MiaBuffer.status)
        await next_run(h, await hand(h, due))
        await settled(h, m)
        state = await h.query(MiaBuffer.status)
    assert spared.timed_out and spared.datasets[1].status == "waiting-lock"
    assert state.timed_out and (state.datasets[1].record, state.datasets[1].status) == ("b", "waiting-lock")


async def test_a_waiting_list_that_cannot_be_written_fails_what_waits_and_stops_the_round(env):
    """The write of the round's waiting list fails for good: nothing gives a turn from then on. Each dataset
    that waits for one fails with that, and the round stops and says it."""

    class Unwritten(Mocks):
        def acts(self):
            @activity.defn(name="write_turns")
            async def unwritten(*args) -> None:
                self.calls.append(("unwritten", ()))
                raise ApplicationError("no hosts file", non_retryable=True)

            return [unwritten if each.__name__ == "write_turns" else each for each in super().acts()]

    m = Unwritten(plan=weights(a=0.6, b=0.4))
    async with started(env, m, signal="go") as h:
        await idle(h, m, "stopped")
        state = await h.query(MiaBuffer.status)
    why = "the round's waiting list could not be written: no hosts file"
    assert m.of("unwritten") and not m.of("submit")
    assert [row.status for row in state.datasets] == ["failed", "failed"]
    assert {m.reason(row.record) for row in state.datasets} == {why} and why in m.of("set_stage")[-1][1]


async def test_auto_approval_at_the_staged_gate_is_asked_by_the_run_that_takes_the_round_over(env, monkeypatch):
    """A buffer that approves itself waits at `staged` for a job when its run hands the round over. The next
    run asks at once whether the gate is open, as the run that wrote `staged` would: the buffer serves."""
    due = hands_over(monkeypatch)
    late = asyncio.Event()

    class Late(Mocks):
        def acts(self):
            every = super().acts()
            finish = next(each for each in every if each.__name__ == "finish_stage")

            @activity.defn(name="finish_stage")
            async def held(
                stage: StageOf, job_id: str, state: str, exit_code: int | None, error: str, silent: bool
            ) -> Finished:
                if stage.record == "b":
                    self.calls.append(("held_finish", ()))
                    await self.hold(late)
                return await finish(stage, job_id, state, exit_code, error, silent)

            return [held if each is finish else each for each in every]

    m = Late(plan=replace(weights(a=0.9, b=0.1), auto_approve=True), gates={"b": asyncio.Event()})
    async with started(env, m, runner=UnsandboxedWorkflowRunner(), signal="go") as h:
        await idle(h, m, "staged")
        m.gates["b"].set()
        await until(lambda: m.of("held_finish"))
        old = await hand(h, due)
        await settled(h, m)
        late.set()  # the run hands over once the step in flight has answered: the gate is then open
        await next_run(h, old)
        await idle(h, m, "serving")


async def test_a_job_submitted_while_its_run_hands_over_is_watched_at_once(env, monkeypatch):
    """A start in flight when its run begins to hand over submits its job. The run waits for the other starts
    before it hands over, and nothing but the wait for a job renews the record's lock: the wait begins with
    the submission, in the run that hands over."""
    due = hands_over(monkeypatch)
    slow = {"a": asyncio.Event(), "b": asyncio.Event()}

    class Slow(Mocks):
        def acts(self):
            every = super().acts()
            start = next(each for each in every if each.__name__ == "start_stage")

            @activity.defn(name="start_stage")
            async def held(stage: StageOf) -> Started:
                self.calls.append(("held_start", (stage.record,)))
                await self.hold(slow[stage.record])
                return await start(stage)

            return [held if each is start else each for each in every]

    m = Slow(plan=weights(a=0.5, b=0.5), gates={"a": asyncio.Event(), "b": asyncio.Event()})
    async with started(env, m, runner=UnsandboxedWorkflowRunner(), signal="go") as h:
        await until(lambda: len(m.of("held_start")) == 2)
        old = await hand(h, due)
        await settled(h, m)
        slow["a"].set()
        await until(lambda: m.of("submit"))
        await settled(h, m)
        watched = len(m.of("await"))  # while b's start keeps the run from handing over
        slow["b"].set()
        await next_run(h, old)
    assert watched == 1


async def test_a_pool_that_cannot_be_read_closes_the_rounds_waiting_list(env, monkeypatch):
    """A run takes over a round whose datasets wait for their turn and cannot read the round's pool: it stops
    the round, and closes the waiting list the run before left, so the ledger gives no turn of it."""
    due = hands_over(monkeypatch)
    m = Mocks(plan=ONLY_U937, reservations={"stage": ZENODO_FULL})
    async with started(env, m, runner=UnsandboxedWorkflowRunner(), signal="go") as h:
        await waits_on_lock(h, "u937", "waiting-slot")
        await settled(h, m)
        m.pool_error = "round plan cannot be read"
        await next_run(h, await hand(h, due))
        await idle(h, m, "stopped")
    assert m.lists and set(m.lists) <= m.closed_lists


async def histories(h) -> list[list]:
    """The events of every run of the workflow, from the run the test started."""
    runs, run = [], h.first_run_id
    while run:
        events = (await h.handle._client.get_workflow_handle(h.id, run_id=run).fetch_history()).events
        runs.append(events)
        handed = events[-1].event_type == EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW
        run = events[-1].workflow_execution_continued_as_new_event_attributes.new_execution_run_id if handed else ""
    return runs


def measured(runs: list[list]) -> dict:
    """What a workflow's runs came to: how many there were, the events and the bytes of the longest, the
    largest payload of each kind (an activity's arguments, its answer, a signal, the state a run was started
    with), and the longest workflow task in seconds, by the server's clock, with what it answered."""
    payloads: dict[str, int] = {}
    longest, after = 0.0, ""
    at_once: dict[tuple[int, int], int] = {}  # the activities each workflow task scheduled
    for at, events in enumerate(runs):
        names: dict[int, str] = {}
        begun = 0.0  # when the workflow task that is open started
        since: list[str] = []  # what reached the run since its last workflow task
        for event in events:
            kind, carried = "", None
            if event.event_type == EventType.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED:
                scheduled = event.activity_task_scheduled_event_attributes
                names[event.event_id] = scheduled.activity_type.name
                kind, carried = f"{scheduled.activity_type.name}, arguments", scheduled.input
                task = (at, scheduled.workflow_task_completed_event_id)
                at_once[task] = at_once.get(task, 0) + 1
            elif event.event_type == EventType.EVENT_TYPE_ACTIVITY_TASK_COMPLETED:
                completed = event.activity_task_completed_event_attributes
                kind, carried = f"{names[completed.scheduled_event_id]}, answer", completed.result
            elif event.event_type == EventType.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED:
                signalled = event.workflow_execution_signaled_event_attributes
                kind, carried = f"signal {signalled.signal_name}", signalled.input
            elif event.event_type == EventType.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED:
                kind, carried = "the state a run starts with", event.workflow_execution_started_event_attributes.input
            elif event.event_type == EventType.EVENT_TYPE_WORKFLOW_TASK_STARTED:
                begun = event.event_time.ToNanoseconds() / 1e9
            elif event.event_type == EventType.EVENT_TYPE_WORKFLOW_TASK_COMPLETED:
                took = event.event_time.ToNanoseconds() / 1e9 - begun
                if took > longest:
                    longest, after = took, "; ".join(sorted(set(since)))
                since = []
            if carried is not None:
                since.append(kind)
                payloads[kind] = max(payloads.get(kind, 0), sum(len(payload.data) for payload in carried.payloads))
    return {
        "runs": len(runs),
        "events": max(len(events) for events in runs),
        "bytes": max(sum(event.ByteSize() for event in events) for events in runs),
        "payloads": dict(sorted(payloads.items(), key=lambda item: -item[1])),
        "longest_task_s": round(longest, 3),
        "longest_task_after": after,
        "activities_at_once": max(at_once.values(), default=0),
    }


@contextlib.asynccontextmanager
async def round_of(env, count: int, replayed: bool = False):
    """A round of `count` datasets, each a weighting group, taken to the staged gate with twenty jobs at once:
    the handle, the mocks and what the workflow's runs came to (`measured`), which is filled in when the
    block ends. `replayed`: also the seconds a worker takes to replay the longest run, which is the longest
    workflow task there can be: the one a worker that does not hold the run answers."""
    m = Mocks(plan=one_group_each(count), limits=SourcingLimits(20, 120, "http://svc:8765"), at_once=20, missing=[LOST])
    found: dict = {}
    async with started(env, m, signal="go") as h:
        await until(lambda: m.stages[-1:] == ["staged"], timeout=count / 2)
        await settled(h, m, timeout=60)
        yield h, m, found
        runs = await histories(h)
    found.update(measured(runs))
    if replayed:
        began = time.perf_counter()
        await Replayer(workflows=[MiaBuffer]).replay_workflow(WorkflowHistory("wf", max(runs, key=len)))
        found["replay_s"] = round(time.perf_counter() - began, 3)


LOST = [f"{at:05d}".ljust(80, "r") for at in (5, 2100, 2999)]  # the datasets whose pyramids `round_of` finds gone


def settled_once(m: Mocks, state: BufferState, count: int) -> bool:
    """Every dataset is servable, and none was submitted, registered or settled twice."""
    submitted = [args[1].record for args in m.of("submit")]
    return (
        {row.status for row in state.datasets} == {"servable"}
        and len(state.datasets) == len(submitted) == len(set(submitted)) == count
        and len(m.of("register_dataset")) == len(m.of("settle")) == len(m.reserved) == count
        and set(m.reserved.values()) == {"ended"}
        and len(m.of("create_buffer")) == 1
    )


async def test_a_round_of_3000_datasets_settles_each_once_and_no_payload_nears_temporals_limit(env):
    """A round of 3,000 datasets with names of 80 characters, a weighting group each, goes through several
    runs to the staged gate with every dataset servable and none worked twice. The approve assesses a group a
    dataset, and a `degraded` signal that names every dataset, in the keeper's pieces, stages again the three
    whose pyramids are gone. No payload of it all (an activity's arguments or answer, a signal, the state a
    run starts with) reaches a MiB, and no run's history nears the 51,200 events Temporal ends a run at."""
    count = 3000
    async with round_of(env, count) as (h, m, found):
        assert settled_once(m, await h.query(MiaBuffer.status), count)
        await ready(h, m)
        names = [dataset.record for dataset in m.plan.pool]
        for piece in itertools.batched(names, SIGNAL_RECORDS):
            await h.signal(MiaBuffer.degraded, DegradedSignal(list(piece), "pyramid missing", "i7-e11"))
        await until(lambda: any(c[0] == "rebuilt 3 datasets" for c in m.of("comment")), m=m)
        await settled(h, m)
        state = await h.query(MiaBuffer.status)
    assert {row.status for row in state.datasets} == {"servable"} and state.stage == "serving"
    assert [row.record for row in state.datasets if row.rebuilds] == LOST and len(m.of("submit")) == count + 3
    assert {"assess_pool, answer", "missing_places, answer", "signal degraded"} <= set(found["payloads"])
    assert found["runs"] > 1 and found["events"] < 20_000
    assert max(found["payloads"].values()) < MIB, found["payloads"]


async def test_a_wait_a_refusal_and_the_day_limit_reach_3000_datasets_by_position(env):
    """The raw cache's quota is full for 3,000 datasets at once: one answer says that each waits for it, and
    the day limit then drops them all. A cap that ends work refuses them all in one answer. Each leaves every
    dataset with its status, in payloads under a MiB."""
    plan = dataclasses.replace(one_group_each(3000), timeout_days=SHORT_DAYS)
    over = {dataset.record: QuotaCheck(False, over_by=5) for dataset in plan.pool}
    m = Mocks(plan=plan, quotas=over)
    async with started(env, m, signal="go") as h:
        await until(lambda: len(m.rows) == 3000 and {row[0] for row in m.rows.values()} == {"blocked"}, m=m)
        await settled(h, m)
        waiting = await h.query(MiaBuffer.status)
        await idle(h, m, "stopped")
        dropped = await h.query(MiaBuffer.status)
        quota = measured(await histories(h))
    assert {row.status for row in waiting.datasets} == {"blocked"} and not m.asked
    assert {row.status for row in dropped.datasets} == {"dropped"} and len(dropped.datasets) == 3000
    assert max(quota["payloads"].values()) < MIB, quota["payloads"]

    refused = Reservation(False, "root o/buffers#7: 200 jobs launched, max_jobs 200")
    m = Mocks(plan=one_group_each(3000), reservations={"stage": refused})
    async with started(env, m, signal="go") as h:
        await idle(h, m, "stopped")
        state = await h.query(MiaBuffer.status)
        cap = measured(await histories(h))
    assert {row.status for row in state.datasets} == {"failed"} and len(state.datasets) == 3000
    assert {m.reason(row.record) for row in state.datasets} == {f"root budget: {refused.reason}"}
    assert not m.of("submit")
    assert max(cap["payloads"].values()) < MIB, cap["payloads"]
    # one activity says it of them all, and takes no volume a buffer holds of them: Temporal ends a run that
    # has 2,000 activities open, which an activity a dataset would come to
    assert m.of("fail_positions") == [(3000, f"root budget: {refused.reason}")] and not m.of("unregister_volumes")
    assert cap["activities_at_once"] < 100 and quota["activities_at_once"] < 100


@pytest.mark.skipif(not os.environ.get("MIA_BUFFERS_SCALE"), reason="run before MAX_POOL is raised and at a release")
async def test_a_round_of_the_largest_pool(env):
    """The round of `round_of` at `MAX_POOL` datasets, or at the number `MIA_BUFFERS_SCALE` names. Run before
    the limit is raised and at a release, never with every change; with `MIA_BUFFERS_SCALE_OUT` it writes what
    it measured to that file:
    MIA_BUFFERS_SCALE=1 pixi run pytest tests/test_buffers_workflows.py::test_a_round_of_the_largest_pool

    Temporal gives a workflow task ten seconds, and a run whose replay takes longer never goes on: the replay
    of the longest run has to take under half of that."""
    asked = int(os.environ["MIA_BUFFERS_SCALE"])
    count = asked if asked > 1 else MAX_POOL
    async with round_of(env, count, replayed=True) as (h, m, found):
        state = await h.query(MiaBuffer.status)
    if out := os.environ.get("MIA_BUFFERS_SCALE_OUT"):
        Path(out).write_text(json.dumps({"datasets": count, **found}, indent=1))
    assert settled_once(m, state, count)
    assert max(found["payloads"].values()) < MIB and found["events"] < 20_000
    assert found["replay_s"] < 5 and found["longest_task_s"] < 5


# --- datasets that are staged again (spec stage-retries §5.4, §5.5, §5.9, §5.10) -------------------------------

GAVE_UP_503 = StageResult(False, 0, ["zenodo.org: no answer to GET /a.zip"], unserved=["zenodo.org", "503"])
RETRY_HISTORY = HISTORY.with_name("buffer_history_retry.json")
AN_HOUR = timedelta(minutes=61)  # past the wait that follows a first attempt
ELSEWHERE = BindingInfo(True, "/s/c.yaml", "bh", ["down.example.org"])
RETIRED_WHILE = "abandoned: the buffer was retired"


def gives_up(plan, record, times=1, **more) -> Mocks:
    """A round whose datasets retry, in which the first `times` stage jobs of `record` give up on its host."""
    states = {workspace("", record, 0, attempt).rsplit("/", 1)[1]: ("EXIT", 1) for attempt in range(times)}
    reports = [GAVE_UP_503] * times + [StageResult(True, 1)]
    return Mocks(plan=plan, retries=True, states=states, stage={record: reports}, **more)


def entries(m, record) -> list[str]:
    """What the timeline holds of a dataset: the end of each of its entries' markers, in order."""
    start = f"dataset i7-e11 {record} "
    return [args[1].removeprefix(start) for args in m.of("comment") if args[1].startswith(start)]


async def row_when(h, record, holds):
    """Poll the status query until `holds` is true of the dataset's row; that row."""
    for _ in range(600):
        row = dataset(await h.query(MiaBuffer.status), record)
        if holds(row):
            return row
        await asyncio.sleep(0.05)
    raise AssertionError(f"{record} stayed {row}")


def statuses(state) -> list[str]:
    return [row.status for row in state.datasets]


def test_the_waits_between_attempts_grow_to_a_week_and_stay_there():
    assert [retry_minutes(tried) for tried in range(1, 8)] == [60, 360, 1440, 4320, 10080, 10080, 10080]


async def test_a_dataset_whose_job_gave_up_on_its_host_waits_an_hour_and_is_staged_again(env):
    """Incident 2026-12-23: a host answered `503` to everything and each dataset on it was `failed` until a
    person started the round again. A job that ended on a request its host never served leaves its dataset
    `waiting-retry` with nothing in hand; an hour later it asks for its turn, and its second attempt is a job
    of its own: its key, its reservation, its workspace and its entry name the attempt."""
    m = gives_up(ONLY_U937, "u937")
    async with started(env, m, signal="go") as h:
        waiting = await waits_on_lock(h, "u937", "waiting-retry")
        await settled(h, m)
        row, carried = m.rows["u937"], await h.handle.query(MiaBuffer.status)
        await env.sleep(timedelta(minutes=58))
        await settled(h, m)
        early = len(m.of("submit"))
        await env.sleep(timedelta(minutes=3))
        await idle(h, m, "staged")
        state = await h.query(MiaBuffer.status)
    assert (waiting.attempts, waiting.due, waiting.step, waiting.tries, waiting.spared) == (1, 60, "wait", 0, True)
    assert carried.active == [] and m.stages[:2] == ["planning", "sourcing"]  # it holds nothing
    assert row == (
        "waiting-retry",
        "attempt 1 gave up on zenodo.org (503); attempt 2 is due later",
        "/w/i7-e11/stage-u937",
    )
    assert early == 1 and not m.of("fail_positions")
    first, second = m.of("submit")
    assert (first[0], second[0]) == (job_key(7, "i7-e11", "u937"), job_key(7, "i7-e11", "u937", 0, 1))
    assert (second[1].workspace, second[1].attempt) == ("/w/i7-e11/stage-u937-a1", 1)
    assert [args[1] for args in m.of("settle")] == [
        turn_key(7, "i7-e11", "u937"),
        turn_key(7, "i7-e11", "u937", 0, 0, 1),
    ]
    assert entries(m, "u937") == ["attempt 0", "servable"]
    assert (dataset(state, "u937").status, dataset(state, "u937").attempts) == ("servable", 1)
    assert m.rows["u937"] == ("servable", "", "/w/i7-e11/stage-u937-a1")


async def test_a_dataset_staged_on_its_third_attempt_joins_the_version_that_serves(env):
    """The gate opens over a dataset that waits for its next attempt, and after the approve it is no
    straggler: the version serves, answers the keeper, and stages the dataset beside the serving when its
    time has come. Two attempts that failed leave two entries, and the second wait is six hours."""
    m = gives_up(TWO, "b", times=2)
    async with started(env, m, signal="go") as h:
        await idle(h, m, "staged")
        board = m.of("set_stage")[-1][2]
        await ready(h, m)
        waiting = await waits_on_lock(h, "b", "waiting-retry")
        await still_serves(h, m)
        await env.sleep(AN_HOUR)
        again = await row_when(h, "b", lambda row: row.attempts == 2 and row.status == "waiting-retry")
        await settled(h, m)
        await env.sleep(timedelta(hours=6, minutes=1))
        await row_when(h, "b", lambda row: row.status == "servable")
        await settled(h, m)
        await still_serves(h, m, "91")
        state = await h.query(MiaBuffer.status)
    assert "Waiting: 1 dataset." in board and (waiting.attempts, waiting.due) == (1, 60)
    assert 420 <= again.due <= 423
    assert entries(m, "b") == ["attempt 0", "attempt 1", "servable"]
    keys = [args[0] for args in m.of("submit") if args[1].record == "b"]
    assert keys == [job_key(7, "i7-e11", "b", 0, attempt) for attempt in range(3)]
    assert m.stages == ["planning", "sourcing", "staged", "serving"] and state.stage == "serving"
    assert statuses(state) == ["servable", "servable"] and m.rows["b"] == ("servable", "", "/w/i7-e11/stage-b-a2")
    assert state.turns == "" and set(m.lists) <= m.closed_lists  # nothing waits: the list is closed


async def test_a_dataset_that_fails_for_good_on_a_later_attempt_stops_no_version(env):
    """An attempt that fails for another reason than its host leaves the dataset `failed`, under a marker
    that names the attempt. A dataset that was never servable is in no group's floor: the version serves on."""
    reports = [GAVE_UP_503, StageResult(False, 0, ["raw 0: voxel size unknown"])]
    states = {"stage-b": ("EXIT", 1), "stage-b-a1": ("EXIT", 1)}
    m = Mocks(plan=TWO, retries=True, states=states, stage={"b": reports})
    async with started(env, m, signal="go") as h:
        await ready(h, m)
        await env.sleep(AN_HOUR)
        await row_when(h, "b", lambda row: row.status == "failed")
        await settled(h, m)
        await still_serves(h, m)
        state = await h.query(MiaBuffer.status)
    assert entries(m, "b") == ["attempt 0", "failed a1"] and "voxel size unknown" in m.reason("b")
    assert m.stages[-1] == "serving" and state.stage == "serving" and dataset(state, "b").attempts == 1


async def test_a_rebuild_whose_job_gave_up_on_its_host_waits_and_is_staged_again(env):
    """A rebuild's job that gave up on a host leaves its dataset `waiting-retry` as any job does. The floor
    is checked without it, as for a rebuild that failed; where it holds the version serves on, and the
    dataset is staged when its time has come, in a job named by the rebuild and the attempt."""
    m = Mocks(plan=TWO, retries=True, missing=[["a"]])
    async with started(env, m, signal="go") as h:
        await ready(h, m)
        m.stage["a"], m.states["stage-a-r1"] = [GAVE_UP_503, StageResult(True, 1)], ("EXIT", 1)
        await h.signal(MiaBuffer.degraded, DegradedSignal(["a"], "pyramid missing: a/v0.zarr", "i7-e11"))
        waiting = await waits_on_lock(h, "a", "waiting-retry")
        await settled(h, m)
        await still_serves(h, m)
        await env.sleep(AN_HOUR)
        await row_when(h, "a", lambda row: row.status == "servable")
        await settled(h, m)
        state = await h.query(MiaBuffer.status)
    assert (waiting.rebuilds, waiting.attempts) == (1, 1)
    jobs = [args[1].workspace.rsplit("/", 1)[1] for args in m.of("submit") if args[1].record == "a"]
    assert jobs == ["stage-a", "stage-a-r1", "stage-a-r1-a1"]
    assert state.stage == "serving" and m.stages[-1] == "serving" and statuses(state) == ["servable", "servable"]


def three_ways(**more) -> Mocks:
    """`a` is staged, `b`'s job gives up on its host, and `c`'s host rests."""
    plan = replace(weights(1.0, a=0.4, b=0.3, c=0.3), timeout_days=SHORT_DAYS)
    return gives_up(plan, "b", resting={"down.example.org"}, bindings={"c": ELSEWHERE}, **more)


async def test_the_gate_opens_over_a_host_that_rests_and_an_attempt_that_waits_and_a_retire_abandons_both(env):
    """A dataset whose host rests is `waiting-host`, and one whose job gave up `waiting-retry`: both are
    outside the round, so the gate opens without them. The round's day limit drops neither. A retire
    abandons both, as it abandons a dataset that waits for a slot."""
    m = three_ways()
    async with started(env, m, signal="go") as h:
        await idle(h, m, "staged")
        gate, rests = await h.query(MiaBuffer.status), m.reason("c")
        await env.sleep(timedelta(seconds=SHORT_DAYS * 86400 + 1))
        await settled(h, m)
        late = await h.query(MiaBuffer.status)
        await h.signal(MiaBuffer.retire, ev("retire", "21"))
        await idle(h, m, "retired")
        state = await h.query(MiaBuffer.status)
    assert statuses(gate) == ["servable", "waiting-retry", "waiting-host"]
    assert rests == HOST_RESTS.format(host="down.example.org", since=clock(0))
    assert late.timed_out and statuses(late) == statuses(gate)
    assert [row.spared for row in late.datasets] == [False, True, True]
    assert not any("dropped" in args[1] for args in m.of("comment"))
    assert statuses(state) == ["servable", "failed", "failed"] and {m.reason("b"), m.reason("c")} == {RETIRED_WHILE}
    assert len(m.of("submit")) == 2 and m.stages == ["planning", "sourcing", "staged", "retired"]


async def test_a_run_that_takes_the_round_over_after_the_day_limit_spares_what_waits_and_starts_the_due_attempt(
    env, monkeypatch
):
    """What a run decided of a row, the run that takes the round over decides again from the rows: that the
    day limit spares a dataset which waits for a host or a retry, that the gate opens over both, and when
    the next attempt is due."""
    due = hands_over(monkeypatch)
    m = three_ways(locks={"a": HELD})  # another buffer stages `a`: nothing is servable, and the gate is shut
    async with started(env, m, runner=UnsandboxedWorkflowRunner(), signal="go") as h:
        await waits_on_lock(h, "a")
        await waits_on_lock(h, "b", "waiting-retry")
        await waits_on_lock(h, "c", "waiting-host")
        await settled(h, m)
        await env.sleep(timedelta(seconds=SHORT_DAYS * 86400 + 1))
        await settled(h, m)
        await next_run(h, await hand(h, due))
        await until(lambda: m.of("open_turns")[-1][4], m=m)  # the whole list, from the run that took it over
        await settled(h, m)
        handed = await h.query(MiaBuffer.status)
        m.locks["a"] = LockTaken(True)
        await env.sleep(timedelta(minutes=1))
        await idle(h, m, "staged")
        gate = await h.query(MiaBuffer.status)
        await env.sleep(AN_HOUR)
        await row_when(h, "b", lambda row: row.status == "servable")
        await settled(h, m)
        state = await h.query(MiaBuffer.status)
    assert handed.timed_out and statuses(handed) == ["waiting-lock", "waiting-retry", "waiting-host"]
    assert [(row.attempts, row.due, row.spared) for row in handed.datasets] == [
        (0, 0, False),
        (1, 60, True),
        (0, 0, True),
    ]
    assert statuses(gate) == ["servable", "waiting-retry", "waiting-host"]
    assert statuses(state) == ["servable", "servable", "waiting-host"]
    assert m.stages == ["planning", "sourcing", "staged"] and not any("dropped" in a[1] for a in m.of("comment"))
    assert [args[1].workspace.rsplit("/", 1)[1] for args in m.of("submit")] == ["stage-b", "stage-a", "stage-b-a1"]


async def test_a_version_whose_dataset_waits_for_its_next_attempt_adds_nothing_to_its_history(env):
    """A dataset waits for its time as it waits for a turn: the round's one wait asks, and nothing is
    written to the run's history until the time has come."""
    m = gives_up(TWO, "b")
    async with started(env, m, signal="go") as h:
        await ready(h, m)
        await waits_on_lock(h, "b", "waiting-retry")
        await env.sleep(timedelta(minutes=1))  # the waits of the pass that ended are refused at their next ask
        await settled(h, m)
        before = len((await h.fetch_history()).events)
        await env.sleep(timedelta(minutes=45))
        await settled(h, m)
        events = (await h.fetch_history()).events
    assert len(events) == before and len(m.of("submit")) == 2 and ticker_timers_pending(events) == []


async def test_a_host_that_takes_jobs_again_after_the_day_limit_drops_no_dataset_that_waited_for_it(env):
    """A host that takes jobs again gives a slot to some of its datasets, and the others then wait for a
    slot, which the day limit drops. A dataset that ever waited for a host or a retry is passed over by the
    limit, whatever it waits for next."""
    plan = replace(weights(1.0, a=0.4, b=0.2, c=0.2, d=0.2), timeout_days=SHORT_DAYS)
    down = {record: replace(ELSEWHERE, path=f"/s/{record}.yaml") for record in "bcd"}
    held = {"a": asyncio.Event()}  # the root runs one job at once, and `a`'s has the place
    m = Mocks(plan=plan, retries=True, resting={"down.example.org"}, bindings=down, at_once=1, gates=held)
    async with started(env, m, signal="go") as h:
        for record in "bcd":
            await waits_on_lock(h, record, "waiting-host")
        for _ in range(400):  # the round's day limit, in real time: the server skips none while a job runs
            if (await h.query(MiaBuffer.status)).timed_out:
                break
            await asyncio.sleep(0.05)
        m.resting.clear()
        m.freed.set()  # the wait for a turn asks again
        for record in "bcd":
            await waits_on_lock(h, record, "waiting-slot")
        late = await h.query(MiaBuffer.status)
        held["a"].set()
        await until(lambda: len(m.of("register_dataset")) == 4, m=m)
        await idle(h, m, "staged")
        state = await h.query(MiaBuffer.status)
    assert late.timed_out and statuses(late) == ["staging", "waiting-slot", "waiting-slot", "waiting-slot"]
    assert [row.spared for row in late.datasets] == [False, True, True, True]
    assert statuses(state) == ["servable"] * 4 and not any("dropped" in args[1] for args in m.of("comment"))


async def test_a_dataset_that_was_bound_again_while_it_waited_is_not_staged(env):
    """An attempt stages the binding its round read. A dataset that was reworked while it waited would be
    staged into a version that never planned it: its attempt ends `failed` and says so, with nothing in
    hand, and it is not tried again."""
    m = gives_up(ONLY_U937, "u937")
    async with started(env, m, signal="go") as h:
        await waits_on_lock(h, "u937", "waiting-retry")
        await settled(h, m)
        m.bindings["u937"] = BindingInfo(True, "/s/u937.yaml", "another", ["zenodo.org"])
        await env.sleep(AN_HOUR)
        await idle(h, m, "stopped")
        state = await h.query(MiaBuffer.status)
    assert dataset(state, "u937").status == "failed" and m.reason("u937") == REBOUND
    assert len(m.of("submit")) == 1 and entries(m, "u937") == ["attempt 0", "failed a1"]
    assert m.of("release") == [(turn_key(7, "i7-e11", "u937", 0, 0, 1),)]


async def test_a_cap_that_ends_the_roots_work_fails_a_first_attempt_and_leaves_a_later_one_waiting(env):
    """A version retries for months, and a root that grew old with one job open would fail every dataset
    that waits. A cap that refuses a dataset with an attempt behind it leaves it `waiting-retry`: its row
    names the cap, and it asks again after its next wait. A first attempt fails, as in any round."""
    refused = Reservation(False, "root o/buffers#7: 200 jobs launched, max_jobs 200")
    answers = {"stage-a": refused, "stage-b": [Reservation(True), refused, Reservation(True)]}
    m = gives_up(TWO, "b", reservations=answers)
    async with started(env, m, signal="go") as h:
        await waits_on_lock(h, "b", "waiting-retry")
        await settled(h, m)
        await env.sleep(AN_HOUR)
        kept = await row_when(h, "b", lambda row: row.tries == 1)
        await env.sleep(timedelta(minutes=2))
        await settled(h, m)
        said = m.reason("b")
        await env.sleep(AN_HOUR)
        await idle(h, m, "staged")
        state = await h.query(MiaBuffer.status)
    why = f"root budget: {refused.reason}"
    assert dataset(state, "a").status == "failed" and m.reason("a") == why
    assert m.of("fail_positions") == [(1, why)]
    assert (kept.status, kept.attempts) == ("waiting-retry", 1) and 120 <= kept.due <= 124
    assert said.startswith(CAP_WAITS.format(cap=refused.reason, next=2, due=""))
    assert dataset(state, "b").status == "servable" and len(m.of("submit")) == 2


async def test_a_host_with_1000_datasets_of_a_pool_rests_and_takes_jobs_again_in_answers_by_position(env):
    """On the dev installation one host holds 1,203 datasets. What happens to a host happens to all its rows
    together, and Temporal ends a run that has 2,000 activities open: a host that rests makes its datasets
    `waiting-host` in an answer by position, a host that takes jobs again starts as many as there are
    slots, and a retire abandons them in one board write. No workflow task schedules a hundred activities,
    and no payload reaches a MiB."""
    count = 1000
    limits = SourcingLimits(20, 120, "http://svc:8765")
    m = Mocks(plan=one_group_each(count), retries=True, resting={"zenodo.org"}, limits=limits, at_once=20)
    waits = lambda: len(m.rows) == count and {row[0] for row in m.rows.values()} == {"waiting-host"}  # noqa: E731
    async with started(env, m, signal="go") as h:
        await until(waits, timeout=120, m=m)
        await settled(h, m, timeout=60)
        resting = await h.query(MiaBuffer.status)
        rested = names_scheduled((await h.fetch_history()).events)
        m.resting.clear()
        # to the round's next ask and no further: the test server skips no time while the jobs that follow run
        await env.sleep(timedelta(seconds=31))
        await until(lambda: m.stages[-1:] == ["staged"], timeout=count / 2, m=m)
        await settled(h, m, timeout=60)
        state = await h.query(MiaBuffer.status)
        taken = measured(await histories(h))
    assert set(statuses(resting)) == {"waiting-host"} and len(rested) < 100 and "start_stage" not in rested
    assert all(row.spared for row in resting.datasets)
    assert set(statuses(state)) == {"servable"} and len(m.of("submit")) == count
    assert taken["activities_at_once"] < 100 and max(taken["payloads"].values()) < MIB, taken["payloads"]

    m = Mocks(plan=one_group_each(count), retries=True, resting={"zenodo.org"}, limits=limits, at_once=20)
    async with started(env, m, signal="go") as h:
        await until(waits, timeout=120, m=m)
        await settled(h, m, timeout=60)
        await h.signal(MiaBuffer.retire, ev("retire", "21"))
        await idle(h, m, "retired")
        state = await h.query(MiaBuffer.status)
        retired = measured(await histories(h))
    assert set(statuses(state)) == {"failed"} and {m.reason(row.record) for row in state.datasets} == {RETIRED_WHILE}
    assert not m.of("submit") and not m.of("fail_positions")
    assert retired["activities_at_once"] < 100 and max(retired["payloads"].values()) < MIB, retired["payloads"]


async def test_replay_buffer_history_retry(recorder):
    """A go round whose datasets retry, in one run: `b`'s job gives up on its host, the gate opens over the
    dataset that waits, the version is approved and serves, and an hour later `b` is staged beside the
    serving on its second attempt.
    Its fixture was recorded with the command below and is never recorded again (docs/development.md):
    MIA_BUFFERS_RECORD_HISTORY=1 pixi run pytest tests/test_buffers_workflows.py::test_replay_buffer_history_retry"""
    if os.environ.get("MIA_BUFFERS_RECORD_HISTORY"):
        m = gives_up(TWO, "b")
        async with started(recorder, m, signal="go") as h:
            await ready(h, m)
            await waits_on_lock(h, "b", "waiting-retry")
            await recorder.sleep(AN_HOUR)
            await row_when(h, "b", lambda row: row.status == "servable")
            await settled(h, m)
            assert entries(m, "b") == ["attempt 0", "servable"] and m.stages[-1] == "serving"
            RETRY_HISTORY.write_text(await history_of(recorder, h, h.first_run_id))
    history = WorkflowHistory.from_json("buffers-retry", RETRY_HISTORY.read_text())
    await Replayer(workflows=[MiaBuffer]).replay_workflow(history)


BOOM = StageResult(False, 0, ["raw 0: the reader raised"])


def fails_once(**more) -> Mocks:
    """A round whose datasets retry, in which the first stage job of `b` fails for a reason of its own."""
    return Mocks(
        plan=TWO, retries=True, states={"stage-b": ("EXIT", 1)}, stage={"b": [BOOM, StageResult(True, 1)]}, **more
    )


async def test_a_retry_sends_a_failed_dataset_of_a_version_that_serves_back_to_be_staged(env):
    """A stage job that failed for a reason of its own leaves its dataset `failed`: no attempt follows by
    itself. A `retry` that names the dataset and the job that failed makes its row `waiting-retry` under its
    next attempt, due at once: it is staged beside the serving, in a job of its own, and joins the version.
    Revoked later, it fails under an entry of its own, beside the one of the attempt that failed."""
    m = fails_once()
    async with started(env, m, signal="go") as h:
        await ready(h, m)
        failed = dataset(await h.query(MiaBuffer.status), "b")
        await h.signal(MiaBuffer.retry, ["b", "buffer/i7-e11/stage-b", "i7-e11"])
        await row_when(h, "b", lambda row: row.status == "servable")
        await settled(h, m)
        await still_serves(h, m, "91")
        state = await h.query(MiaBuffer.status)
        await h.signal(MiaBuffer.revoked, RevokedSignal(["b"], ["b/v0.zarr"], "quarantined: b/v0.zarr", "i7-e11"))
        await row_when(h, "b", lambda row: row.status == "failed")
        await settled(h, m)
    assert entries(m, "b") == ["failed", "servable", "failed a1"]
    assert (failed.status, failed.attempts) == ("failed", 0)
    assert dataset(state, "b").attempts == 1 and state.stage == "serving"
    keys = [args[0] for args in m.of("submit") if args[1].record == "b"]
    assert keys == [job_key(7, "i7-e11", "b"), job_key(7, "i7-e11", "b", 0, 1)]
    assert not [args for args in m.of("comment") if args[1].startswith("retry ")]


async def test_a_retry_at_the_staged_gate_is_worked_by_the_pass_and_a_second_one_for_the_same_job_is_not(env):
    """At the gate the pass works the dataset that was sent back, in the place of the task that ended when it
    failed. A diagnosis of the first attempt may arrive after a person sent the dataset back: its retry names
    a job the dataset has left behind, changes nothing and gets an entry that says so."""
    m = fails_once()
    async with started(env, m, signal="go") as h:
        await idle(h, m, "staged")
        await h.signal(MiaBuffer.retry, ["b", "buffer/i7-e11/stage-b", "i7-e11"])
        await row_when(h, "b", lambda row: row.status == "servable")
        await h.signal(MiaBuffer.retry, ["b", "buffer/i7-e11/stage-b", "i7-e11"])  # the same job, again
        await settled(h, m)
        await h.signal(MiaBuffer.retry, ["b", "buffer/i7-e9/stage-b", "i7-e9"])  # of a round that is over
        await settled(h, m)
        state = await h.query(MiaBuffer.status)
    assert statuses(state) == ["servable", "servable"] and dataset(state, "b").attempts == 1
    assert len([args for args in m.of("submit") if args[1].record == "b"]) == 2
    said = [args for args in m.of("comment") if args[1].startswith("retry ")]
    assert [args[1] for args in said] == ["retry b buffer/i7-e11/stage-b"]
    assert said[0][0] == "`b` is not staged again: the dataset is not `failed` in this version."


async def test_a_retry_that_names_another_job_than_the_rows_failed_one_is_not_carried_out(env):
    """Spec stage-retries §5.5: a dataset that was sent back and failed again, for another reason, is not sent
    back by a retry about its first job. A round that stages nothing again says that."""
    m = Mocks(plan=TWO, retries=True, states={"stage-b": ("EXIT", 1), "stage-b-a1": ("EXIT", 1)}, stage={"b": BOOM})
    async with started(env, m, signal="go") as h:
        await ready(h, m)
        await h.signal(MiaBuffer.retry, ["b", "buffer/i7-e11/stage-b", "i7-e11"])
        await row_when(h, "b", lambda row: row.status == "failed" and row.attempts == 1)
        await settled(h, m)
        await h.signal(MiaBuffer.retry, ["b", "buffer/i7-e11/stage-b", "i7-e11"])  # the first job's, late
        await settled(h, m)
        state = await h.query(MiaBuffer.status)
    assert dataset(state, "b").attempts == 1 and entries(m, "b") == ["failed", "failed a1"]
    said = [args[0] for args in m.of("comment") if args[1].startswith("retry ")]
    assert said == ["`b` is not staged again: another job of the dataset has failed since the one that was named."]
    old = Mocks(plan=TWO, states={"stage-b": ("EXIT", 1)}, stage={"b": BOOM})
    async with started(env, old, signal="go") as h:
        await ready(h, old)
        await h.signal(MiaBuffer.retry, ["b", "buffer/i7-e11/stage-b", "i7-e11"])
        await settled(h, old)
        state = await h.query(MiaBuffer.status)
    assert dataset(state, "b").status == "failed" and len(old.of("submit")) == 2
    assert [args[0] for args in old.of("comment") if args[1].startswith("retry ")] == [
        "`b` is not staged again: the round of this version began before the harness kept a job's blocks, and "
        "stages no dataset again."
    ]
