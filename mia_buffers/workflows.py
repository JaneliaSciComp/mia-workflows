"""The Temporal workflows that take a buffer spec from its `go` action to a served buffer (spec §1).

`MiaBuffer` lives as long as the spec's subject does. Each `go` starts a round: the spec text the action
carries is planned against the catalog (a `plan` round waits there for an approve), then every dataset of the
pool is sourced in parallel (a stage job, or a manual drop first) and registered with buffer-api as it becomes
servable; the round is `staged` once the finished datasets carry the spec's `ready.finished_weight` of the
weight in play (at 1: when no job is left), a human approves the board, or the round itself where every
weighting group reaches `ready.min_fraction`, and the buffer is `serving` while the rest keep joining. A dataset
with no approved binding fails: `MiaPrep` follows a preparation request, which sends each of its datasets a
`go` through buffer-api and polls the registry until each is prepared (spec §12). The `e-prep` patch marker
is deprecated and kept so that a history carrying it replays.

Workflow code does no I/O: every registry, GitHub, filesystem, cluster and service interaction is an activity
called by name (see activities.py). The durable state is a `BufferState`. A run hands it to a new run with what
it has not acted on (`_hand_on`): when it rests and its history is long, when a `go` is to start a round (every
round begins in a run of its own), and while a round works once its history is long (`_hand_over`): the new run
goes on from the stage and the rows of the state, and the jobs run on meanwhile.

A round is a series of stage passes, and a pass writes a start entry and a result entry (spec job-records §3.6).
The state keeps the open pass (its stage, its jobs, what it found); the stage write that ends it carries its
result out, and where no stage write follows (a new round started at a gate) `_flush` writes it.
"""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
from collections.abc import AsyncIterator, Callable, Coroutine
from datetime import UTC, datetime, timedelta
from typing import Any, Literal, NoReturn

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError, CancelledError

with workflow.unsafe.imports_passed_through():
    from autodev.workflows import QUEUE_SLACK, RETRY_MAX_INTERVAL, error_message
    from mia_core.temporal import BEAT_TIMEOUT, slot_wait
    from mia_data.models import JobDone, LabelEvent, LockTaken, Reservation

    from .config import CANCELLABLE, PREP_STAGE_ACTIONS, stage_pass, stage_word
    from .models import (
        CAP_WAITS,
        HOLDING,
        MAX_POLL_MINUTES,
        NO_HOST_SLOT,
        NO_JOB_SLOT,
        NO_RETRIES,
        NOT_FAILED,
        NOT_PREPARED,
        OTHER_JOB,
        PARKED,
        PAUSED,
        POOL_PAGE,
        RAW_GONE,
        REFUSED_ARTIFACT,
        SENT_BACK,
        BindingInfo,
        BoardAssessed,
        BoardRows,
        Bound,
        BufferPins,
        BufferState,
        DatasetStatus,
        DegradedSignal,
        DropResult,
        Finished,
        KeeperReport,
        PlanResult,
        PoolAssessed,
        PoolPage,
        PrepOutcome,
        PrepPins,
        PrepState,
        Queued,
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
        pack,
        retry_minutes,
        round_prefix,
        stage_dir,
        turn_key,
        unpack,
    )
    from .status import counted, listed, render_ready, render_staged

GO, APPROVE = "buffer:go", "buffer:approve"
BUSY = "busy, ignored: a round is already running. Cancel it first, or ask again once it has ended."
NOT_REVIEW = "an approve counts only while the spec is at `plan-review`, for the plan under review."
# the staged gate (spec §15)
NOT_GATE = "an approve counts only while the spec is at `plan-review` or `staged`."
STAGED_NEXT = "approve to serve it as it is, or edit the spec and run it again"
NOT_READY_YET = "the buffer is staged, not serving: `{label}` is refused until it serves"
STALE_STAGED = "it is older than the staged board; approve again"
MAX_ROUNDS_PER_EXECUTION = 20  # roll the history over between rounds at the latest after this many
# dataset statuses that wait on a human, on mia-data, on quota or on a slot that other rounds' jobs hold: dropped
# at the timeout, abandoned by a new go
WAITING = ("waiting-dataset", "waiting-drop", "blocked", "waiting-slot")
# no job of its own: a go at the gate abandons these (spec §15). A dataset that waits for a host that rests
# or for its next attempt is among them, and is not dropped at the timeout (`PARKED`).
GATE_WAITING = WAITING + ("waiting-lock",) + PARKED
SETTLED = ("servable", "failed", "dropped")
ABANDONED = "abandoned: a new buffer:go started another round"
CANCELLED = "abandoned: the round was cancelled"
CANCEL, PREP_CANCEL = "buffer:cancel", "prep:cancel"
NO_ROUND = "there is no round in progress to cancel"
ROUND_ENDED = "the round ended before the cancel reached it"
CANCEL_PATIENCE = timedelta(minutes=15)  # how long a cancel waits for the activities in flight to answer
RETIRED_WHILE = "abandoned: the buffer was retired"
STOPPED_WHILE = "abandoned: the version stopped"  # of a dataset that waited for a host or its next attempt
# what the row of a dataset the round abandoned says, where a row holds no text (`DatasetStatus.why`)
ABANDONS = {ABANDONED: "go", CANCELLED: "cancelled", RETIRED_WHILE: "retired", STOPPED_WHILE: "stopped"}
# what a row of a round that works in steps keeps of a failure the round decides by (`DatasetStatus.why`)
WHYS = {**ABANDONS, RAW_GONE: "raw-gone"}
NO_BUFFER = "this buffer has no serving version"
SOURCING = "{count} datasets still sourcing; ask for `{label}` again once they settle"
NO_KEEP = "a version nobody draws from stays serving: there is nothing to keep"
AUTO_APPROVE = "plan.auto_approve: sourcing starts without review"
# What a run from before `serving-state` wrote when the keeper said `idle`: such a run replays it.
IDLE = "No consumer for {hours:g} hours. It stays serving; {days:g} more days without one retire it."
# The patch under which a run takes the one list of states (spec buffer-states): it writes no `approved` event
# before `serving`, drops the keeper's `idle` and refuses a `keep`. A run whose history holds one of those the
# old way replays it that way until it rolls over; what such a run still writes under an old word buffer-api
# stores under the new one.
SERVING_STATE = "serving-state"
# The result of an `idle` pass a run takes over open from one that wrote `idle` as a stage.
STAYS_SERVING = "It serves: a version nobody draws from stays serving until it is retired."
# The patch under which a run acts on the keeper's retire of a version it never saw idle. It is asked only where
# such a retire arrives, so a run from before `serving-state` takes it too: the keeper sends no `idle` first.
KEEPER_RETIRES = "keeper-retires-serving"
RETIRED = "Retired: refs released; draws archived to {path}"
RETIRED_BY = "Retired by {actor}: {what}."
ALREADY_RETIRED = "the buffer is already retired"
PREP_GO = "prep:go"
REVOKE_LABEL = "buffer:revoke"
NO_REVOKE_LINES = "name the records to revoke: check them on the spec's page"
# what a preparation request stops following a dataset at (`prep_status`; spec overview §3.4): its row says
# `prepared` or `shelved`, its status says `needs human`, or its row says `stopped` under a status that asks for
# nobody (a person ended its round). A request is done when each record is one of PREP_DONE.
PREP_SETTLED = ("prepared", "shelved", "needs human", "stopped")
PREP_DONE = ("prepared", "shelved")
# nudge outcomes that settle a record as `needs human`: done with no crops saved needs a human run, a failed
# nudge a look
PREP_HUMAN = ("done-unpublished", "unknown")


def settled_word(word: str) -> str:
    """What a request holds for a dataset, as it is called now: a run that began before a dataset's row stopped
    saying who has to act carries `needs-human`, and so do the results it recorded."""
    return "needs human" if word == "needs-human" else word


NEW_ROUND = "Ended: a new round was started."  # the result of a pass a new round found still open
# The patch under which a round sources in steps (spec buffer-round-history): where each dataset stands is in
# the state, a dataset is a few activities, and its wait for a slot, a lock or the quota is one activity that
# asks. It is asked once per round, under the round's id: a run that sourced a round the old way takes its next
# one in steps.
STEPS = "round-steps"
REBUILD_STEPS = "rebuild-steps"  # the same for the rebuild of a round that was sourced the old way
READ_AT_ONCE, REUSED_AT_ONCE = 200, 50  # the datasets one `read_bindings` and one `reuse_stages` take
TURN_WAIT = timedelta(days=7)  # how long one `await_turn` may run: the round then asks again
BEAT_SLACK = timedelta(minutes=3)  # the heartbeat timeout of a wait that says it is alive at each poll
# A run hands its round to a new run once its history is this long, or Temporal suggests it: far below the
# 51,200 events and 50 MB at which Temporal ends a run.
HAND_EVENTS, HAND_BYTES = 10_000, 10_000_000
# the stages at which a run that is handed a round takes something of it up, and so reads its pool (`_load`)
LOADED_AT = ("plan-review", "sourcing", "staged", "serving")
RETRIED_AT = ("sourcing", "staged", "serving")  # the stages at which a round's datasets are staged: `retry`
NO_POOL = "the round's plan could not be read"
LOST_VERSIONS = "lost-versions"  # the patch under which a round that holds no version retires what a lost run left
OWN_RUN = "own-run"  # with a go's event id: the patch under which that go's round begins in a run of its own
# the activities that begin or end a step of a dataset: a run that hands its round over issues none of them
STEP_ACTIVITIES = ("read_bindings", "reuse_stages", "open_turns", "write_turns", "start_stage", "finish_stage")
TURN_AGAIN = timedelta(seconds=30)  # a wait for a turn that failed (buffer-api did not answer) asks again this soon
NAMED_DROPS = 50  # the datasets an entry about several names: the rest are counted


class StageSlots:
    """The stage jobs a round runs at once: `total` in all and, of those, `per_source` on any one host a dataset's
    files are on (0: no limit by source, which is every round that takes its host slots from buffer-api). A
    dataset takes its sources first and then its slot of the total, so one that waits for the total keeps a
    second dataset of its source waiting too."""

    def __init__(self, total: int, per_source: int) -> None:
        self.total, self.per_source = asyncio.Semaphore(max(1, total)), per_source
        self.taken: list[list[str]] = []  # the sources of each dataset that holds a slot or waits for the total

    def _crowded(self, sources: list[str]) -> bool:
        """Whether one of `sources` has as many datasets on it as it may."""
        return self.per_source > 0 and any(
            sum(source in other for other in self.taken) >= self.per_source for source in sources
        )

    def busy(self, sources: list[str]) -> bool:
        """Whether a dataset of these sources would wait for its slot."""
        return self.total.locked() or self._crowded(sources)

    @contextlib.asynccontextmanager
    async def take(self, sources: list[str]) -> AsyncIterator[None]:
        """Hold a stage slot for a dataset whose files are on `sources` (none: a slot of the total alone)."""
        # ponytail: a dataset on several sources waits until all are free at once and can be passed by many that
        # need one; fine while nearly every dataset has one source, a queue per source is the upgrade
        while self._crowded(sources):  # one release wakes every waiter of the source: the first takes it
            await workflow.wait_condition(lambda: not self._crowded(sources))
        self.taken.append(sources)
        try:
            async with self.total:
                yield
        finally:
            self.taken.remove(sources)


class Batches:
    """The datasets that wait for an activity which takes many of them at once: `queue` holds those it is still
    to be asked for, `answers` what it said of each by record (an ActivityError: it gave up)."""

    def __init__(self, size: int) -> None:
        self.size = size
        self.queue: list[DatasetStatus] = []
        self.answers: dict[str, Any] = {}

    async def next(self) -> list[DatasetStatus]:
        """The next datasets to ask for, at most `size`, once there are any."""
        await workflow.wait_condition(lambda: bool(self.queue))
        some, self.queue[:] = self.queue[: self.size], self.queue[self.size :]
        return some


class RoundFailed(Exception):
    """A step of the round that ends it in `stopped` (raised by workflow code, never by an activity)."""


class PassBroken(Exception):
    """The pass's wait for a turn has ended for good (`MiaBuffer.broken`): a dataset that waits for its turn
    fails with what ended it."""


class SlotWait(Exception):
    """A job that was told to wait for a slot, a host's or its root's: nothing is reserved, and its text is the
    refusal's reason. `name`: the host that had no slot free, "" for the root's jobs at once."""

    def __init__(self, reason: str, name: str) -> None:
        super().__init__(reason)
        self.name = name


class BudgetRefused(Exception):
    """A job the pause or the root budget refused: this dataset fails with the reason, the round goes on."""


class LockChanged(Exception):
    """A re-take of a record's lock had to wait for another owner: what was decided before is stale (c-cache)."""

    def __init__(self, holder: str) -> None:
        super().__init__(holder)
        self.holder = holder


def _backoff(poll_minutes: int, tries: int) -> timedelta:
    """The sleep before the next try of a poll: `poll_minutes`, doubling with each try, at most MAX_POLL_MINUTES."""
    return timedelta(minutes=min(poll_minutes * 2**tries, MAX_POLL_MINUTES))


def _label(event: Any) -> LabelEvent | None:
    """A label event given to a two-parameter signal with one argument arrives as a dict (the SDK converts by
    type hint only when every parameter has an argument)."""
    return LabelEvent(**event) if isinstance(event, dict) else event


def _abandoned(dataset: DatasetStatus) -> bool:
    """A new go, a cancel or a retire ended the dataset's task: its row says so (`why`, or the reason of a row
    that holds its text)."""
    return dataset.why in ABANDONS.values() or dataset.reason.startswith("abandoned:")


def _rollover_due() -> bool:
    return workflow.info().is_continue_as_new_suggested()


def _parse_time(iso: str | None) -> datetime | None:
    if not iso:
        return None
    try:
        parsed = datetime.fromisoformat(iso.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)


def _results() -> bool:
    """Whether this run writes a result entry for each stage pass (`stage-results`; spec job-records §3.6): the
    state carries the open pass, and the stage write carries its result out."""
    return workflow.patched("stage-results")


def _prep_count(records: list[str], settled: dict[str, str]) -> str:
    """How many of a request's records are prepared, and how many shelved if any, as a sentence."""
    prepared, shelved = (sum(settled.get(record) == state for record in records) for state in PREP_DONE)
    set_aside = f", {shelved} shelved" if shelved else ""
    return f"{prepared} of {len(records)} requested datasets are prepared{set_aside}."


def _pass_begun(state: BufferState | PrepState, stage: str, opened: bool, carried: int = 0) -> None:
    """The stage was written, and with it the result of the pass that was open and the first `carried` of its
    jobs. A stage the round works or waits at (`opened`) opens the next pass, which takes the jobs submitted while
    the write ran; a stage the subject rests at leaves none open."""
    if opened:
        state.passes = {**state.passes, stage: state.passes.get(stage, 0) + 1}
    state.pass_stage = stage if opened else ""
    state.pass_jobs = state.pass_jobs[carried:] if opened else []
    state.result = ""


@workflow.defn(name="MiaBuffer")
class MiaBuffer:
    """One buffer: go → planning → sourcing → staged → (approve) → serving, or stopped. A `plan` round waits at
    plan-review for an approve before it sources."""

    @workflow.init
    def __init__(self, state: BufferState) -> None:
        self.state = state
        state.stage = stage_word(state.stage)  # a run that began before the rename carries the old word
        # the queues begin with what the run before had not acted on (`_hand_on`)
        self.go_events: list[LabelEvent] = state.queued_gos
        self.approve_events: list[LabelEvent] = state.queued_approves
        self.drops: set[str] = set(state.queued_drops)  # records whose files a human dropped since we last looked
        self.limits: SourcingLimits | None = None
        self.held: set[str] = set()  # owners of the raw-cache locks this run holds (c-cache)
        # (retire|degraded|revoke…, event or signal, buffer)
        self.lifecycle: list[tuple[str, Any, str]] = [
            # one that names positions is given its records once the pool is read (`_load`)
            (
                queued.kind,
                queued.event or queued.degraded or queued.revoked or (queued.positions and queued),
                queued.buffer,
            )
            for queued in state.queued_lifecycle
        ]
        self.lifecycle_on = False  # this run takes the d-lifecycle path, decided once at its start
        self.gate_on = False  # this run stages before it asks (staged-gate, spec §15), decided once at its start
        self.slots_in_play = False  # a dataset that waits for a slot is unfinished at this run's gate (`_outside`)
        self.gate_mark = 0  # at the staged gate: the progress count the board last showed
        self.board: list[asyncio.Task] = []  # fire-and-forget status board writes, awaited before the round goes on
        self.progress = 0  # bumped by every dataset status change; the ticker backs off while it stays put
        self.tick = 0  # the shared ticker's count; lock and quota waiters wake on its next value (d-tick)
        self.wanted = 0  # the tick a waiter waits for; the ticker starts no timer while it has been reached
        self._ticker: asyncio.Task | None = None
        # host slots: what the last refusal or look left free under a name ("": the root's jobs at once, else a
        # host), and the task that looks again while a name has nothing free
        self.room: dict[str, int] = {}
        self._looker: asyncio.Task | None = None
        self.told_freed = False  # buffer-api said that a slot this round waits for was freed (see `_look_for_room`)
        # record → (the reservation of its stage job, the hosts it waits for a slot on), while it is `waiting-slot`
        self.slot_waits: dict[str, tuple[str, list[str]]] = {}
        # record → the names its job was told to wait under: a host its binding named only at the second read
        self.full_under: dict[str, set[str]] = {}
        # reservation → the hosts the ledger was last told it waits for: a look says only what differs from this
        self.noted: dict[str, list[str]] = {}
        self.rebuild: list[tuple[asyncio.Task, DatasetStatus]] = []  # degraded datasets staging again (d-lifecycle)
        self.rebuild_slots: StageSlots | None = None  # their stage slots
        # records of the degraded signals the running rebuild answers
        self.degraded_records: set[str] = set(state.rebuilding)
        self.degraded_reason = state.rebuild_reason
        self.paused_round = False  # a job of this round met autonomy.pause: the round stops once nothing runs
        self.cancel_events: list[LabelEvent] = state.queued_cancels
        # a person's retire (spec retire-anywhere): acted on wherever the buffer is, so it waits in a queue of
        # its own and no lifecycle step of a round refuses it
        self.retire_events: list[LabelEvent] = state.queued_retires
        state.queued_gos, state.queued_approves, state.queued_cancels, state.queued_retires = [], [], [], []
        state.queued_lifecycle, state.queued_drops, state.rebuilding, state.rebuild_reason = [], [], [], ""
        # a run that hands its round over (`_hand_over`): it issues no further step, and ends once the short
        # activities in flight have answered
        self.handing = False
        self.sourcing_tasks: list[asyncio.Task] = []  # the dataset tasks of the sourcing pass in progress
        self.retry_asks: list[list[str]] = []  # retries that arrived before this run had read its rows
        self.sent_back: list[DatasetStatus] = []  # datasets a retry sent back while the version serves
        # a cancel in progress (see _cancel_round): no task starts a new activity, those in flight answer
        self.cancelling = False
        self.unwinding: set[Any] = set()  # the tasks told to stop: what they run from here on is clean-up
        self.in_flight = 0  # the round's activities in flight (clean-up not counted)
        self.unkilled: list[str] = []  # jobs a cancel could not kill, each with the reason
        # a pass that works in steps (`STEPS`): the datasets whose bindings are to be read and whose pyramids on
        # disk are to be registered, the waiting list as the ledger is told of it, and the tasks that work them
        self.reading, self.reusing = Batches(READ_AT_ONCE), Batches(REUSED_AT_ONCE)
        self.listed: dict[str, int] = {}  # record → the try under which the ledger's waiting list may hold it
        self.joining: list[Waiter] = []  # the datasets the next `open_turns` names as joined
        self.leaving: list[Waiter] = []  # the datasets whose reservations it names as left
        self.refusals: dict[str, str] = {}  # record → why a cap of the root forbids its job, for its task to say
        self.broken = ""  # why the pass's waiting list could not be written: nothing gives a turn from then on
        self.pumps: list[asyncio.Task] = []
        # the board rows the workflow decided (record, status, reason, job), until one board write takes them
        self.unposted: dict[str, list[str | None]] = {}
        self.working: set[str] = set()  # the datasets whose task runs in this run
        # A round that reads its pool from its plan (`BufferState.pool_size`): whether this run holds the rows
        # in memory. Until it does the state is as it was handed, and leaves the workflow as it is (`_out`).
        self.loaded = False
        self.places: dict[str, int] = {}  # record → its position in the pool
        self.watches: dict[str, asyncio.Future] = {}  # record → the wait for its job, begun before the pool was read
        self.rewrite = False  # buffer-api asked for the board before the pool was read

    @workflow.signal
    def go(self, event: LabelEvent) -> None:
        self.go_events.append(event)

    @workflow.signal
    def cancel(self, event: LabelEvent) -> None:
        """End the round in progress now (spec webapp-actions §5): see `_guard`. A buffer that serves keeps
        serving and the cancel is refused."""
        self.cancel_events.append(event)

    @workflow.signal
    def plan(self, event: LabelEvent) -> None:
        """The `plan` action: a round that waits at the plan too (its event's kind says so; spec §15)."""
        self.go_events.append(event)

    @workflow.signal
    def approve(self, event: LabelEvent) -> None:
        self.approve_events.append(event)

    @workflow.signal
    def dropped(self, record: str) -> None:
        self.drops.add(record)

    @workflow.signal
    def retry(self, asked: list[str]) -> None:
        """The `retry` action: a dataset whose stage job failed is staged again now. `asked`: its record, the
        address of the record of the job that failed, and the version whose board said so."""
        if self.state.pool_size and not self.loaded:  # a run that reads its rows first (`_load`) answers then
            self.retry_asks.append(asked)
        else:
            self._send_back(*asked)

    # lifecycle signals queue as (kind, label event or DegradedSignal, the buffer the keeper meant or "")

    @workflow.signal
    def degraded(self, signal: DegradedSignal) -> None:
        """The keeper found staged pyramids of these records of `signal.buffer` gone from disk."""
        self.lifecycle.append(("degraded", signal, signal.buffer))

    @workflow.signal
    def revoke(self, event: LabelEvent) -> None:
        """The `revoke` action: the records its payload names leave this buffer."""
        self.lifecycle.append(("revoke", event, ""))

    @workflow.signal
    def revoked(self, signal: RevokedSignal) -> None:
        """The keeper found staged volumes of these records of `signal.buffer` quarantined (a revocation)."""
        self.lifecycle.append(("revoked", signal, signal.buffer))

    @workflow.signal
    def idle(self, event: LabelEvent | None = None, buffer: str = "") -> None:
        """What a keeper of before `serving-state` sent for a version nobody drew from. It is dropped where it is
        read (`_on_lifecycle`): such a version stays serving."""
        self.lifecycle.append(("idle", _label(event), buffer))

    @workflow.signal
    def keep(self, event: LabelEvent) -> None:
        """The answer to `idle` of before `serving-state`. No stage takes the action now, and one that still
        arrives is refused (`_on_lifecycle`)."""
        self.lifecycle.append(("keep", event, ""))

    @workflow.signal
    def retire(self, event: LabelEvent | None = None, buffer: str = "") -> None:
        """A person's retire (an event): every version of the buffer is released, wherever it is. Or the keeper's
        (`buffer`), about that one version, which nobody drew from for idle.hours and retire_after_days."""
        label = _label(event)
        if label is not None and workflow.patched("retire-anywhere"):
            if label.event_id not in self.state.handled:  # a redelivery ends no round and retires nothing
                self.retire_events.append(label)
        else:
            self.lifecycle.append(("retire", label, buffer))

    @workflow.signal
    def slot_freed(self) -> None:
        """buffer-api freed a slot on a host a job of this round waits for, and the round comes next there: the
        round looks now and not at its next interval (`_look_for_room`). The slot is not kept for it."""
        self.told_freed = True

    @workflow.signal
    def write_board(self) -> None:
        """buffer-api started: write the whole status board again, as this run holds it. A row the board lost,
        or holds wrongly, is the workflow's again; a buffer with no version registered has no board."""
        if self.lifecycle_on and self.state.buffer_id and workflow.patched("write-board"):
            if self.state.pool_size and not self.loaded:  # written once the rows are read (`_load`)
                self.rewrite = True
            else:
                self.board.append(asyncio.create_task(self._mark_all(self.state.buffer_id)))

    @workflow.query
    def status(self) -> BufferState:
        """The state as it leaves the workflow (`_out`): of a round that reads its pool from its plan, the
        rows as numbers by position."""
        return self._out()

    @property
    def timed_out(self) -> bool:
        """The round's day limit fired: a dataset that comes to wait for the quota or a slot now is dropped.
        It is the round's, in whichever run."""
        return self.state.timed_out

    @timed_out.setter
    def timed_out(self, fired: bool) -> None:
        self.state.timed_out = fired

    @workflow.run
    async def run(self, state: BufferState) -> None:
        rounds = 0
        self.lifecycle_on = workflow.patched("d-lifecycle")
        self.gate_on = workflow.patched("staged-gate")
        self.slots_in_play = workflow.patched("slots-in-play")
        own, state.own_go = state.own_go, ""  # the go this run was started for: its round is the first thing it does
        if not own:
            await self._load()
        if own:
            pass
        elif state.stage == "plan-review":  # rolled over while waiting for an approve
            await self._guard(self._from_review())
        elif self._handed_a_round():  # sourcing, at the staged gate, or serving while late datasets stage
            await self._guard(self._serve(True), handed=True)
        elif self.lifecycle_on and state.stage == "serving" and state.buffer_id:  # rolled over serving
            await self._guard(self._steady())
        while True:
            await workflow.wait_condition(lambda: self._queued() or self._roll_due())
            if not self._queued():
                self._hand_on()  # idle, nothing queued
            await self._refuse_cancels()  # idle: no round to cancel
            await self._refuse_queued(gos=False)  # idle: an approve has no plan under review to apply to
            if retire := self._retire_asked():  # at rest: whatever is still registered is released
                if self.state.stage == "retired":
                    await self._refuse("buffer:retire", ALREADY_RETIRED, retire)
                else:
                    await self._guard(self._retire_all(retire))
            await self._refuse_lifecycle()  # nor a lifecycle signal a buffer to act on
            if not self.go_events:
                continue
            event = self.go_events[0]
            if event.event_id in state.handled:  # redelivery
                self.go_events.pop(0)
                continue
            if state.round_id and event.event_id != own and workflow.patched(f"{OWN_RUN} {event.event_id}"):
                # Every round begins in a run of its own, however short this run's history is: no round begins
                # in the history of the round before it. Only a workflow's first round runs where it was started.
                state.own_go = event.event_id
                self._hand_on()
            self.go_events.pop(0)
            self._seen(event)
            rounds += 1
            await self._guard(self._round(event))
            queued = self.go_events or self.approve_events or self.cancel_events or self.retire_events
            if (rounds >= MAX_ROUNDS_PER_EXECUTION or self._roll_due()) and not queued:
                self._hand_on()

    # --- helpers ---------------------------------------------------------------------------

    async def _act(
        self,
        name: str,
        *args: Any,
        seconds: int = 60,
        budget: timedelta = timedelta(hours=6),
        result_type: Any = None,
        cleanup: bool = False,
        beats: bool = False,
    ) -> Any:
        """Run an activity with a per-attempt timeout and an overall retry budget. `beats`: the activity
        heartbeats (`mia_core.temporal.heartbeats`), so a worker that died under it is noticed in BEAT_TIMEOUT.

        While a cancel is in progress no task of the round starts a new activity: it is stopped here instead
        (clean-up, `cleanup` or anything a task runs after it was told to stop, goes through). An activity
        already in flight is left to answer, so what it did (a job submitted, a lock taken, a reservation
        opened) is known and undone; `_cancel_round` waits for that."""
        if name in STEP_ACTIVITIES and not cleanup:
            await self._unless_handing()
        task = asyncio.current_task()
        of_round = not cleanup and task not in self.unwinding
        if of_round and self.cancelling:
            self.unwinding.add(task)
            raise asyncio.CancelledError
        self.in_flight += of_round
        try:
            return await workflow.execute_activity(
                name,
                args=list(args),
                start_to_close_timeout=timedelta(seconds=seconds),
                schedule_to_close_timeout=budget,
                heartbeat_timeout=BEAT_TIMEOUT if beats else None,
                retry_policy=RetryPolicy(maximum_interval=RETRY_MAX_INTERVAL),
                result_type=result_type,
            )
        except ActivityError as error:
            if self.cancelling and isinstance(error.cause, CancelledError) and not cleanup:
                # the cancel landed in the activity after all (the wait for it ran out): never a failed
                # activity to a best-effort caller, which would carry the round on
                self.unwinding.add(task)
                raise asyncio.CancelledError from error
            raise
        finally:
            self.in_flight -= of_round

    def _roll_due(self) -> bool:
        """Whether a run that rests continues as new now: never with a cancel or a person's retire queued,
        which is acted on first."""
        return _rollover_due() and not self.cancel_events and not self.retire_events

    def _hand_on(self) -> NoReturn:
        """Continue as new with the state and what this run holds beside it: the actions and signals it has
        not acted on, the drops it heard of, and what it knows of the round's day limit and rebuild. A signal
        that arrives while the run ends is in these queues or fails the task that ends it, which then runs
        again with the signal queued."""
        state = self.state
        state.queued_gos, state.queued_approves = list(self.go_events), list(self.approve_events)
        state.queued_cancels, state.queued_retires = list(self.cancel_events), list(self.retire_events)
        state.queued_lifecycle = self._signals_queued()
        state.queued_drops = sorted(self.drops)
        state.rebuilding, state.rebuild_reason = sorted(self.degraded_records), self.degraded_reason
        workflow.continue_as_new(self._out())

    def _signals_queued(self) -> list[Queued]:
        """The lifecycle signals this run has not acted on, for the next run. A round that names its datasets
        by position hands on the keeper's `degraded` and `revoked` signals about its own buffer as the
        positions they name, those of one kind as one with the newest reason. One about another buffer is
        left to the keeper, which says it again on its next pass."""
        queued: list[Queued] = []
        merged: dict[str, Queued] = {}
        for kind, payload, buffer in self.lifecycle:
            if isinstance(payload, Queued):  # as it was handed to this run, whose pool was never read
                queued.append(payload)
            elif not (self.loaded and isinstance(payload, (DegradedSignal, RevokedSignal))):
                queued.append(
                    Queued(
                        kind,
                        buffer,
                        payload if isinstance(payload, LabelEvent) else None,
                        payload if isinstance(payload, DegradedSignal) else None,
                        payload if isinstance(payload, RevokedSignal) else None,
                    )
                )
            elif buffer in ("", self.state.buffer_id):
                if kind not in merged:
                    merged[kind] = Queued(kind, buffer)
                    queued.append(merged[kind])
                places = {self.places[record] for record in payload.records if record in self.places}
                merged[kind].reason = payload.reason
                merged[kind].positions = sorted(places.union(merged[kind].positions))
        return queued

    def _out(self) -> BufferState:
        """The state as it leaves the workflow: handed to the next run, carried by a stage write, answered to
        the status query. A round that reads its pool from its plan names no dataset there
        (`BufferState.rows`): its size follows the number of datasets by a few bytes each. A run that has not
        read the pool, and a round that got its pool with the plan's answer, send the state as it is."""
        state = self.state
        if not self.loaded:
            return state
        groups = dict.fromkeys(dataset.group for dataset in state.datasets)
        return dataclasses.replace(
            state,
            datasets=[],
            rows=pack(state.datasets),
            active=[dataset for dataset in state.datasets if dataset.step in HOLDING],
            accepted={},
            floors=[state.accepted.get(group, 1.0) for group in groups] if state.accepted else [],
            rebuilding=[],
            rebuilding_at=sorted(self.places[record] for record in state.rebuilding if record in self.places),
            queued_drops=[],
            drops_at=sorted(self.places[record] for record in state.queued_drops if record in self.places),
        )

    async def _load(self) -> None:
        """A run that takes over a round which reads its pool from its plan makes the round's rows. It
        watches the jobs that run first, from the datasets the state holds in full: the run before has stopped
        renewing their locks. Then it reads the pool and gives each position what the state says of it. A
        job that ends meanwhile is finished once the rows are there (`_watch`). A pool that cannot be read
        ends the round `stopped`, with every job and reservation it held given up."""
        state = self.state
        if not state.pool_size or state.stage not in LOADED_AT:
            return
        if running := [dataset for dataset in state.active if dataset.step == "job"]:
            limits = await self._limits()
            for dataset in running:
                watch = self.watches[dataset.record] = self._watching(dataset, limits)
                watch.add_done_callback(lambda over: over.cancelled() or over.exception())  # read where awaited
        try:
            rows = await self._read_pool()
        except (ActivityError, RoundFailed) as error:
            if isinstance(error, ActivityError) and isinstance(error.cause, CancelledError):
                raise
            self.watches = {}  # each wait ends with its job
            held, state.active = state.active, []
            for dataset in held:  # the state goes on as it was handed, but for what these held
                await self._give_up(dataset, NO_POOL)
                dataset.status = "failed"
                state.rows[dataset.position] = pack([dataset])[0]
            if held and state.buffer_id:
                await self._mark_rows(state.buffer_id, [[dataset.record, "failed", NO_POOL, None] for dataset in held])
            await self._close_turns()  # by name, and it names nobody: the plan is not read for it
            return await self._finish("stopped", f"{NO_POOL}: {error_message(error)}")
        self._loaded(unpack(state.rows, rows))
        for dataset in state.active:
            state.datasets[dataset.position] = dataset
        if state.floors:
            state.accepted = dict(zip(dict.fromkeys(row.group for row in rows), state.floors, strict=True))
        self.degraded_records = {rows[position].record for position in state.rebuilding_at}
        self.drops |= {rows[position].record for position in state.drops_at}
        state.rows, state.active, state.floors, state.rebuilding_at, state.drops_at = [], [], [], [], []
        for index, (kind, queued, buffer) in enumerate(self.lifecycle):
            if isinstance(queued, Queued):  # a keeper's signal the run before handed on by position
                records = [rows[position].record for position in queued.positions]
                named: DegradedSignal | RevokedSignal = RevokedSignal(records, [], queued.reason, buffer)
                if kind == "degraded":
                    named = DegradedSignal(records, queued.reason, buffer)
                self.lifecycle[index] = (kind, named, buffer)
        if self.rewrite and state.buffer_id:
            self.board.append(asyncio.create_task(self._mark_all(state.buffer_id)))
        asks, self.retry_asks = self.retry_asks, []
        for asked in asks:
            self._send_back(*asked)

    def _send_back(self, record: str, job: str, buffer: str) -> None:
        """Stage again a dataset whose stage job failed (the `retry` action): its row is `waiting-retry` under
        its next attempt, due at once, and it is worked from there like any dataset that waits for an attempt.
        A retry is about one failure: one that names another job than the row's failed one, a dataset that is
        not failed, or a round that stages nothing again is not carried out, and an entry says why. One about
        a version this run does not hold is about a round that is over."""
        state = self.state
        if buffer != state.buffer_id or state.stage not in RETRIED_AT or self.cancelling:
            return
        at, dataset = next(((at, row) for at, row in enumerate(state.datasets) if row.record == record), (-1, None))
        why = ""
        if not state.retries:
            why = NO_RETRIES
        elif dataset is None or dataset.status != "failed":
            why = NOT_FAILED
        elif job.rpartition("/")[2] != stage_dir(record, dataset.rebuilds, dataset.attempts):
            why = OTHER_JOB
        if why or dataset is None:
            said = self._comment(f"`{record}` is not staged again: {why}.", f"retry {record} {job}")
            self.board.append(asyncio.create_task(said))
            return
        dataset.attempts += 1
        dataset.due, dataset.step, dataset.tries, dataset.jobs, dataset.in_pass = 0, "wait", 0, [], False
        self._set(dataset, "waiting-retry", SENT_BACK.format(next=dataset.attempts + 1))
        if self.sourcing_tasks:  # the pass works it, in the place of the task that ended when it failed
            self.sourcing_tasks[at] = asyncio.create_task(self._work(dataset))
        else:  # the loop of the version that serves takes it up
            self.sent_back.append(dataset)

    def _loaded(self, rows: list[DatasetStatus]) -> None:
        """This run holds the rows of a round that reads its pool from its plan."""
        self.state.datasets, self.loaded = rows, True
        self.places = {dataset.record: dataset.position for dataset in rows}

    def _hand_due(self) -> bool:
        """Whether a round in steps goes on in a new run now (spec buffer-round-history §5.5): Temporal
        suggests it, or the run's history is long. Never while a cancel ends the round."""
        if not self.state.steps or self.cancelling:
            return False
        info = workflow.info()
        return (
            info.is_continue_as_new_suggested()
            or info.get_current_history_length() >= HAND_EVENTS
            or info.get_current_history_size() >= HAND_BYTES
        )

    async def _hand_over(self) -> None:
        """Hand the round to a new run. From here on this run begins no step of a dataset (`_act`, the wait
        for a turn); the short activities in flight answer and their rows are written, and what the round has
        to say is said. A job one of them started is watched from then on, so its record's lock is renewed
        until the new run watches it. It waits for no job: each job's wait and the wait for a turn are left
        as they are, and the new run takes both up from the rows. A cancel or a retire that arrives meanwhile ends the
        handover, and the round is ended here."""
        self.handing = True
        try:
            while True:
                await workflow.wait_condition(lambda: not self.in_flight)
                if not self.board:
                    break
                await self._flush_board()
        except asyncio.CancelledError:
            self.handing = False
            raise
        self._hand_on()

    async def _unless_handing(self) -> None:
        """Wait while the run hands its round over: the run ends there, unless a cancel ended the handover."""
        if self.handing:
            await workflow.wait_condition(lambda: not self.handing)

    def _handed_a_round(self) -> bool:
        """Whether the run before handed over a round in steps that still works its datasets: one that
        sources or stands at the staged gate, or one that serves while late datasets of the round stage. A
        rebuild is not the round's pass: the loop of a buffer that serves takes it up, and in a round whose
        datasets retry it takes up every dataset that is not settled."""
        state = self.state
        if not (state.steps and state.buffer_id):
            return False
        late = any(dataset.status not in SETTLED for dataset in state.datasets) and not self.degraded_records
        return state.stage in ("sourcing", "staged") or (state.stage == "serving" and late and not state.retries)

    async def _read_pool(self) -> list[DatasetStatus]:
        """A row for each dataset of the round's pool as its plan left it, read from the plan in pages under
        the plan's hash. A dataset's place in the list is its position."""
        state = self.state
        rows: list[DatasetStatus] = []
        while len(rows) < state.pool_size:
            asked = (state.round_id, state.plan_hash, len(rows), POOL_PAGE)
            page: PoolPage = await self._act("read_pool", *asked, seconds=300, result_type=PoolPage)
            if not page.records:
                raise RoundFailed(f"the plan's pool ends at {len(rows)} of {state.pool_size} datasets")
            for record, group, weight in zip(page.records, page.groups, page.weights, strict=True):
                rows.append(DatasetStatus(record, group or record, False, weight=weight, position=len(rows)))
        return rows

    async def _limits(self) -> SourcingLimits:
        if self.limits is None:
            self.limits = await self._act("limits", result_type=SourcingLimits)
        return self.limits

    async def _guard(self, step: Coroutine[Any, Any, None], handed: bool = False) -> None:
        """Run a step of the round; any failure ends the round in `stopped` instead of failing the workflow.

        The step runs as a task so a `cancel` can end it wherever it waits (spec webapp-actions §5). A cancel
        counts only while a round is in progress or at a gate (`CANCELLABLE`): a buffer that serves is
        being served, so there the cancel is refused and the step goes on. A person's retire ends a round the
        same way, and where there is none the step that serves or rests acts on it."""
        if not handed:  # a cancel the run before handed over with its round is aimed at that round
            await self._refuse_cancels()  # sent before this step began: not aimed at it
        round_task = asyncio.ensure_future(step)
        try:
            while True:
                cancel = asyncio.ensure_future(workflow.wait_condition(self._ending_asked))
                try:
                    await workflow.wait([round_task, cancel], return_when=asyncio.FIRST_COMPLETED)
                finally:
                    cancel.cancel()
                if round_task.done():
                    await round_task  # re-raises what ended it: a failure below, or a continue-as-new
                    break
                if self.state.stage in CANCELLABLE or (self.retire_events and self._round_open()):
                    await self._cancel_round(round_task)
                    break
                await self._refuse_cancels()
        except (ActivityError, RoundFailed) as error:
            await self._finish("stopped", error_message(error))
        except asyncio.CancelledError:  # the workflow itself is being cancelled: let the round clean up
            round_task.cancel()
            await workflow.wait([round_task])
            raise
        finally:
            self.cancelling, self.unwinding = False, set()

    async def _cancel_round(self, round_task: asyncio.Future[None]) -> None:
        """End the round a `cancel` was sent for, leaving nothing of it behind.

        From now on no task of the round starts an activity (`_act`). Those in flight are left to answer, so
        that a job one submitted, a lock it took or a reservation it opened is known; each task then stops at
        its next step and cleans up as it unwinds. A task that is waiting (a job, a drop, a lock, quota, a
        gate) is cancelled there. A cluster job is killed first (`_await_job`), then its reservation settled
        and its raw lock released: one writer per raw cache holds until the job is dead. The round's
        unfinished buffer is retired as a failed round's is, and the spec ends `cancelled`; a job that cannot
        be killed makes it `stopped`, saying so. A round a person's retire ended goes on to release every
        other version of the buffer and ends `retired` (`_retire_all`)."""
        state = self.state
        events, self.cancel_events = self.cancel_events, []
        self.cancelling, self.unkilled = True, []
        self.unwinding = {asyncio.current_task()}  # this task does the clean-up: it is never stopped by `_act`
        if self.in_flight:
            with contextlib.suppress(TimeoutError):  # after this long the cancel goes in anyway (see _act)
                await workflow.wait_condition(lambda: not self.in_flight or round_task.done(), timeout=CANCEL_PATIENCE)
        tasks, self.sourcing_tasks = self.sourcing_tasks, []
        if round_task.done() and not round_task.cancelled() and round_task.exception() is None:
            # the round reached its end by itself while the cancel was on its way: its stage stands
            self.cancelling, self.unwinding = False, set()
            for event in events:
                if not self._seen(event):
                    await self._refuse(CANCEL, ROUND_ENDED, event)
            return
        why = RETIRED_WHILE if self.retire_events else CANCELLED
        for dataset in state.datasets if tasks else []:  # a sourcing pass was under way
            if dataset.status not in SETTLED:
                self._set(dataset, "failed", why)  # before the cancel: its task then ends without a comment
        running: list[asyncio.Future] = [round_task, *tasks]
        for waiting in running:  # waiting somewhere: stop it there
            if not waiting.done() and waiting not in self.unwinding:
                self.unwinding.add(waiting)
                waiting.cancel()
        await workflow.wait(running)
        for ended in running:  # read, so a task's own failure is not reported as never retrieved
            if not ended.cancelled() and ended.exception() is not None:
                workflow.logger.warning("issue #%d: a cancelled task ended with: %s", state.issue, ended.exception())
        await self._flush_board()
        self.cancelling, self.unwinding = False, set()
        for event in events:
            self._seen(event)
        retire = self._retire_asked()
        by = retire.actor if retire else events[-1].actor if events else "an action handled before"
        if state.buffer_id and not state.retired and not retire:  # a retire releases it with the other versions
            await self._retire_failed(state.buffer_id, "cancelled")
            state.retired = True
        if self.unkilled:
            jobs = "; ".join(self.unkilled)
            how = f"retire by {by} ended the round" if retire else f"cancelled by {by}"
            return await self._finish(
                "stopped", f"{how}, but a job could not be killed and may still be running: {jobs}"
            )
        if retire:
            await self._retire_all(retire)
            await self._refuse_queued()
            return await self._refuse_lifecycle()
        await self._finish("cancelled", f"cancelled by {by}")

    async def _kill(self, job_id: str) -> None:
        """Kill a job of a round being cancelled; a failure is kept for the round's last word, never raised."""
        try:
            await self._act("kill_job", job_id, budget=timedelta(minutes=30), cleanup=True)
        except ActivityError as error:
            self.unkilled.append(f"{job_id}: {error_message(error)}")

    async def _refuse_cancels(self) -> None:
        """A cancel with no round in progress (a click that crossed the round's end, or a serving buffer)."""
        events, self.cancel_events = self.cancel_events, []
        for event in events:
            if not self._seen(event):
                await self._refuse(CANCEL, NO_ROUND, event)

    def _queued(self) -> bool:
        """Something waits for the main loop: a go, an approve, a cancel, a retire or a lifecycle signal."""
        return bool(
            self.go_events or self.approve_events or self._lifecycle() or self.cancel_events or self.retire_events
        )

    def _ending_asked(self) -> bool:
        """A cancel is queued, or a person's retire while a round is open: `_guard` ends the round for either.
        A retire of a buffer that serves or rests is left to the step that runs there."""
        return bool(self.cancel_events) or (bool(self.retire_events) and self._round_open())

    def _round_open(self) -> bool:
        """A round is in progress or at a gate, or the buffer is ready and late datasets of its round still
        source: tasks, jobs and locks that a retire ends as a cancel would."""
        return self.state.stage in CANCELLABLE or any(not task.done() for task in self.sourcing_tasks)

    def _retire_asked(self) -> LabelEvent | None:
        """The person's retire that is queued, taken from the queue; None when there is none (a redelivery is
        none)."""
        events, self.retire_events = self.retire_events, []
        fresh = [event for event in events if not self._seen(event)]
        return fresh[-1] if fresh else None

    async def _retire_all(self, event: LabelEvent) -> None:
        """A person's retire (spec retire-anywhere §3.3): every version of the buffer that is still registered
        is released, the round's own too, and the buffer rests at `retired`, also when there was nothing to
        release. The versions are read from the registry, so a run that began with this retire
        releases what earlier runs registered; running it again finds none."""
        state = self.state
        versions = await self._act("live_buffers", state.issue, seconds=300, result_type=list[str])
        if state.buffer_id and not state.retired and state.buffer_id not in versions:
            versions.append(state.buffer_id)
        released = []
        for buffer in versions:
            retired = await self._act("retire_buffer", buffer, buffer, seconds=900, result_type=dict)
            released.append(f"`{buffer}` (draws archived to {retired.get('archive') or 'none'})")
        state.retired, state.idle_since, state.superseded = True, None, []
        what = "released " + ", ".join(released) if released else "nothing was registered to release"
        said = RETIRED_BY.format(actor=event.actor, what=what)
        if not state.round_id:  # no round: the stage write has no entry to carry the sentence
            await self._comment(said, f"retired by {event.event_id}")
        await self._stage("retired", said)

    def _seen(self, event: LabelEvent) -> bool:
        if event.event_id in self.state.handled:
            return True
        self.state.handled = (self.state.handled + [event.event_id])[-50:]
        return False

    async def _stage(
        self, stage: str, detail: str = "", budget: timedelta = timedelta(hours=6), extra: str = ""
    ) -> None:
        """Write the spec's stage. The write carries the result of the pass open in the state (what `_found` and
        `_ran` gathered); the stage written is then the open pass, or none where the spec rests."""
        self.state.stage = stage
        carried = len(self.state.pass_jobs)  # sourcing tasks may submit jobs while the write runs
        # the same, of a round in steps: the jobs this write's result links
        linked = {dataset.record: dataset.jobs for dataset in self.state.datasets if dataset.in_pass}
        await self._act("set_stage", self.state.issue, stage, self._out(), detail, extra, budget=budget)
        if _results():  # `idle`: the pass a run from before `serving-state` opened there, which it replays
            opened = stage_pass(stage) or stage == "idle"
            _pass_begun(self.state, stage, opened, carried)
            datasets = self.state.datasets
            self._linked([d for d in datasets if linked.get(d.record) == d.jobs] if opened else datasets)

    def _linked(self, datasets: list[DatasetStatus]) -> None:
        """A result entry linked these datasets' jobs, or the pass they ran in is over: a row whose dataset is
        settled names its job no longer. The dataset's own entry and its board row link the job's record."""
        for dataset in datasets if self.state.steps else []:
            dataset.in_pass = False
            if dataset.status in SETTLED and dataset.record not in self.working:
                dataset.jobs = []

    def _found(self, text: str) -> None:
        """What the open pass found, for its result entry; the next stage write, or `_flush`, writes it."""
        if _results():
            self.state.result = text

    def _ran(self, workspace: str, record: str) -> None:
        """A job was submitted in `workspace` for `record`: the open pass's result and the dataset's own entries
        link its record. A job submitted while the buffer rests (a straggler or a rebuild at `serving`) belongs to no
        pass."""
        state = self.state
        if state.steps:  # the row names the dataset's one job, and whether the open pass has yet to link it
            for dataset in state.datasets:
                if dataset.record == record:
                    dataset.jobs, dataset.in_pass = [workspace], bool(_results() and state.pass_stage)
            return
        if _results() and state.pass_stage and workspace not in state.pass_jobs:
            state.pass_jobs.append(workspace)
        for dataset in state.datasets:
            if dataset.record == record and workspace not in dataset.jobs:
                dataset.jobs.append(workspace)

    async def _flush(self) -> None:
        """Write the open pass's result now, where no stage write follows that would carry it. A result that
        could not be written is logged, never the round's end."""
        state = self.state
        if not state.pass_stage:
            return
        try:
            await self._act("stage_result", state.issue, self._out(), budget=timedelta(minutes=30))
        except ActivityError as error:
            if isinstance(error.cause, CancelledError):  # the workflow is being cancelled: not a write that failed
                raise
            workflow.logger.warning(
                "issue #%d: the result of %s was not written: %s", state.issue, state.pass_stage, error_message(error)
            )
        state.pass_stage, state.pass_jobs, state.result = "", [], ""
        self._linked(state.datasets)

    def _why_not(self, datasets: list[DatasetStatus]) -> str:
        """Why the datasets that are not servable are not, for the round's last word: each one's reason, or in a
        round whose rows hold no text how many ended in each status. Each dataset's own entry says why."""
        rest = [dataset for dataset in datasets if dataset.status != "servable"]
        if not self.state.steps:
            return "; ".join(f"{dataset.record}: {dataset.reason or dataset.status}" for dataset in rest)
        statuses = sorted({dataset.status for dataset in rest})
        counts = ", ".join(f"{sum(dataset.status == status for dataset in rest)} {status}" for status in statuses)
        return f"{counts} ({self.broken})" if self.broken else counts

    def _slim(self) -> None:
        """The round works in steps from here: a row says what comes next and holds no text and no history
        (`DatasetStatus.why`). What a row held from before is on the board and in the timeline; a dropped row
        keeps its few words, which say what it was dropped from."""
        for dataset in self.state.datasets:
            dataset.why = WHYS.get(dataset.reason, "")
            dataset.artifact, dataset.voxel_size_nm = "", None
            if dataset.status != "dropped":
                dataset.reason = ""
            if dataset.status in SETTLED:
                dataset.jobs = []

    async def _repost_plan(self) -> None:
        """Post the plan again without the datasets dropped from it: by name with why, or in a round that
        reads its pool from its plan by position, under the wait each was dropped from."""
        state = self.state
        if not self.loaded:
            await self._act("comment_plan", state.issue, state.round_id, self._dropped(), seconds=300)
            return
        dropped: dict[str, list[int]] = {}
        for dataset in state.datasets:
            if dataset.status == "dropped":
                dropped.setdefault(dataset.why, []).append(dataset.position)
        await self._act("comment_plan_at", state.issue, state.round_id, dropped, seconds=300)

    def _dropped(self) -> dict[str, str]:
        """Each dropped dataset with why it was dropped, as the plan's entry lists them."""
        days = f"{self.state.timeout_days:g} days"
        dropped = [dataset for dataset in self.state.datasets if dataset.status == "dropped"]
        return {dataset.record: dataset.reason or f"still {dataset.why} after {days}" for dataset in dropped}

    def _sourced(self) -> str:
        """What a sourcing pass came to, for its result: how many datasets of the pool are in each status."""
        counts: dict[str, int] = {}
        for dataset in self.state.datasets:
            counts[dataset.status] = counts.get(dataset.status, 0) + 1
        said = ", ".join(f"{count} {status}" for status, count in sorted(counts.items()))
        return f"Datasets of the pool: {said}."

    async def _refuse_queued(self, gos: bool = True, approves: bool = True) -> None:
        queued = []
        if approves:
            reason = NOT_GATE if self.gate_on else NOT_REVIEW
            queued, self.approve_events = [(APPROVE, reason, event) for event in self.approve_events], []
        if gos:
            queued, self.go_events = queued + [(GO, BUSY, event) for event in self.go_events], []
        for label, reason, event in queued:
            if not self._seen(event):
                await self._refuse(label, reason, event)

    async def _refuse(self, label: str, reason: str, event: LabelEvent) -> None:
        try:
            await self._act("refuse_label", self.state.issue, label, reason, event.event_id)
        except ActivityError as error:  # best effort: the event is handled either way
            workflow.logger.warning(
                "issue #%d: could not refuse %s %s: %s", self.state.issue, label, event.event_id, error_message(error)
            )

    async def _finish(self, stage: str, detail: str = "", extra: str = "") -> None:
        """End the round in a buffer stage, then refuse whatever queued up while it ran. Never raises."""
        try:
            await self._stage(stage, detail, budget=timedelta(hours=24), extra=extra)
        except ActivityError as error:
            workflow.logger.error("issue #%d: could not set %s: %s", self.state.issue, stage, error_message(error))
        await self._refuse_queued()
        await self._refuse_lifecycle()

    def _lifecycle(self) -> bool:
        """Lifecycle signals are queued and this run acts on them (a run from before `d-lifecycle` ignores them)."""
        return self.lifecycle_on and bool(self.lifecycle)

    async def _refuse_lifecycle(self, reason: str = NO_BUFFER, count: int = 0) -> None:
        """d-lifecycle: refuse the queued lifecycle signals, for there is no serving version to apply them to
        (`reason` may name `{label}` and `{count}`). A label is refused with a comment; the keeper's own signals
        are only logged, but for a retire of a superseded buffer."""
        if not self._lifecycle():
            return
        queued, self.lifecycle = self.lifecycle, []
        for kind, payload, buffer in queued:
            why = reason.format(label=f"buffer:{kind}", count=count)
            if isinstance(payload, LabelEvent):
                if not self._seen(payload):
                    await self._refuse(f"buffer:{kind}", why, payload)
            elif not await self._superseded(kind, buffer, payload):
                workflow.logger.info("issue #%d: %s ignored: %s", self.state.issue, kind, why)

    async def _superseded(self, kind: str, buffer: str, payload: Any = None) -> bool:
        """A keeper signal about a buffer a go left serving (`state.superseded`): its retire releases it, its
        `revoked` unregisters the named records (it still serves); anything else is logged. False: not a
        superseded buffer."""
        if not buffer or buffer not in self.state.superseded:
            return False
        if kind == "revoked" and isinstance(payload, RevokedSignal):
            if self.loaded:  # one call for the signal's records
                failed = (buffer, payload.records, f"revoked: {payload.reason}")
                try:
                    await self._act("fail_superseded", *failed, seconds=1800, beats=True)
                except ActivityError as error:  # the keeper says it again on its next pass
                    workflow.logger.warning(
                        "issue #%d: revoked on %s: %s", self.state.issue, buffer, error_message(error)
                    )
                return True
            for record in payload.records:
                try:  # the volumes leave, and the old buffer's board says why (the page still shows that board)
                    await self._act("unregister_volumes", buffer, record, seconds=300, result_type=list[str])
                    reason = f"revoked: {payload.reason}"
                    await self._act("mark_dataset", buffer, record, "failed", reason, budget=timedelta(minutes=10))
                except ActivityError as error:  # the keeper says it again on its next pass
                    workflow.logger.warning(
                        "issue #%d: revoked on %s: %s", self.state.issue, buffer, error_message(error)
                    )
            return True
        if kind == "idle":  # dropped: the version stays serving. A run from before `serving-state` wrote an event
            if not workflow.patched(SERVING_STATE):
                try:
                    await self._act("buffer_event", buffer, "idle", "superseded", budget=timedelta(minutes=10))
                except ActivityError as error:
                    workflow.logger.warning("issue #%d: idle of %s: %s", self.state.issue, buffer, error_message(error))
            return True
        if kind != "retire":
            workflow.logger.info("issue #%d: %s of superseded buffer %s ignored", self.state.issue, kind, buffer)
            return True
        try:
            await self._act("retire_buffer", buffer, buffer, seconds=900, result_type=dict)
        except ActivityError as error:  # the keeper signals it again on its next pass
            workflow.logger.warning(
                "issue #%d: retire of superseded buffer %s: %s", self.state.issue, buffer, error_message(error)
            )
            return True
        self.state.superseded.remove(buffer)
        try:
            await self._comment(f"superseded buffer `{buffer}` retired: refs released", f"retired {buffer}")
        except ActivityError as error:  # best effort: the retire is done
            workflow.logger.warning("issue #%d: %s", self.state.issue, error_message(error))
        return True

    async def _comment(self, body: str, marker: str, jobs: list[str] | None = None) -> None:
        """Add an entry, once per marker; `jobs` are the workspaces whose records it links (a fourth argument only
        when there are any)."""
        await self._act("comment", self.state.issue, body, marker, *([jobs] if jobs else []))

    # --- the round -------------------------------------------------------------------------

    async def _round(self, event: LabelEvent) -> None:
        """Admit, plan and post the plan. A `plan` round waits at plan-review, and an approve continues into
        sourcing; a `go` round sources at once and asks at the staged gate."""
        state = self.state
        # a staged round a go supersedes is retired like a failed one (a cancelled round retired its own already)
        over = state.stage in ("stopped", "staged")
        failed = state.buffer_id if over and state.buffer_id and not state.retired else None
        versionless = state.buffer_id is None  # a workflow's first round, or one after a round that sourced nothing
        if _results() and state.pass_stage:  # left open by the round before: a go at plan-review or staged
            self._found(state.result or NEW_ROUND)
            await self._flush()
        state.round_id = f"i{state.issue}-e{event.event_id}"
        state.pins = state.buffer_id = state.planned_at = None
        state.datasets, state.ready = [], False
        state.idle_since, state.retired = None, False
        state.accepted, state.staged_at = {}, None
        state.approved_by = ""
        state.passes, state.pass_stage, state.pass_jobs, state.result = {}, "", [], ""
        state.turns, state.lists, state.sourcing_since = "", 0, None
        state.plan_hash, state.pool_size, self.loaded = "", 0, False
        state.rows, state.active, state.floors, state.rebuilding_at, state.drops_at = [], [], [], [], []
        # Whether the round works in steps is decided here, before it plans, and is the round's in every run:
        # such a round's plan answers no pool, and the round reads it from the plan (`_read_pool`).
        state.steps = self.gate_on and workflow.patched(f"{STEPS} {state.round_id}")
        state.retries = False
        self.paused_round = False
        if failed and workflow.patched("retire-failed-round"):
            await self._retire_failed(failed)
        if versionless and workflow.patched(LOST_VERSIONS):
            # A run that is gone (Temporal ended it, or it was stopped by force) may have left a version at
            # `sourcing` or `staged`, which no state names. The registry does: it is released as a failed
            # round's is, before this round registers its own.
            unfinished = ["sourcing", "staged"]
            lost = await self._act("live_buffers", state.issue, unfinished, seconds=300, result_type=list[str])
            for buffer in lost:
                await self._retire_failed(buffer, "unfinished")
        state.pins = await self._act("admit", state.issue, event.event_id, seconds=600, result_type=BufferPins)
        # Whether the round's datasets retry is the round's too: it follows from the harness the round is
        # pinned to, as the pin's answer recorded it, so every run of the round decides alike.
        state.retries = state.steps and state.pins.retries
        if workflow.patched("l-budget") and await self._act("paused", result_type=bool):
            return await self._finish("stopped", PAUSED)
        await self._stage("planning")
        planned = (state.issue, state.round_id, state.pins)
        plan = await self._act("write_plan" if state.steps else "plan", *planned, seconds=1800, result_type=PlanResult)
        await self._act("comment_plan", state.issue, state.round_id, seconds=300)
        if not plan.valid:
            return await self._finish("stopped", "the plan is invalid: " + "; ".join(plan.errors))
        if state.steps:
            state.plan_hash, state.pool_size = plan.plan_hash, plan.pool_size
            self._loaded(await self._read_pool())
        else:
            state.datasets = [
                DatasetStatus(
                    dataset.record,
                    dataset.group,
                    dataset.manual,
                    voxel_size_nm=dataset.voxel_size_nm,
                    weight=dataset.weight,
                )
                for dataset in plan.pool
            ]
        state.min_fraction, state.timeout_days = plan.min_fraction, plan.timeout_days
        state.finished_weight = plan.finished_weight
        state.levels, state.patch = list(plan.levels), plan.patch
        state.idle_hours, state.retire_after_days = plan.idle_hours, plan.retire_after_days
        state.planned_at, state.auto_approve = workflow.now().isoformat(), plan.auto_approve
        self._found(f"Planned: {len(state.datasets)} dataset(s) in the pool; the plan is in the timeline.")
        if self.gate_on:  # spec §15: a `plan` round waits at the plan; a `go` round stages first and asks at the gate
            if event.kind == "plan":
                await self._stage(
                    "plan-review",
                    "approve the plan, or edit the spec and run it again",
                )
                await self._refuse_queued(approves=False)
                return await self._from_review()
            await self._refuse_queued(gos=False)  # approves that queued while planning: no gate is open
            return await self._serve()
        if plan.auto_approve and self.lifecycle_on:
            await self._comment(AUTO_APPROVE, f"auto-approve {state.round_id}")
            await self._refuse_queued()  # gos were busy, and an approve has no plan under review
            return await self._serve()
        await self._stage("plan-review", "approve the plan, or edit the spec and run it again")
        await self._refuse_queued(approves=False)  # gos that came while planning; approves are judged below
        await self._from_review()

    async def _retire_failed(self, buffer: str, how: str = "failed") -> None:
        """A new go supersedes the buffer of a round that ended `stopped`, or a round was cancelled: nothing
        serves it, so it is retired now (refs released, `retired` event) and the page shows the next round as the
        spec's one live buffer. Best effort: a retire buffer-api refuses is logged, and the keeper's rules still
        reach the buffer later."""
        try:
            await self._act("retire_buffer", buffer, buffer, seconds=900, result_type=dict)
            await self._comment(f"{how} round's buffer `{buffer}` retired: refs released", f"retired {buffer}")
        except ActivityError as error:
            workflow.logger.warning("issue #%d: retire of %s: %s", self.state.issue, buffer, error_message(error))

    async def _from_review(self) -> None:
        if await self._review():
            await self._serve()  # else a new go came during review: the next round plans again

    async def _serve(self, handed: bool = False) -> None:
        """Source the buffer; once it is ready and every dataset settled, serve it (d-lifecycle). `handed`: the
        run before handed the round over while it did so."""
        if await self._sourcing(handed) and self.lifecycle_on:
            await self._steady()

    async def _review(self) -> bool:
        """Wait for an approve newer than the plan (True), or a new go (False). Stale approves are refused."""
        planned_at = _parse_time(self.state.planned_at) or workflow.now()
        while True:
            await workflow.wait_condition(
                lambda: bool(self.approve_events or self.go_events or self._lifecycle()) or self._roll_due()
            )
            await self._refuse_lifecycle()  # refused now: a rollover would lose them
            if not (self.approve_events or self.go_events):
                if not self._roll_due():
                    continue
                self._hand_on()  # stage plan-review: the next run resumes here
            while self.approve_events:
                event = self.approve_events.pop(0)
                if self._seen(event):
                    continue
                if (approved_at := _parse_time(event.at)) and approved_at > planned_at:
                    self._found(f"Approved by {event.actor}: sourcing starts.")
                    return True
                await self._refuse(APPROVE, "it is older than the plan under review; approve again", event)
            self.go_events = [go for go in self.go_events if go.event_id not in self.state.handled]
            if self.go_events:
                return False

    # --- sourcing --------------------------------------------------------------------------

    def _groups(self) -> dict[str, tuple[int, int]]:
        """group -> (servable, total) over the pool; dropped datasets are out of the denominator."""
        groups: dict[str, tuple[int, int]] = {}
        for dataset in self.state.datasets:
            if dataset.status == "dropped":
                continue
            servable, total = groups.get(dataset.group, (0, 0))
            groups[dataset.group] = (servable + (dataset.status == "servable"), total + 1)
        return groups

    def _floor(self, group: str) -> float:
        """A group's floor: ready.min_fraction, or the fraction the human accepted at the staged gate if lower."""
        return min(self.state.min_fraction, self.state.accepted.get(group, 1.0))

    def _ready_now(self) -> bool:
        groups = self._groups()
        return bool(groups) and all(
            servable / total >= self._floor(group) for group, (servable, total) in groups.items()
        )

    def _below(self) -> list[str]:
        """The weighting groups under their floor, sorted."""
        groups = self._groups()
        return sorted(group for group, (servable, total) in groups.items() if servable / total < self._floor(group))

    async def _sourcing(self, handed: bool = False) -> bool:
        """Create the buffer and source every dataset in parallel: through the staged gate, or in a run without
        `staged-gate` until the groups allow the buffer to be announced ready. True when the buffer is ready and
        every dataset settled. A run that was `handed` the round writes no stage and creates no version: it
        goes on at the stage the state names, each dataset at the step its row calls for."""
        state = self.state
        assert state.round_id
        if handed:
            limits = await self._limits()
        else:
            self.timed_out = False
            await self._stage("sourcing")
            state.buffer_id = state.round_id
            limits = await self._limits()
            await self._act("create_buffer", state.round_id, state.buffer_id, seconds=300)
            if state.steps:  # every row is on the board from the start: in one write
                state.sourcing_since = workflow.now().isoformat()
                await self._mark_all(state.buffer_id)
            else:
                for dataset in state.datasets:
                    self._post(dataset)
        self._start_ticker(limits)
        try:
            return await (self._source_all_gated(limits) if self.gate_on else self._source_all(limits))
        finally:
            await self._stop_ticker()
            await self._flush_board()

    async def _source_all(self, limits: SourcingLimits) -> bool:
        state = self.state
        slots = self._slots(limits)
        # ponytail: no continue-as-new during sourcing (the tasks live in this run); fine below ~2,000 datasets per
        # buffer, beyond that persist per-dataset progress and resume from it
        datasets = state.datasets
        starts = list(range(len(datasets)))
        if workflow.patched("c-cache"):  # the heaviest first, so they take the first stage slots
            starts = sorted(starts, key=lambda index: (-datasets[index].weight, datasets[index].record))
        created = {index: asyncio.create_task(self._source(datasets[index], slots)) for index in starts}
        tasks = [created[index] for index in range(len(datasets))]  # in state.datasets order, as the zips below need
        self.sourcing_tasks = tasks
        deadline = workflow.now() + timedelta(days=state.timeout_days)
        try:
            while True:
                await workflow.wait_condition(
                    lambda: self._ready_now() or all(task.done() for task in tasks) or self._lifecycle(),
                    timeout=deadline - workflow.now(),
                )
                if self._ready_now() or all(task.done() for task in tasks):
                    break
                # d-lifecycle: a keep or retire while sourcing is refused now, not once the buffer is ready
                await self._refuse_lifecycle(SOURCING, sum(not task.done() for task in tasks))
        except TimeoutError:
            self.timed_out = True
            if not self._ready_now():
                below = self._below()  # before the drops: the message names what the human waited for
                await self._drop_waiting(tasks, f"still {{status}} after {state.timeout_days:g} days")
                # the waiters are gone; what is left is a stage job or a registration, bounded by the walltime
                await workflow.wait_condition(lambda: self._ready_now() or all(task.done() for task in tasks))
                if not self._ready_now():
                    await self._finish(
                        "stopped",
                        f"after {state.timeout_days:g} days these weighting groups are below ready.min_fraction "
                        f"{state.min_fraction:g}: {listed(below)}",
                    )
                    return False
        if self._ready_now():
            await self._refuse_lifecycle()  # they came while there was no ready buffer
            await self._announce_ready(limits)
            if not await self._await_stragglers(tasks):
                return False  # a new go: the main loop plans again
        await asyncio.gather(*tasks, return_exceptions=True)  # every task handles its own failure (_source)
        if not state.ready:
            reasons = self._why_not(state.datasets)
            groups = listed(self._below())
            await self._finish(
                "stopped", f"weighting groups below ready.min_fraction {state.min_fraction:g}: {groups}; {reasons}"
            )
            return False
        await self._refuse_queued()  # actions that arrived while sourcing ran were busy, as in mia-data
        return True

    # --- the staged gate (staged-gate, spec §15) ------------------------------------------------------

    def _pairs(self, tasks: list[asyncio.Task]) -> list[tuple[asyncio.Task, DatasetStatus]]:
        return list(zip(tasks, self.state.datasets, strict=True))

    def _quiet(self, tasks: list[asyncio.Task]) -> bool:
        """No dataset has a job or a registration in flight: every one is settled or waits on a drop, quota or lock
        (a settled dataset's task may still be posting its comment or releasing its lock)."""
        return all(
            task.done() or dataset.status in GATE_WAITING or dataset.status in SETTLED
            for task, dataset in self._pairs(tasks)
        )

    def _outside(self, dataset: DatasetStatus) -> bool:
        """The dataset waits for something outside the round (a person, mia-data, quota, another owner's lock):
        it is not in play, and the staged gate opens over it. One that waits for a slot is in play: the slot is
        the round's to take, and most often its own jobs hold it."""
        return dataset.status in GATE_WAITING and not (self.slots_in_play and dataset.status == "waiting-slot")

    def _idle(self, tasks: list[asyncio.Task]) -> bool:
        """Nothing in play is unfinished: every dataset is settled or waits for something outside the round."""
        return all(
            task.done() or self._outside(dataset) or dataset.status in SETTLED for task, dataset in self._pairs(tasks)
        )

    def _shares(self, tasks: list[asyncio.Task]) -> dict[str, float]:
        """The weight in play (of the datasets that wait for nothing outside the round, `_outside`), split into
        the shares that are servable, failed or dropped, and unfinished; empty when no weight is in play."""
        weights = {"servable": 0.0, "failed": 0.0, "unfinished": 0.0}
        for task, dataset in self._pairs(tasks):
            if self._outside(dataset):
                continue
            settled = dataset.status in SETTLED or task.done()
            weights["unfinished" if not settled else "servable" if dataset.status == "servable" else "failed"] += (
                dataset.weight
            )
        in_play = sum(weights.values())
        return {name: weight / in_play for name, weight in weights.items()} if in_play > 0 else {}

    def _enough(self, tasks: list[asyncio.Task]) -> bool:
        """The finished datasets carry `ready.finished_weight` of the weight in play (spec finished-weight §5.1).
        At 1, and where no weight is in play, that is `_idle`: nothing in play is unfinished."""
        shares = self._shares(tasks)
        if self.state.finished_weight >= 1 or not shares:
            return self._idle(tasks)
        return shares["unfinished"] <= 1 - self.state.finished_weight + 1e-9

    def _gate_open(self, tasks: list[asyncio.Task]) -> bool:
        return self._enough(tasks) and any(dataset.status == "servable" for dataset in self.state.datasets)

    def _all_over(self, tasks: list[asyncio.Task]) -> bool:
        """Every dataset's task is done, or what is left waits for a host or a retry after the round's day
        limit: the limit spares those, and a round with nothing else to wait for ends as one whose tasks are
        done."""
        return all(task.done() or (self.timed_out and dataset.status in PARKED) for task, dataset in self._pairs(tasks))

    async def _source_all_gated(self, limits: SourcingLimits) -> bool:
        """Source every dataset; once enough of the weight in play has finished (`_enough`) and something is
        servable, stop at the staged gate; after the approve, wait for the stragglers. Approves that come before
        the gate opens are refused."""
        state = self.state
        slots = self._slots(limits)
        datasets = state.datasets
        starts = sorted(range(len(datasets)), key=lambda index: (-datasets[index].weight, datasets[index].record))
        created = {index: asyncio.create_task(self._sourced_by(datasets[index], slots)) for index in starts}
        tasks = [created[index] for index in range(len(datasets))]
        self.sourcing_tasks = tasks
        # one timer for the round's day limit: the waits below start none of their own (a timer per wake would
        # litter the history and never let it look idle)
        deadline = asyncio.create_task(asyncio.sleep(self._until_day_limit()))
        try:  # a run that was handed the round goes on where the state says it stands
            if state.stage == "sourcing" and not await self._until_gate(tasks, deadline):
                return False
            if state.stage != "serving" and not await self._staged_gate(tasks, limits, deadline):
                return False  # retired at the gate, or a new go: the main loop plans again
        finally:
            deadline.cancel()
        if not await self._await_stragglers(tasks):
            return False
        self.sourcing_tasks = []  # a dataset that is sent back from here on is the serving loop's
        for task, dataset in self._pairs(tasks):  # the loop of a version that serves works these from their rows
            if not task.done() and dataset.status in PARKED:
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await self._refuse_queued()
        return True

    async def _until_gate(self, tasks: list[asyncio.Task], deadline: asyncio.Task) -> bool:
        """Wait at `sourcing` until the staged gate opens or every dataset is done. False: nothing is servable,
        and the round stopped."""
        datasets = self.state.datasets
        while True:
            await workflow.wait_condition(
                lambda: (
                    self._gate_open(tasks)
                    or self._all_over(tasks)
                    or bool(self.approve_events or self.go_events)
                    or self._lifecycle()
                    or (deadline.done() and not self.timed_out)
                    or self._hand_due()
                )
            )
            if self._hand_due():
                await self._hand_over()
            await self._day_limit(tasks, deadline)
            if self._gate_open(tasks) or self._all_over(tasks):
                break
            await self._refuse_queued()  # while jobs run: an approve has no gate, a go is busy
            await self._refuse_lifecycle(SOURCING, sum(not task.done() for task in tasks))
        self._found(self._sourced())  # the gate opens: what the stage write that follows says of this pass
        if self.paused_round:  # the operator's pause: the round stops here, nothing is marked failed
            await asyncio.gather(*tasks, return_exceptions=True)
            raise RoundFailed(PAUSED)
        if not any(dataset.status == "servable" for dataset in datasets):
            await self._abandon_waiting(tasks, STOPPED_WHILE)  # what the day limit spared: nothing serves
            await asyncio.gather(*tasks, return_exceptions=True)
            await self._finish("stopped", f"nothing to serve: {self._why_not(datasets)}")
            return False
        return True

    async def _day_limit(self, tasks: list[asyncio.Task], deadline: asyncio.Task) -> None:
        """The round's day limit, once: the datasets still waiting on a human, quota or lock are dropped."""
        if deadline.done() and not self.timed_out:
            self.timed_out = True
            await self._drop_waiting(tasks, f"still {{status}} after {self.state.timeout_days:g} days")

    async def _staged_board(self, tasks: list[asyncio.Task]) -> str:
        state = self.state
        assert state.buffer_id
        if state.steps:  # the detail of each row is the board's: the rows the round decided are written first
            await self._flush_board()
        asked = (state.buffer_id, True) if state.steps else (state.buffer_id,)
        summary = await self._act("staged_summary", *asked, seconds=300, result_type=StagedSummary)
        summary.waiting = [d.record for d in state.datasets if self._outside(d)]
        summary.running = [
            dataset.record
            for task, dataset in self._pairs(tasks)
            if not task.done() and not self._outside(dataset) and dataset.status not in SETTLED
        ]
        if summary.running:
            summary.shares, summary.finished_weight = self._shares(tasks), state.finished_weight
        rows = [(d.record, d.status, d.reason or self._on_board(summary, d)) for d in state.datasets]
        summary.reasons = {}
        return render_staged(rows, self._groups(), state.min_fraction, summary)

    @staticmethod
    def _on_board(summary: StagedSummary, dataset: DatasetStatus) -> str:
        """The reason the board has for the dataset's status, if the board's row is of that status."""
        status, reason = summary.reasons.get(dataset.record, ("", ""))
        return reason if status == dataset.status else ""

    async def _staged_gate(self, tasks: list[asyncio.Task], limits: SourcingLimits, deadline: asyncio.Task) -> bool:
        """Stop at `staged` with the board and wait: an approve newer than the staged entry serves the
        buffer as it is (True); a go abandons the waiting datasets for a new round, the keeper's retire ends the
        round (False). A dataset that lands meanwhile gets a fresh board; the day limit drops the waiting ones.
        Stage jobs may still run here (`_enough`): they go on through the approve, and a go is refused while
        one does."""
        state = self.state
        assert state.round_id and state.buffer_id
        if state.stage != "staged":  # else the run before handed the round over at the gate: it stands there
            state.staged_at = workflow.now().isoformat()
            await self._stage("staged", STAGED_NEXT, extra=await self._staged_board(tasks))
        # also for a run that was handed the round here: a dataset may have completed the set while the run
        # before handed over, and nothing would say so again
        if state.auto_approve and self._ready_now():
            await self._approve_at_gate(limits)
            return True
        staged_at = _parse_time(state.staged_at) or workflow.now()
        self.gate_mark = self.progress  # the progress the board last showed
        finished = sum(dataset.status in SETTLED for dataset in state.datasets)  # as the board last showed them
        while True:
            await workflow.wait_condition(
                lambda: (
                    bool(self.approve_events or self.go_events or self.lifecycle)
                    or self.progress != self.gate_mark
                    or (deadline.done() and not self.timed_out)
                    or self._hand_due()
                )
            )
            if self._hand_due():
                await self._hand_over()
            await self._day_limit(tasks, deadline)
            moved, self.gate_mark = self.progress != self.gate_mark, self.progress  # always taken, or the wait spins
            landed, finished = finished, sum(dataset.status in SETTLED for dataset in state.datasets)
            landed = finished != landed and state.finished_weight < 1  # at a gate that may be open while jobs run
            # a straggler landed (or was dropped): the board again, best effort
            if moved and (self._quiet(tasks) or landed):
                try:
                    await self._comment(await self._staged_board(tasks), f"staged {state.round_id} {self.progress}")
                except ActivityError as error:
                    workflow.logger.warning("issue #%d: staged board: %s", state.issue, error_message(error))
                if state.auto_approve and self._ready_now():  # the late dataset completed the set
                    await self._approve_at_gate(limits)
                    return True
            while self.approve_events:
                event = self.approve_events.pop(0)
                if self._seen(event):
                    continue
                if (approved_at := _parse_time(event.at)) and approved_at > staged_at:
                    state.approved_by = f"human:{event.actor}"
                    await self._approve_at_gate(limits)
                    return True
                await self._refuse(APPROVE, STALE_STAGED, event)
            self.go_events = [go for go in self.go_events if go.event_id not in state.handled]
            if self.go_events:
                if not self._quiet(tasks):  # a straggler's job runs: a new round would write the same directories
                    await self._refuse_queued(approves=False)
                else:
                    await self._abandon_waiting(tasks, ABANDONED)
                    return False
            if any(kind == "retire" and buffer == state.buffer_id for kind, _, buffer in self.lifecycle):
                self.lifecycle = [
                    item for item in self.lifecycle if not (item[0] == "retire" and item[2] == state.buffer_id)
                ]
                await self._abandon_waiting(tasks, RETIRED_WHILE)
                retired = await self._act(
                    "retire_buffer", state.round_id, state.buffer_id, seconds=900, result_type=dict
                )
                state.retired = True
                await self._stage("retired", RETIRED.format(path=retired.get("archive") or "none"))
                return False
            await self._refuse_lifecycle(NOT_READY_YET)

    async def _abandon_waiting(self, tasks: list[asyncio.Task], reason: str) -> None:
        """Leaving the gate: the datasets still waiting on a drop, quota or lock are cancelled and marked with
        `reason`; a settled one whose task is still posting its comment or releasing its lock finishes first."""
        pairs = self._pairs(tasks)
        for task, dataset in pairs:
            if not task.done() and dataset.status in GATE_WAITING:
                task.cancel()
                self._set(dataset, "failed", reason)
        await asyncio.gather(*[task for task, dataset in pairs if not task.done()], return_exceptions=True)

    async def _approve_at_gate(self, limits: SourcingLimits) -> None:
        """The human (or auto_approve) says serve this: each group's fraction becomes its floor and the buffer
        serves. No job runs from here to `serving`, whose stage write is what lets consumers draw."""
        state = self.state
        assert state.round_id and state.buffer_id
        self._found(f"Approved by {state.approved_by or 'plan.auto_approve'}: the buffer serves what is staged.")
        if self.loaded and state.approved_by:  # the person's approve, per artifact, on record
            asked = (state.issue, state.round_id, state.buffer_id, "approve", state.approved_by)
            assessed = await self._act("assess_pool", *asked, seconds=3600, result_type=PoolAssessed, beats=True)
            if assessed.refused:  # each has its row and its entry; its volumes leave here
                failed = (state.issue, state.round_id, state.buffer_id, assessed.refused, "")
                await self._act("fail_positions", *failed, seconds=1800, beats=True)
            for at in assessed.refused:
                self._set(state.datasets[at], "failed", told=True)
            if assessed.refused and not self._ready_now():
                raise RoundFailed(f"every artifact refused at the approve: {counted(len(assessed.refused))}")
        elif workflow.patched("l-assess") and state.approved_by:  # the human's approve, per artifact, on record
            board = await self._act(
                "assess_board",
                state.issue,
                state.round_id,
                state.buffer_id,
                "approve",
                state.approved_by,
                seconds=600,
                result_type=BoardAssessed,
            )
            for record, reason in sorted(board.refused.items()):
                await self._act("unregister_volumes", state.buffer_id, record, seconds=300, result_type=list[str])
                dataset = next((item for item in state.datasets if item.record == record), None)
                if dataset is not None:
                    await self._fail(dataset, f"refused: {reason}")
            if board.refused and not self._ready_now():
                refused = "; ".join(f"`{record}`: {reason}" for record, reason in sorted(board.refused.items()))
                raise RoundFailed(f"every artifact refused at the approve: {refused}")
        groups = self._groups()
        state.accepted = {group: servable / total for group, (servable, total) in groups.items()}
        short = [f"{g} {s}/{t}" for g, (s, t) in sorted(groups.items()) if s / t < state.min_fraction]
        if not workflow.patched(SERVING_STATE):  # a run from before it wrote an event of its own for the approve
            try:
                await self._act("buffer_event", state.buffer_id, "approved", "", budget=timedelta(minutes=10))
            except ActivityError as error:  # best effort: the stage write follows and the page reads the stage
                workflow.logger.warning("issue #%d: approved event: %s", state.issue, error_message(error))
        await self._refuse_lifecycle()  # they came while there was no serving version
        await self._announce_ready(limits, short)

    # --- serving: the loop of a buffer that serves (d-lifecycle) ----------------------------------

    async def _steady(self) -> None:
        """The buffer serves: act on lifecycle signals until a go (the main loop plans again; this buffer
        stays registered), a retire, or a rebuild that leaves a group below the floor (`stopped`). A rebuild runs
        alongside: a go or a retire abandons it. An approve is refused; a quiet history rolls over (never while a
        rebuild runs) and the next run comes back here."""
        if self.state.pass_stage == "idle" and workflow.patched(SERVING_STATE):
            # taken over from a run that wrote `idle` as a stage: that pass ends here, saying the version serves
            self.state.idle_since = None
            self._found(STAYS_SERVING)
            await self._flush()
        # The run before handed over a rebuild, or datasets of the round are to be staged yet (they wait for
        # a host or for their next attempt, or the run before worked them): each goes on from its row.
        self.sent_back = []  # each is among them
        beside = [
            dataset
            for dataset in self.state.datasets
            if dataset.record in self.degraded_records or (self.state.retries and dataset.status not in SETTLED)
        ]
        if beside and not self.rebuild and self.state.steps:
            self._beside(await self._limits(), beside)
        while True:
            await workflow.wait_condition(
                lambda: (
                    bool(self.lifecycle or self.go_events or self.approve_events or self.retire_events)
                    or self._rebuilt()
                    or self._late_done()
                    or bool(self.sent_back)
                    or (self._roll_due() and not self.rebuild)
                    or (bool(self.rebuild) and self._hand_due())
                )
            )
            if self._rebuilt():
                if not await self._end_rebuild():
                    return
                continue
            if self._late_done():  # staged beside the serving: its volumes are registered, and it has said so
                await self._close_rebuild()
                continue
            if self.sent_back:  # a retry sent these back: each is staged beside the serving
                limits = await self._limits()
                back, self.sent_back = self.sent_back, []
                self._beside(limits, back)
                continue
            if self.rebuild and self._hand_due():
                await self._hand_over()
            if not (self.lifecycle or self.go_events or self.approve_events or self.retire_events):
                self._hand_on()  # stage serving: run() comes back here
            if retire := self._retire_asked():  # a person's: this version and every other one still registered
                await self._cancel_rebuild(RETIRED_WHILE)
                return await self._retire_all(retire)
            await self._refuse_queued(gos=False)
            self.go_events = [go for go in self.go_events if go.event_id not in self.state.handled]
            if self.go_events:
                await self._cancel_rebuild(ABANDONED)
                if self.state.buffer_id and not self.state.retired:  # it stays registered: its retire comes later
                    self.state.superseded = (self.state.superseded + [self.state.buffer_id])[-20:]
                return
            while self.lifecycle:
                kind, payload, buffer = self.lifecycle.pop(0)
                if isinstance(payload, LabelEvent) and self._seen(payload):
                    continue
                if buffer and buffer != self.state.buffer_id:  # about a buffer an earlier round left registered
                    if not await self._superseded(kind, buffer, payload):
                        workflow.logger.info("issue #%d: %s of buffer %s ignored", self.state.issue, kind, buffer)
                    continue
                if not await self._on_lifecycle(kind, payload):
                    return

    async def _on_lifecycle(self, kind: str, payload: Any) -> bool:
        """One lifecycle signal while the buffer serves; False when the round is over (retired, stopped).

        A version nobody draws from stays serving (spec buffer-states §3.3): the keeper's `idle` is dropped, a
        `keep` is refused, and the keeper's retire is acted on (`KEEPER_RETIRES`). `state.idle_since` is set only
        in a run from before `serving-state` that took an `idle` the old way, and says that its buffer was idle
        then."""
        state = self.state
        assert state.round_id and state.buffer_id
        if kind == "idle":
            if state.idle_since is None and not workflow.patched(SERVING_STATE):  # as that run wrote it
                state.idle_since = workflow.now().isoformat()
                await self._stage("idle", IDLE.format(hours=state.idle_hours, days=state.retire_after_days))
                state.stage = "serving"
        elif kind == "keep":
            if state.idle_since is None or workflow.patched(SERVING_STATE):
                await self._refuse("buffer:keep", NO_KEEP, payload)
                return True
            state.idle_since = None  # as a run from before `serving-state` took the keep of its idle buffer
            carried = _results() and state.pass_stage == "idle"  # the keep is the result of the idle pass
            if carried:
                self._found(f"Kept by {payload.actor}.")
            await self._stage("serving")
            if not carried:
                await self._comment("kept", f"keep {state.round_id} {payload.event_id}")
        elif kind == "retire":
            if payload is None and state.idle_since is None and not workflow.patched(KEEPER_RETIRES):
                # a run that replays a keeper's retire it once ignored: its buffer was not idle then
                workflow.logger.info("issue #%d: the keeper's retire ignored: the buffer serves", state.issue)
                return True
            await self._cancel_rebuild(RETIRED_WHILE)
            retired = await self._act("retire_buffer", state.round_id, state.buffer_id, seconds=900, result_type=dict)
            state.retired, state.idle_since = True, None
            await self._stage("retired", RETIRED.format(path=retired.get("archive") or "none"))
            return False
        elif kind == "degraded":
            return await self._degraded(payload)
        elif kind == "revoked" and workflow.patched("l-revoke"):
            return await self._revoked(payload)
        elif kind == "revoke" and workflow.patched("l-revoke"):
            return await self._revoke_label(payload)
        return True

    async def _revoke_label(self, event: LabelEvent) -> bool:
        """The `revoke` action: the records its payload names (within the pool) have their artifacts
        rejected and quarantined, then the buffer is degraded as the keeper's `revoked` signal would do it."""
        state = self.state
        assert state.round_id and state.buffer_id
        by, why = f"human:{event.actor}", f"buffer:revoke by {event.actor}"
        if self.loaded:
            named = (state.issue, state.round_id, event.actor, event.at)
            places = await self._act("revoke_places", *named, seconds=300, result_type=list[int])
            if not places:
                await self._refuse(REVOKE_LABEL, NO_REVOKE_LINES, event)
                return True
            asked = (state.round_id, state.buffer_id, places, by, why)
            touched = await self._act("revoke_positions", *asked, seconds=600, result_type=RevokedAt)
            hit = [state.datasets[at].record for at in touched.positions]
            return await self._revoked(RevokedSignal(hit, [], why, state.buffer_id))
        targets = await self._act(
            "revoke_targets", state.issue, event.actor, event.at, seconds=300, result_type=list[str]
        )
        pool = {dataset.record for dataset in state.datasets}
        records = [record for record in targets if record in pool]
        if not records:
            await self._refuse(REVOKE_LABEL, NO_REVOKE_LINES, event)
            return True
        out = await self._act(
            "revoke_artifacts",
            state.round_id,
            state.buffer_id,
            records,
            by,
            why,
            seconds=600,
            result_type=RevokedArtifacts,
        )
        return await self._revoked(RevokedSignal(out.records, out.volumes, why, state.buffer_id))

    async def _revoked(self, signal: RevokedSignal) -> bool:
        """A revocation reached this buffer (spec autonomous-gates §6): the named servable datasets leave the
        registration and fail with the reason; the buffer serves on at its floor, or ends in `stopped` below it.
        The keeper re-sends while the volumes stay quarantined: a record already failed is left alone."""
        state = self.state
        assert state.round_id and state.buffer_id
        named = set(signal.records)
        hit = [dataset for dataset in state.datasets if dataset.record in named and dataset.status == "servable"]
        if not hit:
            return True
        # one call for all of them: their volumes, their rows and their entries. One that was staged on a later
        # attempt has an entry that names the attempt, apart from the one of an attempt that failed before it.
        tried: dict[int, list[int]] = {}
        for dataset in hit if self.loaded else []:
            tried.setdefault(dataset.attempts, []).append(dataset.position)
        for attempts, places in sorted(tried.items()):
            failed = (state.issue, state.round_id, state.buffer_id, places, f"revoked: {signal.reason}")
            later = (True, attempts) if attempts else ()
            await self._act("fail_positions", *failed, *later, seconds=1800, beats=True)
        for dataset in hit:
            if self.loaded:
                self._set(dataset, "failed", told=True)
                continue
            await self._act("unregister_volumes", state.buffer_id, dataset.record, seconds=300, result_type=list[str])
            await self._fail(dataset, f"revoked: {signal.reason}")
        records = counted(len(hit))
        if not self._ready_now():
            below = listed(self._below())
            await self._finish(
                "stopped",
                f"revoked ({signal.reason}): {records}; these weighting groups are now below their floor: {below}",
            )
            return False
        # no dataset is revoked twice in a round, so the first of them and their count say which these are
        said = f"{hit[0].position} {len(hit)}" if self.loaded else " ".join(dataset.record for dataset in hit)
        marker = f"revoked {state.round_id} {said}"
        await self._comment(f"serving without {records}: revoked ({signal.reason})", marker)
        return True

    async def _degraded(self, signal: DegradedSignal) -> bool:
        """Start staging again the named servable datasets whose volumes buffer-api finds missing now. The keeper
        re-sends while a pyramid stays missing:
        a record rebuilt since, being rebuilt or failed is left alone. False: the round is over."""
        state = self.state
        assert state.round_id and state.buffer_id
        if self.loaded:
            asked = ("missing_places", state.round_id, state.buffer_id)
            gone = await self._act(*asked, seconds=300, result_type=list[int])
            missing = {state.datasets[at].record for at in gone}
        else:
            missing = set(await self._act("missing_records", state.buffer_id, seconds=300, result_type=list[str]))
        named = set(signal.records) & missing
        hit = [dataset for dataset in state.datasets if dataset.record in named and dataset.status == "servable"]
        if not hit:
            return True
        limits = await self._limits()
        self.degraded_reason = signal.reason
        if not self.rebuild and not state.steps:  # a round that was sourced the old way: this rebuild is in steps
            state.steps = workflow.patched(REBUILD_STEPS)
            if state.steps:
                self._slim()
        for dataset in hit:
            self.degraded_records.add(dataset.record)
            dataset.rebuilds += 1
            dataset.step, dataset.tries, dataset.job_id, dataset.due = "", 0, "", 0
            self._set(dataset, "pending")
            self._beside(limits, [dataset])
        return True if self.rebuild else await self._end_rebuild()

    def _beside(self, limits: SourcingLimits, datasets: list[DatasetStatus]) -> None:
        """Work these datasets beside the serving, each by the steps of a round from where its row says it
        stands: a rebuild's, and those that wait for a host or for their next attempt. The first of them
        bring the stage slots and the ticker."""
        for dataset in datasets:
            if self.rebuild_slots is None:
                # no day limit runs while a version serves, and a pause the round met is long past: a quota
                # block waits, not drops
                self.timed_out = False
                if self.state.steps:
                    self.paused_round = False
                self.rebuild_slots = self._slots(limits)
                self._start_ticker(limits)
            self.rebuild.append((asyncio.create_task(self._sourced_by(dataset, self.rebuild_slots)), dataset))

    def _rebuilt(self) -> bool:
        """A rebuild is over: the task of every dataset it stages again is done, or the dataset waits for a
        host or for its next attempt, which may be days away."""
        rebuilt = [(task, dataset) for task, dataset in self.rebuild if dataset.record in self.degraded_records]
        return bool(rebuilt) and all(task.done() or dataset.status in PARKED for task, dataset in rebuilt)

    def _late_done(self) -> bool:
        """A dataset that no rebuild in progress stages was worked beside the serving, and its task is done."""
        return any(task.done() and dataset.record not in self.degraded_records for task, dataset in self.rebuild)

    async def _close_rebuild(self, every: bool = False) -> None:
        """The tasks that are done are ended, and the board writes with them. The datasets that are worked
        yet keep their tasks, the slots and the ticker, unless `every` task was told to stop; with none left
        the ticker ends, and the waiting list closes."""
        ended = [task for task, _ in self.rebuild if every or task.done()]
        self.rebuild = [(task, dataset) for task, dataset in self.rebuild if task not in ended]
        await asyncio.gather(*ended, return_exceptions=True)
        if not self.rebuild:
            self.rebuild_slots = None
            await self._stop_ticker()
        await self._flush_board()

    async def _cancel_rebuild(self, reason: str) -> None:
        """A go, a retire or a version that stops: abandon the datasets still worked beside the serving."""
        for task, dataset in self.rebuild:
            if not task.done():
                task.cancel()
                self._set(dataset, "failed", reason)
        await self._close_rebuild(every=True)
        self.degraded_records = set()

    async def _end_rebuild(self) -> bool:
        """Every degraded dataset is servable again, failed, or waits for a host or its next attempt: stay
        while every group is at its floor (say which were rebuilt), else `stopped` counting the records. One
        that waits counts as one that failed, and goes on waiting while the version serves. False: the round
        is over."""
        state = self.state
        assert state.round_id
        await self._close_rebuild()
        degraded, self.degraded_records = self.degraded_records, set()
        datasets = [dataset for dataset in state.datasets if dataset.record in degraded]
        if not self._ready_now():
            lost = ("raw-gone", RAW_GONE)  # as a row says it, with its text or without
            gone = [
                d
                for d in state.datasets
                if d.status != "servable" and (d in datasets or d.why in lost or d.reason in lost)
            ]
            records = counted(len(gone))
            if self.rebuild:  # a version that is stopped stages nothing
                await self._cancel_rebuild(STOPPED_WHILE)
            await self._finish(
                "stopped",
                f"pyramids missing ({self.degraded_reason}): {records}; these weighting groups are now below "
                f"ready.min_fraction {state.min_fraction:g}: {listed(self._below())}",
            )
            return False
        if rebuilt := sorted((d for d in datasets if d.status == "servable"), key=lambda d: d.record):
            said = " ".join(d.record for d in rebuilt)
            if self.loaded:  # a dataset's count of rebuilds says which rebuild of the round this was
                first = min(rebuilt, key=lambda d: d.position)
                said = f"{first.position} {first.rebuilds} {len(rebuilt)}"
            await self._comment(f"rebuilt {counted(len(rebuilt))}", f"rebuilt {state.round_id} {said} {self.progress}")
        return True

    # --- the status board and the shared ticker ------------------------------------------------

    def _set(self, dataset: DatasetStatus, status: str, reason: str = "", told: bool = False, why: str = "") -> None:
        """Set a dataset's status; a change bumps `progress` and goes to the status board (d-lifecycle). `told`:
        an activity said so and wrote the row itself. In a round that works in steps the row keeps `why` and
        no reason: the board row and the dataset's entry have the words."""
        if status != "waiting-slot" and (waited := self.slot_waits.pop(dataset.record, None)):
            # the look renews its wait note no more, and the ledger may hold one: the next look, or the end of
            # the pass, names it as waiting no longer
            self.noted.setdefault(waited[0], [])
        changed = dataset.status != status
        dataset.status = status
        if status in PARKED:  # the round's day limit passes over it from here on, whatever it waits for next
            dataset.spared = True
        if self.state.steps:
            dataset.reason, dataset.why = "", why or WHYS.get(reason, "")
        else:
            dataset.reason = reason
        if changed:
            self.progress += 1
            if not told:
                self._post(dataset, reason)

    @staticmethod
    def _row(dataset: DatasetStatus) -> tuple[str, str, str, str | None]:
        """The dataset's row for the status board; one that is settled names the workspace of its last job."""
        job = dataset.jobs[-1] if dataset.jobs and dataset.status in SETTLED else None
        return dataset.record, dataset.status, dataset.reason, job

    def _post(self, dataset: DatasetStatus, reason: str = "") -> None:
        """Write the dataset's row on the buffer's status board without waiting: the board is best effort. In a
        round that works in steps the rows that change together are one write, and `reason` is what the row
        says: the state does not keep it."""
        if not (self.lifecycle_on and self.state.buffer_id):
            return
        if not self.state.steps:
            self.board.append(asyncio.create_task(self._mark(self.state.buffer_id, *self._row(dataset))))
            return
        if not self.unposted:  # the write begins once this task waits: it takes every row set until then
            self.board.append(asyncio.create_task(self._mark_unposted(self.state.buffer_id)))
        job = dataset.jobs[-1] if dataset.jobs and dataset.status in SETTLED else None
        self.unposted[dataset.record] = [dataset.record, dataset.status, reason, job]

    async def _mark_unposted(self, buffer_id: str) -> None:
        """Write the rows the workflow decided since the last such write, in one activity."""
        rows, self.unposted = list(self.unposted.values()), {}
        await self._mark_rows(buffer_id, rows)

    async def _mark(self, buffer_id: str, record: str, status: str, reason: str, job: str | None) -> None:
        try:
            await self._act(
                "mark_dataset", buffer_id, record, status, reason, job, budget=timedelta(minutes=10), cleanup=True
            )
        except ActivityError as error:
            workflow.logger.warning(
                "issue #%d: board %s %s: %s", self.state.issue, record, status, error_message(error)
            )

    async def _mark_all(self, buffer_id: str) -> None:
        """Write every dataset's row on the status board in one activity. The row of a dataset in the round's
        waiting list is left out: the wait for a turn writes it, with what the dataset waits for. A round that
        works in steps writes each status and no text: a row that has the status keeps its reason and its job."""
        if not self.state.steps:
            return await self._mark_rows(buffer_id, [list(self._row(dataset)) for dataset in self.state.datasets])
        listed = [dataset for dataset in self.state.datasets if dataset.step != "wait"]
        await self._mark_rows(buffer_id, [[dataset.record, dataset.status, None, None] for dataset in listed])

    async def _mark_rows(self, buffer_id: str, rows: list[list[str | None]]) -> None:
        """Write these rows (record, status, reason, job) on the status board in one activity, best effort as
        a single row is. A round that reads its pool from its plan names them by position, those of one
        status and reason together (`BoardRows`)."""
        written: tuple[Any, ...] = ("mark_board", buffer_id, rows)
        if self.loaded:
            groups: dict[tuple[Any, ...], list[int]] = {}
            for record, status, reason, job in rows:
                dataset = self.state.datasets[self.places[str(record)]]
                linked = (dataset.rebuilds, dataset.attempts) if job else (-1, 0)
                groups.setdefault((status, reason, *linked), []).append(dataset.position)
            by_place = [BoardRows(places, *said) for said, places in groups.items()]
            written = ("mark_positions", self.state.issue, self.state.round_id, buffer_id, by_place)
        try:
            await self._act(*written, seconds=300, budget=timedelta(minutes=10), cleanup=True)
        except ActivityError as error:
            workflow.logger.warning("issue #%d: board of %s: %s", self.state.issue, buffer_id, error_message(error))

    async def _flush_board(self) -> None:
        """Wait for the board writes in flight, so none outlives the round."""
        board, self.board = self.board, []
        await asyncio.gather(*board, return_exceptions=True)

    def _start_ticker(self, limits: SourcingLimits) -> None:
        """d-tick: one ticker for the sourcing pass, which every lock and quota waiter shares."""
        if workflow.patched("d-tick"):
            self._ticker = asyncio.create_task(self._tick_forever(limits))
        if self.state.steps:
            self._start_steps()

    async def _stop_ticker(self) -> None:
        """End the sourcing pass's ticker and its look for room; what a look found is of no use to the next pass.
        The jobs of the pass that the ledger may hold as waiting are named to it as waiting no longer (a pass
        that was cancelled or abandoned leaves some): their root keeps no turn at a host, and buffer-api tells
        the round that comes next there."""
        if self.handing:  # the run ends: the next one keeps the waiting list and takes up the waits
            return
        if self.state.steps:
            await self._stop_steps()
        ticker, self._ticker = self._ticker, None
        looker, self._looker = self._looker, None
        waited = sorted({*self.noted, *(key for key, _ in self.slot_waits.values())})
        self.room.clear()
        self.slot_waits.clear()
        self.full_under.clear()
        self.noted.clear()
        for task in (ticker, looker):
            if task is not None:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
        if waited and self.state.pins and workflow.patched("withdraw-slot-waits"):
            root, found = self.state.pins.root, dict[str, int]  # a look at no name, for no new waiter
            try:
                await self._act("slot_room", root, [], {}, "", waited, seconds=300, result_type=found, cleanup=True)
            except ActivityError as error:  # the notes lapse by themselves
                workflow.logger.warning("issue #%d: waits not withdrawn: %s", self.state.issue, error_message(error))

    def _watch_room(self) -> None:
        """Start the look for room unless it runs: something has nothing free."""
        if self._looker is None or self._looker.done():
            self._looker = asyncio.create_task(self._look_for_room())

    async def _look_for_room(self) -> None:
        """While a name has nothing free: one look for the whole round, at how many slots each such name has
        free now. It looks after five minutes, and at twice the interval, up to twenty, after each look that
        found nothing free (`slot_wait`): a look that found a slot is followed by one five minutes later. It
        also looks at once when buffer-api says that a slot was freed (`slot_freed`), which a job of the round's
        own that ended does too. So a round's wait costs one activity a look, however many datasets wait. Each
        look renews the ledger's note of every job of the round that waits: the repair agent reads a wait, never
        a round that hangs. A look names only the jobs whose wait the ledger does not hold as it is now, and
        those that wait no longer: a round of hundreds of waiters stays within its history."""
        assert self.state.pins
        renew, quiet = round_prefix(self.state.issue, self.state.round_id or ""), 0
        self.told_freed = False  # a slot freed before the wait is no news
        while any(free <= 0 for free in self.room.values()):
            with contextlib.suppress(TimeoutError):
                await workflow.wait_condition(lambda: self.told_freed, timeout=slot_wait(quiet))
            self.told_freed = False
            full = sorted(name for name, free in self.room.items() if free <= 0)
            waits = dict(sorted(self.slot_waits.values()))
            fresh = {key: hosts for key, hosts in waits.items() if self.noted.get(key) != hosts}
            gone = sorted(key for key in self.noted if key not in waits)
            look = ("slot_room", self.state.pins.root, full, fresh, renew, gone)
            try:
                found = await self._act(*look, seconds=300, result_type=dict[str, int])
            except ActivityError as error:  # buffer-api did not answer: the next look asks again
                workflow.logger.warning("issue #%d: no look for room: %s", self.state.issue, error_message(error))
                continue
            for key in gone:
                self.noted.pop(key, None)
            self.noted.update(fresh)
            self.room.update(found)
            quiet = 0 if any(free > 0 for free in found.values()) else quiet + 1

    async def _room(self, dataset: DatasetStatus, hosts: list[str]) -> bool:
        """Before a dataset takes its stage slot and its lock: wait until nothing says that its job would be told
        to wait, and take its place from what the last look found. A name no job was refused under is asked for
        without a look. While it waits the dataset is `waiting-slot`, with the reason of its job's refusal or what
        the last look found, and the round's look renews the note of its job. False: the round's day limit had
        fired, so the dataset was dropped where it would have begun to wait."""
        names = list(
            dict.fromkeys(["", *(host.lower() for host in hosts), *sorted(self.full_under.get(dataset.record, ()))])
        )

        def full() -> list[str]:
            return [name for name in names if self.room.get(name, 1) <= 0]

        while waits := full():  # one look wakes every waiter: the first take it
            key = job_key(self.state.issue, self.state.round_id or "", dataset.record, dataset.rebuilds)
            if self.timed_out:  # _drop_waiting has run: nothing would drop this one later
                self.noted.setdefault(key, [])  # the ledger may hold its job's refusal: the next look takes it away
                await self._drop(dataset, f"still waiting-slot after {self.state.timeout_days:g} days")
                return False
            if dataset.status != "waiting-slot":
                host = next((name for name in waits if name), "")
                self._set(dataset, "waiting-slot", NO_HOST_SLOT.format(host=host) if host else NO_JOB_SLOT)
            self.slot_waits[dataset.record] = (key, [name for name in waits if name])
            await workflow.wait_condition(lambda: not full())
        if dataset.status == "waiting-slot":
            self._set(dataset, "pending")  # no longer waiting outside the round: not dropped at the timeout
        for name in names:
            if name in self.room:
                self.room[name] -= 1
        if any(self.room.get(name, 1) <= 0 for name in names):
            self._watch_room()
        return True

    async def _tick_forever(self, limits: SourcingLimits) -> None:
        """Tick while someone waits: poll_minutes, doubling while no dataset changed status, up to
        max_tick_minutes; a change resets it. One timer per tick for the whole round, not one per waiter."""
        quiet, seen = 0, self.progress
        while True:
            await workflow.wait_condition(lambda: self.wanted > self.tick)
            if self.progress != seen:  # a change while nobody waited
                quiet, seen = 0, self.progress
            await workflow.sleep(timedelta(minutes=min(limits.poll_minutes * 2**quiet, limits.max_tick_minutes)))
            self.tick += 1
            if self.progress != seen:
                quiet = 0
            elif limits.poll_minutes * 2**quiet < limits.max_tick_minutes:  # no further once at the cap
                quiet += 1
            seen = self.progress

    async def _next_tick(self) -> None:
        seen = self.tick
        self.wanted = seen + 1
        await workflow.wait_condition(lambda: self.tick > seen)

    async def _poll_wait(self, limits: SourcingLimits, tries: int) -> None:
        """A lock or quota waiter's wait for its next try: the round's ticker (d-tick), else its own backoff."""
        if self._ticker is not None:
            await self._next_tick()
        else:
            await workflow.sleep(_backoff(limits.poll_minutes, tries))

    async def _await_stragglers(self, tasks: list[asyncio.Task]) -> bool:
        """After the approve: wait for the remaining datasets, answering labels meanwhile. An approve is refused
        (nothing is under review); a go abandons the stragglers that are waiting for a drop and ends the round (False) so it
        can be planned again, but only once no stage job is in flight (a new round would write the same staged
        directories): while one is, the go is refused as busy."""

        at_once = workflow.patched("busy-go-at-once")  # a run from before it kept such a go until the jobs ended

        def abandonable() -> bool:
            """Every unfinished task is only waiting on a human or mia-data (no job, no registration in flight)."""
            pending = [dataset for task, dataset in self._pairs(tasks) if not task.done()]
            return bool(pending) and all(dataset.status in WAITING + PARKED for dataset in pending)

        def late() -> int:
            """The datasets in play that are not done. One that waits for a host or for its next attempt is
            no straggler: the loop of the version that serves works it."""
            return sum(not task.done() and dataset.status not in PARKED for task, dataset in self._pairs(tasks))

        while late():
            await workflow.wait_condition(
                lambda: (
                    not late()
                    or bool(self.approve_events)
                    or bool(self.go_events and (at_once or abandonable()))
                    or self._lifecycle()
                    or self._hand_due()
                )
            )
            if self._hand_due():
                await self._hand_over()
            await self._refuse_queued(gos=False)
            # the buffer is ready, but its datasets are still sourcing
            await self._refuse_lifecycle(SOURCING, late())
            self.go_events = [go for go in self.go_events if go.event_id not in self.state.handled]
            if self.go_events and abandonable():
                for task, dataset in self._pairs(tasks):
                    if not task.done():
                        task.cancel()
                        self._set(dataset, "failed", ABANDONED)
                return False
            if at_once:
                await self._refuse_queued(approves=False)
        return True

    async def _announce_ready(self, limits: SourcingLimits, short: list[str] | None = None) -> None:
        state = self.state
        state.ready = True
        servable = [dataset.record for dataset in state.datasets if dataset.status == "servable"]
        detail = "approved below ready.min_fraction" if short else ""
        if state.pass_stage == "sourcing":  # a run without the staged gate: ready ends the sourcing pass
            self._found(self._sourced())
        extra = render_ready(state.buffer_id or "", limits.service_url, servable, short or [], state.min_fraction)
        await self._stage("serving", detail, extra=extra)

    def _slots(self, limits: SourcingLimits) -> StageSlots:
        """The stage slots of a round or a rebuild. A run that began before buffer-api counted the jobs on a
        host counts them by source itself."""
        if workflow.patched("host-slots"):
            return StageSlots(limits.parallel, 0)
        return StageSlots(limits.parallel, limits.per_source if workflow.patched("m-sources") else 0)

    async def _source(self, dataset: DatasetStatus, slots: StageSlots) -> None:
        """Binding → (drop) → stage job → register; the dataset's status records the outcome. An activity that
        gives up fails this dataset alone, never the round."""
        try:
            await self._source_steps(dataset, slots)
        except BudgetRefused as error:
            if str(error) == PAUSED:  # the round stops once nothing runs; the dataset is not at fault
                self._set(dataset, "pending", PAUSED)
                return
            await self._fail(dataset, str(error))
        except ActivityError as error:
            if dataset.status == "servable":  # only the "servable" comment failed; the volumes are registered
                workflow.logger.warning("issue #%d: %s: %s", self.state.issue, dataset.record, error_message(error))
                return
            if (dataset.status == "dropped" or _abandoned(dataset)) and workflow.patched("c-cache"):
                return  # a cancel that landed inside an activity: the drop or abandon already says why
            await self._fail(dataset, error_message(error))

    async def _source_steps(self, dataset: DatasetStatus, slots: StageSlots) -> None:
        if workflow.patched("c-cache"):
            return await self._source_cached(dataset, slots)
        state = self.state
        assert state.round_id and state.pins and state.buffer_id
        round_id, record = state.round_id, dataset.record
        binding = await self._act("read_binding", round_id, record, seconds=300, result_type=BindingInfo)
        if not binding.found:
            workflow.deprecate_patch("e-prep")  # a preparation request prepares it; the buffer never waits on mia-data
            return await self._fail(dataset, NOT_PREPARED)
        dataset.artifact = binding.artifact
        if binding.refused and workflow.patched("l-assess"):
            return await self._fail(dataset, REFUSED_ARTIFACT.format(artifact=binding.artifact, why=binding.refused))
        if binding.manual:
            await self._await_drop(dataset)
        async with slots.take([]):
            dataset.status = "staging"
            if not binding.staged:  # else the registry holds this binding's pyramid from an earlier round: reuse it
                workspace = await self._act(
                    "prepare_stage", state.issue, round_id, record, seconds=300, result_type=str
                )
                job, _ = await self._job(record, workspace, binding.hosts, dataset.voxel_size_nm)
                if job.state not in ("DONE", "EXIT"):
                    return await self._fail(dataset, f"stage job {job.job_id} ended in state {job.state}")
                if job.state == "EXIT" and job.exit_code not in (0, None):
                    return await self._fail(dataset, f"stage job {job.job_id} exited with code {job.exit_code}")
            staged = await self._act("read_stage", round_id, record, seconds=300, result_type=StageResult)
        if not staged.ok:
            why = "; ".join(staged.errors) or "no errors reported"
            if staged.host_not_allowed:
                why += f" (host not allowed: {staged.host_not_allowed})"
            return await self._fail(dataset, f"stage failed: {why}")
        registered = await self._act(
            "register_dataset", round_id, record, state.buffer_id, seconds=300, result_type=RegisterResult
        )
        if not registered.registered:
            refused = "; ".join(f"{volume}: {why}" for volume, why in registered.refused.items())
            return await self._fail(dataset, f"buffer-api refused every volume: {refused or 'none staged'}")
        dataset.status, dataset.volumes, dataset.reason = "servable", len(registered.registered), ""
        reused = " The pyramid was staged earlier for this binding and reused." if binding.staged else ""
        await self._comment(
            f"`{record}` is servable: {dataset.volumes} volume(s) registered with buffer `{state.buffer_id}`."
            f"{reused}{registered.short}",
            f"dataset {round_id} {record} servable",
            dataset.jobs,
        )

    async def _source_cached(self, dataset: DatasetStatus, slots: StageSlots) -> None:
        """`c-cache`: binding → (drop) → the record's raw-cache lock → quota wait → stage → register → release.
        The lock is held until the volumes are registered, so a second buffer of the same record waits and then
        reuses the pyramid the first one staged. The stage job is online with the raw cache read-write: its readers
        take from the source what the planned crops touch. A record whose files a person dropped is staged
        offline from the cache."""
        state = self.state
        assert state.round_id and state.pins and state.buffer_id
        round_id, record = state.round_id, dataset.record
        binding = await self._act("read_binding", round_id, record, seconds=300, result_type=BindingInfo)
        if not binding.found:
            workflow.deprecate_patch("e-prep")  # a preparation request prepares it; the buffer never waits on mia-data
            return await self._fail(dataset, NOT_PREPARED)
        dataset.artifact = binding.artifact
        if binding.refused and workflow.patched("l-assess"):  # revoked: never reused, never served again
            return await self._fail(dataset, REFUSED_ARTIFACT.format(artifact=binding.artifact, why=binding.refused))
        if binding.manual and not dataset.rebuilds:  # a rebuild found the dropped files in the raw cache
            await self._await_drop(dataset, mark=True)
            self._set(dataset, "pending")  # no longer waiting on a human: not dropped at the timeout, nor abandoned
        if binding.staged and not dataset.rebuilds:  # the registry holds this binding's pyramid: reuse it
            if workflow.patched("reuse-lock"):  # under the record's lock, which the keeper takes to evict it
                return await self._source_slot_first(dataset, slots, binding, reuse=True)
            return await self._reuse(dataset, slots, " The pyramid was staged earlier for this binding and reused.")
        if workflow.patched("slot-lock"):  # one answer per run: a run that sourced without it keeps the order below
            return await self._source_slot_first(dataset, slots, binding)
        owner = f"mia-buffers {round_id} {record}"
        lock = ["raw", record, owner]
        # ponytail: between a take and the next await_job poll the lock is not heartbeated (prepare + submit retries
        # could outlast lock_ttl_s); it is re-taken after each slot wait and after a quota block. A heartbeat in
        # submit is the upgrade.
        holder = await self._lock(dataset, owner)
        try:
            while True:
                try:
                    return await self._source_locked(dataset, slots, owner, holder)
                except LockChanged as changed:  # another owner had the cache meanwhile: look at it again
                    holder = changed.holder
        finally:
            await self._release(lock)

    async def _source_locked(self, dataset: DatasetStatus, slots: StageSlots, owner: str, holder: str) -> None:
        """Under the record's lock: re-read the binding (`holder` may have staged it meanwhile), wait while the raw
        cache is over its quota (holding no stage slot), take a stage slot, stage, register. After a wait for the
        slot the quota is asked again (other jobs ran meanwhile; over: back to waiting, without the slot).
        LockChanged from a re-take means: decide again."""
        state = self.state
        assert state.round_id and state.buffer_id
        round_id, record = state.round_id, dataset.record
        binding = await self._act("read_binding", round_id, record, seconds=300, result_type=BindingInfo)
        if binding.staged and not dataset.rebuilds:  # the lock's previous holder staged it while we waited
            built = f" The pyramid was staged by {holder} while this buffer waited and reused." if holder else ""
            return await self._reuse(
                dataset, slots, built or " The pyramid was staged earlier for this binding and reused."
            )
        if dataset.rebuilds:  # d-lifecycle: another buffer of this artifact may have rebuilt it while we waited
            missing = await self._act("missing_records", state.buffer_id, seconds=300, result_type=list[str])
            if record not in missing:
                again = f" The pyramid was rebuilt by {holder} while this buffer waited and reused." if holder else ""
                return await self._reuse(dataset, slots, again or " The pyramid is back on disk and reused.")
        online = not binding.manual  # files a person dropped are read from the cache alone, and add nothing to it
        if not online and dataset.rebuilds:  # they exist nowhere else: gone from the cache, they cannot be staged
            if not await self._act("raw_ready", round_id, record, seconds=300, result_type=bool):
                return await self._fail(dataset, RAW_GONE)
        while True:
            if online and not await self._quota(dataset, owner):
                return  # dropped
            sources = binding.sources if online else []  # a job that reads the cache alone crowds no source
            waited = slots.busy(sources)
            async with slots.take(sources):
                await self._retake(dataset, owner)  # refreshed after the wait for a stage slot
                if online and waited:
                    quota = await self._act("check_quota", round_id, record, result_type=QuotaCheck)
                    if not quota.ok:
                        continue
                staged = await self._stage_job(dataset, binding, owner, online)
                if staged is None:
                    return
            break
        await self._register(dataset, staged, "")

    async def _stage_job(
        self, dataset: DatasetStatus, binding: BindingInfo, owner: str, online: bool
    ) -> StageResult | None:
        """Run the record's stage job under its lock, in a stage slot. None: the job failed, and the dataset says
        why."""
        state = self.state
        assert state.round_id
        round_id, record = state.round_id, dataset.record
        self._set(dataset, "staging")
        rebuild = [dataset.rebuilds] if dataset.rebuilds else []  # a rebuild's own workspace, job, build dir
        workspace = await self._act(
            "prepare_stage", state.issue, round_id, record, *rebuild, seconds=300, result_type=str
        )
        job, staged = await self._job(
            record,
            workspace,
            binding.hosts if online else [],
            dataset.voxel_size_nm,
            cache_writable=online,
            lock=["raw", record, owner],
            rebuild=dataset.rebuilds,
            report=True,
        )
        if staged is None:
            await self._fail(dataset, f"stage job {job.job_id} ended in state {job.state}")
            return None
        if job.state == "EXIT" and job.exit_code not in (0, None):  # the harness's reasons are in stage.json
            errors = "; ".join(staged.errors) or "no errors in stage.json"
            await self._fail(dataset, f"stage job {job.job_id} exited with code {job.exit_code}: {errors}")
            return None
        return staged

    async def _source_slot_first(
        self, dataset: DatasetStatus, slots: StageSlots, binding: BindingInfo, reuse: bool = False
    ) -> None:
        """`slot-lock`: quota wait → stage slot → the record's raw-cache lock → stage → register → release. The
        dataset holds nothing while it waits: the lock is tried once with the slot in hand, and a lock another
        owner holds gives the slot back until the next try. So no slot idles behind a lock, and no lock lapses
        behind a slot.

        `host-slots`: the stage job's reservation, which takes its slot on each host it is given, is asked for
        last and once. A job told to wait gives back the lock and the stage slot, and the dataset starts over
        when a look finds room (`_room`).

        `reuse` (`reuse-lock`): the registry holds the binding's pyramid. It is registered under the same lock,
        which the keeper takes before it evicts one, so no pyramid is deleted between the look and its
        reference. A reuse reads no source and adds nothing to the raw cache: it waits for no quota and takes
        a slot of no source. A pyramid evicted before the lock was taken is staged as any other."""
        state = self.state
        assert state.round_id
        record, owner = dataset.record, f"mia-buffers {state.round_id} {dataset.record}"
        limits = await self._limits()
        online = not binding.manual  # files a person dropped are read from the cache alone, and add nothing to it
        sources = binding.sources if online else []  # a job that reads the cache alone crowds no source
        holder, tries = "", 0
        late_quota = False  # after a lock wait the quota is asked with the lock in hand: a try costs one activity
        slotted = workflow.patched("host-slots")
        while True:
            if slotted and not reuse and not await self._room(dataset, binding.hosts if online else []):
                return  # dropped
            if online and not reuse and not late_quota and not await self._quota(dataset, owner, locked=False):
                return  # dropped
            wanted = [] if reuse else sources
            waited = slots.busy(wanted)
            ended = ""  # how a try that got the lock ended (`_stage_held`)
            try:
                async with slots.take(wanted):
                    # ponytail: a pyramid another owner staged meanwhile is found only once this dataset's slot
                    # comes up; a binding re-read before the slot wait is the upgrade
                    lock = ("take_lock", "raw", record, owner, limits.lock_ttl_s)
                    taken = await self._act(*lock, result_type=LockTaken)
                    if taken.ok:
                        self.held.add(owner)
                        try:
                            # ponytail: between this take and the job's first await_job poll the lock is not
                            # heartbeated (prepare, a budget wait and submit retries could outlast lock_ttl_s); a
                            # heartbeat in submit is the upgrade
                            ask_quota = online and (waited or late_quota)
                            ended = await self._stage_held(dataset, owner, holder, ask_quota, reuse)
                        finally:
                            await self._release(["raw", record, owner])
            except SlotWait as full:  # the stage job was told to wait for a slot: nothing is in hand by now
                self.full_under.setdefault(record, set()).add(full.name)
                self._set(dataset, "waiting-slot", str(full))  # over again once a look finds room (`_room`)
                continue
            if ended == "done":
                return
            if ended in ("full", "gone"):  # the raw cache filled up, or the pyramid is gone: wait for room, stage
                late_quota = reuse = False
                continue
            if ended == "lost":  # what is on disk is looked at again as a reuse, no sooner than a lock waiter's try
                reuse = True
                self._set(dataset, "waiting-lock", "the record's lock lapsed before the volumes were registered")
            else:
                holder = taken.holder
                self._set(dataset, "waiting-lock", f"raw cache held by {holder}")
            await self._poll_wait(limits, tries)  # ponytail: as _lock, a wake-up from the releasing worker
            tries += 1
            late_quota = True

    async def _stage_held(
        self, dataset: DatasetStatus, owner: str, holder: str, ask_quota: bool, reuse: bool = False
    ) -> Literal["done", "full", "gone", "lost"]:
        """With a stage slot and the record's lock in hand: read the binding again (`holder`, the lock's last
        other owner seen, may have staged it), then register the pyramid on disk or stage one and register it.
        `full`: `ask_quota` found the raw cache over its quota. `gone`: the pyramid a `reuse` came for is no
        longer there. Nothing was done in either. `lost`: the lock was not this round's when the volumes were
        registered. SlotWait: the stage job was told to wait for a slot, and nothing was done."""
        state = self.state
        assert state.round_id and state.buffer_id
        round_id, record = state.round_id, dataset.record
        binding = await self._act("read_binding", round_id, record, seconds=300, result_type=BindingInfo)
        reused = ""
        if binding.staged and not dataset.rebuilds:
            built = f" The pyramid was staged by {holder} while this buffer waited and reused." if holder else ""
            reused = built or " The pyramid was staged earlier for this binding and reused."
        elif dataset.rebuilds:  # another buffer of this artifact may have rebuilt it while we waited
            missing = await self._act("missing_records", state.buffer_id, seconds=300, result_type=list[str])
            if record not in missing:
                again = f" The pyramid was rebuilt by {holder} while this buffer waited and reused." if holder else ""
                reused = again or " The pyramid is back on disk and reused."
        if reuse and not reused:
            return "gone"  # the keeper evicted it since the round's first look
        if reused:
            self._set(dataset, "staging")
            staged: StageResult | None = await self._act(
                "read_stage",
                round_id,
                record,
                *([dataset.rebuilds] if dataset.rebuilds else []),
                seconds=300,
                result_type=StageResult,
            )
        else:
            online = not binding.manual
            if not online and dataset.rebuilds:  # dropped files exist nowhere else: gone from the cache, no stage
                if not await self._act("raw_ready", round_id, record, seconds=300, result_type=bool):
                    await self._fail(dataset, RAW_GONE)
                    return "done"
            if ask_quota and not (await self._act("check_quota", round_id, record, result_type=QuotaCheck)).ok:
                return "full"
            staged = await self._stage_job(dataset, binding, owner, online)
        if staged is not None and not await self._register(dataset, staged, reused, ["raw", record, owner]):
            return "lost"
        return "done"

    async def _reuse(self, dataset: DatasetStatus, slots: StageSlots, reused: str) -> None:
        """A pyramid staged from this very binding is on disk: re-read its report and register it, no job."""
        assert self.state.round_id
        async with slots.take([]):
            self._set(dataset, "staging")
            staged = await self._act(
                "read_stage",
                self.state.round_id,
                dataset.record,
                *([dataset.rebuilds] if dataset.rebuilds else []),
                seconds=300,
                result_type=StageResult,
            )
        await self._register(dataset, staged, reused)

    async def _register(
        self, dataset: DatasetStatus, staged: StageResult, reused: str, lock: list[str] | None = None
    ) -> bool:
        """Register a staged pyramid's volumes with the buffer and say so; a failed stage or a refusal fails it.
        `lock`: the record's lock the caller holds, which the registration renews. False: it was no longer the
        caller's, and nothing is settled."""
        state = self.state
        assert state.round_id and state.buffer_id
        round_id, record = state.round_id, dataset.record
        if not staged.ok:
            why = "; ".join(staged.errors) or "no errors reported"
            if staged.host_not_allowed:
                why += f" (host not allowed: {staged.host_not_allowed})"
            await self._fail(dataset, f"stage failed: {why}")
            return True
        registered = await self._act(
            "register_dataset",
            round_id,
            record,
            state.buffer_id,
            *([lock] if lock else []),
            seconds=300,
            result_type=RegisterResult,
        )
        if registered.lost:
            return False
        if not registered.registered:
            refused = "; ".join(f"{volume}: {why}" for volume, why in registered.refused.items())
            await self._fail(dataset, f"buffer-api refused every volume: {refused or 'none staged'}")
            return True
        dataset.volumes = len(registered.registered)
        self._set(dataset, "servable")
        await self._comment(
            f"`{record}` is servable: {dataset.volumes} volume(s) registered with buffer `{state.buffer_id}`."
            f"{reused}{registered.short}",
            f"dataset {round_id} {record} servable",
            dataset.jobs,
        )
        return True

    async def _lock(self, dataset: DatasetStatus, owner: str) -> str:
        """Take the record's raw-cache lock, waiting while another owner holds it; a re-take by the same owner
        succeeds at once and refreshes it. Returns the last other holder seen ("" when it was free)."""
        limits = await self._limits()
        holder, tries = "", 0
        while not (
            taken := await self._act(
                "take_lock", "raw", dataset.record, owner, limits.lock_ttl_s, result_type=LockTaken
            )
        ).ok:
            holder = taken.holder
            self._set(dataset, "waiting-lock", f"raw cache held by {holder}")
            # ponytail: ~10 history events per try, backing off to one try per 30 min (~20 events an hour per
            # waiter); 100 datasets waiting a day fill the 51,200-event history. Upgrade: a wake-up signal from the
            # releasing worker, or continue-as-new during sourcing.
            await self._poll_wait(limits, tries)
            tries += 1
        self.held.add(owner)
        if holder:  # our own lock is not "held by" anyone on the page
            self._set(dataset, "pending")
        return holder

    async def _retake(self, dataset: DatasetStatus, owner: str) -> None:
        """Take the record's lock again after a wait (a slot, a quota block). LockChanged when another owner held
        it meanwhile: it may have staged the binding or the keeper evicted the cache, so the caller decides again."""
        if holder := await self._lock(dataset, owner):
            raise LockChanged(holder)

    async def _release(self, lock: list[str]) -> None:
        """Release a lock _lock took, if this run still holds it. A failed release is logged (a lock left behind
        lapses after its TTL); a cancel that lands in it is re-raised after one more try, so a dropped or abandoned
        dataset stops instead of polling on."""
        if lock[2] not in self.held:
            return
        self.held.discard(lock[2])
        try:
            await self._act("release_lock", *lock, budget=timedelta(minutes=30), cleanup=True)
        except ActivityError as error:
            if isinstance(error.cause, CancelledError):
                try:  # the cancel is delivered: this try runs, and the next round need not wait out the TTL
                    await self._act("release_lock", *lock, budget=timedelta(minutes=30), cleanup=True)
                except ActivityError:
                    pass
                raise
            workflow.logger.warning("issue #%d: could not release %s: %s", self.state.issue, lock, error_message(error))

    async def _quota(self, dataset: DatasetStatus, owner: str, locked: bool = True) -> bool:
        """Wait while the raw cache is over its quota (`blocked` meanwhile, said once on the timeline). `locked`:
        the caller holds the record's lock, which is released while blocked and taken again after. False: the
        dataset was dropped (the round's day limit had fired, so the block dropped it) or abandoned while blocked."""
        state = self.state
        assert state.round_id
        limits = await self._limits()
        said, tries = False, 0
        while not (quota := await self._act("check_quota", state.round_id, dataset.record, result_type=QuotaCheck)).ok:
            if self.timed_out:  # _drop_waiting has run: nothing would drop this one later
                await self._drop(dataset, f"still blocked after {state.timeout_days:g} days")
                return False
            self._set(dataset, "blocked", f"raw cache over its quota by {quota.over_by} bytes")
            await self._release(["raw", dataset.record, owner])
            if dataset.status == "dropped" or _abandoned(dataset):  # cancelled meanwhile
                return False
            if not said:
                await self._comment(
                    f"`{dataset.record}` is blocked: {dataset.reason}. It is staged once the keeper frees space or "
                    "the quota is raised.",
                    f"dataset {state.round_id} {dataset.record} blocked",
                )
                said = True
            # ponytail: as _lock, backing off to one try per 30 min; a wake-up from the keeper is the upgrade
            await self._poll_wait(limits, tries)
            tries += 1
        if not locked:
            if dataset.status == "blocked":
                self._set(dataset, "pending")
        elif owner not in self.held:
            self._set(dataset, "pending")
            await self._retake(dataset, owner)
        return True

    async def _drop(self, dataset: DatasetStatus, reason: str, why: str = "") -> None:
        """Take the dataset out of the plan and the ready denominator; say so and re-post the plan. `why`: the
        wait it is dropped from, which is what a row that holds no text says."""
        state = self.state
        assert state.round_id
        self._set(dataset, "dropped", reason, why=why)
        await self._comment(
            f"`{dataset.record}` dropped from the plan: {reason}", f"dataset {state.round_id} {dataset.record} dropped"
        )
        await self._repost_plan()

    async def _drop_waiting(self, tasks: list[asyncio.Task], reason: str) -> None:
        """At the timeout: cancel the datasets still waiting on a human or mia-data and drop them; `reason` may
        name `{status}`. One plan re-post for all of them."""
        state = self.state
        assert state.round_id
        dropped = {}
        for task, dataset in zip(tasks, state.datasets, strict=True):
            # one that ever waited for a host or a retry is spared, whatever it waits for now (`_set`)
            if not task.done() and dataset.status in WAITING and not dataset.spared:
                task.cancel()
                dropped[dataset.record] = reason.format(status=dataset.status)
                self._set(dataset, "dropped", dropped[dataset.record], why=dataset.status)
        if not dropped:
            return
        await self._say_dropped(dropped)
        await self._repost_plan()

    async def _say_dropped(self, dropped: dict[str, str]) -> None:
        """Say which datasets were dropped from the plan, each with its reason: an entry each, or in a round
        that works in steps one entry for those dropped together."""
        state = self.state
        if len(dropped) == 1 or not state.steps:
            for record, why in dropped.items():
                await self._comment(
                    f"`{record}` dropped from the plan: {why}", f"dataset {state.round_id} {record} dropped"
                )
            return
        named = "; ".join(f"`{record}`: {why}" for record, why in list(dropped.items())[:NAMED_DROPS])
        more = f"; and {len(dropped) - NAMED_DROPS} more" if len(dropped) > NAMED_DROPS else ""
        count = sum(dataset.status == "dropped" for dataset in state.datasets)
        await self._comment(
            f"{len(dropped)} datasets dropped from the plan: {named}{more}", f"dropped {state.round_id} {count}"
        )

    async def _await_drop(self, dataset: DatasetStatus, mark: bool = False) -> None:
        """Ask for the files and wait for the `dropped` signal (*Files are in place*) until the drop verifies. `mark` (c-cache):
        the raw asset row says `waiting-drop` first."""
        state = self.state
        assert state.round_id
        self._set(dataset, "waiting-drop")
        if mark:
            await self._act("mark_asset", "raw", dataset.record, {"state": "waiting-drop"})
        await self._act("comment_drop", state.issue, state.round_id, dataset.record, [], seconds=300)
        while True:
            await workflow.wait_condition(lambda: dataset.record in self.drops)
            self.drops.discard(dataset.record)
            result = await self._act(
                "verify_drop", state.round_id, dataset.record, seconds=1800, result_type=DropResult
            )
            if result.ok:
                return
            await self._act("comment_drop", state.issue, state.round_id, dataset.record, result.missing, seconds=300)

    async def _fail(self, dataset: DatasetStatus, reason: str) -> None:
        state = self.state
        self._set(dataset, "failed", reason)
        try:
            await self._comment(
                f"`{dataset.record}` failed: {reason}",
                failed_marker(state.round_id or "", dataset.record, dataset.attempts),
                dataset.jobs,
            )
        except ActivityError as error:  # best effort: the board's row has the reason either way
            workflow.logger.warning(
                "issue #%d: could not post %s's failure: %s", state.issue, dataset.record, error_message(error)
            )

    async def _job(
        self,
        record: str,
        workspace: str,
        hosts: list[str],
        voxel_size_nm: dict[str, float] | None,
        cache_writable: bool = True,
        lock: list[str] | None = None,
        rebuild: int = 0,
        report: bool = False,
    ) -> tuple[JobDone, StageResult | None]:
        """Submit the stage job (at most once per key) and wait for it on the await queue; the wait keeps `lock`
        ([kind, key, owner]) alive. With `report`, the stage.json of a job that ended DONE or EXIT is read here.
        The job's reservation is closed once, here: with what the report says the job transferred (a failed
        report's count included), and with 0 when there is none (no `report`, a job that ended otherwise, a
        cancel, an activity error). A transfer nobody reported is not counted."""
        state = self.state
        assert state.round_id and state.pins
        args = StageJobArgs(
            workspace,
            state.round_id,
            state.pins,
            record,
            list(hosts),
            list(state.levels),
            state.patch,
            voxel_size_nm=dict(voxel_size_nm) if voxel_size_nm else None,
            cache_writable=cache_writable,
            rebuild=rebuild,
        )
        key = job_key(state.issue, state.round_id, record, rebuild)
        budgeted = await self._charge(key, "stage", args.hosts, workspace)
        staged: StageResult | None = None
        try:
            job_id = await self._act("submit", key, args, seconds=600, result_type=str, beats=True)
            self._ran(workspace, record)
            done = await self._await_job(job_id, workspace, (await self._limits()).walltime_min, lock)
            if report and done.state in ("DONE", "EXIT"):
                staged = await self._act(
                    "read_stage",
                    state.round_id,
                    record,
                    *([rebuild] if rebuild else []),
                    seconds=300,
                    result_type=StageResult,
                )
        except (ActivityError, asyncio.CancelledError):
            if budgeted:
                await self._settle(key)
            raise
        if budgeted:
            await self._settle(key, staged.bytes_fetched if staged else 0)
        return done, staged

    async def _charge(self, key: str, kind: str, hosts: list[str], workspace: str) -> bool:
        """Before a job: the pause switch, then the root budget (spec autonomous-gates §8) and, in a run with
        `host-slots`, the job's slot on each of `hosts`. BudgetRefused ends this dataset with the reason. Returns
        whether the job was reserved (a history without `l-budget` is not).

        `host-slots`: the reservation is asked for once. SlotWait when it is told to wait, for a host or for the
        root's jobs at once: nothing was reserved, and no dataset of the round asks under that name until a look
        finds room."""
        if not workflow.patched("l-budget"):
            return False
        assert self.state.pins
        if workflow.patched("host-slots"):
            if await self._act("paused", result_type=bool):
                self.paused_round = True
                raise BudgetRefused(PAUSED)
            asked = ("reserve", self.state.pins.root, key, kind, 0.0, hosts, workspace)
            reservation = await self._act(*asked, result_type=Reservation)
            if reservation.ok:
                return True
            if not reservation.wait:
                raise BudgetRefused(f"root budget: {reservation.reason}")
            self.room[reservation.host] = 0
            self._watch_room()
            raise SlotWait(reservation.reason, reservation.host)
        tries = 0
        while True:
            if await self._act("paused", result_type=bool):
                self.paused_round = True
                raise BudgetRefused(PAUSED)
            reservation = await self._act("reserve", self.state.pins.root, key, kind, 0.0, result_type=Reservation)
            if reservation.ok:
                return True
            if not reservation.wait:
                raise BudgetRefused(f"root budget: {reservation.reason}")
            await workflow.sleep(_backoff((await self._limits()).poll_minutes, tries))  # the concurrency cap paces
            tries += 1

    async def _settle(self, key: str, fetched_bytes: int = 0) -> None:
        """Close the job's reservation; an accounting write that fails is logged, never the dataset's end."""
        assert self.state.pins
        try:
            await self._act(
                "settle", self.state.pins.root, key, None, fetched_bytes, budget=timedelta(minutes=10), cleanup=True
            )
        except ActivityError as error:
            workflow.logger.warning("issue #%d: settle %s failed: %s", self.state.issue, key, error_message(error))

    async def _await_job(
        self, job_id: str, workspace: str, walltime_min: int, lock: list[str] | None = None
    ) -> JobDone:
        """Wait for a job on the await queue (a worker restart reattaches to it), heartbeating `lock` if given."""
        walltime = timedelta(minutes=walltime_min)
        try:
            return await workflow.execute_activity(
                "await_job",
                args=[
                    job_id,
                    workspace,
                    *([lock] if lock else []),
                ],  # the lock is a third argument only when there is one
                result_type=JobDone,
                task_queue=workflow.info().task_queue + "-await",
                start_to_close_timeout=walltime + QUEUE_SLACK,
                schedule_to_close_timeout=walltime + timedelta(hours=24),
                heartbeat_timeout=timedelta(minutes=3),
                retry_policy=RetryPolicy(maximum_interval=RETRY_MAX_INTERVAL),
            )
        except (ActivityError, asyncio.CancelledError) as error:
            if not self.cancelling:
                raise
            # a round being cancelled: the job dies first; the callers then settle its reservation and release
            # its raw lock as they unwind (one writer per raw cache holds until the job is dead)
            self.unwinding.add(asyncio.current_task())
            await self._kill(job_id)
            raise asyncio.CancelledError from error

    # --- a round's steps (`STEPS`; spec buffer-round-history §5) ---------------------------------------

    def _sourced_by(self, dataset: DatasetStatus, slots: StageSlots) -> Coroutine[Any, Any, None]:
        """What works a dataset of the pass: its steps from where its row says it stands, or in a round from
        before `STEPS` the one coroutine that holds where it stands."""
        return self._work(dataset) if self.state.steps else self._source(dataset, slots)

    def _until_day_limit(self) -> float:
        """The seconds until the round's day limit. A round in steps counts it from when it began to source,
        whichever run asks."""
        days = self.state.timeout_days * 86400
        since = _parse_time(self.state.sourcing_since) if self.state.steps else None
        return max(0.0, days - (workflow.now() - since).total_seconds()) if since else days

    def _stage_of(self, dataset: DatasetStatus) -> StageOf:
        """The dataset's stage as the activities that start and finish it name it."""
        state = self.state
        assert state.round_id and state.buffer_id
        return StageOf(
            state.issue,
            state.round_id,
            state.buffer_id,
            state.turns,
            dataset.record,
            dataset.rebuilds,
            dataset.tries,
            dataset.attempts,
            state.retries,
        )

    def _minutes(self) -> int:
        """The whole minutes since the round began to source: the clock a row's `due` is read on, in
        whichever run."""
        since = _parse_time(self.state.sourcing_since) or workflow.now()
        return int((workflow.now() - since).total_seconds() // 60)

    def _due_at(self, dataset: DatasetStatus) -> int:
        """When the dataset asks for its turn again, in seconds of the epoch; 0: at once."""
        since = _parse_time(self.state.sourcing_since) or workflow.now()
        return int(since.timestamp()) + dataset.due * 60 if dataset.due else 0

    def _wait_out(self, dataset: DatasetStatus, cap: str) -> None:
        """A cap that ends the root's work forbids the job of a dataset that has attempts behind it. It does
        not fail: it stays `waiting-retry`, its row names the cap, and it asks again after its next wait
        (spec stage-retries §5.10). A version retries for months, and a root that grew old with one job open
        would fail every dataset that waits."""
        self._leave(dataset)
        dataset.tries += 1
        dataset.due = self._minutes() + retry_minutes(dataset.attempts)
        self._set(dataset, "waiting-retry", told=True)
        self._post(dataset, CAP_WAITS.format(cap=cap, next=dataset.attempts + 1, due=clock(self._due_at(dataset))))
        self._join(dataset)

    def _start_steps(self) -> None:
        """Start what a pass in steps runs beside its datasets' tasks: the two activities that take many
        datasets at once, and the round's wait for a turn."""
        self.broken = ""
        self.pumps = [
            asyncio.create_task(self._pump(self.reading, self._read)),
            asyncio.create_task(self._pump(self.reusing, self._reuse_all)),
            asyncio.create_task(self._turn_forever()),
        ]

    async def _stop_steps(self) -> None:
        """End them, and close the pass's waiting list: the ledger drops the round's wait notes, gives back
        every reservation it gave whose job was never started, and refuses whatever still asks for the list."""
        pumps, self.pumps = self.pumps, []
        for task in pumps:
            task.cancel()
        await asyncio.gather(*pumps, return_exceptions=True)
        self.reading, self.reusing = Batches(READ_AT_ONCE), Batches(REUSED_AT_ONCE)
        self.listed, self.joining, self.leaving, self.refusals = {}, [], [], {}
        await self._close_turns()

    async def _close_turns(self) -> None:
        """Close the round's waiting list, if it has one."""
        state = self.state
        turns, state.turns = state.turns, ""
        if not turns or not state.pins:
            return
        state.generation += 1
        try:
            closed = self._turns_written(turns, [], [], False, True)
            await self._act(*closed, seconds=300, result_type=TurnList, cleanup=True)
        except ActivityError as error:  # the notes lapse, and the repair agent closes a reservation with no job
            workflow.logger.warning("issue #%d: waiting list not closed: %s", state.issue, error_message(error))

    async def _pump(
        self, batches: Batches, ask: Callable[[list[DatasetStatus]], Coroutine[Any, Any, list[Any]]]
    ) -> None:
        """Work the datasets that wait for an activity which takes many at once, one activity after the other."""
        while True:
            await self._batch(batches, await batches.next(), ask)

    async def _batch(
        self,
        batches: Batches,
        datasets: list[DatasetStatus],
        ask: Callable[[list[DatasetStatus]], Coroutine[Any, Any, list[Any]]],
    ) -> None:
        """Ask for `datasets` in one activity and keep what it said of each. One that gave up over several is
        asked again for each by itself, so that it fails the dataset it cannot do and not the others."""
        try:
            answers = await ask(datasets)
        except ActivityError as error:
            if isinstance(error.cause, CancelledError):
                raise
            if len(datasets) == 1:
                batches.answers[datasets[0].record] = error
            else:
                await asyncio.gather(*(self._batch(batches, [dataset], ask) for dataset in datasets))
            return
        for answer in answers:
            batches.answers[answer.record] = answer

    async def _asked(self, batches: Batches, dataset: DatasetStatus) -> Any:
        """What the activity that takes many datasets at once said of this one, once it was asked."""
        batches.queue.append(dataset)
        try:
            await workflow.wait_condition(lambda: dataset.record in batches.answers)
        finally:
            batches.queue[:] = [queued for queued in batches.queue if queued is not dataset]
        answer = batches.answers.pop(dataset.record)
        if isinstance(answer, ActivityError):
            raise answer
        return answer

    async def _read(self, datasets: list[DatasetStatus]) -> list[Bound]:
        state, records = self.state, [dataset.record for dataset in datasets]
        asked: tuple[Any, ...] = (state.issue, state.round_id, state.buffer_id, records, bool(datasets[0].rebuilds))
        if state.retries:  # a failure's entry names the attempt it is
            asked += ({dataset.record: dataset.attempts for dataset in datasets if dataset.attempts},)
        return await self._act("read_bindings", *asked, seconds=1800, result_type=list[Bound], beats=True)

    async def _reuse_all(self, datasets: list[DatasetStatus]) -> list[Reused]:
        # ponytail: one activity at a time registers REUSED_AT_ONCE pyramids, a few seconds each; a pool of
        # thousands that is all on disk takes an hour. Several such activities at once are the upgrade.
        state, records = self.state, [dataset.record for dataset in datasets]
        rebuilds = {dataset.record: dataset.rebuilds for dataset in datasets if dataset.rebuilds}
        asked: tuple[Any, ...] = (state.issue, state.round_id, state.buffer_id, records, rebuilds)
        if state.retries:
            asked += ({dataset.record: dataset.attempts for dataset in datasets if dataset.attempts},)
        return await self._act("reuse_stages", *asked, seconds=1800, result_type=list[Reused], beats=True)

    def _join(self, dataset: DatasetStatus) -> None:
        """The dataset waits for its turn from now on, under its try: one whose job gave up on a host from
        the time of its next attempt."""
        if self.listed.get(dataset.record) != dataset.tries:
            self.listed[dataset.record] = dataset.tries
            waits = (dataset.record, dataset.weight, dataset.tries, dataset.rebuilds)
            self.joining.append(Waiter(*waits, dataset.attempts, self._due_at(dataset)))

    def _leave(self, dataset: DatasetStatus) -> None:
        """The dataset waits for its turn no longer: the ledger is told, unless it never heard of the wait."""
        tries = self.listed.pop(dataset.record, None)
        if tries is None:
            return
        unsent = [waiter for waiter in self.joining if waiter.record == dataset.record and waiter.tries == tries]
        if unsent:
            self.joining.remove(unsent[0])
        else:
            self.leaving.append(Waiter(dataset.record, 0.0, tries, dataset.rebuilds, dataset.attempts))

    async def _turn_forever(self) -> None:
        """Keep the pass's waiting list in the ledger and wait for the turn of its datasets: one activity that
        asks, whatever the number of datasets and however long they wait. A change of the list is written
        under the next generation, and the wait begins again under it: the ledger then refuses whatever still
        asks under the one before."""
        state = self.state
        assert state.pins and state.round_id and state.buffer_id
        root, queue = state.pins.root, workflow.info().task_queue + "-turns"
        whole = True  # the first write of a run names every dataset that waits
        while True:
            await workflow.wait_condition(lambda: bool(self.joining or self.leaving or self.listed))
            if self.joining or self.leaving:
                if not state.turns:
                    state.lists += 1
                    state.turns = f"{state.round_id}-{state.lists}"
                joined, self.joining = self.joining, []
                left, self.leaving = self.leaving, []
                state.generation += 1
                written = self._turns_written(state.turns, joined, left, whole, False)
                # a loop that is told to stop meanwhile stops once the list is written: the round closes it then
                try:
                    answer: TurnList = await self._to_its_answer(self._act(*written, seconds=300, result_type=TurnList))
                except ActivityError as error:
                    if isinstance(error.cause, CancelledError):
                        raise
                    # Nothing gives a turn from here on: each dataset that waits for one fails with this, and
                    # the round ends by its own rules, with what runs left to finish.
                    self.broken = f"the round's waiting list could not be written: {error_message(error)}"
                    workflow.logger.error("issue #%d: %s", state.issue, self.broken)
                    return
                whole = False
                if answer.stale:  # never by this round's doing: the datasets wait in a list of a new name
                    whole = self._relist()
                    continue
            if not self.listed:
                continue
            waiting = [dataset for dataset in state.datasets if self.listed.get(dataset.record) == dataset.tries]
            # What the round holds each dataset to be that it does not hold to wait for a slot: the wait says
            # where that is wrong, so a status follows what its dataset waits for.
            # ponytail: this grows with the datasets a lock or the quota keeps, and is sent with every wait;
            # fine while such waits are few, or few turns are given while the quota blocks. The ledger keeping
            # what the round was told is the upgrade.
            outside = {d.record: d.status for d in waiting if d.step == "wait" and d.status != "waiting-slot"}
            known = [dataset.record for dataset in waiting if dataset.step == "start"]
            await self._unless_handing()
            asked: list[Any] = [root, state.turns, state.generation, state.round_id, state.buffer_id, outside, known]
            if self.loaded:  # by position: the positions in each status, and those that are started
                outside_at: dict[str, list[int]] = {}
                for record, status in outside.items():
                    outside_at.setdefault(status, []).append(self.places[record])
                asked[5:] = [outside_at, [self.places[record] for record in known]]
            if state.retries:  # the wait says a host that rests, and passes over an attempt that is not due
                asked.append(True)
            wait = asyncio.ensure_future(
                workflow.execute_activity(
                    "await_turns" if self.loaded else "await_turn",
                    args=asked,
                    result_type=TurnsAt if self.loaded else Turns,
                    task_queue=queue,
                    start_to_close_timeout=TURN_WAIT,
                    heartbeat_timeout=BEAT_SLACK,
                    retry_policy=RetryPolicy(initial_interval=TURN_AGAIN, backoff_coefficient=1.0),
                )
            )
            changed = asyncio.ensure_future(workflow.wait_condition(lambda: bool(self.joining or self.leaving)))
            # A wait the round no longer listens to is never cancelled: the ledger refuses its next ask, under
            # the generation that follows or once the list is closed, and it ends by itself. A cancel could
            # meet an answer that is already on its way.
            wait.add_done_callback(lambda over: over.cancelled() or over.exception())  # read, never raised
            try:
                await workflow.wait([wait, changed], return_when=asyncio.FIRST_COMPLETED)
            finally:
                changed.cancel()
            if not wait.done():  # the list changed: written, and waited for under its next generation
                continue
            try:
                said = wait.result()
            except ActivityError as error:  # it ran its week, or buffer-api did not answer for long: asked again
                workflow.logger.info("issue #%d: the wait for a turn ended: %s", state.issue, error_message(error))
                continue
            turns = self._turns_named(said)
            if turns.stale:
                whole = self._relist()
                continue
            if isinstance(said, TurnsAt) and said.refused:
                await self._refused(said.refused)
                turns.refused = {}
            self._turns_said(turns)

    async def _refused(self, refused: dict[str, list[int]]) -> None:
        """A cap of the root forbids the jobs of the datasets at these positions, under its reason: they fail,
        and one activity a reason writes each one's row and entry. A cap refuses a whole pool in one answer,
        and Temporal ends a run that has 2,000 activities open: a dataset's own task would say it in one
        each."""
        state = self.state
        for reason, places in refused.items():
            hit = [
                dataset
                for dataset in (state.datasets[at] for at in places)
                if dataset.step == "wait"
                and self.listed.get(dataset.record) == dataset.tries
                and dataset.status not in SETTLED
            ]
            for dataset in hit:  # one with an attempt behind it waits, and asks again after its next wait
                if dataset.attempts:
                    self._wait_out(dataset, reason)
            hit = [dataset for dataset in hit if not dataset.attempts]
            if not hit:
                continue
            why = f"root budget: {reason}"
            asked = (state.issue, state.round_id, state.buffer_id, [dataset.position for dataset in hit], why, False)
            told = True
            try:
                await self._to_its_answer(self._act("fail_positions", *asked, seconds=3600, beats=True))
            except ActivityError as error:
                if isinstance(error.cause, CancelledError):
                    raise
                told = False  # the board gets the rows with the round's next write, and no entry says it
                workflow.logger.warning("issue #%d: refusals not written: %s", state.issue, error_message(error))
            for dataset in hit:
                self._leave(dataset)
                self._set(dataset, "failed", why, told=told)

    def _turns_written(
        self, turns: str, joined: list[Waiter], left: list[Waiter], whole: bool, closed: bool
    ) -> tuple[Any, ...]:
        """The activity that writes the round's waiting list `turns` under the state's generation, with what
        it is given: who joined and who left, each by name and reservation, or in a round that reads its pool
        from its plan by position, try and rebuild, and where its datasets retry by attempt and its time.
        Every parameter is given: the SDK converts by type hint only then."""
        state = self.state
        assert state.pins and state.round_id
        head = (state.pins.root, turns, state.generation, state.issue, state.round_id)
        if self.loaded:
            at = self.places
            placed = [[[at[w.record], w.tries, w.rebuild] for w in waiters] for waiters in (joined, left)]
            if state.retries:
                placed = [
                    [[at[w.record], w.tries, w.rebuild, w.attempt, w.due] for w in joined],
                    [[at[w.record], w.tries, w.rebuild, w.attempt] for w in left],
                ]
            return ("write_turns", *head, *placed, whole, closed)
        gone = [turn_key(state.issue, state.round_id, w.record, w.rebuild, w.tries, w.attempt) for w in left]
        return ("open_turns", *head, joined, gone, whole, closed)

    def _turns_named(self, turns: Turns | TurnsAt) -> Turns:
        """What a wait for a turn came back with, by name: an answer by position names the round's rows. Why
        a wait changed kind is the board's: the round takes the status."""
        if isinstance(turns, Turns):
            return turns
        rows = self.state.datasets
        return Turns(
            [rows[at].record for at in turns.open],
            [rows[at].record for at in turns.closed],
            {rows[at].record: reason for reason, places in turns.refused.items() for at in places},
            {rows[at].record: [status, ""] for status, places in turns.waits.items() for at in places},
            turns.stale,
        )

    def _relist(self) -> bool:
        """The ledger called the round's own list stale: every dataset that waits joins a list of a new name.
        True, for the write that follows is the whole list."""
        workflow.logger.warning("issue #%d: waiting list %s was stale", self.state.issue, self.state.turns)
        self.state.turns, self.listed, self.joining, self.leaving = "", {}, [], []
        for dataset in self.state.datasets:
            if dataset.step == "wait" and dataset.status not in SETTLED:
                self._join(dataset)
        return True

    def _turns_said(self, turns: Turns) -> None:
        """What the wait for a turn came back with: a dataset whose reservation is open is started, one whose
        reservation ended with no job takes its next try, one a cap forbids is refused, and a wait that
        changed kind is the dataset's status (the staged gate opens over a wait for a lock or the quota, never
        over one for a slot). Each dataset's own task does what follows and says it: this loop ends with the
        pass, whatever it is in the middle of."""
        state = self.state
        waiting = {
            dataset.record: dataset
            for dataset in state.datasets
            if dataset.step == "wait" and self.listed.get(dataset.record) == dataset.tries
        }
        for record in turns.open:
            if dataset := waiting.get(record):
                dataset.step = "start"
                self._set(dataset, "staging", told=True)
        for record in turns.closed:
            if dataset := waiting.get(record):
                self._leave(dataset)
                dataset.tries += 1
                self._join(dataset)
        for record, reason in turns.refused.items():
            if record in waiting:
                self.refusals[record] = reason
        for record, (status, reason) in turns.waits.items():
            dataset = waiting.get(record)
            if dataset is not None and dataset.step == "wait" and dataset.status not in SETTLED:
                self._set(dataset, status, reason, told=True)

    async def _work(self, dataset: DatasetStatus) -> None:
        """Work a dataset from where its row says it stands until it is settled: binding → (drop) → its turn →
        stage job → register, or its pyramid on disk registered. Each step is an activity that can run again
        as a whole, and the row is written when it answers. An activity that gives up fails this dataset
        alone. A task that is told to stop while the dataset holds a reservation or a job ends both first."""
        self.working.add(dataset.record)
        try:
            while dataset.status not in SETTLED and await self._step(dataset):
                pass
        except asyncio.CancelledError:
            await self._stopped(dataset)
            raise
        except PassBroken:  # it holds nothing; its row has the words, and the round's last word repeats them
            self._set(dataset, "failed", self.broken)
        except ActivityError as error:
            if isinstance(error.cause, CancelledError):  # the stop landed inside an activity
                await self._stopped(dataset)
            elif dataset.status in SETTLED:
                workflow.logger.warning("issue #%d: %s: %s", self.state.issue, dataset.record, error_message(error))
            else:
                if dataset.step in ("start", "job"):  # the step that gave up left a reservation, a lock or a job
                    await self._give_up(dataset, error_message(error))
                await self._fail(dataset, error_message(error))
        finally:
            self._leave(dataset)
            self.working.discard(dataset.record)
            if dataset.status in SETTLED and not dataset.in_pass:  # else the pass's result links its job first
                dataset.jobs = []

    async def _stopped(self, dataset: DatasetStatus) -> None:
        """The dataset's task was told to stop: by a cancel of the round, or by whoever dropped or abandoned
        the dataset and said so in its row first. What it holds is given up. A task that ends with its run
        (the run hands the round over, or the worker lets go of it) holds what it held."""
        if dataset.step in ("start", "job") and (self.cancelling or dataset.status in SETTLED):
            said = {why: text for text, why in ABANDONS.items()}
            await self._give_up(dataset, said.get(dataset.why, CANCELLED))

    async def _step(self, dataset: DatasetStatus) -> bool:
        """Do what the dataset's row calls for next. False: the round was paused, and the dataset ends as it
        is."""
        state, record = self.state, dataset.record
        assert state.round_id
        if dataset.step == "":
            bound: Bound = await self._asked(self.reading, dataset)
            if bound.kind == "failed":
                self._set(dataset, "failed", bound.reason, told=True)
            elif bound.kind == "drop":
                dataset.step = "drop"
                self._set(dataset, "waiting-drop", told=True)
            else:
                dataset.step = "reuse" if bound.kind == "reuse" else "wait"
        elif dataset.step == "drop":
            await workflow.wait_condition(lambda: record in self.drops)
            await self._unless_handing()  # the drop stays in the queue the next run reads
            self.drops.discard(record)
            drop = await self._act("verify_drop", state.round_id, record, seconds=1800, result_type=DropResult)
            if drop.ok:
                dataset.step = "wait"
                self._set(dataset, "pending", told=True)
            else:
                await self._act("comment_drop", state.issue, state.round_id, record, drop.missing, seconds=300)
        elif dataset.step == "reuse":
            self._set(dataset, "staging", told=True)
            reused: Reused = await self._asked(self.reusing, dataset)
            if reused.status == "servable":
                dataset.volumes = reused.volumes
                self._set(dataset, "servable", told=True)
            elif reused.status == "failed":
                self._set(dataset, "failed", reused.reason, told=True)
            elif reused.status == "gone":  # the keeper evicted it since the binding was read: it is staged
                dataset.step = "wait"
                self._set(dataset, "pending", told=True)
            else:  # another owner holds the record's lock: asked again at the pass's next tick
                self._set(dataset, "waiting-lock", reused.reason, told=True)
                await self._poll_wait(await self._limits(), 0)
        elif dataset.step == "wait":
            if self.paused_round:
                self._set(dataset, "pending", PAUSED)
                return False
            # The day limit has dropped the datasets that waited, and nothing would drop this one. One that
            # waits for a lock is spared as it was then: another buffer stages under that lock. So is one that
            # ever waited for a host or a retry.
            if self.timed_out and dataset.status != "waiting-lock" and not dataset.spared:
                waited = dataset.status if dataset.status in WAITING else "waiting-slot"
                await self._drop(dataset, f"still {waited} after {state.timeout_days:g} days", waited)
                return True
            if self.broken:
                raise PassBroken
            self._join(dataset)  # its status is what it last waited for, until the wait for its turn says more
            await workflow.wait_condition(
                lambda: (
                    dataset.step != "wait"
                    or dataset.status in SETTLED
                    or self.paused_round
                    or record in self.refusals
                    # told what it waits for after the day limit
                    or (self.timed_out and dataset.status in WAITING and not dataset.spared)
                    or bool(self.broken)
                )
            )
            if self.broken and dataset.step == "wait" and dataset.status not in SETTLED:
                raise PassBroken
            if (refused := self.refusals.pop(record, None)) is not None:
                if dataset.attempts:
                    self._wait_out(dataset, refused)
                else:
                    self._leave(dataset)
                    await self._fail(dataset, f"root budget: {refused}")
        elif dataset.step == "start":
            await self._to_its_answer(self._start(dataset))
        else:
            try:
                done: JobDone | None = await self._watch(dataset)
                error = ""
            except ActivityError as failed:  # the wait gave up, or the record's lock was lost: the dataset fails
                if isinstance(failed.cause, CancelledError):
                    raise
                done, error = None, error_message(failed)
            await self._to_its_answer(self._end_stage(dataset, done, error))
        return True

    async def _to_its_answer(self, call: Coroutine[Any, Any, Any]) -> Any:
        """Run a step whose answer says what the round holds. A task that is told to stop meanwhile stops
        once the step has answered, so that what it holds is known."""
        step = asyncio.ensure_future(call)
        try:
            return await asyncio.shield(step)
        except asyncio.CancelledError:
            await workflow.wait([step])
            raise

    async def _start(self, dataset: DatasetStatus) -> None:
        """Start the stage job of a dataset that holds its reservation. Its row then says that the job runs,
        or what kept it, with nothing in hand: it waits again under its next try, has its pyramid on disk
        registered, or has failed."""
        self._set(dataset, "staging", told=True)
        try:
            started = await self._act(
                "start_stage", self._stage_of(dataset), seconds=600, result_type=Started, beats=True
            )
        except ActivityError as error:  # no job of it may run on, and its reservation is given back
            return await self._end_stage(dataset, None, error_message(error))
        if started.job_id:
            self.listed.pop(dataset.record, None)  # its reservation is its job's from here on
            dataset.step, dataset.job_id, dataset.due = "job", started.job_id, 0
            return self._ran(started.workspace, dataset.record)
        if started.kept == "gone":  # the ledger may hold it still, closed
            self._leave(dataset)
        else:
            self.listed.pop(dataset.record, None)  # it was given back, and no list holds it
        dataset.tries += 1
        if started.kept == "failed":  # it holds nothing, so its row names no step
            dataset.step = ""
            return self._set(dataset, "failed", started.reason, told=True, why=started.why)
        if started.kept == "paused":  # the round stops once nothing runs, and no dataset is at fault
            self.paused_round = True
        dataset.step = "reuse" if started.kept == "reuse" else "wait"
        status = {"lock": "waiting-lock", "quota": "blocked", "reuse": "staging"}.get(started.kept, "pending")
        self._set(dataset, status, started.reason, told=True)

    async def _watch(self, dataset: DatasetStatus) -> JobDone:
        """Wait for the dataset's job on the await queue; the wait renews the record's lock. A run that takes
        the round over waits for the same job by its id, and has begun to before it read the pool (`_load`)."""
        if (begun := self.watches.pop(dataset.record, None)) is not None:
            return await begun
        # also while the run hands its round over: the handover waits for the starts in flight, and until the
        # next run watches the job nothing else renews the record's lock
        return await self._watching(dataset, await self._limits())

    def _watching(self, dataset: DatasetStatus, limits: SourcingLimits) -> asyncio.Future[JobDone]:
        """Begin the wait for the dataset's job, now: one activity, however long the job runs."""
        state = self.state
        assert state.round_id
        walltime = timedelta(minutes=limits.walltime_min)
        return workflow.start_activity(
            "await_job",
            args=[
                dataset.job_id,
                dataset.jobs[-1],
                ["raw", dataset.record, lock_owner(state.round_id, dataset.record)],
            ],
            result_type=JobDone,
            task_queue=workflow.info().task_queue + "-await",
            start_to_close_timeout=walltime + QUEUE_SLACK,
            schedule_to_close_timeout=walltime + timedelta(hours=24),
            heartbeat_timeout=BEAT_SLACK,
            retry_policy=RetryPolicy(maximum_interval=RETRY_MAX_INTERVAL),
        )

    async def _end_stage(self, dataset: DatasetStatus, done: JobDone | None, error: str = "") -> None:
        """End the dataset's stage: its job ended (`done`), or its start or the wait for its job failed with
        `error`. The activity settles the reservation, registers the volumes under the record's lock and
        releases it; the row then says what the dataset is."""
        ended = (done.state, done.exit_code) if done else ("", None)
        finished: Finished = await self._act(
            "finish_stage",
            self._stage_of(dataset),
            dataset.job_id,
            *ended,
            error,
            False,
            seconds=900,
            result_type=Finished,
            beats=True,
        )
        dataset.job_id = ""
        if finished.status == "lost":  # the lock lapsed before the volumes were registered: what is on disk is
            dataset.step = "reuse"  # registered as a pyramid that is there
            return
        if finished.status == "waiting-retry":
            # Its job gave up on a host: the dataset holds nothing, and joins the waiting list under its next
            # attempt, from that attempt's time. The attempt's own entry links its job, so no pass does.
            dataset.attempts += 1
            dataset.due = self._minutes() + retry_minutes(dataset.attempts)
            dataset.step, dataset.tries, dataset.jobs, dataset.in_pass = "wait", 0, [], False
            return self._set(dataset, "waiting-retry", told=True)
        dataset.step = ""
        if finished.status == "servable":
            dataset.volumes = finished.volumes
        self._set(dataset, finished.status, finished.reason, told=True)

    async def _give_up(self, dataset: DatasetStatus, why: str) -> None:
        """A dataset that holds a reservation or a job gives both up: the job is killed, the reservation closed
        and the record's lock released. Nothing is said: whoever stopped it has."""
        ending = (self._stage_of(dataset), dataset.job_id, "", None, why, True)
        try:
            await self._act(
                "finish_stage",
                *ending,
                seconds=900,
                budget=timedelta(minutes=30),
                result_type=Finished,
                cleanup=True,
                beats=True,
            )
        except ActivityError as error:  # the round's last word names it; the lock lapses by itself
            self.unkilled.append(f"{dataset.job_id or dataset.record}: {error_message(error)}")
            workflow.logger.warning(
                "issue #%d: %s not ended: %s", self.state.issue, dataset.record, error_message(error)
            )
        dataset.step, dataset.job_id = "", ""


@workflow.defn(name="MiaPrep")
class MiaPrep:
    """One preparation request: each `go` hands the records it names to mia-data and follows them in the
    registry to `done` (each prepared or shelved) or `stopped`. One round at a time. A request
    resting at `stopped` is told (`recheck`) when one of its datasets settles, and moves to `done` once each
    has."""

    @workflow.init
    def __init__(self, state: PrepState) -> None:
        self.state = state
        state.stage = stage_word(state.stage)  # a run that began before the rename carries the old word
        state.settled = {record: settled_word(word) for record, word in state.settled.items()}
        self.go_events: list[LabelEvent] = []
        self.cancel_events: list[LabelEvent] = []
        self.cancelling = False  # a cancel in progress: the round starts no new activity (see _cancel_round)
        self.unwinding = False  # the round's task has been told to stop
        self.in_flight = 0  # the round's activities in flight
        self.round_task: asyncio.Future[None] | None = None
        self.look_again = False  # a `recheck` not yet acted on

    @workflow.signal
    def go(self, event: LabelEvent) -> None:
        self.go_events.append(event)

    @workflow.signal
    def recheck(self) -> None:
        """A dataset this request names was shelved or became prepared (buffer-api sends this to a request at
        `stopped`): look at its datasets again."""
        self.look_again = True

    @workflow.signal
    def cancel(self, event: LabelEvent) -> None:
        """End the request's round now (spec webapp-actions §5): it stops following its datasets, and the dataset
        rounds it started that are still in progress are cancelled too, no others."""
        self.cancel_events.append(event)

    @workflow.query
    def status(self) -> PrepState:
        return self.state

    @workflow.run
    async def run(self, state: PrepState) -> None:
        rounds = 0
        while True:
            await workflow.wait_condition(
                lambda: (
                    bool(self.go_events or self.cancel_events or self.look_again)
                    or (_rollover_due() and not self.cancel_events)
                )
            )
            if not (self.go_events or self.cancel_events or self.look_again):
                workflow.continue_as_new(self.state)  # idle, nothing queued
            await self._refuse_cancels()  # idle: no round to cancel
            look_again, self.look_again = self.look_again, False
            if not self.go_events:
                if look_again:
                    await self._recheck()
                continue
            event = self.go_events.pop(0)
            if self._seen(event):  # redelivery
                continue
            rounds += 1
            # the round runs as a task so a `cancel` can end it wherever it waits (a nudge, the poll's timer)
            round_task = self.round_task = asyncio.ensure_future(self._round(event))
            cancel = asyncio.ensure_future(workflow.wait_condition(lambda: bool(self.cancel_events)))
            try:
                await workflow.wait([round_task, cancel], return_when=asyncio.FIRST_COMPLETED)
                if round_task.done():
                    await round_task
                else:
                    await self._cancel_round(round_task)
            except ActivityError as error:  # an activity gave up (a bad request, the registry down too long)
                if isinstance(error.cause, CancelledError):
                    raise
                await self._stage("stopped", error_message(error))
            except asyncio.CancelledError:  # the workflow itself is being cancelled
                self.unwinding = True
                round_task.cancel()
                await workflow.wait([round_task])
                raise
            finally:
                cancel.cancel()
                self.round_task, self.cancelling, self.unwinding = None, False, False
            await self._refuse_queued()
            if (rounds >= MAX_ROUNDS_PER_EXECUTION or _rollover_due()) and not (self.go_events or self.cancel_events):
                workflow.continue_as_new(self.state)

    async def _act(self, name: str, *args: Any, seconds: int = 300, result_type: Any = None) -> Any:
        """Run an activity with a per-attempt timeout and a six-hour retry budget. While a cancel is in progress
        the round's task starts no new activity (it is stopped here); one in flight is left to answer, so a
        dataset it was handing to mia-data is known to `prep_cancel`."""
        of_round = asyncio.current_task() is self.round_task and not self.unwinding
        if of_round and self.cancelling:
            self.unwinding = True
            raise asyncio.CancelledError
        self.in_flight += of_round
        try:
            return await workflow.execute_activity(
                name,
                args=list(args),
                start_to_close_timeout=timedelta(seconds=seconds),
                schedule_to_close_timeout=timedelta(hours=6),
                retry_policy=RetryPolicy(maximum_interval=RETRY_MAX_INTERVAL),
                result_type=result_type,
            )
        finally:
            self.in_flight -= of_round

    def _seen(self, event: LabelEvent) -> bool:
        if event.event_id in self.state.handled:
            return True
        self.state.handled = (self.state.handled + [event.event_id])[-50:]
        return False

    async def _stage(self, stage: str, detail: str = "") -> None:
        """Write the request's stage; the round's last one is best effort (the state says it either way)."""
        self.state.stage = stage
        try:
            await self._act("set_prep_stage", self.state.issue, stage, self.state, detail)
        except ActivityError as error:
            if stage == "requested":
                raise
            workflow.logger.error("issue #%d: could not set %s: %s", self.state.issue, stage, error_message(error))
            return  # the pass stays open: the next round writes its result
        if _results():  # the write carried the open pass's result: `requested` opens a pass, an ending none
            _pass_begun(self.state, stage, stage_pass(stage, PREP_STAGE_ACTIONS))

    def _found(self, text: str) -> None:
        """What the open pass found, for its result entry; the next stage write, or `_flush`, writes it."""
        if _results():
            self.state.result = text

    async def _flush(self) -> None:
        """Write the open pass's result now, where no stage write follows that would carry it. A result that
        could not be written is logged, never the round's end."""
        state = self.state
        if not state.pass_stage:
            return
        try:
            await self._act("prep_stage_result", state.issue, state)
        except ActivityError as error:
            if isinstance(error.cause, CancelledError):  # the workflow is being cancelled: not a write that failed
                raise
            workflow.logger.warning(
                "issue #%d: the result of %s was not written: %s", state.issue, state.pass_stage, error_message(error)
            )
        state.pass_stage, state.pass_jobs, state.result = "", [], ""

    async def _cancel_round(self, round_task: asyncio.Future[None]) -> None:
        """End the round a `cancel` was sent for: stop following, cancel the dataset rounds this request started
        that are still in progress (`prep_cancel` knows which: the ones whose latest go this request sent), and
        end `cancelled`."""
        state = self.state
        events, self.cancel_events = self.cancel_events, []
        self.cancelling = True
        if self.in_flight:  # a nudge in flight still sends its go: let it answer, so prep_cancel sees that round
            with contextlib.suppress(TimeoutError):
                await workflow.wait_condition(lambda: not self.in_flight or round_task.done(), timeout=CANCEL_PATIENCE)
        if not round_task.done() and not self.unwinding:  # waiting on its timer: stop it there
            self.unwinding = True
            round_task.cancel()
        await workflow.wait([round_task])
        self.cancelling = self.unwinding = False
        ended_itself = not round_task.cancelled() and round_task.exception() is None
        if not round_task.cancelled() and round_task.exception() is not None:  # read: not "never retrieved"
            workflow.logger.warning(
                "issue #%d: the cancelled round ended with: %s", state.issue, round_task.exception()
            )
        if ended_itself:  # the request settled by itself while the cancel was on its way: its stage stands
            self.cancel_events = events + self.cancel_events
            return await self._refuse_cancels(ROUND_ENDED)
        for event in events:
            self._seen(event)
        records = list(state.pins.records) if state.pins else []
        if records:
            try:
                await self._act("prep_cancel", state.issue, records, result_type=list[str])
            except ActivityError as error:  # the request is cancelled either way; its datasets show on their pages
                workflow.logger.warning(
                    "issue #%d: could not cancel its dataset rounds: %s", state.issue, error_message(error)
                )
        await self._stage("cancelled", f"cancelled by {events[-1].actor}")

    async def _recheck(self) -> None:
        """The request rests at `stopped` and one of its datasets settled since: when each is now prepared or
        shelved, the request is done. Anything else leaves it where it is."""
        state = self.state
        if state.stage != "stopped" or state.pins is None:
            return
        records = state.pins.records
        try:
            found = await self._prep_status(records)
        except ActivityError as error:  # best effort: the next dataset to settle asks again
            if isinstance(error.cause, CancelledError):
                raise
            return workflow.logger.warning("issue #%d: recheck failed: %s", state.issue, error_message(error))
        if all(found.get(record) in PREP_DONE for record in records):
            state.settled = {record: found[record] for record in records}
            await self._stage("done", _prep_count(records, found))

    async def _prep_status(self, records: list[str]) -> dict[str, str]:
        """Each record's word as the request follows it (`prep_status`), as it is called now."""
        found = await self._act("prep_status", records, result_type=dict[str, str])
        return {record: settled_word(word) for record, word in found.items()}

    async def _refuse_cancels(self, reason: str = NO_ROUND) -> None:
        """A cancel with no round in progress: refused."""
        events, self.cancel_events = self.cancel_events, []
        for event in events:
            if self._seen(event):
                continue
            try:
                await self._act("refuse_label", self.state.issue, PREP_CANCEL, reason, event.event_id)
            except ActivityError as error:  # best effort: the event is handled either way
                workflow.logger.warning(
                    "issue #%d: could not refuse %s: %s", self.state.issue, event.event_id, error_message(error)
                )

    async def _refuse_queued(self) -> None:
        """A go while a round runs is busy; one this run handled already is a redelivery."""
        queued, self.go_events = self.go_events, []
        for event in queued:
            if self._seen(event):
                continue
            try:
                await self._act("refuse_label", self.state.issue, PREP_GO, BUSY, event.event_id)
            except ActivityError as error:  # best effort: the event is handled either way
                workflow.logger.warning(
                    "issue #%d: could not refuse %s: %s", self.state.issue, event.event_id, error_message(error)
                )

    async def _round(self, event: LabelEvent) -> None:
        """Admit, nudge each record, then poll the registry until every record settles or the request times out."""
        state = self.state
        if _results() and state.pass_stage:  # left open by a round whose last stage could not be written
            self._found(state.result or NEW_ROUND)
            await self._flush()
        state.round_id = f"p{state.issue}-e{event.event_id}"
        state.pins, state.outcomes, state.settled = None, [], {}
        state.passes, state.pass_stage, state.pass_jobs, state.result = {}, "", [], ""
        started = workflow.now()
        # a history without the patch (the replay fixture is one) treats `ineligible` as a settled state
        legacy = () if workflow.patched("h-no-ineligible") else ("ineligible",)
        if workflow.patched("l-budget") and await self._act("paused", result_type=bool):
            return await self._stage("stopped", PAUSED)
        pins = state.pins = await self._act(
            "prep_admit", state.issue, event.event_id, seconds=600, result_type=PrepPins
        )
        await self._stage("requested")
        for record in pins.records:  # one at a time: each may send a dataset its go
            try:
                outcome = await self._act("prep_nudge", state.round_id, record, result_type=PrepOutcome)
            except ActivityError as error:  # this record alone: an unclear catalog record, a refused go
                if isinstance(error.cause, CancelledError):  # the request was cancelled: stop sending gos
                    raise
                outcome = PrepOutcome(record, "unknown", note=error_message(error))
            state.outcomes.append(outcome)
            if outcome.outcome in (*PREP_SETTLED, *legacy):
                state.settled[record] = outcome.outcome
            elif outcome.outcome in PREP_HUMAN:  # mia-data will not get to it without a human
                state.settled[record] = "needs human"
        try:  # best effort: the outcomes stay in the state, and the final stage counts the records that need a human
            await self._act("comment_prep", state.issue, state.round_id, state.outcomes)
        except ActivityError as error:
            workflow.logger.error("issue #%d: could not post the outcomes: %s", state.issue, error_message(error))
        poll_minutes = (await self._act("limits", result_type=SourcingLimits)).poll_minutes
        deadline, tries = started + timedelta(days=pins.timeout_days), 0
        last: dict[str, str] = {}  # the latest registry state of each unsettled record
        while True:
            while (unsettled := [record for record in pins.records if record not in state.settled]) and (
                workflow.now() < deadline
            ):
                await workflow.sleep(min(_backoff(poll_minutes, tries), deadline - workflow.now()))
                tries += 1
                await self._refuse_queued()  # ponytail: a busy go waits for the next poll (MAX_POLL_MINUTES at most)
                last = await self._prep_status(unsettled)
                settled = (*PREP_SETTLED, *legacy)
                state.settled |= {record: value for record, value in last.items() if value in settled}
            stuck = [record for record in pins.records if state.settled.get(record) not in (*PREP_DONE, *legacy)]
            # every record is looked at once more before the request ends: one that settled early may be shelved
            # or prepared since, and one that was prepared may be revoked since
            every = workflow.patched("prep-final-look")
            if not (every or (stuck and workflow.patched("prep-stuck-look"))):
                break
            try:
                last = await self._prep_status(pins.records)
            except ActivityError as error:  # best effort: the request rests, and a recheck asks again
                if isinstance(error.cause, CancelledError):
                    raise
                workflow.logger.warning("issue #%d: last look failed: %s", state.issue, error_message(error))
                break
            state.settled |= {record: value for record, value in last.items() if value in PREP_DONE}
            undone = [
                r for r in pins.records if every and state.settled.get(r) in PREP_DONE and last[r] not in PREP_DONE
            ]
            for record in undone:  # no longer prepared or shelved: followed again, while the request has time left
                del state.settled[record]
            stuck = [record for record in pins.records if state.settled.get(record) not in (*PREP_DONE, *legacy)]
            if not undone or workflow.now() >= deadline:
                break
        self._found(_prep_count(pins.records, state.settled))
        if not stuck:
            return await self._stage("done")  # the pass's result says how many are prepared
        humans = sum(state.settled.get(record) == "needs human" for record in stuck)
        ended = sum(state.settled.get(record) == "stopped" for record in stuck)
        waiting = sum(record not in state.settled for record in stuck)
        why = "the outcomes table or its dataset's page says why"
        detail = "; ".join(
            ([f"needs a human, {why}: {counted(humans)}"] if humans else [])
            + ([f"its round was ended and it is not prepared: {counted(ended)}"] if ended else [])
            + ([f"not prepared after {pins.timeout_days:g} days: {counted(waiting)}"] if waiting else [])
        )
        await self._stage("stopped", detail)
        # buffer-api tells a request at `stopped` of a dataset that settles: one that settled between the look
        # above and that write is seen by a look now
        if workflow.patched("prep-stuck-look"):
            self.look_again = True


@workflow.defn(name="MiaRepair")
class MiaRepair:
    """Run on a schedule: one pass of the repair agent (the `sweep` activity), which finds what is stuck, opens a
    case for each and carries every open case on (spec cleaner §4)."""

    @workflow.run
    async def run(self) -> dict:
        return await workflow.execute_activity(
            "sweep",
            start_to_close_timeout=timedelta(minutes=20),
            heartbeat_timeout=timedelta(minutes=5),
            retry_policy=RetryPolicy(maximum_attempts=1),  # the next scheduled pass is the retry
        )


@workflow.defn(name="MiaCacheKeeper")
class MiaCacheKeeper:
    """Run on a schedule: the `keep` activity's housekeeping of the raw and staged roots."""

    @workflow.run
    async def run(self) -> KeeperReport:
        return await workflow.execute_activity(
            "keep",
            start_to_close_timeout=timedelta(minutes=25),
            heartbeat_timeout=timedelta(minutes=5),
            retry_policy=RetryPolicy(maximum_attempts=1),  # the next scheduled pass is the retry
            result_type=KeeperReport,
        )
