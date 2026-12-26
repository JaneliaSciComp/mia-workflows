"""What a buffer round's state is where it leaves the workflow: rows as numbers by position (spec
round-state-from-the-plan §4.3)."""

import ast
import dataclasses
import inspect
import json
import random
import types
import typing
from typing import Any

from temporalio.converter import DataConverter

from mia_buffers import activities, workflows
from mia_buffers.activities import REASON_MAX, Activities
from mia_buffers.models import (
    NAMED,
    PARKED,
    POOL_PAGE,
    ROW_STATUSES,
    ROW_STEPS,
    ROW_WHYS,
    SIGNAL_RECORDS,
    BoardRows,
    Bound,
    BufferPins,
    BufferState,
    DatasetStatus,
    Queued,
    Reused,
    StagedSummary,
    pack,
    unpack,
)
from mia_buffers.plan import MAX_POOL
from mia_buffers.status import COMMENT_LIMIT, listed, render_ready, render_staged
from mia_data.models import LabelEvent


def pool(count: int) -> list[DatasetStatus]:
    """The rows of a pool as a plan leaves them."""
    return [DatasetStatus(f"r{at}", f"g{at % 7}", False, weight=1 / count, position=at) for at in range(count)]


def test_rows_come_back_from_their_numbers_whatever_they_hold():
    """`unpack(pack(rows))` is the rows, for rows in every status, step and `why`; a row is at most 40 bytes of
    the state whatever it holds, 25 when its dataset never waited for a host or a retry, and a dataset as the
    plan left it is an empty list."""
    rng = random.Random(7)
    rows = pool(2000)
    for row in rows[:1900]:
        row.status, row.step, row.why = rng.choice(ROW_STATUSES), rng.choice(ROW_STEPS), rng.choice(ROW_WHYS)
        row.volumes, row.rebuilds, row.tries = rng.randrange(100_000), rng.randrange(100), rng.randrange(1000)
        row.in_pass = rng.random() < 0.5
    for row in rows[:1000]:  # those that were staged again: their attempts, the next one's time in minutes
        row.attempts, row.due, row.spared = rng.randrange(100), rng.randrange(1_000_000), rng.random() < 0.5
    packed = pack(rows)
    assert unpack(packed, pool(2000)) == rows
    assert packed[1900:] == [[]] * 100
    assert max(len(json.dumps(numbers, separators=(",", ":"))) + 1 for numbers in packed) <= 40
    assert max(len(json.dumps(numbers, separators=(",", ":"))) + 1 for numbers in packed[1000:]) <= 25


def test_a_row_that_lacks_its_last_numbers_has_their_defaults():
    """A number added at the end of a row later reads as its default in a state from before."""
    (row,) = unpack([[7, 0, 3]], pool(1))
    assert row == DatasetStatus("r0", "g0", False, status="servable", volumes=3, weight=1.0, position=0)
    assert pack([row]) == [[7, 0, 3]]


def test_every_word_a_round_puts_on_a_row_has_a_number_that_stays():
    """A number keeps its meaning: the tables begin as they were first written, and hold every status a row
    can have and every `why` the round writes."""
    statuses = ("pending", "waiting-dataset", "waiting-drop", "waiting-lock", "waiting-slot", "blocked")
    assert ROW_STATUSES[:12] == (*statuses, "staging", "servable", "failed", "dropped", *PARKED)
    assert PARKED == ("waiting-host", "waiting-retry")
    assert ROW_STEPS[:6] == ("", "drop", "reuse", "wait", "start", "job")
    assert ROW_WHYS[:13] == ("", "go", "cancelled", "retired", "raw-gone", *statuses, "staging", "stopped")
    assert {*workflows.SETTLED, *workflows.GATE_WAITING} <= set(ROW_STATUSES)
    # a `why` names the wait a dataset was dropped from: the day limit drops none that waits for a host or a retry
    assert {*workflows.WHYS.values(), *workflows.GATE_WAITING} - set(PARKED) <= set(ROW_WHYS)


# --- every collection that crosses Temporal is in one list (spec round-state-from-the-plan §4.5) ---------------

POOL = 10_000  # the list is built for a pool of this many datasets: `MAX_POOL` is at most this
MIB = 2**20  # what a payload stays under; Temporal refuses one over 2 MiB
NAMES = [f"{at:05d}".ljust(80, "r") for at in range(POOL)]  # a dataset's name; each is a weighting group too
PLACES = list(range(POOL))
WORDS = "🙂" * REASON_MAX  # the longest reason: twelve bytes a character as Temporal writes it

ONE = (
    "one dataset's own, or a fixed few: a lock, its hosts, its volumes, its files, the host its job gave up on, "
    "a buffer's versions"
)
BY_NAME = "only a round that got its pool with its plan's answer names datasets here: planned at 1,000 or fewer"
EMPTY = "empty where it leaves a round that names positions"
THE_STATE = "the state: `largest_state`"
SCALAR = "a number, a flag, an id, or a text that is cut"


def event(number: int) -> LabelEvent:
    return LabelEvent("approve", str(number % 10) * 12, "human:" + "a" * 39, "2026-12-24T00:00:00.000000+00:00")


def largest_state() -> BufferState:
    """The state of a round of `POOL` datasets where it leaves the workflow, every field at its largest: every
    row different and at its widest (each dataset waits for an attempt that is due in two years, after 99
    that failed), a hundred datasets held in full, a floor for each group, a rebuild and dropped files of
    every dataset, and both keeper signals queued for every dataset."""
    rng = random.Random(11)
    rows = pool(POOL)
    for row in rows:
        row.status, row.step, row.why = "dropped", "job", "staging"
        row.volumes, row.rebuilds, row.tries = rng.randrange(10_000, 100_000), rng.randrange(10, 100), 999
        row.in_pass = True
        row.attempts, row.due, row.spared = 99, rng.randrange(100_000, 1_000_000), True
    held = [
        DatasetStatus(
            NAMES[at], NAMES[at], False, "staging", weight=1 / 3, rebuilds=99, jobs=["/".ljust(250, "w")],
            step="job", tries=999, job_id="1" * 12, in_pass=True, position=at,
        )
        for at in range(100)
    ]  # fmt: skip
    round_id = "i12345678-e1234567890123456"
    return BufferState(
        7,
        handled=[str(number % 10) * 16 for number in range(50)],
        round_id=round_id,
        stage="serving",
        pins=BufferPins("s" * 64, "c" * 40, "h" * 40, "e" * 64, "r" * 80, "9", "tczyx", True),
        buffer_id=round_id,
        planned_at="2026-12-24T00:00:00.000000+00:00",
        levels=[1, 2, 4, 8, 16, 32],
        superseded=[round_id] * 20,
        approved_by="human:" + "a" * 39,
        passes={stage: 99 for stage in ("plan-review", "sourcing", "staged", "serving", "stopped")},
        pass_stage="sourcing",
        result=WORDS,
        steps=True,
        retries=True,
        turns=round_id,
        plan_hash="p" * 64,
        pool_size=POOL,
        rows=pack(rows),
        active=held,
        floors=[1 / 3] * POOL,
        rebuilding_at=PLACES,
        drops_at=PLACES,
        rebuild_reason=WORDS[:500],
        queued_gos=[event(number) for number in range(5)],
        queued_approves=[event(number) for number in range(5)],
        queued_cancels=[event(number) for number in range(5)],
        queued_retires=[event(number) for number in range(5)],
        queued_lifecycle=[
            Queued("degraded", round_id, reason=WORDS[:500], positions=PLACES),
            Queued("revoked", round_id, reason=WORDS[:500], positions=PLACES),
            *(Queued("revoke", event=event(number)) for number in range(5)),
        ],
    )


# Every field of the state, with what bounds it.
STATE = {
    **dict.fromkeys(
        ("issue", "schema", "round_id", "stage", "pins", "buffer_id", "planned_at", "ready", "min_fraction"), SCALAR
    ),
    **dict.fromkeys(("finished_weight", "timeout_days", "patch", "idle_since", "retired", "idle_hours"), SCALAR),
    **dict.fromkeys(("retire_after_days", "auto_approve", "staged_at", "approved_by", "pass_stage"), SCALAR),
    **dict.fromkeys(("result", "steps", "turns", "lists", "generation", "sourcing_since", "timed_out"), SCALAR),
    **dict.fromkeys(("plan_hash", "pool_size", "rebuild_reason", "own_go", "retries"), SCALAR),
    "handled": "the last fifty actions",
    "levels": "the definition's levels",
    "superseded": "the last twenty versions a go left serving",
    "passes": "a count for each stage",
    "datasets": EMPTY,
    "accepted": EMPTY,
    "pass_jobs": EMPTY,
    "rebuilding": EMPTY,
    "queued_drops": EMPTY,
    "rows": "a few numbers a dataset: at most 40 bytes each, 25 for one that never waited for a host or a retry",
    "active": "the datasets that hold a reservation or a job: as many as the root runs jobs at once",
    "floors": "a number a weighting group, and a group is at most a dataset",
    "rebuilding_at": "positions",
    "drops_at": "positions",
    "queued_gos": "a person's actions since the run last looked",
    "queued_approves": "a person's actions since the run last looked",
    "queued_cancels": "a person's actions since the run last looked",
    "queued_retires": "a person's actions since the run last looked",
    "queued_lifecycle": "a person's actions, and the keeper's signals of one kind as one entry of positions",
}


def refused_at_most() -> dict[str, list[int]]:
    """A wait's refusals: `NAMED` reasons, each as long as a reason gets, over every position."""
    return {f"{number:02d}{WORDS[2:]}": PLACES[number::NAMED] for number in range(NAMED)}


def summary_reasons() -> dict[str, list[str]]:
    """What the staged summary answers of the board: reasons and names up to an entry's size."""
    count = COMMENT_LIMIT // (300 + 80)
    return {name: ["waiting-dataset", "🙂" * 300] for name in NAMES[:count]}


# Every collection among what an activity of a buffer round takes and answers, a signal carries and the query
# answers: what bounds it, or the largest it gets. An activity's arguments together, and its answer, stay under
# a MiB.
CROSSES: dict[str, Any] = {
    **dict.fromkeys(("set_stage.state", "stage_result.state", "status.return"), THE_STATE),
    # by position
    "assess_pool.return.refused": lambda: PLACES,
    "await_turns.outside": lambda: {"waiting-dataset": PLACES},
    "await_turns.known": lambda: PLACES,
    "await_turns.return.open": lambda: PLACES,
    "await_turns.return.closed": lambda: PLACES,
    "await_turns.return.refused": refused_at_most,
    "await_turns.return.waits": lambda: {"waiting-dataset": PLACES},
    "comment_plan_at.dropped": lambda: {"waiting-dataset": PLACES},
    "fail_positions.positions": lambda: PLACES,
    "mark_positions.rows": lambda: [
        BoardRows(PLACES[number::50], "waiting-dataset", WORDS, 99, 99) for number in range(50)
    ],
    "missing_places.return": lambda: PLACES,
    "revoke_places.return": lambda: PLACES,
    "revoke_positions.positions": lambda: PLACES,
    "revoke_positions.return.positions": lambda: PLACES,
    "write_turns.joined": lambda: [[at, 999, 99, 99, 2_000_000_000] for at in PLACES],
    "write_turns.left": lambda: [[at, 999, 99, 99] for at in PLACES],
    # by page
    "read_pool.return.records": lambda: NAMES[:POOL_PAGE],
    "read_pool.return.groups": lambda: [name[::-1] for name in NAMES[:POOL_PAGE]],
    "read_pool.return.weights": lambda: [1 / 3] * POOL_PAGE,
    "read_bindings.records": lambda: NAMES[: workflows.READ_AT_ONCE],
    "read_bindings.attempts": lambda: dict.fromkeys(NAMES[: workflows.READ_AT_ONCE], 99),
    "read_bindings.return": lambda: [
        Bound(name, "failed", "a" * 64, WORDS[: activities.SAID]) for name in NAMES[: workflows.READ_AT_ONCE]
    ],
    "reuse_stages.records": lambda: NAMES[: workflows.REUSED_AT_ONCE],
    "reuse_stages.rebuilds": lambda: [99] * workflows.REUSED_AT_ONCE,
    "reuse_stages.attempts": lambda: dict.fromkeys(NAMES[: workflows.REUSED_AT_ONCE], 99),
    "reuse_stages.return": lambda: [Reused(name, "failed", WORDS, 99_999) for name in NAMES[: workflows.REUSED_AT_ONCE]],
    "fail_superseded.records": lambda: NAMES[:SIGNAL_RECORDS],
    "degraded.signal.records": lambda: NAMES[:SIGNAL_RECORDS],
    "revoked.signal.records": lambda: NAMES[:SIGNAL_RECORDS],
    "revoked.signal.volumes": "the keeper names none",
    "retry.asked": "three names: a dataset, a job's address and a version",
    # cut to fit
    "staged_summary.return.reasons": summary_reasons,
    "staged_summary.return.waiting": "empty in the answer: the workflow fills it",
    "staged_summary.return.running": "empty in the answer: the workflow fills it",
    "write_plan.return.errors": "the first twenty",
    "write_plan.return.pool": "empty: the round reads its pool in pages",
    **dict.fromkeys(
        (
            "await_job.lock", "comment.jobs", "comment_drop.missing", "live_buffers.states", "live_buffers.return",
            "read_binding.return.hosts", "read_binding.return.manual", "read_binding.return.errors",
            "read_binding.return.sources", "read_stage.return.errors", "read_stage.return.unserved",
            "register_dataset.lock",
            "register_dataset.return.registered", "register_dataset.return.refused", "reserve.hosts",
            "reserve.return.hosts", "staged_summary.return.servable", "staged_summary.return.shares",
            "submit.args.hosts", "submit.args.levels", "submit.args.voxel_size_nm", "unregister_volumes.return",
            "verify_drop.return.placed", "verify_drop.return.missing", "verify_drop.return.errors",
            "write_plan.return.levels",
        ),
        ONE,
    ),
    **dict.fromkeys(
        (
            "assess_board.return.assessments", "assess_board.return.refused", "await_turn.outside",
            "await_turn.known", "await_turn.return.open", "await_turn.return.closed", "await_turn.return.refused",
            "await_turn.return.waits", "comment_plan.dropped", "mark_board.rows", "missing_records.return",
            "open_turns.joined", "open_turns.left", "plan.return.errors", "plan.return.pool", "plan.return.levels",
            "revoke_artifacts.records", "revoke_artifacts.return.assessments", "revoke_artifacts.return.volumes",
            "revoke_artifacts.return.records", "revoke_targets.return", "slot_room.names", "slot_room.waiting",
            "slot_room.gone", "slot_room.return",
        ),
        BY_NAME,
    ),
}  # fmt: skip
NOT_CALLED = {"keep"}  # the keeper's pass: in the buffer round's code the word is a signal's name


def size(value: Any) -> int:
    """The bytes Temporal writes for one value."""
    return sum(len(payload.data) for payload in DataConverter.default.payload_converter.to_payloads([value]))


def collections_in(kind: Any, seen: tuple = ()) -> list[str]:
    """Where a type holds a collection: "" for one itself, `.field` for each in a dataclass. The state is one."""
    if kind is BufferState or typing.get_origin(kind) in (list, dict, set, tuple):
        return [""]
    if typing.get_origin(kind) in (typing.Union, types.UnionType):
        return [path for part in typing.get_args(kind) for path in collections_in(part, seen)]
    if not dataclasses.is_dataclass(kind) or kind in seen:
        return []
    hints = typing.get_type_hints(kind)
    return [
        f".{field.name}{path}"
        for field in dataclasses.fields(kind)
        for path in collections_in(hints[field.name], (*seen, kind))
    ]


def crossing() -> set[str]:
    """Every collection the buffer round's workflow sends or is sent: of each activity its code names, of each
    signal and of the query, by the types they declare."""
    defined = {
        made.__temporal_activity_definition.name: made
        for _, made in inspect.getmembers(Activities, inspect.isfunction)
        if hasattr(made, "__temporal_activity_definition")
    }
    tree = ast.parse(inspect.getsource(workflows.MiaBuffer))
    words = {node.value for node in ast.walk(tree) if isinstance(node, ast.Constant) and isinstance(node.value, str)}
    definition = workflows.MiaBuffer.__temporal_workflow_definition
    called = {name: defined[name] for name in words & set(defined) - NOT_CALLED}
    heard = {name: signal.fn for name, signal in {**definition.signals, **definition.queries}.items()}
    assert len(called) > 50 and len(heard) > 10  # the scan found the round's calls
    return {
        f"{name}.{argument}{path}"
        for name, made in [*called.items(), *heard.items()]  # `plan` is an activity and a signal
        for argument, kind in typing.get_type_hints(made).items()
        for path in collections_in(kind)
    }


def test_every_collection_that_crosses_temporal_is_listed_and_stays_under_a_mib_at_the_largest_pool():
    """Every field of the state, and every collection an activity of a buffer round takes or answers, a signal
    carries or the query answers, is in the list with what bounds it. Each that names many datasets is built
    for a pool of `POOL` datasets with names of 80 characters, a weighting group a dataset and reasons as long
    as a reason gets, and an activity's arguments together, its answer, a signal and the state each stay under
    a MiB. A field or a call that is not in the list fails here, so it is sized before it ships."""
    assert MAX_POOL <= POOL
    assert set(STATE) == {field.name for field in dataclasses.fields(BufferState)}
    state = largest_state()
    for field in dataclasses.fields(BufferState):
        value = getattr(state, field.name)
        if STATE[field.name] == EMPTY:
            assert not value, field.name
        elif STATE[field.name] != SCALAR:
            assert value, field.name  # the largest state holds it
    assert size(state) < MIB
    assert unpack(state.rows, pool(POOL))[POOL - 1].tries == 999
    assert all(row.attempts == 99 and row.spared for row in unpack(state.rows, pool(POOL)))

    assert crossing() == set(CROSSES)
    sizes: dict[str, int] = {}
    for slot, largest in CROSSES.items():
        if callable(largest):
            name, _, rest = slot.partition(".")
            side = f"{name}, answer" if rest.startswith("return") else f"{name}, arguments"
            sizes[side] = sizes.get(side, 0) + size(largest())
    assert len(sizes) > 15 and {side: taken for side, taken in sizes.items() if taken >= MIB} == {}


def test_a_text_about_many_datasets_or_groups_is_cut():
    """The texts a round writes about its datasets or its weighting groups name as many as fit and count the
    rest: the staged gate's board, the notice that a buffer serves, and a detail that lists groups."""
    groups = {name: (0, 1) for name in NAMES}
    rows = [(name, "failed", "🙂" * 300) for name in NAMES]
    board = render_staged(rows, groups, 0.5, StagedSummary(servable={"train": 1}))
    assert len(board) <= COMMENT_LIMIT and "datasets shown" in board
    shown = board.count("**below**")  # each group is below: those listed, and those counted
    assert 50 < shown < 200 and f"and {POOL - shown} more, {POOL - shown} of them below" in board
    ready = render_ready("i7-e11", "http://buffers", NAMES, [f"{name} 0/1" for name in NAMES], 0.5)
    named = ready.count("- `")
    assert len(ready) <= COMMENT_LIMIT and 500 < named < 700 and f"- and {POOL - named} more" in ready
    assert listed(NAMES).endswith(f"{NAMES[NAMED - 1]} and {POOL - NAMED} more") and listed(["a", "b"]) == "a, b"
