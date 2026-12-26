"""Dataclasses passed between the MiaBuffer workflow and its activities.

Temporal serializes them as JSON, so they hold only strings, numbers, bools, lists and dicts. Activity results
are wire format: they live in recorded histories, so fields are added with defaults and never renamed.
"""

from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass, field
from datetime import UTC, datetime

from mia_data.models import LabelEvent, dataset_prefix

MAX_POLL_MINUTES = 30  # a lock or quota wait polls after poll_minutes, doubling each try up to this
# What a dataset's row and entry say; a round's workflow and its activities both write them.
NO_HOST_SLOT = "{host}: no slot was free at the round's last look"
NO_JOB_SLOT = "the round's budget ran as many jobs as it may at the round's last look"
RAW_GONE = "pyramid missing and raw cache gone"
NOT_PREPARED = "not prepared: prepare it first (Prepare these datasets, on the page)"
REFUSED_ARTIFACT = "staged artifact {artifact} is refused: {why}"
PAUSED = "paused by the operator (autonomy.pause); `mia resume`, then run it again"
LOCK_HELD = "raw cache held by {holder}"
OVER_QUOTA_BY = "raw cache over its quota by {over_by} bytes"
LOCK_LAPSED = "the record's lock lapsed before the volumes were registered"
REUSED = " The pyramid was staged earlier for this binding and reused."
REBOUND = "the dataset was bound again while it waited for its next attempt: it is staged by the buffer's next round"
RETRY_WAITS = (60, 360, 1440, 4320, 10080)  # minutes before a dataset's next attempt, by the attempts that failed


HOST_RESTS = "{host} rests: its jobs have given up on it since {since}"
GAVE_UP = "attempt {tried} gave up on {host} ({outcome}); attempt {next} is due {due}"
CAP_WAITS = "root budget: {cap}; attempt {next} is due {due}"
SENT_BACK = "sent back to be staged again: attempt {next} is due now"
# why a round does not stage a dataset again that a `retry` names
NO_RETRIES = "the round of this version began before the harness kept a job's blocks, and stages no dataset again"
NOT_FAILED = "the dataset is not `failed` in this version"
OTHER_JOB = "another job of the dataset has failed since the one that was named"


def clock(epoch_s: float) -> str:
    """A time as a dataset's row says it, to the minute."""
    return datetime.fromtimestamp(epoch_s, UTC).strftime("%Y-%m-%d %H:%M UTC")


def failed_marker(round_id: str, record: str, attempt: int = 0) -> str:
    """The marker of the entry that says a dataset failed in a round, and of which attempt where it is not
    the first: a dataset that was sent back and failed again has an entry for each."""
    return f"dataset {round_id} {record} failed" + (f" a{attempt}" if attempt else "")


def retry_minutes(attempts: int) -> int:
    """How long a dataset whose stage job gave up on a host waits for its next attempt, in minutes: an hour
    after the first that failed, then 6 hours, a day and 3 days, and 7 days after the fifth and every later."""
    return RETRY_WAITS[min(max(attempts, 1), len(RETRY_WAITS)) - 1]


BACK_ON_DISK = " The pyramid is back on disk and reused."


@dataclass
class BufferPins:
    """What a round is pinned to at admission: the spec text, the catalog commit and the harness version."""

    spec_hash: str
    catalog_ref: str
    harness_commit: str
    env_digest: str
    root: str = ""  # the root request charged for this round (`<repo>#<issue>`); "" in a history that has none
    stage_version: str = ""  # what the pinned harness names its staged output; "" when it names none
    axes: str = ""  # the axes a reader may present to the pinned harness (`jobspec.harness_axes`); "" in a pin without
    reads_scales: bool = False  # whether the pinned harness reads a coarse level from a scale of the source
    # whether the pinned harness keeps the blocks of a stage that failed and says what ended it
    # (`jobspec.keeps_blocks`): only such a round runs a failed stage job again
    retries: bool = False


@dataclass
class DatasetPlan:
    """One record of the plan's data pool, as the workflow needs it: its weighting group, weight and voxel size.
    `manual` is in recorded histories and nothing reads it: the binding says whether files are dropped by hand
    (`BindingInfo.manual`)."""

    record: str
    group: str
    weight: float
    manual: bool
    voxel_size_nm: dict[str, float] | None = None  # nm per spatial axis for the stage job; z = 1.0 for a 2D stack


@dataclass
class PlanResult:
    """The `plan` activity's summary; the full plan.json and plan.md stay in the round directory."""

    valid: bool
    errors: list[str]
    pool: list[DatasetPlan]
    n_seen: int
    min_fraction: float = 1.0  # spec ready.min_fraction
    timeout_days: float = 14  # spec sourcing.dataset_timeout_days
    levels: list[int] = field(default_factory=list)
    patch: int = 0
    auto_approve: bool = False  # spec plan.auto_approve: sourcing starts without a review
    plan_hash: str = ""  # sha256 of the round's plan.json text, as the buffer config records it
    idle_hours: float = 72  # spec idle.hours and retire_after_days: how long nobody draws before the keeper
    retire_after_days: float = 365  # retires the version
    finished_weight: float = 1.0  # spec ready.finished_weight; a plan made without it waits for every dataset
    # What `write_plan` answers a round that works in steps: no pool, and how many datasets it holds. The round
    # reads them in pages (`read_pool`), under the plan's hash.
    pool_size: int = 0


POOL_PAGE = 2000  # the datasets one `read_pool` answers at most
SIGNAL_RECORDS = 2000  # the records one `degraded` or `revoked` signal of the keeper names at most


@dataclass
class PoolPage:
    """Some datasets of a round's pool, in the pool's order (`read_pool`): each one's record, its weighting
    group ("" where the group is the record itself, as with the default weighting) and its weight."""

    records: list[str] = field(default_factory=list)
    groups: list[str] = field(default_factory=list)
    weights: list[float] = field(default_factory=list)


@dataclass
class RevokedSignal:
    """The keeper's `revoked` signal: records of `buffer` whose staged volumes are quarantined (a revocation,
    spec autonomous-gates §6), and why. `volumes` is read by nothing, and the keeper names none."""

    records: list[str]
    volumes: list[str]
    reason: str
    buffer: str = ""


@dataclass
class RevokedArtifacts:
    """What a `revoke` touched: the reject assessments written, the volumes and records they cover."""

    assessments: list[str] = field(default_factory=list)
    volumes: list[str] = field(default_factory=list)
    records: list[str] = field(default_factory=list)


@dataclass
class DegradedSignal:
    """The keeper's `degraded` signal: the records whose staged pyramids went missing from disk, and why."""

    records: list[str]
    reason: str
    buffer: str = ""  # the buffer the keeper looked at; the workflow ignores a signal for a buffer it superseded


@dataclass
class BindingInfo:
    """A dataset's approved binding as found under storage_root, with the hosts its stage job needs, or the
    files a human has to drop (`manual`: [url, incoming name] pairs) when the hosts are not reachable."""

    found: bool
    path: str | None = None
    hash: str | None = None
    hosts: list[str] = field(default_factory=list)
    manual: list[list[str]] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)
    sources: list[str] = field(default_factory=list)  # the hosts its files are on: a round limits its jobs by these
    staged: bool = False  # buffer-api's registry knows a pyramid staged from this very binding, still on disk
    artifact: str = ""  # the staged pyramid's artifact id (jobspec.artifact_id), set whenever the binding is found
    refused: str = ""  # the newest assessment of a staged artifact is a reject: "<by> at <time>: <summary>"


@dataclass
class StageJobArgs:
    """Arguments of the `submit` activity (not replayed). `out` is filled in by the activity from the config."""

    workspace: str
    round_id: str
    pins: BufferPins
    record: str
    hosts: list[str]
    levels: list[int]
    patch: int
    out: str = ""
    voxel_size_nm: dict[str, float] | None = None
    cache_writable: bool = True  # False: a stage of files a person dropped reads the raw cache only
    rebuild: int = 0  # the dataset's rebuilds: a re-stage of a degraded pyramid gets its own job key and build dir
    blocks: str = ""  # where the job keeps the blocks it reads by range for the dataset's next attempt; "": nowhere
    attempt: int = 0  # the dataset's attempts that failed before this job: it names the job's key and build dir too


@dataclass
class QuotaCheck:
    """Whether the raw cache is within its quota; `over_by` is the bytes it holds too many."""

    ok: bool
    over_by: int = 0


@dataclass
class KeeperReport:
    """One pass of the cache keeper: the asset sync's counts, what it evicted, reset (`stale`, "<kind> <key>
    <state>") and removed (`.building-*` paths, empty raw directories, unused copies that jobs read), the bytes each kind is still over quota by, the catalog it synced
    ("<ref> (<n> records)", "" when not due), the steps that failed, and the free assets spared because a stage
    holds their record's raw lock."""

    scanned: int = 0
    missing: int = 0
    new: int = 0
    evicted: list[str] = field(default_factory=list)
    stale: list[str] = field(default_factory=list)
    removed_building: list[str] = field(default_factory=list)
    over_quota: dict[str, int] = field(default_factory=dict)
    removed_empty: list[str] = field(default_factory=list)  # empty raw directories older than hold_hours
    catalog: str = ""
    errors: list[str] = field(default_factory=list)
    locked: list[str] = field(default_factory=list)  # "<kind> <key> (<lock owner>)": free, but a job holds its raw lock
    signalled: list[str] = field(default_factory=list)  # "<signal> <buffer>[ <records>]" sent to a buffer's workflow
    removed_copies: list[str] = field(default_factory=list)  # "<kind> <commit>": copies jobs read, long unused
    # "<buffer> <record>": blocks kept for a dataset's next attempt, of a retired version or long unused
    removed_blocks: list[str] = field(default_factory=list)
    kept_blocks: dict[str, int] = field(default_factory=dict)  # {bytes, datasets}: the blocks that stay


@dataclass
class StageResult:
    """The stage job's stage.json, reduced."""

    ok: bool
    volumes: int = 0
    errors: list[str] = field(default_factory=list)
    bytes_fetched: int = 0
    host_not_allowed: str | None = None
    # [host, outcome] of the request the command ended on, when its host never served it; else empty
    unserved: list[str] = field(default_factory=list)
    bytes_kept: int = 0  # of bytes_fetched, what the job read from blocks an earlier attempt kept: no host was asked


@dataclass
class DropResult:
    """What `verify_drop` found under raw_root/<record>/incoming/."""

    ok: bool
    placed: list[str] = field(default_factory=list)
    missing: list[str] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)


@dataclass
class RegisterResult:
    registered: list[str] = field(default_factory=list)
    refused: dict[str, str] = field(default_factory=dict)
    # to follow the servable line: what staged fewer crops than planned (register.shortfall) and which levels were
    # read from the source's own scales (register.scales_read)
    short: str = ""
    lost: bool = False  # the caller no longer held the record's lock: what was registered is to be looked at again


@dataclass
class SourcingLimits:
    """Config values the workflow needs but cannot read."""

    parallel: int
    walltime_min: int
    service_url: str
    poll_minutes: int = 2
    lock_ttl_s: int = 900  # a job lock lapses this long after its last heartbeat (await_job beats every poll)
    max_tick_minutes: int = 30  # the round's shared ticker backs off from poll_minutes up to this
    per_source: int = 1  # of a round that counts its stage jobs by source itself: those in flight on one host


@dataclass
class DatasetIssue:
    """What a nudge (`Activities._nudge`) found or did about a dataset: the dataset's number, its stage (or
    `new`), whether an action was sent to it now, and a note for the timeline."""

    number: int
    stage: str
    nudged: bool
    note: str = ""
    folder: str = ""  # the dataset folder under storage_root


@dataclass
class DatasetStatus:
    """Where one dataset of the pool is in sourcing:
    pending | waiting-dataset | waiting-drop | waiting-lock | waiting-slot | blocked | staging | servable | failed |
    dropped | waiting-host | waiting-retry.
    `waiting-dataset`: no approved binding yet, mia-data is working on `issue` (spec §3 step 1); `waiting-lock`:
    another job holds the record's raw-cache lock; `waiting-slot`: a host its stage job reads, or its root's
    budget, has no slot free, and the dataset holds nothing; `blocked`: the raw cache is over its quota, the
    stage waits; `waiting-host`: a host its stage job reads rests (`hostrest`); `waiting-retry`: its stage job
    gave up on a host, and its next attempt has a time (`PARKED`: both hold nothing, and neither is in play);
    `dropped`: left out of the plan (still waiting at the timeout) and of the ready denominator. `manual` is
    in recorded histories and nothing reads it."""

    record: str
    group: str
    manual: bool
    status: str = "pending"
    volumes: int = 0
    reason: str = ""
    issue: int | None = None  # the dataset's number, once looked up
    folder: str = ""  # <storage_root>/<folder> holds the dataset's binding.yaml
    voxel_size_nm: dict[str, float] | None = None  # from the plan, handed to the stage job
    weight: float = 0.0  # the plan's weight, so the heaviest datasets are staged first
    rebuilds: int = 0  # times a degraded (missing) pyramid was staged again
    artifact: str = ""  # the staged artifact the dataset's volumes live in, from the binding
    jobs: list[str] = field(default_factory=list)  # workspaces of the jobs this dataset ran: its entries link them
    # In a round that works in steps (`BufferState.steps`), what the dataset holds and so what is done next:
    # "" (its binding is to be read), `drop` (a person drops its files), `reuse` (its pyramid on disk is to be
    # registered), `wait` (it is in the round's waiting list, and holds nothing), `start` (it holds its
    # reservation: its job is to be started) or `job` (its job `job_id` runs in `jobs[-1]`, under the record's
    # lock). A dataset that is settled holds nothing.
    step: str = ""
    tries: int = 0  # how many reservations of this stage came to nothing: the next one's id names the try
    job_id: str = ""
    # Such a round's row says what comes next and holds no text and no history (`plan.MAX_POOL`): `reason`,
    # `artifact` and `voxel_size_nm` stay empty, and `jobs` names the dataset's one job while it runs or until
    # the open pass's result has linked it (`in_pass`). The board has the reason and the job of each row, the
    # timeline every entry. `why` is what the round itself decides by: of a dropped dataset the wait it was
    # dropped from, of a failed one `go`, `cancelled` or `retired` (it was abandoned) or `raw-gone`.
    why: str = ""
    in_pass: bool = False
    # the dataset's place in the pool of its round's plan, from 0, in a round that reads its pool from the plan
    # (`BufferState.pool_size`); -1 in a round that got its pool with the plan's answer
    position: int = -1
    # In a round whose datasets retry (`BufferState.retries`): the stage jobs of the dataset that failed and
    # were followed by another, which is the number of its next or running job's attempt (it names the job
    # beside `rebuilds`, and is never reset in a round); when a dataset at `waiting-retry` asks for its turn
    # again, in whole minutes from the moment the round began to source (0: at once); and whether the dataset
    # ever waited for a host or a retry, which the round's day limit then spares whatever it waits for next.
    attempts: int = 0
    due: int = 0
    spared: bool = False


# What a row is written as where the state leaves the workflow (`pack`): the place of each word in its table.
# A number, once given, keeps its meaning: a new word goes to the end of its table, never between two.
ROW_STATUSES = (
    "pending",
    "waiting-dataset",
    "waiting-drop",
    "waiting-lock",
    "waiting-slot",
    "blocked",
    "staging",
    "servable",
    "failed",
    "dropped",
    "waiting-host",
    "waiting-retry",
)
ROW_STEPS = ("", "drop", "reuse", "wait", "start", "job")
ROW_WHYS = ("", "go", "cancelled", "retired", "raw-gone", *ROW_STATUSES[:7], "stopped")
HOLDING = ("start", "job")  # the steps at which a dataset holds a reservation or a job
# The waits of a dataset that will be staged later, whenever that is: for a host that rests, or for the time
# of its next attempt. Such a dataset is outside its round at the staged gate, the round's day limit spares
# it, and a version that serves works it beside the serving.
PARKED = ("waiting-host", "waiting-retry")


ROW_NUMBERS = 10  # the numbers of a packed row


def pack(rows: list[DatasetStatus]) -> list[list[int]]:
    """The rows of a round that reads its pool from its plan, as they leave the workflow: for each position
    the numbers of what happened since the plan (status, step, volumes, rebuilds, tries, `why`, `in_pass`,
    attempts, `due`, `spared`), with the zeros at the end left out. A dataset as the plan left it is an empty
    list, and one that never failed has none of the last three. What a row names beyond these (its record,
    group and weight) is the plan's, and its job is in `BufferState.active`."""
    packed = []
    for row in rows:
        numbers = [
            ROW_STATUSES.index(row.status),
            ROW_STEPS.index(row.step),
            row.volumes,
            row.rebuilds,
            row.tries,
            ROW_WHYS.index(row.why),
            int(row.in_pass),
            row.attempts,
            row.due,
            int(row.spared),
        ]
        while numbers and not numbers[-1]:
            numbers.pop()
        packed.append(numbers)
    return packed


def unpack(packed: list[list[int]], rows: list[DatasetStatus]) -> list[DatasetStatus]:
    """`rows`, the pool as the plan left it, each with what `packed` says of its position. A row that lacks a
    number at its end has that number's default: `unpack(pack(rows), <the pool>)` is `rows`."""
    for numbers, row in zip(packed, rows, strict=True):
        filled = [*numbers, *([0] * ROW_NUMBERS)][:ROW_NUMBERS]
        status, step, volumes, rebuilds, tries, why, in_pass, attempts, due, spared = filled
        row.status, row.step, row.why = ROW_STATUSES[status], ROW_STEPS[step], ROW_WHYS[why]
        row.volumes, row.rebuilds, row.tries, row.in_pass = volumes, rebuilds, tries, bool(in_pass)
        row.attempts, row.due, row.spared = attempts, due, bool(spared)
    return rows


NAMED = 20  # the datasets or groups a text about many names: the rest are counted


@dataclass
class BoardRows:
    """Rows of a buffer's board the workflow decided, by position (`mark_positions`): the datasets at
    `positions` have `status`, for `reason` (None: the board's own reason and job stay). `rebuild`: a settled
    row links the record's stage job of that rebuild and `attempt`; -1, none."""

    positions: list[int]
    status: str
    reason: str | None = None
    rebuild: int = -1
    attempt: int = 0


@dataclass
class PoolAssessed:
    """`assess_pool`'s answer: how many assessments the gate's verdict wrote, and the positions of the datasets
    whose artifact the policy does not authorize. The activity wrote each of those its row and its entry."""

    assessments: int = 0
    refused: list[int] = field(default_factory=list)


@dataclass
class RevokedAt:
    """What a `revoke` touched, by position (`revoke_positions`): how many reject assessments it wrote, how
    many volumes they cover, and the datasets that have one."""

    assessments: int = 0
    volumes: int = 0
    positions: list[int] = field(default_factory=list)


@dataclass
class Queued:
    """A lifecycle signal a run had not acted on when it handed its state to the next: its kind, the buffer
    the sender meant ("" for the one that serves), and what it carried. A round that names its datasets by
    position hands on the keeper's `degraded` and `revoked` signals about its own buffer as `reason` and
    `positions`, those of one kind and one reason as one."""

    kind: str
    buffer: str = ""
    event: LabelEvent | None = None
    degraded: DegradedSignal | None = None
    revoked: RevokedSignal | None = None
    reason: str = ""
    positions: list[int] = field(default_factory=list)


@dataclass
class BufferState:
    """The durable state of one buffer's workflow, carried across continue_as_new."""

    issue: int
    schema: int = 1
    handled: list[str] = field(default_factory=list)  # go + approve event ids, newest last; keep <= 50
    round_id: str | None = None  # i<issue>-e<event id>; also the buffer id
    stage: str = "new"
    pins: BufferPins | None = None
    buffer_id: str | None = None
    planned_at: str | None = None  # the plan comment's time; an approve must be newer
    datasets: list[DatasetStatus] = field(default_factory=list)
    ready: bool = False
    min_fraction: float = 1.0
    finished_weight: float = 1.0  # the plan's: the finished share of the weight in play that opens the staged gate
    timeout_days: float = 14
    levels: list[int] = field(default_factory=list)
    patch: int = 0
    idle_since: str | None = None  # set only by a run from before `serving-state`: when its buffer went idle
    retired: bool = False  # the round's buffer was retired: refs released, draws archived
    idle_hours: float = 72  # spec idle.hours and retire_after_days, as the plan held them
    retire_after_days: float = 365
    superseded: list[str] = field(default_factory=list)  # buffers a go left serving, until the keeper retires them
    # the staged gate (spec §15): the plan's auto_approve, the staged comment's time (an approve must be newer), and
    # each weighting group's servable fraction when the human approved, the buffer's floor from then on
    auto_approve: bool = False
    staged_at: str | None = None
    accepted: dict[str, float] = field(default_factory=dict)
    approved_by: str = ""  # `human:<login>` of the accepted gate approve; "" for plan.auto_approve
    # the stage pass whose result entry is still to be written, and what the round has gathered for it; each
    # stage write carries it out (spec job-records §3.6)
    passes: dict[str, int] = field(default_factory=dict)  # stage -> passes begun this round
    pass_stage: str = ""  # the open pass; "" when no result is due
    # workspaces of the jobs the open pass submitted, in a round from before the steps; a round that works in
    # steps keeps no such list: the rows the pass has yet to link name them (`DatasetStatus.in_pass`)
    pass_jobs: list[str] = field(default_factory=list)
    result: str = ""  # what the open pass found
    # A round that sources in steps (spec buffer-round-history): each dataset's row says what it holds, so a
    # run can take the round over. `turns` is its waiting list in the ledger ("" before the first dataset
    # waits, and after the pass), `lists` how many lists the round has named, `generation` the number its
    # last write of a list carried, `sourcing_since` when it began to source: its day limit counts from then.
    steps: bool = False
    # Whether such a round's datasets retry (spec stage-retries §5.5), decided where the round is pinned and
    # the round's in every run: its harness keeps the blocks of a stage that failed and says what ended it
    # (`BufferPins.retries`). Only such a round knows the waits of `PARKED`.
    retries: bool = False
    turns: str = ""
    lists: int = 0
    generation: int = 0
    sourcing_since: str | None = None
    timed_out: bool = False  # the round's day limit fired and dropped what waited
    # Such a round plans by receipt (`write_plan`): the plan is a file of the round that is written once, and
    # the state names it by its hash and the number of datasets in its pool. A run reads the pool from it
    # (`read_pool`), and a read under another hash fails. 0: the round got its pool with the plan's answer.
    plan_hash: str = ""
    pool_size: int = 0
    # Where the state of such a round leaves the workflow (a handover, a stage write, the status query) it
    # names no dataset: `datasets`, `accepted`, `rebuilding` and `queued_drops` are empty, and in their place
    # are the rows as numbers by position (`pack`), the datasets that hold a reservation or a job in full
    # (a run that takes the round over watches their jobs before it has read the pool), the floors a person
    # accepted at the gate (one for each weighting group, in the order of the groups' first datasets), and
    # positions. A run that has read the pool holds the named fields in memory and these empty.
    rows: list[list[int]] = field(default_factory=list)
    active: list[DatasetStatus] = field(default_factory=list)
    floors: list[float] = field(default_factory=list)
    rebuilding_at: list[int] = field(default_factory=list)
    drops_at: list[int] = field(default_factory=list)
    rebuilding: list[str] = field(default_factory=list)  # the records a rebuild in progress stages again
    rebuild_reason: str = ""  # what the keeper said of them
    # What a run holds beside its round when it hands its state to the next run: the actions and signals it
    # has not acted on, the records whose files a person said are in place, and the `go` the next run was
    # started for (every round begins in a run of its own). Each is empty while a run works.
    queued_gos: list[LabelEvent] = field(default_factory=list)
    queued_approves: list[LabelEvent] = field(default_factory=list)
    queued_cancels: list[LabelEvent] = field(default_factory=list)
    queued_retires: list[LabelEvent] = field(default_factory=list)
    queued_lifecycle: list[Queued] = field(default_factory=list)
    queued_drops: list[str] = field(default_factory=list)
    own_go: str = ""


@dataclass
class BoardAssessed:
    """The gate approve written as one assessment per staged artifact (spec autonomous-gates §5); `refused` names
    each record whose artifact the policy does not authorize, with the reason."""

    assessments: list[str] = field(default_factory=list)
    refused: dict[str, str] = field(default_factory=dict)


@dataclass
class StagedSummary:
    """What the staged gate's comment takes from buffer-api: servable volumes per split, bytes of the staged assets
    the buffer references. The workflow fills the rest: `waiting` (the datasets still waiting on a drop, quota or
    lock), and at a gate that opened while jobs run `running` (the datasets still staging or queued), `shares`
    (the weight in play that is servable, failed and unfinished) and the `finished_weight` the gate opened at."""

    servable: dict[str, int] = field(default_factory=dict)
    bytes: int = 0
    waiting: list[str] = field(default_factory=list)
    running: list[str] = field(default_factory=list)
    shares: dict[str, float] = field(default_factory=dict)
    finished_weight: float = 1.0
    # asked for by a round whose rows hold no text: dataset → (status, reason) as the board has them, of the
    # datasets that are not servable, as many as fit the gate's entry
    reasons: dict[str, list[str]] = field(default_factory=dict)


@dataclass
class PrepPins:
    """What a preparation request is pinned to at admission: its round, the catalog commit, the records it asks
    for (named, or admitted by its `select` there) and how long it may take."""

    round_id: str  # p<issue>-e<event id>
    catalog_ref: str
    records: list[str]
    timeout_days: float
    issue: int
    root: str = ""  # the root request every dataset it opens is charged to
    again: bool = False  # prepared datasets get a new round too


@dataclass
class PrepOutcome:
    """What `prep_nudge` found or did for one record: opened | nudged | in-progress | prepared |
    shelved | done-unpublished | unknown; `issue` is the dataset's number, when looked up."""

    record: str
    outcome: str
    issue: int | None = None
    note: str = ""


@dataclass
class PrepState:
    """The durable state of one preparation request's workflow, carried across continue_as_new."""

    issue: int
    schema: int = 1
    handled: list[str] = field(default_factory=list)  # go event ids, newest last
    round_id: str | None = None  # p<issue>-e<event id>
    stage: str = "new"
    pins: PrepPins | None = None
    outcomes: list[PrepOutcome] = field(default_factory=list)
    settled: dict[str, str] = field(default_factory=dict)  # record -> the state it settled in
    # the stage pass whose result entry is still to be written (as `BufferState`; spec job-records §3.6)
    passes: dict[str, int] = field(default_factory=dict)  # stage -> passes begun this round
    pass_stage: str = ""  # the open pass; "" when no result is due
    pass_jobs: list[str] = field(default_factory=list)  # workspaces of the jobs the open pass submitted
    result: str = ""  # what the open pass found


@dataclass
class Bound:
    """What `read_bindings` found for one dataset. `kind`: `stage` (it is to be staged), `reuse` (its pyramid is
    on disk), `drop` (a person drops its files first: asked for), or `failed` (not prepared, its artifact
    refused, or a binding nothing can read: `reason`; its board row and its entry are written)."""

    record: str
    kind: str
    artifact: str = ""
    reason: str = ""


@dataclass
class Reused:
    """What `reuse_stages` did with one dataset whose pyramid is on disk. `status`: `servable` (`volumes`
    registered), `gone` (the pyramid is no longer there: the dataset is staged), `held` (another owner holds the
    record's lock, or it lapsed: asked again later) or `failed`; `reason` is the row's."""

    record: str
    status: str
    reason: str = ""
    volumes: int = 0


@dataclass
class Waiter:
    """A dataset that joins its round's waiting list. Its try, its rebuild and its attempt name its
    reservation (`turn_key`). `due`: the time before which it asks for nothing, in seconds of the epoch (0: it
    asks at once)."""

    record: str
    weight: float = 0.0
    tries: int = 0
    rebuild: int = 0
    attempt: int = 0
    due: int = 0


@dataclass
class TurnsAt:
    """`Turns` by position, as `await_turns` answers a round that reads its pool from its plan. `refused`: the
    positions a cap forbids, under each reason, of at most `NAMED` reasons an answer. `waits`: the positions whose wait is of another kind than the
    round held it to be, under the status that says it; the board's row has the reason."""

    open: list[int] = field(default_factory=list)
    closed: list[int] = field(default_factory=list)
    refused: dict[str, list[int]] = field(default_factory=dict)
    waits: dict[str, list[int]] = field(default_factory=dict)
    stale: bool = False


@dataclass
class TurnList:
    """What the ledger answered to a write of a round's waiting list. `stale`: the list holds a higher
    generation or is closed, and nothing was written."""

    stale: bool = False
    released: int = 0  # reservations a close gave back: given, and never started


@dataclass
class Turns:
    """What `await_turn` came back with, by dataset. `open`: these hold their reservation now, and are started.
    `closed`: their reservation was given and has ended with no job of the round's: they take their next try.
    `refused`: a cap that ends work forbids their job, with the reason. `waits`: the datasets whose wait is of
    another kind than the round held it to be, each as [status, reason]. `stale`: the list has a newer
    generation or is closed, and the activity did nothing."""

    open: list[str] = field(default_factory=list)
    closed: list[str] = field(default_factory=list)
    refused: dict[str, str] = field(default_factory=dict)
    waits: dict[str, list[str]] = field(default_factory=dict)
    stale: bool = False


@dataclass
class StageOf:
    """Which dataset's stage `start_stage` and `finish_stage` are about: the round, its buffer, its waiting
    list (`turns`), the dataset, and the rebuild, the attempt and the try that name its job and its
    reservation. `retries`: the round's datasets retry, so a job that gave up on a host is followed by
    another."""

    issue: int
    round_id: str
    buffer_id: str
    turns: str
    record: str
    rebuild: int = 0
    tries: int = 0
    attempt: int = 0
    retries: bool = False


@dataclass
class Started:
    """What `start_stage` did for a dataset that holds its reservation: its job (`job_id`, in `workspace`) runs
    under the record's lock, or something `kept` it from starting, and it holds nothing. `kept`: `gone` (the
    reservation is closed or unknown), `paused` (the operator's switch), `lock` (another owner holds the
    record's), `quota` (the raw cache is over its quota), `hosts` (its binding names a host the reservation
    holds no slot on), `reuse` (its pyramid is on disk now) or `failed` (its row and entry are written);
    `reason` is what its row says."""

    job_id: str = ""
    workspace: str = ""
    kept: str = ""
    reason: str = ""
    why: str = ""  # of a `failed` one, the reason the round decides by, if it is one (`DatasetStatus.why`)


@dataclass
class Finished:
    """How a dataset's stage ended. `status`: `servable` (`volumes` registered), `failed`, `lost` (the
    record's lock was not the round's when the volumes were registered: what is on disk is looked at again)
    or, in a round whose datasets retry, `waiting-retry` (the job gave up on a host: the dataset is staged
    again by its next attempt); `reason` is the row's. The reservation is settled and the lock released."""

    status: str = "failed"
    reason: str = ""
    volumes: int = 0


def round_prefix(issue: int, round_id: str) -> str:
    """What the key of every stage job of the buffer round starts with, and no other round's."""
    return f"buf-{issue}-{round_id}-"


def _key_end(record: str) -> str:
    """What the key of every stage job of the record ends with, in any round."""
    return f"-{record[:40]}-{hashlib.sha256(record.encode()).hexdigest()[:8]}"


def stage_name(rebuild: int = 0, attempt: int = 0) -> str:
    """What names one stage job of a dataset among its round's: `stage`, with the rebuild and the attempt it
    is, where it is one (`stage1`, `stagea2`, `stage1a2`)."""
    return "stage" + (str(rebuild) if rebuild else "") + (f"a{attempt}" if attempt else "")


def stage_dir(record: str, rebuild: int = 0, attempt: int = 0) -> str:
    """The name of the workspace of one stage job of a dataset among its round's: a rebuild has its own, and so
    has each attempt after the first (`stage-<record>-r<n>-a<m>`). The address of the job's record ends with
    it."""
    return f"stage-{record}" + (f"-r{rebuild}" if rebuild else "") + (f"-a{attempt}" if attempt else "")


def job_key(issue: int, round_id: str, record: str, rebuild: int = 0, attempt: int = 0) -> str:
    """csub job key of a dataset's stage job: unique per round, record, rebuild and attempt, within csub's 120
    characters."""
    return f"{round_prefix(issue, round_id)}{stage_name(rebuild, attempt)}{_key_end(record)}"


def turn_key(issue: int, round_id: str, record: str, rebuild: int = 0, tries: int = 0, attempt: int = 0) -> str:
    """The reservation of a dataset's stage job in a round whose jobs wait for their turn: the job's key, and
    from the second try on one that names the try. It begins and ends as the job's key does."""
    stage = stage_name(rebuild, attempt) + (f"t{tries}" if tries else "")
    return f"{round_prefix(issue, round_id)}{stage}{_key_end(record)}"


def lock_owner(round_id: str, record: str) -> str:
    """Who a buffer round is when it holds a record's lock."""
    return f"mia-buffers {round_id} {record}"


def job_of(key: str, record: str, number: int | None) -> bool:
    """Whether the job key is of a job for the dataset: a stage job of the record in a buffer round, or a job of
    a round of the dataset itself (`number`: its subject's; None for a dataset that was never run)."""
    staged = key.startswith("buf-") and key.endswith(_key_end(record))
    return staged or (number is not None and key.startswith(dataset_prefix(number)))


def subject_of(key: str) -> int | None:
    """The number of the subject a job key is of: the dataset of a dataset round's job, the buffer of a stage
    job. None for any other key."""
    named = re.match(r"(?:mia|buf)-(\d+)-", key)
    return int(named[1]) if named else None
