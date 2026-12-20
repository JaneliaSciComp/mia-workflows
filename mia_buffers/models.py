"""Dataclasses passed between the MiaBuffer workflow and its activities.

Temporal serializes them as JSON, so they hold only strings, numbers, bools, lists and dicts. Activity results
are wire format: they live in recorded histories, so fields are added with defaults and never renamed.
"""

from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass, field

from mia_data.models import dataset_prefix

MAX_POLL_MINUTES = 30  # a lock or quota wait polls after poll_minutes, doubling each try up to this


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


@dataclass
class RevokedSignal:
    """The keeper's `revoked` signal: records of `buffer` whose staged volumes are quarantined (a revocation,
    spec autonomous-gates §6), the volume ids, and why."""

    records: list[str]
    volumes: list[str]
    reason: str
    buffer: str = ""


@dataclass
class RevokedArtifacts:
    """What a `buffer:revoke` touched: the reject assessments written, the volumes and records they cover."""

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


@dataclass
class StageResult:
    """The stage job's stage.json, reduced."""

    ok: bool
    volumes: int = 0
    errors: list[str] = field(default_factory=list)
    bytes_fetched: int = 0
    host_not_allowed: str | None = None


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
    max_tick_minutes: int = 30  # the round's shared ticker backs off from poll_minutes up to this (d-tick)
    per_source: int = 1  # of a round that counts its stage jobs by source itself: those in flight on one host


@dataclass
class DatasetIssue:
    """What `nudge_dataset` found or did on the dataset's mia-data issue: its number, its `data:<stage>` (or
    `new`), whether `data:go` was added now, and a note for the issue comment."""

    number: int
    stage: str
    nudged: bool
    note: str = ""
    folder: str = ""  # the dataset folder under storage_root, where the poller watches for binding.yaml


@dataclass
class DatasetStatus:
    """Where one dataset of the pool is in sourcing:
    pending | waiting-dataset | waiting-drop | waiting-lock | waiting-slot | blocked | staging | servable | failed |
    dropped.
    `waiting-dataset`: no approved binding yet, mia-data is working on `issue` (spec §3 step 1); `waiting-lock`:
    another job holds the record's raw-cache lock; `waiting-slot`: a host its stage job reads, or its root's
    budget, has no slot free, and the dataset holds nothing; `blocked`: the raw cache is over its quota, the
    stage waits;
    `dropped`: left out of the plan (still waiting at the timeout) and of the ready denominator. `manual` is
    in recorded histories and nothing reads it."""

    record: str
    group: str
    manual: bool
    status: str = "pending"
    volumes: int = 0
    reason: str = ""
    issue: int | None = None  # the dataset's issue number in the datasets repo, once looked up
    folder: str = ""  # <storage_root>/<folder>/binding.yaml is what the poller watches while waiting-dataset
    voxel_size_nm: dict[str, float] | None = None  # from the plan, handed to the stage job
    weight: float = 0.0  # the plan's weight, so the heaviest datasets are staged first
    rebuilds: int = 0  # times a degraded (missing) pyramid was staged again
    artifact: str = ""  # the staged artifact the dataset's volumes live in, from the binding
    jobs: list[str] = field(default_factory=list)  # workspaces of the jobs this dataset ran: its entries link them


@dataclass
class BufferState:
    """The durable state of one buffer issue's workflow, carried across continue_as_new."""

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
    # ponytail: one workspace path per job, in a state every stage write carries (a few hundred kB at the 2,000
    # datasets a sourcing pass is good for); the upgrade is paths relative to the work root
    pass_jobs: list[str] = field(default_factory=list)  # workspaces of the jobs the open pass submitted
    result: str = ""  # what the open pass found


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
    shelved | done-unpublished | unknown; `issue` is its dataset issue in the datasets repo, when looked up."""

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


def round_prefix(issue: int, round_id: str) -> str:
    """What the key of every stage job of the buffer round starts with, and no other round's."""
    return f"buf-{issue}-{round_id}-"


def _key_end(record: str) -> str:
    """What the key of every stage job of the record ends with, in any round."""
    return f"-{record[:40]}-{hashlib.sha256(record.encode()).hexdigest()[:8]}"


def job_key(issue: int, round_id: str, record: str, rebuild: int = 0) -> str:
    """csub job key of a dataset's stage job: unique per round, record and rebuild, within csub's 120 characters."""
    stage = f"stage{rebuild}" if rebuild else "stage"
    return f"{round_prefix(issue, round_id)}{stage}{_key_end(record)}"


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
