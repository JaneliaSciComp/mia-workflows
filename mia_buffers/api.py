"""buffer-api: the installation's registry as one small HTTP service. It holds the subjects (datasets, buffers,
requests) with their timelines and actions, the prepared datasets, the buffers with their volumes, the sampler
that serves their crops, the host approvals, the budgets and host slots, the repair agent's cases and the job
records, and it serves the page.

`BufferService.handle` does all routing and validation without sockets; `make_server` wraps it in the standard
library's threading HTTP server. Consumers are untrusted (spec training-buffers §7): bodies are validated
strictly and a consumer can only name its split.
"""

from __future__ import annotations

import base64
import hmac
import json
import logging
import math
import os
import random
import re
import shutil
import threading
import time
from collections import deque
from collections.abc import Callable, Iterable, Iterator
from dataclasses import asdict, replace
from datetime import UTC, datetime
from functools import lru_cache, partial
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path, PurePosixPath
from typing import Any, Literal, NamedTuple
from urllib.parse import parse_qsl, quote, unquote, urlparse, urlsplit

from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator

from mia_core.assets import ASSET_STATES
from mia_core.checkout import code_version
from mia_core.disk import Room, room
from mia_core.fs import require_local_dir
from mia_core.hosts import (
    HOST_RE,
    IMPORTED_KEY,
    PolicyError,
    approval_lines,
    covered,
    generate_policy,
    is_host_or_pattern,
    is_ip_literal,
    pattern_domain,
    placement_problem,
)
from mia_core.judge.policy import GATES, SUBJECT_KINDS, VERDICTS
from mia_core.layout import Layout
from mia_core.locks import LockDir
from mia_core.registry import read_token
from mia_core.transfers import MAX_ROWS, reduce_row
from mia_core.untrusted import neutralize, read_untrusted
from mia_data import config as mia_data_config
from mia_data.models import LabelEvent

from . import hostlimits, hostrest
from .config import PREP_STAGE_ACTIONS, STAGE_ACTIONS, Config, stage_word
from .dispatch import DispatchError, dispatcher_for
from .explore import (
    ANYTHING,
    DATASET_FILTERS,
    DATASET_SORTS,
    LACKS,
    NOTHING,
    PLAN_SORTS,
    Page,
    dataset_haystack,
    dataset_row,
    facets,
    lacks_filter,
    page_query,
    paged,
    plan_view,
    record_row,
    start_gaps,
)
from .hosts import HostCheck, Needed, asked_for, upgrade_rows
from .jobspec import levels_key
from .ledger import BOARD_STATUSES, EVENT_KINDS, Ledger, head_of
from .models import job_of, subject_of
from .peek import Peeker, PeekFailed
from .plan import bound_access, bound_labels, bound_scales, bound_shapes, build_plan, crop_text, human_bytes
from .repair import CATALOG, WORK_DIR
from .sampler import Draws, FrozenDraws, Level, Volume, capacity, draw, fits, misplaced, of_dims, servable
from .spec import DIMS, SpecError, load_prep_text, load_spec_text, shape_errors, spec_text_hash
from .specmap import facts
from .status import _in_pool, counted
from .stream import Changes
from .sync import scan_assets, scan_storage
from .throughput import by_day, by_level, by_minute, reliability, summary

RETRY_AFTER_S = 30
DISK_READ_S = 30  # the share's free space is read this often at most
# jobs a reservation never tells to wait for the share: a verify job follows its crop job with the record's lock
# in hand, and a snippet developer's job and the repair agent's diagnosis write little
NEVER_SHORT = ("verify", "snippet", "diagnose")
SLOT_FREED = "slot_freed"  # the signal that tells a waiting round to look for a slot now (the rounds' handler)
DEFAULT_SPLIT_SIZE = 256
MAX_N = 1024  # descriptors per request; consumers are untrusted (§7)
# no row = unprepared; `revoked`: withdrawn (spec autonomous-gates §6)
DATASET_STATES = ("in-progress", "prepared", "stopped", "revoked")
PEEK_SPLITS = ("train", "val", "test")  # what `GET /buffers/<id>/peek` may be asked for
PEEK_WAIT_S = 5.0  # how long a peek waits for the one before it; past that it is refused, so no queue builds up
CROP_PNG_LIMIT = 8 << 20  # a 256x256 PNG is kilobytes; the cap guards a tampered storage folder
# a job's gzipped record is kilobytes, an agent's with a long conversation a few megabytes; a larger file is not sent
JOB_RECORD_LIMIT = 16 << 20
CATALOG_REF_RE = re.compile(r"^[0-9a-f]{40}$")  # a commit, never a branch
log = logging.getLogger(__name__)
UI_NAME_RE = re.compile(r"^[A-Za-z0-9_-][A-Za-z0-9._-]*$")  # a file of the page by basename; no dotfile, no "/"
UI_TYPES = {
    ".html": "text/html; charset=utf-8",
    ".js": "text/javascript",
    ".css": "text/css",
    ".svg": "image/svg+xml",
    ".png": "image/png",
}
EMPTY_WINDOW_S = 3600  # the usage route's "last hour"
JSON_NULL: tuple[bytes, dict[str, str]] = (b"null", {"Content-Type": "application/json"})
# a dict (or None) goes out as JSON; bytes go out as-is, with the Content-Type the handler put in the headers;
# an iterator of bytes is streamed chunk by chunk until its reader leaves (`GET /stream`)
Response = tuple[int, dict | bytes | Iterator[bytes] | None, dict[str, str]]
# kind of subject -> its stage table: stage -> (phase, the actions it accepts) (spec webapp-actions §5.1)
SUBJECT_RULES = {"dataset": mia_data_config.STAGE_ACTIONS, "buffer": STAGE_ACTIONS, "prep": PREP_STAGE_ACTIONS}
# kind of subject -> a stage as it is called now: a write that was scheduled before a stage was renamed still
# says the old word, so every route that writes a stage takes it and stores the new one (spec overview §3.3,
# spec buffer-states §3.6)
STAGE_WORD = {"dataset": mia_data_config.stage_word, "buffer": stage_word, "prep": stage_word}
# where a round can go from any step: not steps of a lifecycle themselves
OFF_LINE = ("debugging", "failed", "blocked", "stopped", "cancelled")
# kind of subject -> its lifecycle as the page draws it: the stages of its table, in the table's order
LINES = {kind: [stage for stage in table if stage not in OFF_LINE] for kind, table in SUBJECT_RULES.items()}
# Shelving (spec shelved-subjects): a person sets a subject aside with a reason. Its stage stays; its status reads
# `shelved`, it takes `unshelve` alone, and a shelved dataset reads `shelved` to every plan and request. A subject
# in one of these phases (no round open) also takes `shelve`; so does one whose round waits for a person's
# verdict (`waiting`, and its stage takes `cancel`), and that shelve cancels the round first.
SHELVABLE = ("not started", "stopped", "done")
HOLD_ACTIONS = ("shelve", "unshelve")  # carried out by this service: the subject's workflow hears of neither
ISSUE_URL_RE = re.compile(r"^https://github\.com/([^/]+/[^/]+)/issues/(\d+)")
RECORD_ID_RE = re.compile(r"[a-z0-9][a-z0-9._-]{0,120}")  # a catalog record id (mia_data.catalog.ID_RE)
MAX_ASKED = 64  # GET /datasets/<record>/hosts: the most hosts one `ask` may name
DROP_QUIET_S = 60  # `dropped` is refused while a file under incoming/ changed this recently
# a key sent again this soon is the same click again (a retry after a lost answer) and is not checked a second
# time; later it is a new decision about an old notice, and the stage table applies to it like to any click
RETRY_WINDOW_S = 120
# How long a sent action counts as asked while its workflow has written nothing: the page offers no button for that
# long, then the stage's own again (a worker that is away must not hold a subject's buttons for ever).
ASKED_WAIT_S = 60

SERVING = ("serving",)  # the states of a version under which consumers draw (spec buffer-states §3.2)
UNAPPROVED = ("planning", "plan-review", "sourcing", "staged")  # a round not yet approved: picks the 409 message


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")


class BufferConfig(_Strict):
    spec_name: str
    spec_hash: str
    catalog_ref: str | None = None
    levels: list[int]
    patch: int
    size: dict[str, int] = {}  # voxels along the axes beyond y and x; none for a buffer of plane crops
    channels: int | Literal["all"]
    seed: int = 0
    tensorizer: str = "muvit-2d"
    tensorizer_params: dict = {}
    splits: dict[str, float]
    split_sizes: dict[str, int] = {}  # frozen list lengths for val and test
    recipe: dict | None = None
    plan_hash: str | None = None
    idle_hours: float = 72
    retire_after_days: float = 365
    auto_approve: bool = False
    max_empty_fraction: float = 0.05  # spec health: the share of empty answers (204) the page flags above


class LevelBody(_Strict):
    factor: int
    shape: list[int]
    scale_nm: dict[str, float]
    translation_nm: dict[str, float]

    @model_validator(mode="after")
    def _has_y_x(self) -> LevelBody:
        for name, mapping in (("scale_nm", self.scale_nm), ("translation_nm", self.translation_nm)):
            if "y" not in mapping or "x" not in mapping:
                raise ValueError(f"level {self.factor}: {name} needs y and x")
        return self


class CutBody(_Strict):
    """The axis a volume is cut along and each split's range of source voxels along it, first and one past last."""

    axis: Literal["t", "z", "y", "x"]
    ranges: dict[str, tuple[int, int]]


class VolumeBody(_Strict):
    path: str
    record: str
    axes: str
    shape: list[int]
    levels: list[LevelBody]
    split_planes: dict[str, list[int]]
    labels: dict[str, str] = {}
    weight: float
    channels_stored: int
    recipe: dict | None = None
    voxel_size_nm: dict[str, float]
    normalize: dict | None = None  # {"lo": [per channel], "hi": [per channel]} for normalize.scope volume|dataset
    artifact: str | None = None  # the staged artifact's id; without one the volume references its directory
    samples: dict[str, list[dict]] = {}  # planned crops per split of a sparse (0.6) artifact; {} for a 0.5 one
    dims: str = ""  # the record's dimensionality
    size: dict[str, int] = {}  # the size of its row's rule in the round's plan; none for plane crops
    cut: CutBody | None = None  # the volume's one cut; none for a volume whose planes were dealt


class ConsumerBody(_Strict):
    name: str
    host: str
    pid: int
    rank: int = 0
    split: str
    mode: Literal["local", "remote"] = "local"


class RecordBody(_Strict):
    path: str
    record: dict  # a missing or odd id is the planner's to report, not a reason to refuse the catalog


class RecordsBody(_Strict):
    records: list[RecordBody]


class PlanPage(_Strict):
    """The page of a plan's rows the designer asks for (explore.plan_view)."""

    limit: int = 50
    offset: int = 0
    sort: str | None = None
    dir: str = "asc"
    q: str = ""
    preparation: Literal["unprepared", "in-progress", "prepared"] | None = None


class PlanBody(_Strict):
    spec: str  # the spec's YAML text
    page: PlanPage | None = None  # with it: one page of joined rows and the plan's summary instead of every row


class MissingBody(_Strict):
    records: list[str] | None = None  # catalog record ids
    prep: int | None = None  # a preparation request's number
    spec: str | None = None  # a buffer spec's key


class PoolHostsBody(_Strict):
    """The pool whose hosts are asked for: a definition's (its YAML text) or that of a buffer's plan under review."""

    definition: str | None = None
    spec: str | None = None  # a buffer spec's key


class HostsActionBody(_Strict):
    """Approve or withdraw hosts for datasets (`records`) or for all of them (`all`) without starting a run."""

    action: Literal["approve", "withdraw"]
    hosts: list[str] = Field(min_length=1, max_length=20)
    records: list[str] = []
    all: bool = False

    @model_validator(mode="after")
    def _one_scope(self) -> HostsActionBody:
        if bool(self.records) == self.all:
            raise ValueError("give exactly one of records (not empty) and all")
        if not all(self.records):  # an empty id would name the rows for all datasets
            raise ValueError("a record id is not empty")
        return self


class BoardBody(_Strict):
    status: str
    reason: str | None = ""  # None: the row keeps its reason and its job while its status is the one written
    job: str | None = None
    at: float | None = None  # when the writer decided the status: the board keeps the row decided last
    host: str = ""  # the host the dataset waits for, where it waits for one


class EventBody(_Strict):
    kind: str
    issue: int | None = None
    event_id: str | None = None
    detail: str = ""


class SubjectBody(_Strict):
    kind: str
    ref: str
    source_digest: str = ""


class AdoptBody(_Strict):
    """A subject written under the number its route names: its key, its stage and what it carries."""

    key: str
    stage: str = "new"
    data: dict = {}


class EntryBody(_Strict):
    """One write of a round: a stage, a timeline entry (text with the marker that makes it once-only), or both.
    `data` rides with either, or goes alone: keys of the subject's data that this write replaces (a dataset's
    `sets`). Data alone moves nothing: the revision stays, and an action that was asked is still unanswered."""

    body: str = ""
    marker: str = ""
    round: str | None = None
    stage: str | None = None
    data: dict | None = None

    @model_validator(mode="after")
    def _something_to_write(self) -> EntryBody:
        if bool(self.body) != bool(self.marker):
            raise ValueError("an entry needs both its body and its marker")
        if not self.body and self.stage is None and self.data is None:
            raise ValueError("nothing to write: give a stage, an entry or data")
        return self


def _action_entry(action: dict) -> tuple[str, str]:
    """The timeline entry (body, marker) of an action that was carried out: who asked for what, and with what."""
    payload = action["payload"]
    text = f"**Action:** `{action['action']}` by `{action['actor']}`"
    if payload.get("plan_first"):
        text += " (plan first)"
    if payload.get("records"):
        text += f": {counted(len(payload['records']))}"
    if payload.get("record"):
        text += f": `{neutralize(payload['record'])}`"
    if note := payload.get("note"):
        # a note is quoted in the entry and mentions nobody (spec §2 non-goals)
        quiet = neutralize(note)[:16000].replace("@", "@\u200b")
        text += "\n\n" + "\n".join(f"> {line}" for line in quiet.splitlines())
    if spec := payload.get("spec"):  # the timeline, and so the issue, says exactly what ran
        fenced = neutralize(spec).replace("```", "` ` `")
        text += f"\n\n```yaml\n{fenced}{'' if fenced.endswith(chr(10)) else chr(10)}```"
    return text, f"<!-- mia: action {action['id']} -->"


class ActionBody(_Strict):
    """One thing a person (or a worker for a request) asks of a subject (spec webapp-actions §4.2)."""

    action: Literal[
        "go",
        "resume",
        "approve",
        "reject",
        "revoke",
        "retire",
        "dropped",
        "retry",
        "cancel",
        "stop",
        "shelve",
        "unshelve",
        "recheck",
        "edit",
    ]
    key: str | None = None  # the sender's own name for this request: a repeat is the same action
    # the subject's revision the sender was looking at: required of a verdict, checked on any action that has it
    revision: int | None = None
    run: str | None = None  # stop: the run to end; one that is over already is not replaced by a later run
    set: str | None = None  # a dataset's verdict: the set of crops it is about (spec judge-decides §5.4)
    note: str = ""  # reject: the feedback for the agent; shelve: why it can wait
    root: str | None = None  # a worker's go: the root request this round is charged to
    actor: str | None = None  # a worker's name for itself (`prep:<number>`); needs the worker token
    # a buffer's or a request's go: the YAML text that runs (default: the stored one); a buffer's edit: its new text
    spec: str | None = None
    plan_first: bool = False  # a buffer's go: stop at the plan and wait for an approve before staging anything
    records: list[str] = []  # a buffer's revoke: the records that leave it
    record: str | None = None  # dropped: the dataset whose files are in place; retry: the one to stage again
    job: str | None = None  # retry: the address of the record of the stage job that failed
    approve_hosts: list[str] = []  # a start action: hosts the run needs that the person checked (spec host-approval §5)
    approve_for: Literal["datasets", "all"] = "datasets"  # approve_hosts: for the run's datasets that need them, or all


class SpecBody(_Strict):
    """A buffer spec saved as a new subject, and run when `action` is `go`; or a preparation request, always run."""

    spec: str
    action: Literal["go"] | None = None
    plan_first: bool = False
    key: str | None = None
    approve_hosts: list[str] = []  # a preparation request: hosts the run needs that the person checked
    approve_for: Literal["datasets", "all"] = "datasets"
    buffer: int | None = None  # a preparation request: the number of the buffer whose Prepare step filed it


class RefusalBody(_Strict):
    state: Literal["refused"]
    detail: str


# a case is in work (`open`, `working`, `waiting`) or has ended: `resolved`, `dropped` (somebody acted), or
# `gave-up` (the repair agent could not repair it; the case says what it takes). Whether a human is needed is the
# subject's status to say, never a case's (spec overview §4).
CASE_STATES = ("open", "working", "waiting", "resolved", "gave-up", "dropped")
# what `GET /cases` lists whatever its age: the sweep reads what it gave up on for as long as the case stands
CASES_OPEN = ("open", "working", "waiting", "gave-up")
CaseState = Literal["open", "working", "waiting", "resolved", "gave-up", "dropped"]


# what `status_of` gives
STATUSES = ("shelved", "needs catalog", "in repair", "needs human", "done", "not started", "working")


def judge_looks(row: dict) -> bool:
    """Whether an active crop judge still owes its verdict on the set under review (spec overview §3.5): a
    dataset at `review` whose round says so of that set in `sets.judging`. Automation has the next move."""
    sets = (row.get("data") or {}).get("sets") or {}
    looked_at = sets.get("judging")
    return row["kind"] == "dataset" and row["stage"] == "review" and bool(looked_at) and looked_at == sets.get("review")


def with_status(row: dict, statuses: dict[str, str]) -> dict:
    """A dataset's row with its subject's `status` (`BufferService._dataset_statuses`), as it is when it has no
    subject."""
    status = statuses.get(row["id"])
    return {**row, "status": status} if status else row


def status_of(phase: str, shelved: bool, repair: dict | None, acting: bool, busy: bool = False) -> str:
    """Who moves the subject next, the one word a person reads and the only one that says a human is needed
    (spec overview §3.2): `shelved`, `needs catalog`, `in repair`, `needs human`, `done`, `not started` or
    `working`. `repair` is the repair agent's case about the subject as it stands (`BufferService._repair_of`),
    `acting` whether the agent carries its cases out. A case with steps left makes the subject `in repair` at
    any phase: a stage its own step produced (`cancelled` before its resume) is part of the repair. A case that
    waits for the catalog to take a fix of the subject's record (`awaits`) makes it `needs catalog`: the person
    who has to act is outside this system. One the agent gave up on needs a human wherever it left the
    subject. `busy` (`BufferService._busy`): at a stage that waits, automation has the next move and no person
    is needed yet, so the subject is `working`."""
    if shelved:
        return "shelved"
    state = repair["state"] if repair else None
    awaits = repair.get("awaits") if repair else None
    if acting and state in ("open", "working") and awaits == CATALOG and phase in ("stopped", "waiting"):
        return "needs catalog"
    if acting and (
        state == "working"
        or (state == "open" and phase in ("working", "waiting", "stopped"))
        or (state == "waiting" and phase in ("waiting", "stopped"))
    ):
        return "in repair"
    if state == "gave-up":
        return "needs human"
    if phase in ("done", "not started", "working"):
        return phase
    return "working" if busy else "needs human"


REPAIR_REPORT = "repair"  # the ledger's key of the repair agent's last sweep (`PUT /repair`)
REPORT_STALE = 3  # a sweep's report is overdue once this many of its periods passed with none after it
REPORT_EVERY_S = 600.0  # the period of a report that names none


RELIABLE_DAYS = 7  # a host's reliability figure is over this many days


def _least_reliable(figure: dict) -> int:
    """The place of a reliability figure in a list that names the least reliable host first: one with no figure
    is last."""
    return 101 if figure["percent"] is None else figure["percent"]


def _under(name: str, host: str) -> bool:
    """Whether the name is the host, or under it when the host is a pattern `*.<domain>`."""
    return name == host or covered(name, host)


def _held_under(table: dict[str, list], host: str) -> list:
    """What the table holds for the host and, when the host is a pattern, for every name under it."""
    if pattern_domain(host) is None:  # nothing is under an exact name
        return table.get(host, [])
    return [value for name, values in table.items() if _under(name, host) for value in values]


class HostFacts(NamedTuple):
    """What the Hosts routes read every host's entry from, read once per request (`BufferService._host_facts`)."""

    rows: list[dict]  # every approval row
    base: list[str] | None  # the hosts the base policy allows, None when it cannot be read
    refused: dict[str, list[str]]  # record -> the hosts its jobs were refused
    records: dict[str, dict]  # record -> its entry in the newest catalog
    needed: Needed  # host -> the records of the newest catalog that need it
    run: set[str]  # the records that have a dataset subject
    owned: dict[str, list[dict]]  # the approval rows by the dataset each is for; "": for all datasets

    def rows_of(self, record: str) -> list[dict]:
        """The rows that can approve a host for the dataset: those for all datasets and its own. With "", the
        rows for all."""
        return self.owned.get("", []) + (self.owned.get(record, []) if record else [])


class Repairs(NamedTuple):
    """What the repair agent has on the subjects, read once for many views."""

    acting: bool  # its last sweep ran in `act` mode: a case in work is being carried out
    cases: dict[tuple[str, int], dict]  # (kind, number) -> the subject's newest case in work or given up on


class CaseBody(_Strict):
    """A case the repair agent opens: what is stuck (a subject, or with no number something left behind), the rule
    that matched and what was seen (spec cleaner §4.8)."""

    kind: str
    number: int | None = None
    key: str
    rule: str
    state: CaseState = "open"
    data: dict = {}


class CaseUpdate(_Strict):
    state: CaseState | None = None
    rule: str | None = None
    data: dict | None = None


class TerminateBody(_Strict):
    namespace: str
    id: str
    run_id: str
    reason: str


class RefusedHostsBody(_Strict):
    hosts: list[str] = Field(max_length=20)  # hosts a job of the dataset was refused (`host_not_allowed`)
    round: str = ""  # the run whose job was refused them, where there is one


class WorkerBody(_Strict):
    commit: str | None  # the commit the checkout was at when the worker started; None when it could not tell
    code: str | None = None  # the digest of the code it loaded (`mia_core.checkout.code_digest`)


class AssessmentBody(_Strict):
    """One assessment as `mia_core.judge.policy.new_assessment` shapes it (spec autonomous-gates §5)."""

    model_config = ConfigDict(extra="forbid", protected_namespaces=())  # `model` is a field, not a namespace

    id: str
    gate: str
    subject: SubjectBody
    verdict: str
    by: str
    at: str
    policy_version: int
    confidence: float | None = None
    findings: list[dict] = []
    summary: str = ""
    supersedes: str | None = None
    evidence_digest: str = ""
    checks: dict | None = None
    model: str = ""
    prompt_version: str = ""
    coverage: dict | None = None
    action: int | None = None


class ReserveBody(_Strict):
    reservation_id: str
    kind: str
    usd: float = 0.0
    caps: dict[str, float] = {}
    hosts: list[str] = []  # the hosts the job is given for its dataset: it takes a slot on each
    record: str = ""  # the address the job's record will have
    namespace: str = ""  # the round that asks, to wake when a slot it waits for is freed: its Temporal namespace
    workflow: str = ""  # and its workflow id


class RoomBody(_Strict):
    caps: dict[str, float] = {}
    hosts: list[str] = []
    # the reservations the look is for, each with the hosts it waits for a slot on: noted as waiting at the look
    waiting: dict[str, list[str]] = {}
    renew: str = ""  # every noted reservation whose name begins with this still waits: a round's own
    gone: list[str] = []  # reservations that wait no longer
    namespace: str = ""  # the round that looks, to wake when a slot it waits for is freed: its Temporal namespace
    workflow: str = ""  # and its workflow id


class TurnJob(_Strict):
    """One job of a round's waiting list."""

    reservation: str
    kind: str = "stage"
    hosts: list[str] = []  # the hosts the job is given for its dataset: it takes a slot on each
    weight: float = 0.0  # its dataset's weight: the heaviest is given its reservation first
    record: str = ""  # the address the job's record will have
    dataset: str = ""  # the dataset it stages
    due: float = 0.0  # the time before which it asks for nothing: its dataset's next attempt is not due
    attempt: int = 0  # the jobs of its dataset that failed before it


class TurnsBody(_Strict):
    name: str  # the list: one sourcing pass of a round
    generation: int  # raised with every write; a lower one than the list holds is stale
    joined: list[TurnJob] = []
    left: list[str] = []  # reservations that wait no longer
    whole: bool = False  # `joined` is the whole list
    closed: bool = False  # the pass ended: the list is closed for good


class TurnBody(_Strict):
    name: str
    generation: int
    caps: dict[str, float] = {}
    skip: list[str] = []  # reservations whose job could not start now whatever is free (a lock, the quota)
    give: bool = True  # false: say what the list holds and give nothing


class ReservationBody(_Strict):
    reservation_id: str


class StartedBody(_Strict):
    name: str
    reservation_id: str


class SettleBody(_Strict):
    reservation_id: str
    usd: float | None = None
    fetched_bytes: int = 0
    staged_bytes: int = 0


def _data(name: str) -> Any:
    """A sort key: the named field of a row's `data` (an asset without a row has none)."""
    return lambda row: (row.get("data") or {}).get(name)


# what a paged list may be sorted by: the name the page sends -> the row's value for it
ASSET_SORTS = {
    "dataset": lambda row: row.get("record"),
    "artifact": lambda row: row["key"],
    "state": _data("state"),
    "bytes": _data("bytes"),
    "last_used": _data("last_used"),
    "buffers": lambda row: len(row.get("refs") or []),
    "levels_key": _data("levels_key"),
    "job": _data("job"),
}
LOCK_SORTS = {
    name: (lambda row, name=name: row.get(name)) for name in ("kind", "key", "owner", "taken_at", "heartbeat_at")
}


def _field(name: str) -> Any:
    """A sort key: the named field of a row."""
    return lambda row: row.get(name)


SUBJECT_SORTS = {name: _field(name) for name in ("key", "kind", "stage", "status", "updated", "number")}
BUFFER_SORTS = {
    "buffer": _field("id"),
    "spec": lambda row: _spec_name(row),
    "updated": lambda row: (row.get("latest_event") or {}).get("at"),
    "volumes": _field("volumes"),
    "missing": _field("missing"),
    "consumers_seen": _field("consumers_seen"),
    "draws_today": _field("draws_today"),
}
BOARD_SORTS = {
    "dataset": _field("record"),
    "status": _field("status"),
    "job": _field("job"),
    "updated": _field("updated_at"),
    "bytes": _field("bytes"),
    "raw": _field("raw_bytes"),
    "staged": _field("staged_bytes"),
}
EVENT_SORTS = {name: _field(name) for name in ("seq", "kind", "at")}
VOLUME_SORTS = {"volume": _field("id"), "draws": _field("draws"), "missing": _field("missing")}
CONSUMER_SORTS = {name: _field(name) for name in ("name", "host", "split", "rank", "last_seen")}
USAGE_SORTS = {name: _field(name) for name in ("day", "draws", "consumers", "empty")}
ROUND_ID_RE = re.compile(r"^i(\d+)-e(\d+)$")  # a buffer's id: i<its spec's number>-e<the go that started the round>


def _round_of(buffer: str) -> tuple[int, int]:
    """(the spec's number, the round's event) of a buffer id; (0, 0) for an id that is not a round's."""
    found = ROUND_ID_RE.match(buffer)
    return (int(found.group(1)), int(found.group(2))) if found else (0, 0)


def _spec_name(buffer: dict) -> str | None:
    """What a buffer's spec is called: the name its config recorded, else its spec's key."""
    return (buffer.get("config") or {}).get("spec_name") or buffer.get("spec")


def _subject_haystack(row: dict) -> tuple:
    return (row["key"], row["stage"], row["status"])


def _asset_haystack(row: dict) -> tuple:
    data = row.get("data") or {}
    return (row["key"], row.get("record"), data.get("state"), data.get("job"), data.get("levels_key"))


ROUND_REF_RE = re.compile(r"^i(\d+)-e")  # a round id starts a crop set's ref: i<subject number>-e<event>


def _assessed_record(
    subject: dict, numbers: dict[int, str], artifacts: dict[str, str], heads: dict[str, str]
) -> str | None:
    """The dataset a decision is about: a staged artifact's record, the dataset of the round a crop set came from,
    or, for a snippet PR's head, the dataset whose crops were made from that head (`heads`: head -> record)."""
    ref = str(subject.get("ref") or "")
    if subject.get("kind") == "artifact":
        return artifacts.get(ref.rsplit("/", 1)[-1])
    if subject.get("kind") == "crop_set" and (found := ROUND_REF_RE.match(ref)):
        return numbers.get(int(found.group(1)))
    if subject.get("kind") == "pr_head":
        return heads.get(head_of(subject) or "")
    return None


@lru_cache(maxsize=256)
def _spec_records(text: str) -> tuple[str, ...]:
    """The records a preparation spec's text names: parsed once per text, which a request's rows repeat."""
    try:
        return tuple(load_prep_text(text).records)
    except SpecError:
        return ()


def _prep_records(request: dict) -> list[str]:
    """The records a preparation request's stored spec names; none when it selects by rule or does not parse."""
    return list(_spec_records(str((request.get("data") or {}).get("spec") or "")))


class HttpError(Exception):
    def __init__(self, status: int, message: str):
        super().__init__(message)
        self.status = status


def _parse[Model: _Strict](model: type[Model], body: bytes) -> Model:
    try:
        return model.model_validate_json(body or b"null")
    except ValidationError as error:
        raise HttpError(422, str(error)) from None


def _int(query: dict[str, str], key: str, default: int | None = None, *, low: int, high: int) -> int:
    value = query.get(key)
    if value is None and default is not None:
        return default
    try:
        parsed = int(value or "")
    except ValueError:
        raise HttpError(422, f"query {key} must be an integer") from None
    if not low <= parsed <= high:
        raise HttpError(422, f"query {key} must be between {low} and {high}, got {parsed}")
    return parsed


def _dims(query: dict[str, str]) -> list[str]:
    """The dimensionalities a consumer draws (`dims=2D,3D`); none named is all of them."""
    named = [dims for dims in query.get("dims", "").split(",") if dims]
    if unknown := [dims for dims in named if dims not in DIMS]:
        raise HttpError(422, f"query dims names {unknown}; a dimensionality is one of {list(DIMS)}")
    return named


# (method, pattern, handler, capability): consumer and read routes are open, worker routes need the bearer token
ROUTES = [
    ("PUT", re.compile(r"^/buffers/([^/]+)$"), "put_buffer", "worker"),
    ("PUT", re.compile(r"^/buffers/([^/]+)/volumes/([^/]+)$"), "put_volume", "worker"),
    ("POST", re.compile(r"^/buffers/([^/]+)/consumers$"), "add_consumer", "consumer"),
    ("GET", re.compile(r"^/buffers/([^/]+)/next$"), "next", "consumer"),
    ("GET", re.compile(r"^/buffers/([^/]+)/split/([^/]+)$"), "split", "consumer"),
    ("GET", re.compile(r"^/buffers/([^/]+)/status$"), "status", "consumer"),
    ("GET", re.compile(r"^/buffers/([^/]+)/peek$"), "peek", "read"),  # a crop to look at; the buffer keeps no trace
    ("GET", re.compile(r"^/buffers$"), "list_buffers", "read"),
    ("PUT", re.compile(r"^/buffers/([^/]+)/datasets/([^/]+)$"), "put_board", "worker"),
    ("GET", re.compile(r"^/buffers/([^/]+)/datasets$"), "board", "read"),
    ("POST", re.compile(r"^/buffers/([^/]+)/events$"), "add_event", "worker"),
    ("GET", re.compile(r"^/buffers/([^/]+)/events$"), "events", "read"),
    ("DELETE", re.compile(r"^/buffers/([^/]+)/refs$"), "retire", "worker"),
    ("PUT", re.compile(r"^/assets/([a-z]+)/(.+)$"), "put_asset", "worker"),
    ("GET", re.compile(r"^/assets/([a-z]+)/(.+)$"), "get_asset", "read"),
    ("GET", re.compile(r"^/assets/([a-z]+)$"), "list_assets", "read"),
    ("PUT", re.compile(r"^/records/([^/]+)$"), "put_records", "worker"),
    ("PUT", re.compile(r"^/transfers/(.+)$"), "put_transfers", "worker"),
    ("GET", re.compile(r"^/records$"), "records", "read"),
    ("GET", re.compile(r"^/catalogs$"), "catalogs", "read"),
    ("GET", re.compile(r"^/datasets$"), "list_datasets", "read"),
    ("GET", re.compile(r"^/catalog/datasets$"), "catalog_datasets", "read"),
    ("GET", re.compile(r"^/catalog/datasets/([^/]+)$"), "catalog_dataset", "read"),
    ("PUT", re.compile(r"^/datasets/([^/]+)$"), "put_dataset", "worker"),
    ("GET", re.compile(r"^/datasets/([^/]+)$"), "get_dataset", "read"),
    ("PUT", re.compile(r"^/datasets/([^/]+)/hosts$"), "put_refused_hosts", "worker"),
    ("GET", re.compile(r"^/datasets/([^/]+)/hosts$"), "refused_hosts", "read"),
    ("GET", re.compile(r"^/crops/([^/]+)/([^/]+)/(raw|overlay)\.png$"), "crop_png", "read"),
    ("GET", re.compile(r"^/gallery/i(\d+)-e(\d+)/([0-9a-f]{40})/([^/]+)/(raw|overlay)\.png$"), "gallery_png", "read"),
    ("GET", re.compile(r"^/jobs/(.+)$"), "job_record", "read"),
    ("POST", re.compile(r"^/plan$"), "plan", "read"),  # a POST only to carry the spec text; it writes nothing
    ("POST", re.compile(r"^/specs/parse$"), "parse_spec", "read"),  # the same: the spec as the service reads it
    ("POST", re.compile(r"^/sync/datasets$"), "sync_datasets", "worker"),
    ("POST", re.compile(r"^/sync/assets$"), "sync_assets", "worker"),
    ("GET", re.compile(r"^/locks$"), "locks", "read"),
    ("PUT", re.compile(r"^/assessments/([^/]+)$"), "put_assessment", "worker"),
    ("GET", re.compile(r"^/assessments/([^/]+)$"), "get_assessment", "read"),
    ("GET", re.compile(r"^/assessments$"), "list_assessments", "read"),
    ("GET", re.compile(r"^/decisions$"), "decisions", "read"),
    ("POST", re.compile(r"^/budgets/([^/]+)/reserve$"), "reserve", "worker"),
    ("POST", re.compile(r"^/budgets/([^/]+)/settle$"), "settle", "worker"),
    ("POST", re.compile(r"^/budgets/([^/]+)/room$"), "room", "worker"),
    ("POST", re.compile(r"^/budgets/([^/]+)/turns$"), "turns", "worker"),
    ("POST", re.compile(r"^/budgets/([^/]+)/turn$"), "turn", "worker"),
    ("POST", re.compile(r"^/budgets/([^/]+)/started$"), "started", "worker"),
    ("POST", re.compile(r"^/budgets/([^/]+)/release$"), "release", "worker"),
    ("POST", re.compile(r"^/budgets/([^/]+)/reservation$"), "reservation", "worker"),
    ("GET", re.compile(r"^/budgets/([^/]+)$"), "get_budget", "read"),
    ("GET", re.compile(r"^/budgets$"), "list_budgets", "read"),
    ("DELETE", re.compile(r"^/buffers/([^/]+)/volumes/([^/]+)$"), "delete_volume", "worker"),
    ("GET", re.compile(r"^/buffers/([^/]+)/volumes$"), "volumes", "read"),
    ("GET", re.compile(r"^/buffers/([^/]+)/consumers$"), "consumers", "read"),
    ("GET", re.compile(r"^/$"), "page", "read"),
    ("GET", re.compile(r"^/ui/([^/]+)$"), "ui", "read"),
    ("GET", re.compile(r"^/meta$"), "meta", "read"),
    ("GET", re.compile(r"^/usage/([^/]+)$"), "usage", "read"),
    ("PUT", re.compile(r"^/keeper$"), "put_keeper", "worker"),
    ("GET", re.compile(r"^/keeper$"), "keeper", "read"),
    ("PUT", re.compile(r"^/subjects/([a-z]+)/(\d+)$"), "adopt_subject", "worker"),
    ("GET", re.compile(r"^/subjects/([a-z]+)$"), "list_subjects", "read"),
    ("GET", re.compile(r"^/subjects/([a-z]+)/(.+)$"), "get_subject", "read"),
    ("GET", re.compile(r"^/subjects$"), "by_status", "read"),
    ("GET", re.compile(r"^/lookup$"), "lookup", "read"),
    ("GET", re.compile(r"^/stream$"), "stream", "read"),
    ("POST", re.compile(r"^/timeline/([a-z]+)/(\d+)$"), "append_entry", "worker"),
    ("GET", re.compile(r"^/timeline/([a-z]+)/(\d+)$"), "timeline", "read"),
    # the routes the page's buttons call: no token; JSON from this origin only (`_guard_action`)
    ("POST", re.compile(r"^/datasets/([^/]+)/actions$"), "dataset_action", "action"),
    ("POST", re.compile(r"^/specs$"), "put_spec", "action"),
    ("POST", re.compile(r"^/specs/([^/]+)/actions$"), "spec_action", "action"),
    ("POST", re.compile(r"^/prep$"), "file_prep", "action"),
    ("POST", re.compile(r"^/prep/(\d+)/actions$"), "prep_action", "action"),
    ("GET", re.compile(r"^/actions/(\d+)$"), "get_action", "read"),
    ("PUT", re.compile(r"^/actions/(\d+)$"), "refuse_action", "worker"),
    ("GET", re.compile(r"^/health$"), "health", "read"),
    ("GET", re.compile(r"^/run/([a-z]+)/(\d+)$"), "run_status", "read"),
    ("POST", re.compile(r"^/hosts/missing$"), "hosts_missing", "read"),
    ("POST", re.compile(r"^/hosts/pool$"), "pool_hosts", "read"),  # a POST only to carry a definition's text
    ("POST", re.compile(r"^/hosts/actions$"), "hosts_action", "action"),
    ("GET", re.compile(r"^/hosts$"), "host_summaries", "read"),
    ("GET", re.compile(r"^/hosts/([^/]+)/minutes$"), "host_minutes", "read"),
    ("GET", re.compile(r"^/hosts/([^/]+)$"), "host_levels", "read"),
    ("POST", re.compile(r"^/cases$"), "open_case", "worker"),
    ("PUT", re.compile(r"^/cases/(\d+)$"), "update_case", "worker"),
    ("GET", re.compile(r"^/cases$"), "cases", "read"),
    ("GET", re.compile(r"^/cases/(\d+)$"), "case", "read"),
    ("PUT", re.compile(r"^/repair$"), "put_repair_report", "worker"),
    ("GET", re.compile(r"^/repair$"), "repair_report", "read"),
    ("PUT", re.compile(r"^/workers/([^/]+)$"), "put_worker", "worker"),
    ("GET", re.compile(r"^/workers$"), "workers", "read"),
    ("GET", re.compile(r"^/runs$"), "runs", "read"),
    ("POST", re.compile(r"^/runs/terminate$"), "terminate_run", "worker"),
    ("GET", re.compile(r"^/schedules$"), "schedules", "read"),
]


class BufferService:
    """Routes → ledger operations. One train rng per buffer, seeded from the config; frozen lists seeded per split."""

    def __init__(
        self,
        ledger: Ledger,
        stale_s: float = 300.0,
        *,
        token: str | None = None,
        storage_root: Path | None = None,
        layout: Layout | None = None,
        snippets_layout: Layout | None = None,
        snippets_repo: str | None = None,
        raw_root: Path | None = None,
        staged_root: Path | None = None,
        locks: LockDir | None = None,
        archive_dir: Path | None = None,
        meta: dict | None = None,
        ui_dir: Path | None = None,
        dispatcher: Any = None,
        hosts: HostCheck | None = None,
        peeker: Any = None,
        headroom_bytes: float = 0.0,
        disk_usage: Callable[[Path], Any] = shutil.disk_usage,
    ):
        self.ledger = ledger
        # quota.headroom_bytes: no job is reserved while the roots jobs fill have less free (0: never held)
        self.headroom_bytes = headroom_bytes
        self.disk_usage = disk_usage  # what reads a filesystem's free space (a test's stand-in)
        self._disk_kept: tuple[float, Room] | None = None  # (when it was read, the reading)
        self._disk_lock = threading.Lock()  # one request reads the share; the others go on with the last reading
        self.peeker = peeker  # draws a peek's crop (`peek.Peeker`, or a test's stand-in); None: no harness, no peek
        self._peek_lock = threading.Lock()  # one harness process at a time, however many pages ask
        self.hosts = hosts  # which hosts a run needs that the csub policy lacks; None cannot say
        # the way to Temporal (`dispatch.Dispatcher`, or a test's stand-in); None reaches no workflow
        self.dispatcher = dispatcher
        self.token = token  # None disables the worker check (tests, a dev service)
        self.stale_s = stale_s
        self.storage_root = storage_root  # mia-data's published datasets; None disables the datasets sync
        # where the rounds' jobs work and leave their records, for a round's crops before they are saved and for
        # the records the page shows; None: neither is served
        self.layout = layout
        # where autodev's jobs on the snippets repo leave their records, and the directory they are under there
        # (`<owner>__<repo>`, autodev's `repo_slug`); None: that service's records are not served
        self.snippets_layout = snippets_layout if snippets_repo else None
        self.snippets_slug = (snippets_repo or "").replace("/", "__")
        self._limits: dict[str, tuple[int, dict]] = {}  # host -> (the minute it was computed in, `_learned`'s answer)
        self.raw_root, self.staged_root = raw_root, staged_root  # the assets sync scans these; None skips one
        self.locks = locks  # the workers' lock files, shown read-only; None shows none
        self.archive_dir = archive_dir  # a retire writes the buffer's draws here; None keeps them (a dev service)
        self.meta = meta  # what the page needs from mia.yaml (page_meta); None answers nulls
        self.ui_dir = ui_dir  # the page's files; None serves no page
        self.changes = Changes()  # every write to a subject is announced here; `GET /stream` follows it
        # (kind, number) -> (the action sent to its workflow, when): there until the workflow writes anything.
        # ponytail: in memory, so a restart forgets it and the page offers the stage's buttons again for the
        # rest of the minute; a column on `actions` if that ever matters.
        self._asked: dict[tuple[str, int], tuple[dict, float]] = {}
        self._empty: dict[str, deque[float]] = {}  # per buffer, the times of the last hour's 204s
        self._rng: dict[str, random.Random] = {}
        self._lock = threading.Lock()
        self._auto_lock = threading.Lock()  # held by `_auto_approve` around its selection and its write
        self._sync_lock = threading.Lock()
        self._record_rows: tuple[str | None, list[dict]] = (None, [])  # a catalog ref's rows never change
        # (catalog ref, the refused hosts) -> (its records by id, the hosts they need): neither changes for the pair
        self._catalog_hosts: tuple[Any, tuple[dict[str, dict], Needed]] = (None, ({}, {}))
        self._last_plan: tuple[Any, dict] = (None, {})  # the last plan built, with what it was built from

    def _authorized(self, headers: dict[str, str]) -> bool:
        if self.token is None:
            return True
        given = {key.lower(): value for key, value in headers.items()}.get("authorization", "")
        return hmac.compare_digest(given.encode(), f"Bearer {self.token}".encode())

    def handle(
        self, method: str, path: str, query: dict[str, str], body: bytes, headers: dict[str, str] | None = None
    ) -> Response:
        try:
            for route_method, pattern, name, capability in ROUTES:
                match = pattern.match(path)
                if match and route_method == method:
                    if capability == "worker" and not self._authorized(headers or {}):
                        return 401, {"error": "unauthorized"}, {}
                    segments = [unquote(group) for group in match.groups()]  # volume ids hold "/" (record/v0.zarr)
                    if capability == "action":
                        self._guard_action(headers or {})
                        return getattr(self, f"_{name}")(*segments, query=query, body=body, headers=headers or {})
                    return getattr(self, f"_{name}")(*segments, query=query, body=body)
            raise HttpError(404, f"no route {method} {path}")
        except HttpError as error:
            return error.status, {"error": str(error)}, {}
        except Exception as error:  # a bug answers 500 instead of dropping the connection
            log.exception("%s %s failed", method, path)
            return 500, {"error": f"{type(error).__name__}: {error}"}, {}

    def _config(self, buffer: str) -> BufferConfig:
        config = self.ledger.buffer(buffer)
        if config is None:
            raise HttpError(404, f"unknown buffer {buffer}")
        return BufferConfig.model_validate(config)

    def _serving(self, buffer: str) -> BufferConfig:
        """The config of a buffer consumers may use. An allowlist (spec autonomous-gates §3): the version's state,
        which is the kind of its latest event, must be `serving`. `retired` is 410; a round not yet approved, a
        `stopped`, or no event at all (a hand registration that never authorized the buffer) is 409 with the
        reason."""
        config = self._config(buffer)
        kind = (self.ledger.latest_event(buffer) or {}).get("kind")
        if kind == "retired":
            raise HttpError(410, "buffer retired")
        if kind in SERVING:
            return config
        if kind is None:
            raise HttpError(409, "buffer has no approved event")
        if kind in UNAPPROVED:
            raise HttpError(409, "buffer not approved")
        raise HttpError(409, "buffer stopped")

    def _consumer(self, buffer: str, query: dict[str, str]) -> str:
        consumer_id = query.get("consumer", "")
        if not self.ledger.touch(buffer, consumer_id):
            raise HttpError(404, f"unknown consumer {consumer_id!r} for buffer {buffer}")
        return consumer_id

    def _put_buffer(self, buffer: str, *, query: dict[str, str], body: bytes) -> Response:
        config = _parse(BufferConfig, body)
        self.ledger.put_buffer(buffer, config.model_dump())
        with self._lock:
            self._rng.pop(buffer, None)
        return 200, {"buffer": buffer}, {}

    def _put_volume(self, buffer: str, volume_id: str, *, query: dict[str, str], body: bytes) -> Response:
        config = self._config(buffer)
        parsed = _parse(VolumeBody, body)
        levels = tuple(
            Level(level.factor, tuple(level.shape), level.scale_nm, level.translation_nm) for level in parsed.levels
        )
        factors = [level.factor for level in levels]
        if not factors or factors[0] != 1 or not set(config.levels) <= set(factors):
            raise HttpError(422, f"pyramid levels {factors} do not cover the buffer's levels {config.levels}")
        volume = Volume(
            id=volume_id,
            path=parsed.path,
            record=parsed.record,
            axes=parsed.axes,
            shape=tuple(parsed.shape),
            levels=levels,
            split_planes={split: tuple(planes) for split, planes in parsed.split_planes.items()},
            labels=parsed.labels,
            weight=parsed.weight,
            channels_stored=parsed.channels_stored,
            recipe=parsed.recipe,
            voxel_size_nm=parsed.voxel_size_nm,
            normalize=parsed.normalize,
            artifact=parsed.artifact,
            samples={split: tuple(candidates) for split, candidates in parsed.samples.items()},
            dims=parsed.dims,
            size=parsed.size,
            cut=parsed.cut.model_dump() if parsed.cut else None,
        )
        if len(volume.shape) != len(volume.axes):
            raise HttpError(422, f"shape {volume.shape} does not match axes {volume.axes!r}")
        reason = fits(volume, config.patch, config.levels)
        if reason is None and config.size and (volume.cut is None or not any(volume.samples.values())):
            # a uniform plane and centre has no size, and a dealt plane says nothing of a crop deeper than one
            reason = "a buffer with a size takes only volumes with a cut and candidates"
        if reason is None and volume.cut is not None:
            try:
                reason = misplaced(volume, config.patch, config.size)
            except (KeyError, TypeError, ValueError) as error:  # a candidate that is not what the harness writes
                reason = f"a candidate is malformed: {type(error).__name__}: {error}"
        if reason:
            raise HttpError(422, reason)
        staged = parsed.artifact or str(PurePosixPath(parsed.path).parent)  # the artifact, else its directory
        # a rebuild under a new artifact (or new candidates) invalidates every frozen row: they index candidates
        cleared = self.ledger.put_volume(buffer, volume, refs=[("staged", staged), ("raw", parsed.record)])
        return 200, {"buffer": buffer, "volume": volume_id, "frozen_cleared": cleared}, {}

    # --- the registry: what exists on disk, and which buffers use it -----------------------------

    def _put_asset(self, kind: str, key: str, *, query: dict[str, str], body: bytes) -> Response:
        try:
            data = json.loads(body)
        except ValueError as error:
            raise HttpError(422, f"invalid JSON: {error}") from None
        if not isinstance(data, dict):
            raise HttpError(422, "an asset is a JSON object")
        if "state" in data and data["state"] not in ASSET_STATES:
            raise HttpError(422, f"state must be one of {list(ASSET_STATES)}, got {data['state']!r}")
        return 200, {"kind": kind, "key": key, "data": self.ledger.put_asset(kind, key, data)}, {}

    def _get_asset(self, kind: str, key: str, *, query: dict[str, str], body: bytes) -> Response:
        data, refs = self.ledger.asset(kind, key), self.ledger.refs(kind, key)
        if data is None and not refs:
            raise HttpError(404, f"no {kind} asset {key}")
        return 200, {"kind": kind, "key": key, "data": data, "refs": refs}, {}

    @staticmethod
    def _page_of(query: dict[str, str], sorts: dict[str, Any]) -> Page | None:
        """The page a list route is asked for (None: the whole list, as the workers call it); 422 on a bad one."""
        try:
            return page_query(query, sorts)
        except ValueError as error:
            raise HttpError(422, str(error)) from None

    def _list_assets(self, kind: str, *, query: dict[str, str], body: bytes) -> Response:
        page = self._page_of(query, ASSET_SORTS)
        assets = self.ledger.assets(kind, state=query.get("state"), record=query.get("record"))
        out: dict[str, Any] = {"kind": kind, "bytes": self.ledger.asset_bytes(kind)}
        if page is None:
            return 200, {**out, "assets": assets}, {}
        # the page's row names its dataset: a raw download is keyed by it, a staged artifact carries it
        issues = self._dataset_issues()
        for asset in assets:
            asset["record"] = asset["key"] if kind == "raw" else (asset["data"] or {}).get("record")
            asset["issue"] = issues.get(asset["record"])
        rows, total = paged(assets, page, ASSET_SORTS, _asset_haystack)
        return 200, {**out, "assets": rows, "total": total}, {}

    def _sync_assets(self, *, query: dict[str, str], body: bytes) -> Response:
        if self.raw_root is None and self.staged_root is None:
            raise HttpError(503, "the service has neither raw_root nor staged_root")
        if not self._sync_lock.acquire(blocking=False):
            raise HttpError(409, "a sync is running")
        try:
            started = time.time()
            known = {("raw", row["key"]): row["data"] for row in self.ledger.assets("raw") if row["data"]}
            known |= {("staged", row["key"]): row["data"] for row in self.ledger.assets("staged") if row["data"]}
            found, building, skipped, empty = scan_assets(self.raw_root, self.staged_root, known)
            kinds = tuple(kind for kind in ("raw", "staged") if kind not in skipped)
            counts = self.ledger.sync_assets(found, older_than=started, kinds=kinds)
            paths = {"building": [str(path) for path in building], "empty": [str(path) for path in empty]}
            return 200, {**counts, **paths, "skipped": skipped}, {}
        finally:
            self._sync_lock.release()

    def _locks(self, *, query: dict[str, str], body: bytes) -> Response:
        page = self._page_of(query, LOCK_SORTS)
        locks = [asdict(holder) for holder in self.locks.holders()] if self.locks else []
        if page is None:
            return 200, {"locks": locks}, {}
        rows, total = paged(locks, page, LOCK_SORTS, lambda row: (row["kind"], row["key"], row["owner"]))
        return 200, {"locks": rows, "total": total}, {}

    # --- what each host gave: the transfer rows read per host, by load level and by minute -------

    @staticmethod
    def _number(query: dict[str, str], key: str, default: float) -> float:
        try:
            value = float(query.get(key, default))
        except ValueError:
            value = math.nan
        if not math.isfinite(value):
            raise HttpError(422, f"query {key} must be a finite number")
        return value

    def _window(self, query: dict[str, str]) -> tuple[float, int, int]:
        """The `days` asked for (default 7) and the minutes it covers, ending with the current one."""
        days = self._number(query, "days", 7)
        if not 0 < days <= 366:
            raise HttpError(422, f"query days must be over 0 and at most 366, got {days}")
        until = int(time.time() // 60)
        return days, until - int(days * 1440), until

    def _reliable(self) -> Callable[[str], dict]:
        """How reliable each host was over the last RELIABLE_DAYS (`throughput.reliability`), read once: the
        answer gives a host's figure, a pattern's over the hosts under its domain."""
        until = int(time.time() // 60)
        answers = {
            host: [counted] for host, counted in self.ledger.host_answers(until - RELIABLE_DAYS * 1440, until).items()
        }
        return lambda host: reliability(*_held_under(answers, host))

    def _host_facts(self) -> HostFacts:
        """What every host's entry is read from: the approval rows, the base policy, which datasets of the newest
        catalog need each host, and the datasets that have been run."""
        rows = self.ledger.host_approvals()
        base = self._base_patterns() if self.hosts is not None else None
        refused = self.ledger.kv("refused_hosts") or {}
        records: dict[str, dict] = {}
        needed: Needed = {}
        if self.hosts is not None and (ref := self.ledger.latest_catalog()) is not None:
            if self._catalog_hosts[0] != (ref, refused):
                records = {record["id"]: record for _, record in self.ledger.records(ref) if record.get("id")}
                self._catalog_hosts = ((ref, refused), (records, self.hosts.for_records(records, refused)))
            records, needed = self._catalog_hosts[1]
        run = {subject["key"] for subject in self.ledger.find_subjects(kind="dataset")}
        owned: dict[str, list[dict]] = {}
        for row in rows:
            owned.setdefault(row["record"], []).append(row)
        return HostFacts(rows, base, refused, records, needed, run, owned)

    @staticmethod
    def _waiting(host: str, facts: HostFacts) -> list[str]:
        """The datasets that were run, need the host and have it approved neither by the base policy nor by a row;
        none when the base policy cannot be read, which is never an answer of "not approved"."""
        if facts.base is None:
            return []
        run = [record for record in facts.needed.get(host, []) if record in facts.run]
        # approved for every dataset by the base policy or a row for all: asked once, not once per dataset
        if not run or HostCheck.approved_as(host, "", facts.rows_of(""), facts.base) in ("base", "system"):
            return []
        return [
            record for record in run if HostCheck.approved_as(host, record, facts.rows_of(record), facts.base) is None
        ]

    def _why(self, host: str, record: str, facts: HostFacts) -> list[str]:
        """Why the dataset needs the host or a name under it, by the words of `needs`: `record`, `refused` or both."""
        catalog = facts.records.get(record)
        named = self.hosts.for_records({record: catalog}) if self.hosts is not None and catalog else {}
        refused = facts.refused.get(record, [])
        return [
            why for why, names in (("record", named), ("refused", refused)) if any(_under(name, host) for name in names)
        ]

    def _host_entry(
        self, host: str, facts: HostFacts, minutes: dict[str, list[dict]], held: dict[str, int] | None = None
    ) -> dict:
        """How one host stands for all datasets (`scope`: `base`, `system`, `datasets`, `waiting` or null), the
        system row that approves it, its approved rows for single datasets, its withdrawn rows, how many datasets
        need it, which datasets that were run wait for it and why, what it carried in the window (`minutes`:
        host -> its minutes; a pattern adds up the hosts under its domain), and its `slots`: how many jobs hold
        one now (`held`: host -> slots held, read from the ledger when not given), the limit that holds and the
        limit learned."""
        held = self.ledger.slots_held() if held is None else held
        base = facts.base or []
        scope = HostCheck.approved_as(host, "", facts.rows_of(""), base)
        own = [row for row in facts.rows if row["host"] == host and row["record"] and row["state"] == "approved"]
        waiting = self._waiting(host, facts)
        carried = _held_under(minutes, host)
        system = scope == "system"
        if scope not in ("base", "system"):
            scope = "datasets" if own else "waiting" if waiting else None
        return {
            "host": host,
            "scope": scope,
            "approval": HostCheck.approving_row(host, "", facts.rows_of(""), base) if system else None,
            "rows": len(own),
            "by": sorted({row["by"] for row in own}),
            "withdrawn": [row for row in facts.rows if row["host"] == host and row["state"] == "withdrawn"],
            "datasets": len(set(_held_under(facts.needed, host))),
            "waiting": waiting,
            "why": sorted({why for record in waiting for why in self._why(host, record, facts)}),
            "summary": summary(carried) if carried else None,
            "slots": {
                "held": held.get(host, 0),
                "limit": self._slot_limit(host),
                "learned": self._learned(host)["learned"],
                "rest": self._learned(host)["rest"],
            },
        }

    def _host_summaries(self, *, query: dict[str, str], body: bytes) -> Response:
        """Every host the Hosts page lists: one with an approval row, named exactly by the base policy, waited for
        by a dataset that was run, or with a job that holds a slot on it, each as `_host_entry` reads it, most bytes
        first. A host that only carried something is not listed: a pattern's entry adds up the hosts under it, and `GET /hosts/<host>` answers for
        any host. `base_read` is false when the base policy cannot be read, and the scopes are then read without it."""
        days, since, until = self._window(query)
        minutes: dict[str, list[dict]] = {}
        for minute in by_minute(self.ledger.transfers(since, until)):
            minutes.setdefault(minute["host"], []).append(minute)
        facts = self._host_facts()
        names = {row["host"] for row in facts.rows} | {name for name in facts.base or [] if "*" not in name}
        names |= {host for host in facts.needed if self._waiting(host, facts)}
        held = self.ledger.slots_held()
        hosts = [self._host_entry(host, facts, minutes, held) for host in names | set(held)]
        hosts.sort(key=lambda entry: (-(entry["summary"] or {}).get("bytes", 0), entry["host"]))
        return 200, {"days": days, "base_read": facts.base is not None, "hosts": hosts}, {}

    def _host_levels(self, host: str, *, query: dict[str, str], body: bytes) -> Response:
        """One host's window by load level (a pattern's: the hosts under its domain; a host with no rows has no
        levels), how it stands (`approval`: `_host_entry` without what it carried), its `slots` (held, the limit
        that holds, the limit `learned` with `why` and the `levels` it was read from, and the jobs that wait for a
        slot: reservation, root, when it last asked, and the `number` of the dataset or buffer whose job it is),
        and every dataset that
        needs it or holds a row for it, with why, how the host is approved for it (null when the base policy cannot be read)
        and the dataset's status (null for a dataset that was never run)."""
        days, since, until = self._window(query)
        host = host.lower()
        if pattern_domain(host) is None:
            transfers = self.ledger.transfers(since, until, host)
        else:
            transfers = [row for row in self.ledger.transfers(since, until) if covered(row["host"], host)]
        facts = self._host_facts()
        approval = self._host_entry(host, facts, {})
        del approval["summary"]
        waits = [
            {"reservation": wait["reservation"], "root": wait["root"], "at": wait["at"]}
            | {"number": subject_of(wait["reservation"])}
            for wait in self.ledger.host_waits(host)
        ]
        slots = {**approval.pop("slots"), **self._learned(host), "waiting": waits}
        records = {record for name, ids in facts.needed.items() if _under(name, host) for record in ids}
        records |= {row["record"] for row in facts.rows if row["host"] == host and row["record"]}
        statuses = self._dataset_statuses()
        datasets = [
            {
                "record": record,
                "why": self._why(host, record, facts),
                "state": None
                if facts.base is None
                else HostCheck.approved_as(host, record, facts.rows_of(record), facts.base) or "waiting",
                "status": statuses.get(record),
            }
            for record in sorted(records)
        ]
        minutes = by_minute(transfers)
        levels = by_level(minutes)
        answer = {"host": host, "days": days, "levels": levels, "approval": approval, "datasets": datasets}
        answer |= {"reliability": reliability(*(minute["answers"] for minute in minutes)), "daily": by_day(minutes)}
        answer["slots"] = slots
        return 200, {**answer, "base_read": facts.base is not None}, {}

    def _host_minutes(self, host: str, *, query: dict[str, str], body: bytes) -> Response:
        """One host's minutes between `from` and `to` (unix seconds; `to` defaults to now, `from` to a day before)."""
        end = self._number(query, "to", time.time())
        start = self._number(query, "from", end - 86400)
        if not 0 <= end - start <= 7 * 86400:
            raise HttpError(422, "from is not after to, and they span at most 7 days")
        host = host.lower()
        rows = self.ledger.transfers(int(start // 60), int(end // 60), host)
        return 200, {"host": host, "minutes": by_minute(rows)}, {}

    # --- records, datasets and the plan: what the catalog holds and which of it is prepared ------

    def _put_records(self, ref: str, *, query: dict[str, str], body: bytes) -> Response:
        if not CATALOG_REF_RE.match(ref):
            raise HttpError(422, f"ref {ref!r} is not a 40-hex commit")
        records = [(item.path, item.record) for item in _parse(RecordsBody, body).records]
        return 200, {"ref": ref, "count": self.ledger.put_records(ref, records)}, {}

    def _put_transfers(self, job: str, *, query: dict[str, str], body: bytes) -> Response:
        """Store one job's transfer rows (job: the record's address); one invalid row refuses them all."""
        if not all(UI_NAME_RE.fullmatch(segment) for segment in job.split("/")):
            raise HttpError(422, f"{job!r} is not a job address")
        try:
            data = json.loads(body)
        except ValueError as error:
            raise HttpError(422, f"invalid JSON: {error}") from None
        if not (isinstance(data, dict) and isinstance(data.get("service"), str) and isinstance(data.get("rows"), list)):
            raise HttpError(422, 'the body is {"service": str, "rows": [...]}')
        if len(data["rows"]) > MAX_ROWS:
            raise HttpError(422, f"at most {MAX_ROWS} rows")
        rows = []
        for item in data["rows"]:
            row = reduce_row(item)
            if row is None:
                raise HttpError(422, "a row is not a transfer row")
            rows.append(row)
        stored = self.ledger.put_transfers(job, data["service"], rows)
        self._forget_limits({row["host"] for row in rows})  # what the job met may begin or end a host's rest
        return 200, {"job": job, "rows": stored}, {}

    def _records(self, *, query: dict[str, str], body: bytes) -> Response:
        ref = query.get("ref") or self.ledger.latest_catalog()
        if ref is None:
            raise HttpError(404, "no catalog synced")
        if ref not in {catalog["ref"] for catalog in self.ledger.catalogs()}:
            raise HttpError(404, f"catalog ref {ref} is not synced")
        records = [{"path": path, "record": record} for path, record in self.ledger.records(ref)]
        return 200, {"ref": ref, "records": records}, {}

    def _catalogs(self, *, query: dict[str, str], body: bytes) -> Response:
        return 200, {"catalogs": self.ledger.catalogs()}, {}

    def _put_dataset(self, record: str, *, query: dict[str, str], body: bytes) -> Response:
        try:
            fields = json.loads(body)
        except ValueError as error:
            raise HttpError(422, f"invalid JSON: {error}") from None
        if not isinstance(fields, dict):
            raise HttpError(422, "a dataset is a JSON object")
        if isinstance(fields.get("data_stage"), str):
            fields["data_stage"] = mia_data_config.stage_word(fields["data_stage"])
        if isinstance(fields.get("state"), str):  # a worker on the code of before the rename says the old word
            fields["state"] = mia_data_config.row_state(fields["state"], fields.get("data_stage"))
        if "state" in fields and fields["state"] not in DATASET_STATES:
            raise HttpError(422, f"state must be one of {list(DATASET_STATES)}, got {fields['state']!r}")
        row = self.ledger.put_dataset(record, fields)
        if fields.get("state") == "prepared":
            self._recheck_requests(record)
        return 200, row, {}

    def recheck_resting(self) -> None:
        """Tell every request resting at `stopped` to look at its datasets again: run at start, so one whose
        datasets settled with nobody telling it (Temporal was away, or they settled before it rested) is found."""
        self._recheck_requests(None)

    def write_boards(self) -> None:
        """Tell every buffer whose workflow runs to write its status board again (`MiaBuffer.write_board`): run
        at start, so a row whose write never arrived, or one a ledger put back from a copy holds, is the
        workflow's again. Best effort: a buffer not told now is told at the next start."""
        if self.dispatcher is None:
            return
        for buffer in self.ledger.find_subjects(kind="buffer"):
            try:
                self.dispatcher.signal_running("buffer", buffer["number"], "write_board")
            except DispatchError as error:
                log.warning("buffer %s not told to write its board again: %s", buffer["key"], error)

    def _recheck_requests(self, record: str | None) -> None:
        """A dataset was shelved or became prepared: tell each request resting at `stopped` that names it to
        look at its datasets again (`MiaPrep.recheck`); the request moves itself to `done` when each is prepared
        or shelved. One that selects by rule names no record here, so it is told too, and with no record every
        resting request is. Best effort: the write that led here stands, and the next start tells them again."""
        if self.dispatcher is None:
            return
        for request in self.ledger.find_subjects(kind="prep"):  # ponytail: reads every request, as `_catalog_dataset`
            if request["stage"] != "stopped" or (record and record not in (_prep_records(request) or [record])):
                continue
            try:
                self.dispatcher.signal_running("prep", request["number"], "recheck")
            except DispatchError as error:
                log.warning("request %s not told to look again (%s): %s", request["key"], record or "start", error)

    def _get_dataset(self, record: str, *, query: dict[str, str], body: bytes) -> Response:
        row = self.ledger.dataset(record)
        if row is None:
            raise HttpError(404, f"no dataset row for {record}")
        return 200, with_status(row, self._dataset_statuses(record)), {}

    def _refused_hosts(self, record: str, *, query: dict[str, str], body: bytes) -> Response:
        """What is held for the dataset: the hosts its jobs were refused (`hosts`), the hosts of its own approved
        rows (`approved`), which of the refused hosts and those asked about (`?ask=a.org,b.org`) are approved for
        it (`usable`), and how each host it needs stands (`needs`, null for a record in no synced catalog; each
        with its host's `slots`: held, the limit, and whether a job for this dataset waits for one).
        `usable` and `needs` are null when the base policy cannot be read: that is never an answer of "not
        approved"."""
        names = [name.strip().lower() for name in query.get("ask", "").split(",") if name.strip()]
        if len(names) > MAX_ASKED:
            raise HttpError(422, f"ask about at most {MAX_ASKED} hosts")
        asked = [name for name in names if is_host_or_pattern(name)]
        refused = (self.ledger.kv("refused_hosts") or {}).get(record, [])
        rows = self.ledger.host_approvals(record)
        approved = sorted({row["host"] for row in rows if row["record"] == record and row["state"] == "approved"})
        usable = needs = None
        if self.hosts is not None and (base := self._base_patterns()) is not None:
            usable = self.hosts.usable(record, [*refused, *asked], rows, base)
            if (catalog := self._catalog_record(record)) is not None:
                record_hosts = list(self.hosts.for_records({record: catalog}))
                needs = self.hosts.needs(record, record_hosts, refused, rows, base)
        if needs:
            self._with_slots(record, needs, rows)
            reliable = self._reliable()
            for entry in needs:
                entry["reliability"] = reliable(entry["host"])
        return 200, {"hosts": refused, "approved": approved, "usable": usable, "needs": needs}, {}

    def _with_slots(self, record: str, needs: list[dict], rows: list[dict]) -> None:
        """Give each entry of a dataset's `needs` its host's `slots`: how many jobs hold one, the limit that
        holds, and whether a job for this dataset waits for one (`waiting`). A host under a pattern that is
        approved for the dataset has the pattern's: its job is given both names and takes the pattern's slot
        (`_reserve`)."""
        # ponytail: a snippet round's job for the dataset is not counted as the dataset's; its reservation is
        # under the snippets issue. Read the dataset's snippets issue once a card that says nothing misleads.
        held, number = self.ledger.slots_held(), (self.ledger.subject("dataset", record) or {}).get("number")
        waits = {wait["host"] for wait in self.ledger.host_waits() if job_of(wait["reservation"], record, number)}
        patterns = {
            row["host"]
            for row in rows
            if row["state"] == "approved" and row["record"] in ("", record) and pattern_domain(row["host"]) is not None
        }
        for entry in needs:
            over = sorted((name for name in patterns if covered(entry["host"], name)), key=len)
            host = over[0] if over else entry["host"]  # the widest: a pattern under another takes the other's slot
            entry["slots"] = {"held": held.get(host, 0), "limit": self._slot_limit(host), "waiting": host in waits}
            entry["slots"]["rest"] = self._learned(host)["rest"]

    def _auto_hosts(self, record: str) -> list[str]:
        """The hosts automatic approval would approve for the dataset now (`HostCheck.auto_hosts`): none with the
        setting off, for a record in no synced catalog, or when the base policy cannot be read."""
        check = self.hosts
        if check is None or not check.network.auto_approve:
            return []
        catalog = self._catalog_record(record)
        if catalog is None or (base := self._base_patterns()) is None:
            return []
        refused = (self.ledger.kv("refused_hosts") or {}).get(record, [])
        record_hosts = list(check.for_records({record: catalog}))
        return check.auto_hosts(record, record_hosts, refused, self.ledger.host_approvals(record), base)

    def _auto_approve(self, records: list[str], round_id: str = "") -> list[dict]:
        """Approve for each dataset, as `auto`, the hosts `_auto_hosts` picks for it, with one write and one policy
        generation, and say so on each dataset's subject timeline in the round; returns the rows written. When the
        policy cannot be written nothing is approved and the failure is logged: the hosts wait for a person as they
        do with the setting off."""
        with self._auto_lock:  # one selection and write at a time, so two reports cannot pass AUTO_LIMIT together
            chosen = {record: hosts for record in dict.fromkeys(records) if (hosts := self._auto_hosts(record))}
            if not chosen:
                return []
            numbers = self._dataset_numbers(list(chosen))
            pairs = [(host, record) for record, hosts in chosen.items() for host in hosts]
            try:
                written = self._approve_pairs(
                    pairs, by="auto", kind="dataset", number=None, round_id=round_id, numbers=numbers
                )
            except (PolicyError, ValueError) as error:
                log.warning("hosts %s not approved automatically: %s", pairs, error)
                return []
        for record, number in numbers.items():
            if approved := [row["host"] for row in written if row["record"] == record]:
                names = ", ".join(f"`{neutralize(host)}`" for host in approved)
                self.ledger.append_entry(
                    "dataset",
                    number,
                    body=f"**Hosts approved:** {names} for this dataset, automatically",
                    marker=f"<!-- mia: hosts {time.time_ns()} -->",
                    round_id=round_id or None,
                )
                self._changed("dataset", number)
        return written

    def _base_patterns(self) -> list[str] | None:
        """The hosts every dataset may reach (`HostCheck.base_patterns`), or None when the base policy cannot be
        read."""
        assert self.hosts is not None
        try:
            return self.hosts.base_patterns()
        except (PolicyError, OSError, ValueError) as error:
            log.warning("the csub base policy cannot be read: %s", error)
            return None

    def _put_refused_hosts(self, record: str, *, query: dict[str, str], body: bytes) -> Response:
        """A worker says which hosts a job of the dataset was refused (a redirect target, mostly). They join the
        hosts the dataset's runs need, so its next start asks a person to approve them; a name that is no exact
        hostname is dropped. A pattern `*.<domain>`, which the debugger asks for when a host names a server per
        download, is kept only beside a name the dataset was refused directly under that domain (`asked_for`),
        and never one that cannot be approved. The answer says which of the kept names were not on the list
        before (`new`) and which are approved for the dataset now (`usable`, null when the base policy cannot be
        read), after automatic approval (`_auto_approve`) took its turn in the report's round."""
        parsed = _parse(RefusedHostsBody, body)
        with self._lock:
            refused = self.ledger.kv("refused_hosts") or {}
            before = set(refused.get(record, []))
            named = (host for host in parsed.hosts if HOST_RE.fullmatch(host) and not is_ip_literal(host))
            names = {*before, *named}
            patterns = (
                host
                for host in parsed.hosts
                if asked_for(host, names) and (self.hosts is None or self.hosts.never_approved(host) is None)
            )
            refused[record] = sorted({*names, *patterns})
            self.ledger.put_kv("refused_hosts", refused)
        self._auto_approve([record], parsed.round)
        reported = [host for host in dict.fromkeys(parsed.hosts) if host in refused[record]]
        usable = None
        if self.hosts is not None and (base := self._base_patterns()) is not None:
            usable = self.hosts.usable(record, reported, self.ledger.host_approvals(record), base)
        new = sorted(host for host in reported if host not in before)
        return 200, {"hosts": refused[record], "new": new, "usable": usable}, {}

    # --- datasets as the page shows them: a catalog record joined with what the registry knows ------

    def _dataset_rows(self, record: str | None = None) -> tuple[str, list[dict]]:
        """(the newest catalog ref, one row per dataset): every record of that catalog, then every dataset the
        registry knows whose record is not in it. With `record`, that dataset's row alone (none when neither
        holds it), read without the others."""
        ref = self.ledger.latest_catalog()
        if ref is None:
            raise HttpError(404, "no catalog synced")
        if self._record_rows[0] != ref:  # a ref is a commit: its records are parsed once
            self._record_rows = (ref, [record_row(path, record) for path, record in self.ledger.records(ref)])
        statuses = self._dataset_statuses(record)
        datasets = {row["id"]: with_status(row, statuses) for row in self._dataset_reads(record)}
        raw = {asset["key"]: asset for asset in (self.ledger.assets("raw") if record is None else self._raw(record))}
        staged: dict[str, list[dict]] = {}
        for asset in self.ledger.assets("staged", record=record):
            staged.setdefault(str((asset["data"] or {}).get("record")), []).append(asset)
        statics = [static for static in self._record_rows[1] if record in (None, static["id"])]
        known = {static["id"] for static in statics}
        statics += [record_row(None, {"id": record}) for record in datasets if record not in known]
        rows = [
            dataset_row(static, datasets.get(static["id"]), raw.get(static["id"]), staged.get(static["id"], []))
            for static in statics
        ]
        issues = self._dataset_issues(record)
        for row in rows:
            row["issue"] = issues.get(row["id"])
        return ref, rows

    def _dataset_reads(self, record: str | None) -> list[dict]:
        """Every dataset's row as it reads, or the one of `record` (none when it has no row)."""
        if record is None:
            return self.ledger.datasets()
        return [row] if (row := self.ledger.dataset(record)) else []

    def _raw(self, record: str) -> list[dict]:
        """The record's raw download as `Ledger.assets` lists it ({key, data, refs}): none without a row or a
        reference."""
        data, refs = self.ledger.asset("raw", record), self.ledger.refs("raw", record)
        return [{"key": record, "data": data, "refs": refs}] if data is not None or refs else []

    def _dataset_issues(self, record: str | None = None) -> dict[str, int | None]:
        """Each dataset's GitHub issue, or that of `record` alone. A dataset row's `issue` is the number of the
        workflow that prepares it: for a dataset a label started that is its issue, but for one started from the
        page it is the subject's number, and its issue is the subject's, where the subject has one."""
        issues = {row["id"]: row.get("issue") for row in self._dataset_reads(record)}
        return issues | {row["key"]: row["issue"] for row in self.ledger.find_subjects(kind="dataset", key=record)}

    def _request_records(self, number: str) -> list[str]:
        """The records a preparation request names. One that selects by rule names none here: the round's first
        timeline entry lists what it admitted."""
        if not number.isdigit():
            raise HttpError(422, "query request must be a request's number")
        found = self.ledger.find_subjects(kind="prep", number=int(number))
        if not found:
            raise HttpError(404, f"no preparation request {number}")
        return _prep_records(found[0])

    def _catalog_datasets(self, *, query: dict[str, str], body: bytes) -> Response:
        """The Datasets list: one page of datasets, filtered by state, modality, dims, licence, what the record
        lacks (`lacks`: one of `LACKS`, `anything` or `nothing`) or a request's records, with how many datasets have each
        filter value."""
        page = self._page_of({"limit": "50", **query}, DATASET_SORTS)
        assert page is not None
        ref, rows = self._dataset_rows()
        counts = facets(rows)
        if "request" in query:
            wanted = set(self._request_records(query["request"]))
            rows = [row for row in rows if row["id"] in wanted]
        for name in DATASET_FILTERS:
            if name in query:
                rows = [row for row in rows if row[name] == query[name]]
        if "lacks" in query:
            if query["lacks"] not in (*LACKS, ANYTHING, NOTHING):
                raise HttpError(422, f"lacks must be one of {[*LACKS, ANYTHING, NOTHING]}, got {query['lacks']!r}")
            rows = lacks_filter(rows, query["lacks"])
        found, total = paged(rows, page, DATASET_SORTS, dataset_haystack)
        return 200, {"ref": ref, "rows": found, "total": total, "facets": counts}, {}

    def _catalog_dataset(self, record: str, *, query: dict[str, str], body: bytes) -> Response:
        """Everything known about one dataset: its row, its catalog record, its preparation row, its raw download,
        its staged artifacts, the requests that name it, and its subject. The buffers whose pool holds it are
        `GET /buffers?record=`."""
        ref, rows = self._dataset_rows(record)
        if not rows:
            raise HttpError(404, f"no dataset {record}")
        row = rows[0]
        found = self.ledger.record(ref, record)
        holds, repairs = self.ledger.shelved(), self._repairs()
        requests = [
            {name: view[name] for name in ("key", "number", "stage", "status", "updated")}
            for view in (
                self._subject_view(request, holds, repairs)
                for request in self.ledger.find_subjects(kind="prep")
                if record in _prep_records(request)
            )
        ]  # ponytail: reads every request; an index of request -> records when there are thousands
        subject = self.ledger.subject("dataset", record)
        return (
            200,
            {
                "ref": ref,
                "row": row,
                "path": found[0] if found else None,
                "record": found[1] if found else None,
                "dataset": self.ledger.dataset(record),
                "raw_asset": next((asset for asset in self._raw(record) if asset["data"]), None),
                "staged_assets": self.ledger.assets("staged", record=record),
                "requests": requests,
                "subject": self._subject_view(subject, holds, repairs) if subject else None,
            },
            {},
        )

    # --- subjects: a dataset, a buffer spec or a preparation request, with what its stage accepts ------

    def _rules(self, row: dict, hold: dict | None, gaps: list[str]) -> tuple[str, frozenset[str]]:
        """A subject's phase and the actions it accepts: its stage's (`SUBJECT_RULES`), without `go` for a
        dataset whose record cannot be run (`gaps`: no Start until a synced catalog holds one that can), with
        `shelve` while no round is working and none was just asked for (a round that waits for a verdict is
        cancelled by the shelve, `_hold`). A shelved subject (`hold`) keeps its phase and takes `unshelve` alone,
        a buffer also the `retire` its stage takes (spec retire-anywhere §3.1: reaching `retired` ends the hold)."""
        phase, actions = SUBJECT_RULES[row["kind"]][row["stage"]]
        if hold is not None:
            return phase, frozenset({"unshelve"}) | (actions & {"retire"})
        if gaps:
            actions = actions - {"go", "resume"}
        if row["kind"] == "dataset":
            # at `done` a reject needs the saved set to be about (spec judge-decides §5.2)
            sets = (row.get("data") or {}).get("sets") or {}
            if row["stage"] == "done" and not sets.get("saved"):
                actions = actions - {"reject"}
            # a resume would save the revoked set again (spec resume-restart §4.3): the round says it was
            # revoked, or the dataset's row does, which also holds for a round that carries no such mark
            if sets.get("revoked") or (self.ledger.dataset(row["key"]) or {}).get("state") == "revoked":
                actions = actions - {"resume"}
        resting = phase in SHELVABLE or (phase == "waiting" and "cancel" in actions)
        if resting and self._asking(row["kind"], row.get("number")) is None:
            actions = actions | {"shelve"}
        return phase, actions

    def _asking(self, kind: str, number: int | None) -> dict | None:
        """The action that was sent to the subject's workflow and that the workflow has not answered yet, while
        its wait lasts."""
        if number is None or (held := self._asked.get((kind, number))) is None:
            return None
        action, since = held
        if (wait_s := ASKED_WAIT_S - (time.monotonic() - since)) <= 0:
            return None
        return {"id": action["id"], "action": action["action"], "at": action["at"], "wait_s": round(wait_s, 1)}

    def _repairs(self) -> Repairs:
        cases: dict[tuple[str, int], dict] = {}
        for case in self.ledger.cases(CASES_OPEN):  # newest first
            if case["number"] is not None:
                cases.setdefault((case["kind"], case["number"]), case)
        report = self.ledger.kv(REPAIR_REPORT) or {}
        # the agent acts while its sweeps report in `act` mode: a report that is overdue (the schedule is off, the
        # worker is away) repairs nothing, whatever mode it was in
        fresh = time.time() - (report.get("at") or 0) <= REPORT_STALE * (report.get("every_s") or REPORT_EVERY_S)
        return Repairs(report.get("mode") == "act" and fresh, cases)

    @staticmethod
    def _repair_of(row: dict, case: dict | None) -> dict | None:
        """The repair result that holds for the subject as it stands: its newest case while that is in work, or
        once the agent gave up on it for as long as the subject has not moved since. That is read from the
        revision the case ended at; a case that ended with none holds until the subject is next written."""
        if case is None:
            return None
        if case["state"] == "gave-up":
            ended = case["data"].get("ended_revision")
            holds = ended == row["revision"] if ended is not None else case["updated"] >= (row.get("updated") or 0)
            if not holds:
                return None
        said = {"needs": case["data"].get("needs"), "awaits": case["data"].get("awaits")}
        return {"id": case["id"], "rule": case["rule"], "state": case["state"], **said}

    def _status_of(self, row: dict, holds: dict[tuple[str, int], dict], repairs: Repairs) -> str:
        """A subject's status (`status_of`) from its row alone, for a caller with many rows."""
        hold = holds.get((row["kind"], row["number"]))
        repair = self._repair_of(row, repairs.cases.get((row["kind"], row["number"])))
        phase = SUBJECT_RULES[row["kind"]][row["stage"]][0]
        return status_of(phase, hold is not None, repair, repairs.acting, self._busy(row))

    def _busy(self, row: dict) -> bool:
        """Automation has the next move at a stage that waits for a person: an active crop judge owes its verdict
        (`judge_looks`), or a buffer's round that is offered at `staged` still has datasets to stage
        (`Ledger.still_staging`). A person may act there, and nothing waits for one."""
        staged = row["kind"] == "buffer" and row["stage"] == "staged"
        return judge_looks(row) or (staged and self.ledger.still_staging(row["number"]))

    def _dataset_statuses(self, record: str | None = None) -> dict[str, str]:
        """Each dataset's status, by record, for every dataset that has a subject (or for `record` alone)."""
        holds, repairs = self.ledger.shelved(), self._repairs()
        # ponytail: reads every dataset subject, as `_by_status` does
        subjects = self.ledger.find_subjects(kind="dataset", key=record)
        return {row["key"]: self._status_of(row, holds, repairs) for row in subjects}

    def _subject_view(
        self, row: dict, holds: dict[tuple[str, int], dict] | None = None, repairs: Repairs | None = None
    ) -> dict:
        """The row plus its name, its phase (what its round does at its stage: what a worker decides by), its
        status (what a person reads), the actions it accepts (`_rules`; sorted, for a stable page), its
        hold when it is shelved, a dataset's `hosts` (`_unapproved`) and `hosts_approved`, and `asked`: the action that was sent to its workflow and that the workflow has not
        answered yet. Until it does the stage is still the old one, and the page must not offer that stage's
        buttons as if nothing was clicked. `repair` is the repair agent's result for the subject as it stands.
        `stage_entry` is the body of the entry that put it at its stage while its status is `needs human` (null
        for any other, and for a stage written with no text): the page says in its words why a person is needed.
        `holds` (`Ledger.shelved()`) and `repairs` (`_repairs`) are read once by a caller with many rows."""
        hold = (self.ledger.shelved() if holds is None else holds).get((row["kind"], row["number"]))
        gaps = self._gaps(row["key"]) if row["kind"] == "dataset" else []
        phase, actions = self._rules(row, hold, gaps)
        asked = self._asking(row["kind"], row["number"])
        repairs = self._repairs() if repairs is None else repairs
        repair = self._repair_of(row, repairs.cases.get((row["kind"], row["number"])))
        status = status_of(phase, hold is not None, repair, repairs.acting, self._busy(row))
        view = {**row, "phase": phase, "status": status, "repair": repair}
        view |= {"actions": sorted(actions), "asked": asked, "gaps": gaps, "shelved": hold}
        needed = status == "needs human"
        view["stage_entry"] = self.ledger.stage_entry(row["kind"], row["number"], row["stage"]) if needed else None
        if row["kind"] == "dataset":
            view["hosts"] = self._unapproved(row["key"])
            refused = (self.ledger.kv("refused_hosts") or {}).get(row["key"], [])
            # refused once, allowed by now; a name under a pattern that still waits is neither, and a name that is
            # never approved (an own host) waits for nobody and is not approved either
            waiting = view["hosts"]
            view["hosts_approved"] = sorted(
                host
                for host in set(refused) - set(waiting)
                if not any(covered(host, pattern) for pattern in waiting)
                and (self.hosts is None or self.hosts.never_approved(host) is None)
            )
        view["name"] = (row.get("data") or {}).get("name") or row["key"]  # a buffer's name is not its key
        return view

    def _unapproved(self, record: str) -> list[str]:
        """The hosts the dataset's jobs were refused that are not approved for it: its next start lists them for a
        person to approve. All of them when the base policy cannot be read."""
        refused = (self.ledger.kv("refused_hosts") or {}).get(record, [])
        if not refused or self.hosts is None:
            return refused
        try:
            return sorted(self.hosts.missing(self.hosts.group({record: refused}), self.ledger.host_approvals(record)))
        except (PolicyError, OSError, ValueError):
            return refused

    def _gaps(self, record: str) -> list[str]:
        """What the dataset's record, as the newest synced catalog that holds it has it, lacks for the dataset to
        be started (`start_gaps`); none for a record no synced catalog holds. Read from the catalog on every call,
        so a record fixed there can be started after the next catalog sync and nothing has to be cleared here."""
        found = self._catalog_record(record)
        return start_gaps(found) if found is not None else []

    def _adopt_subject(self, kind: str, number: str, *, query: dict[str, str], body: bytes) -> Response:
        if kind not in SUBJECT_RULES:
            raise HttpError(404, f"no subjects of kind {kind!r}")
        parsed = _parse(AdoptBody, body)
        stage = STAGE_WORD[kind](parsed.stage)
        if stage not in SUBJECT_RULES[kind]:
            raise HttpError(422, f"stage must be one of {list(SUBJECT_RULES[kind])}, got {parsed.stage!r}")
        try:
            row = self.ledger.adopt_subject(kind, int(number), parsed.key, stage=stage, data=parsed.data)
        except ValueError as error:
            raise HttpError(409, str(error)) from None
        self.changes.announce(kind, row["number"])
        return 200, self._subject_view(row), {}

    def _get_subject(self, kind: str, key: str, *, query: dict[str, str], body: bytes) -> Response:
        row = self.ledger.subject(kind, key) if kind in SUBJECT_RULES else None
        if row is None:
            raise HttpError(404, f"no {kind} {key!r}")
        view = self._subject_view(row)
        if kind == "buffer":
            view["serving"] = self._served_versions().get(row["number"])
        return 200, view, {}

    def _list_subjects(self, kind: str, *, query: dict[str, str], body: bytes) -> Response:
        if kind not in SUBJECT_RULES:
            raise HttpError(404, f"no subjects of kind {kind!r}")
        page = self._page_of(query, SUBJECT_SORTS)
        holds = self.ledger.shelved()
        repairs = self._repairs()
        subjects = [self._subject_view(row, holds, repairs) for row in self.ledger.find_subjects(kind=kind)]
        if kind == "buffer":
            serving = self._served_versions()
            subjects = [{**view, "serving": serving.get(view["number"])} for view in subjects]
        if (owner := query.get("buffer")) is not None:  # the requests a buffer's Prepare step filed
            if not owner.isdecimal():
                raise HttpError(422, f"buffer must be a buffer's number, got {owner!r}")
            subjects = [view for view in subjects if (view.get("data") or {}).get("buffer") == int(owner)]
        if page is None:
            return 200, {"subjects": subjects}, {}
        rows, total = paged(subjects, page, SUBJECT_SORTS, _subject_haystack)
        return 200, {"subjects": rows, "total": total}, {}

    def _served_versions(self) -> dict[int, str]:
        """A buffer's number -> the id of the version consumers draw from now: its newest round's buffer whose
        latest event is one of `SERVING`. That id is what a training run names."""
        serving: dict[int, str] = {}
        for buffer in sorted(self.ledger.buffers(), key=lambda row: _round_of(row["id"])):
            number = _round_of(buffer["id"])[0]
            if number and (buffer.get("latest_event") or {}).get("kind") in SERVING:
                serving[number] = buffer["id"]
        return serving

    def _by_status(self, *, query: dict[str, str], body: bytes) -> Response:
        """The subjects of every kind with one status (`status`; `needs human` when none is named), which is
        Overview's lists (spec overview §5). Under `needs human` also a buffer round whose dataset waits for
        its files (`drops`: the round is working, but only a person can copy them). `kind` narrows the list to
        one kind of subject; `kinds` counts every kind's share of the list, `counts` every kind's subjects by
        status. `failed`: the actions of the last day that did not reach Temporal, each with its subject, for
        the Retry."""
        status = query.get("status", "needs human")
        if status not in STATUSES:
            raise HttpError(422, f"status must be one of {list(STATUSES)}, got {status!r}")
        holds, repairs = self.ledger.shelved(), self._repairs()
        waits = status == "needs human"
        counts: dict[str, dict[str, int]] = {kind: {} for kind in SUBJECT_RULES}
        # the list before its cut: a buffer as its view, since whether its round waits for files is read from
        # one (there are few buffers); any other subject as its stored row with its status, which is all that
        # the sorts and the search read
        needs: list[dict] = []
        # ponytail: reads every subject; a status column and an index when there are tens of thousands
        for row in self.ledger.find_subjects():
            is_now = self._status_of(row, holds, repairs)
            counts[row["kind"]][is_now] = counts[row["kind"]].get(is_now, 0) + 1
            if row["kind"] != "buffer":
                if is_now == status:
                    needs.append({**row, "status": is_now})
            elif is_now == status or waits:  # a buffer may wait for files while working
                view = self._subject_view(row, holds, repairs)
                if "dropped" in view["actions"]:
                    buffer = self._round_buffer(view["number"])
                    board = self.ledger.buffer_datasets(buffer) if buffer else []
                    if drops := [row["record"] for row in board if row["status"] == "waiting-drop"]:
                        view = {**view, "drops": drops}
                if view["status"] == status or view.get("drops"):
                    needs.append(view)

        def viewed(rows: list[dict]) -> list[dict]:
            """Each row as its full view: a buffer has it, any other subject's is built here."""
            return [row if "phase" in row else self._subject_view(row, holds, repairs) for row in rows]

        failed = []
        for action in self.ledger.undelivered(time.time() - 86400):
            found = self.ledger.find_subjects(kind=action["kind"], number=action["number"])
            failed.append({**action, "subject": self._subject_view(found[0], holds, repairs) if found else None})
        kinds = {kind: sum(1 for row in needs if row["kind"] == kind) for kind in SUBJECT_RULES}
        if (kind := query.get("kind")) is not None:
            if kind not in SUBJECT_RULES:
                raise HttpError(422, f"kind must be one of {list(SUBJECT_RULES)}, got {kind!r}")
            needs = [row for row in needs if row["kind"] == kind]
        page = self._page_of(query, SUBJECT_SORTS)
        out = {"failed": failed, "kinds": kinds, "counts": counts}
        if page is None:
            return 200, {"subjects": viewed(needs), **out}, {}
        rows, total = paged(needs, page, SUBJECT_SORTS, _subject_haystack)
        return 200, {"subjects": viewed(rows), "total": total, **out}, {}

    def _lookup(self, *, query: dict[str, str], body: bytes) -> Response:
        """From what a person has in hand to the subjects: an issue number (`234`, `#234`) or a subject's own
        number in every kind, an issue URL in the kinds of its repo, and always an exact key or a buffer spec's name."""
        text = query.get("q", "").strip()
        if not text:
            raise HttpError(422, "q is required: an issue number, an issue URL or a subject's key")
        rows = self.ledger.find_subjects(key=text)
        rows += [row for row in self.ledger.find_subjects(kind="buffer") if row["data"].get("name") == text]
        url = ISSUE_URL_RE.match(text)
        if url:
            meta = self.meta or {}
            kinds = {meta.get("datasets_repo"): ("dataset",), meta.get("buffers_repo"): ("buffer", "prep")}
            rows += [
                row for row in self.ledger.find_subjects(issue=int(url[2])) if row["kind"] in kinds.get(url[1], ())
            ]
        elif text.removeprefix("#").isdecimal():
            rows += self.ledger.find_subjects(issue=int(text.removeprefix("#")))
            rows += self.ledger.find_subjects(number=int(text.removeprefix("#")))  # as a round or buffer id shows it
        unique = {(row["kind"], row["number"]): row for row in rows}  # a key that is also its issue number
        return 200, {"subjects": [self._subject_view(row) for row in unique.values()]}, {}

    def _stream(self, *, query: dict[str, str], body: bytes) -> Response:
        # `X-Accel-Buffering`: an nginx in front passes each event on as it is written, never a full buffer of them
        headers = {"Content-Type": "text/event-stream", "Cache-Control": "no-cache", "X-Accel-Buffering": "no"}
        return 200, self.changes.stream(), headers

    # --- the timeline: what happened to a subject; rounds write it, the page reads it ---

    def _numbered(self, kind: str, number: str) -> dict:
        found = self.ledger.find_subjects(kind=kind, number=int(number)) if kind in SUBJECT_RULES else []
        if not found:
            raise HttpError(404, f"no {kind} #{number}")
        return found[0]

    def _changed(self, kind: str, number: int) -> None:
        """Tell the page's stream that something was written."""
        self.changes.announce(kind, number)

    def _append_entry(self, kind: str, number: str, *, query: dict[str, str], body: bytes) -> Response:
        self._numbered(kind, number)
        parsed = _parse(EntryBody, body)
        stage = None if parsed.stage is None else STAGE_WORD[kind](parsed.stage)
        if stage is not None and stage not in SUBJECT_RULES[kind]:
            raise HttpError(422, f"stage must be one of {list(SUBJECT_RULES[kind])}, got {parsed.stage!r}")
        written = self.ledger.append_entry(
            kind,
            int(number),
            body=parsed.body,
            marker=parsed.marker,
            round_id=parsed.round,
            stage=stage,
            data=parsed.data,
        )
        assert written is not None  # the subject was just found, and nothing deletes one
        if stage is not None or parsed.body:  # the workflow wrote: whatever was asked of it is answered
            self._asked.pop((kind, int(number)), None)
        self._changed(kind, int(number))
        return 200, {"subject": self._subject_view(written[0]), "entry": written[1]}, {}

    def _timeline(self, kind: str, number: str, *, query: dict[str, str], body: bytes) -> Response:
        subject = self._numbered(kind, number)
        entries, actions = self.ledger.timeline(kind, int(number)), self.ledger.actions(kind, int(number))
        cases = self.ledger.cases_of(kind, int(number))  # the page shows the repair agent's entries as their case
        for case in cases:
            case["jobs"] = self._case_jobs(case)
        view = {"subject": self._subject_view(subject), "entries": entries, "actions": actions, "cases": cases}
        return 200, view, {}

    # --- actions: a click on the page, recorded and sent to its workflow in one request (spec §5, §10) ---

    @staticmethod
    def _guard_action(headers: dict[str, str]) -> None:
        """Action routes take no token, so they take JSON only and no other site's request: without this a web
        page open in a browser on the same network could post a form here. This is not identity."""
        given = {key.lower(): value for key, value in headers.items()}
        if given.get("content-type", "").split(";")[0].strip().lower() != "application/json":
            raise HttpError(415, "an action is a JSON body (Content-Type: application/json)")
        origin = given.get("origin")
        if origin and urlsplit(origin).netloc != given.get("host"):
            raise HttpError(403, "an action must come from this service's own page")

    def _actor(self, headers: dict[str, str], parsed: ActionBody) -> str:
        """Who asks (spec §10): `page` for anyone, since there is no sign-in yet; a worker, which proves itself
        with the token, may name itself and the root request its round is charged to. Sign-in changes this
        function and nothing else."""
        if parsed.actor is None and parsed.root is None:
            return "page"
        if self.token is not None and not self._authorized(headers):
            raise HttpError(401, "naming an actor or a root needs the worker token")
        return parsed.actor or "page"

    def _catalog_record(self, record: str) -> dict | None:
        """The record with this id in the newest synced catalog that holds it, or None."""
        for catalog in self.ledger.catalogs():
            if found := self.ledger.record(catalog["ref"], record):
                return found[1]
        return None

    def _catalog_records(self, records: list[str]) -> dict[str, dict]:
        """Record id -> its synced catalog entry, for those of the records a synced catalog holds."""
        return {record: row for record in records if (row := self._catalog_record(record)) is not None}

    def _needed(
        self,
        *,
        records: list[str] | None = None,
        prep: int | None = None,
        spec: str | None = None,
        request: list[str] | None = None,
    ) -> Needed:
        """The hosts the named catalog records, a request's records (`request`, or the request numbered `prep`)
        or a buffer's planned pool need (host -> the record ids that need it). A dataset needs its record's hosts
        and those its jobs were refused. A named record no synced catalog
        holds is a 404; a request's contributes nothing (the worker refuses it). A buffer's host is one its
        published binding names that its record's synced catalog entry also names: a binding lies under a root a
        job can mount read-write."""
        if self.hosts is None:
            raise HttpError(503, "this service has no csub policy to check hosts against")
        if prep is not None:
            request = self._request_records(str(prep))
        refused = self.ledger.kv("refused_hosts") or {}
        if request is not None:
            return self.hosts.for_records(self._catalog_records(request), refused)
        if records is not None:
            if missing := [record for record in records if self._catalog_record(record) is None]:
                raise HttpError(404, f"{missing[0]!r} is not a record of a synced catalog")
            return self.hosts.for_records(self._catalog_records(records), refused)
        if spec is None:
            raise HttpError(422, "give records, prep or spec")
        subject = self.ledger.subject("buffer", spec)
        if subject is None:
            raise HttpError(404, f"no buffer {spec!r}")
        rounds = [
            entry["round"]
            for entry in self.ledger.timeline("buffer", subject["number"])
            if entry["stage"] == "plan-review" and entry["round"]
        ]
        try:
            if not rounds:
                raise ValueError("no round at plan-review")
            pool = self.hosts.pool(rounds[-1])
        except (OSError, ValueError):
            raise HttpError(409, f"buffer {spec!r} has no plan to read") from None
        folders = {record: (self.ledger.dataset(record) or {}).get("folder") for record in pool}
        bound = self.hosts.for_bindings({record: folder for record, folder in folders.items() if folder})
        named = self.hosts.for_records(self._catalog_records(pool))
        kept = {host: [record for record in ids if record in named.get(host, [])] for host, ids in bound.items()}
        return {host: ids for host, ids in kept.items() if ids}

    def _hosts_missing(self, *, query: dict[str, str], body: bytes) -> Response:
        """The hosts a run needs, each with the records it is not approved for and that automatic approval would
        not approve at the start (`_auto_hosts`). A read route: it writes nothing."""
        parsed = _parse(MissingBody, body)
        given = {name: value for name, value in parsed if value is not None}
        if len(given) != 1:
            raise HttpError(422, "give exactly one of records, prep or spec")
        needed = self._needed(**given)
        assert self.hosts is not None  # _needed answered 503 otherwise
        try:
            absent = self.hosts.missing(needed, self.ledger.host_approvals())
        except (PolicyError, OSError, ValueError) as error:
            log.warning("the csub base policy cannot be read: %s", error)
            raise HttpError(503, "the csub base policy cannot be read") from None
        auto = {record: self._auto_hosts(record) for record in {record for ids in absent.values() for record in ids}}
        absent = {host: [record for record in ids if host not in auto[record]] for host, ids in absent.items()}
        absent = {host: ids for host, ids in absent.items() if ids}
        reliable = self._reliable()
        hosts = [{"host": host, "records": ids, "reliability": reliable(host)} for host, ids in absent.items()]
        return 200, {"hosts": hosts}, {}

    def _pool_hosts(self, *, query: dict[str, str], body: bytes) -> Response:
        """The hosts a pool reads: each with how many of the pool's datasets name it in their catalog record,
        their share of the pool's sampling weight and its reliability, least reliable first (a host with no
        figure last). The pool is a definition's as `POST /plan` plans it, or that of a buffer's newest plan
        under review. It informs: no plan leaves a dataset out for its host."""
        parsed = _parse(PoolHostsBody, body)
        if (parsed.definition is None) == (parsed.spec is None):
            raise HttpError(422, "give exactly one of definition or spec")
        if self.hosts is None:
            raise HttpError(503, "this service has no csub policy to check hosts against")
        if parsed.definition is not None:
            plan = self._plan(query={}, body=json.dumps({"spec": parsed.definition}).encode())[1]
            assert isinstance(plan, dict)
            weights: dict[str, float] = {row["id"]: row["weight"] for row in plan["rows"] if _in_pool(row)}
        elif parsed.spec is not None:
            subject = self.ledger.subject("buffer", parsed.spec)
            if subject is None:
                raise HttpError(404, f"no buffer {parsed.spec!r}")
            rounds = [
                entry["round"]
                for entry in self.ledger.timeline("buffer", subject["number"])
                if entry["stage"] == "plan-review" and entry["round"]
            ]
            try:
                if not rounds:
                    raise ValueError("no round at plan-review")
                weights = {record: row.get("weight") or 0.0 for record, row in self.hosts.plan_rows(rounds[-1]).items()}
            except (OSError, ValueError):
                raise HttpError(409, f"buffer {parsed.spec!r} has no plan to read") from None
        total, reliable = sum(weights.values()), self._reliable()
        found = [
            (reliable(host), sum(weights[record] for record in records) / total if total else 0.0, host, len(records))
            for host, records in self.hosts.for_records(self._catalog_records(list(weights))).items()
        ]
        found.sort(key=lambda entry: (_least_reliable(entry[0]), -entry[1], entry[2]))
        hosts = [
            {"host": host, "datasets": datasets, "share": share, "reliability": figure}
            | {"rest": self._learned(host)["rest"]}
            for figure, share, host, datasets in found
        ]
        return 200, {"hosts": hosts}, {}

    def _hosts_action(self, *, query: dict[str, str], body: bytes, headers: dict[str, str]) -> Response:
        """Approve or withdraw hosts for the named datasets or for all, starting nothing. The page's buttons call
        it and it takes no token, so every host is checked here before the ledger is touched: written as
        csub reads it, one that can be approved, and for a dataset one that dataset needs."""
        parsed = _parse(HostsActionBody, body)
        check = self.hosts
        if check is None:
            raise HttpError(503, "this service has no csub policy to approve hosts in")
        for host in parsed.hosts:
            if not is_host_or_pattern(host):
                raise HttpError(422, f"{host!r} is not an approvable hostname or pattern (lowercase, no port)")
        records = None if parsed.all else list(dict.fromkeys(parsed.records))
        try:
            if parsed.action == "withdraw":
                changed = self._withdraw(parsed.hosts, records, by="page")
                numbers = self._dataset_numbers(records or [])
                self._tell_hosts(
                    {
                        number: [row["host"] for row in changed if numbers.get(row["record"]) == number]
                        for number in numbers.values()
                    },
                    "withdrawn",
                    "",
                )
                return 200, {"withdrawn": [{"host": row["host"], "record": row["record"]} for row in changed]}, {}
            for host in parsed.hosts:
                if reason := check.never_approved(host):
                    raise HttpError(422, f"{host!r} {reason} and is never approved")
            waiting: dict[int, list[str]] = {}
            if records is not None:
                needed = self._needed(records=records)
                for host in parsed.hosts:
                    if absent := [record for record in records if record not in needed.get(host, [])]:
                        raise HttpError(422, f"{host!r} is not a host {absent[0]!r} needs")
            else:
                waiting = self._waiting_datasets(parsed.hosts)
            numbers = self._dataset_numbers(records or [])
            written = self._approve(parsed.hosts, records, by="page", kind=None, number=None, numbers=numbers)
        except PolicyError as error:
            raise HttpError(503, str(error)) from None
        except ValueError as error:
            raise HttpError(422, str(error)) from None
        if records is not None:
            self._tell_hosts(
                {numbers[record]: [row["host"] for row in written if row["record"] == record] for record in numbers},
                "approved",
                "for this dataset",
            )
        else:
            self._tell_hosts(
                {
                    number: [host for host in hosts if any(row["host"] == host for row in written)]
                    for number, hosts in waiting.items()
                },
                "approved",
                "for all datasets",
            )
        return 200, {"approved": [{"host": row["host"], "record": row["record"]} for row in written]}, {}

    def _dataset_numbers(self, records: list[str]) -> dict[str, int]:
        """Record id -> the number of its dataset subject, for those of the records that have one."""
        subjects = self.ledger.find_subjects(kind="dataset")
        return {subject["key"]: subject["number"] for subject in subjects if subject["key"] in records}

    def _withdraw(self, hosts: list[str], records: list[str] | None, *, by: str) -> list[dict]:
        """Set the approved rows of the hosts for each of the records (`records=None`: the rows for all datasets) to
        `withdrawn`, then regenerate the policy; returns the rows it changed, which leaves out a host with no
        approved row. As `_approve_pairs`, the rows are put back and the PolicyError raised when the policy cannot
        be written."""
        scope = records if records is not None else [""]
        wanted = {(host, record) for host in hosts for record in scope}
        with self._lock:
            before = [row for row in self.ledger.host_approvals() if (row["host"], row["record"]) in wanted]
            before = [row for row in before if row["state"] == "approved"]
            if not before:
                return []
            now = datetime.now(UTC).isoformat()
            changed = [{**row, "state": "withdrawn", "at": now, "by": by} for row in before]
            self.ledger.put_host_approvals(changed)
            try:
                self._generate_policy()
            except PolicyError:
                self.ledger.put_host_approvals(before)
                raise
        return changed

    def _waiting_datasets(self, hosts: list[str]) -> dict[int, list[str]]:
        """Dataset subject number -> those of the hosts it needs and is still waiting for, as the policy and the
        approvals stand now; none when the base policy cannot be read."""
        check = self.hosts
        base = self._base_patterns()
        assert check is not None
        if base is None:
            return {}
        rows, refused = self.ledger.host_approvals(), self.ledger.kv("refused_hosts") or {}
        found: dict[int, list[str]] = {}
        for subject in self.ledger.find_subjects(kind="dataset"):
            record = subject["key"]
            catalog = self._catalog_record(record)
            record_hosts = list(check.for_records({record: catalog})) if catalog is not None else []
            waits = [
                entry["host"]
                for entry in check.needs(record, record_hosts, refused.get(record, []), rows, base)
                if entry["state"] == "waiting"
            ]
            if names := [host for host in hosts if any(host == name or covered(name, host) for name in waits)]:
                found[subject["number"]] = names
        return found

    def _tell_hosts(self, hosts_by_number: dict[int, list[str]], verb: str, scope: str) -> None:
        """One timeline entry per dataset subject that has hosts, naming them."""
        for number, hosts in hosts_by_number.items():
            if hosts:
                names = ", ".join(f"`{neutralize(host)}`" for host in hosts)
                suffix = f" {scope}" if scope else ""
                self.ledger.append_entry(
                    "dataset",
                    number,
                    body=f"**Hosts {verb}:** {names}{suffix} by `page`",
                    marker=f"<!-- mia: hosts {time.time_ns()} -->",
                )
                self._changed("dataset", number)

    def _dataset_action(self, record: str, *, query: dict[str, str], body: bytes, headers: dict[str, str]) -> Response:
        parsed = _parse(ActionBody, body)
        actor = self._actor(headers, parsed)
        runs = parsed.action in ("go", "resume")  # the actions that run a round: a go from scratch, a resume on
        if runs and (gaps := self._gaps(record)):  # before a subject is created for it
            raise HttpError(409, f"the record cannot be run: {'; '.join(gaps)}")
        subject = self.ledger.subject("dataset", record)
        if subject is None:
            if parsed.action != "go":
                raise HttpError(404, f"no dataset {record!r} has been started")
            if self._catalog_record(record) is None:
                raise HttpError(404, f"{record!r} is not a record of a synced catalog")
            self._check_hosts(parsed, partial(self._needed, records=[record]), "dataset", None)
            # a dataset whose registry row already names an issue keeps that number: its
            # workflow id, rounds and budget root are built from it
            known = (self.ledger.dataset(record) or {}).get("issue")
            subject = self.ledger.create_subject("dataset", record, number=known if isinstance(known, int) else None)
        # a subject no workflow has written (revision 0) is at the stage its dataset's row holds: a round that
        # runs without a subject writes its stage there alone, and it takes what that stage takes
        stage = (self.ledger.dataset(record) or {}).get("data_stage")
        if subject["revision"] == 0 and stage in SUBJECT_RULES["dataset"] and stage != subject["stage"]:
            subject = self.ledger.adopt_subject("dataset", subject["number"], record, stage=stage, data=subject["data"])
            self.changes.announce("dataset", subject["number"])
        fields = (("note", parsed.note), ("root", parsed.root), ("set", parsed.set))
        payload = {name: value for name, value in fields if value}
        # a reject of the saved set starts the rework's jobs, as a go starts a round's (spec judge-decides §5.2)
        starts = runs or (parsed.action == "reject" and subject["stage"] == "done")
        needed = (partial(self._needed, records=[record])) if starts else None
        return self._act_on(subject, parsed, actor, payload, needed)

    # --- buffer specs and preparation requests: created and run from the page (spec §4.4, §8.1) ---

    @staticmethod
    def _spec_name(text: str) -> str:
        """The name of a definition that is about to be saved; a 422 for a text that is none, or whose crop
        sizes disagree."""
        try:
            spec = load_spec_text(text)
        except SpecError as error:
            raise HttpError(422, f"not a buffer's definition: {error}") from None
        if errors := shape_errors(spec):
            raise HttpError(422, f"not a buffer's definition: {'; '.join(errors)}")
        return spec.name

    def _new_spec(self, text: str) -> dict:
        """A new buffer subject holding this text. Its name is the spec's and need not be unique: the first
        subject of a name has it as its key, a later one `buffer-<number>`."""
        name = self._spec_name(text)
        # ponytail: two posts of one new name at the same moment share a subject; a lock here if that ever happens
        key = None if self.ledger.subject("buffer", name) is not None else name
        subject = self.ledger.create_subject("buffer", key, data={"spec": text, "name": name})
        self.changes.announce("buffer", subject["number"])
        return subject

    def _put_spec(self, *, query: dict[str, str], body: bytes, headers: dict[str, str]) -> Response:
        parsed = _parse(SpecBody, body)
        self._spec_name(parsed.spec)  # a 422 for what is not a buffer spec, before anything is saved
        if parsed.action is None:
            if parsed.approve_hosts:  # spec host-approval §5: only the four start actions carry hosts
                raise HttpError(422, "approve_hosts goes with an action that starts jobs")
            return 200, {"subject": self._subject_view(self._new_spec(parsed.spec))}, {}
        go = ActionBody(
            action="go",
            key=parsed.key,
            spec=parsed.spec,
            plan_first=parsed.plan_first,
            approve_hosts=parsed.approve_hosts,
        )
        seen = self.ledger.action_by_key(parsed.key) if parsed.key else None
        if seen is not None and seen["kind"] == "buffer":  # the same click again: the spec it made, not another
            return self._buffer_action(self._numbered("buffer", str(seen["number"]))["key"], go, headers)
        self._check_hosts(go, None, "buffer", None)  # a go: no `needed`; refused before the spec is saved
        return self._buffer_action(self._new_spec(parsed.spec)["key"], go, headers)

    def _parse_spec(self, *, query: dict[str, str], body: bytes) -> Response:
        """The spec text as the service reads it, every default filled in: what the designer's controls are set
        from when a spec is cloned or edited."""
        try:
            spec = load_spec_text(_parse(PlanBody, body).spec)
        except SpecError as error:
            raise HttpError(422, str(error)) from None
        return 200, {"spec": spec.model_dump(mode="json", by_alias=True, exclude={"warnings"})}, {}

    def _spec_action(self, name: str, *, query: dict[str, str], body: bytes, headers: dict[str, str]) -> Response:
        return self._buffer_action(name, _parse(ActionBody, body), headers)

    def _buffer_action(self, key: str, parsed: ActionBody, headers: dict[str, str]) -> Response:
        """An action on the buffer with this key. A `go` runs the text the buffer holds, or the `spec` sent with
        it, which is stored (with the name in it) once the stage takes the go. A serving buffer
        is fixed: a go there runs the stored text and refuses another. An `edit` stores a new text and runs
        nothing (`_edit`)."""
        actor = self._actor(headers, parsed)
        subject = self.ledger.subject("buffer", key)
        if subject is None:
            raise HttpError(404, f"no buffer {key!r}")
        if parsed.action == "edit":
            return self._edit(subject, parsed, actor)
        payload: dict = {}
        if parsed.action == "go":
            stored = subject["data"].get("spec")
            text = parsed.spec if parsed.spec is not None else stored
            if not text:
                raise HttpError(422, f"buffer {key!r} has no definition to run: send one as `spec`")
            name = self._spec_name(text)
            if text != stored and subject["stage"] in SERVING:
                raise HttpError(409, f"buffer {key!r} is serving and does not change: clone it")
            self._accepts(subject, parsed)
            self._check_hosts(parsed, None, "buffer", subject["number"])  # a go: no `needed`
            if text != stored:  # only once the stage takes a go: what is stored is what ran last
                edited = self.ledger.set_subject_data(
                    "buffer", subject["number"], {**subject["data"], "spec": text, "name": name}
                )
                assert edited is not None  # it was just read
                subject = edited
                self.changes.announce("buffer", subject["number"])
            payload = {"spec": text, **({"plan_first": True} if parsed.plan_first else {})}
        assert subject is not None
        needed = None
        if parsed.action == "approve" and subject["stage"] == "plan-review":
            needed = partial(self._needed, spec=key)
        if parsed.action == "revoke":
            if not parsed.records:
                raise HttpError(422, "a revoke names the records that leave the buffer: `records`")
            payload = {"records": parsed.records}
        if parsed.action == "dropped":
            payload = {"record": self._dropped_record(subject, parsed)}
        if parsed.action == "retry":
            payload = self._retried(subject, parsed)
        return self._act_on(subject, parsed, actor, payload, needed)

    def _round_buffer(self, number: int) -> str | None:
        """The id of the version the buffer's newest round made: a round's buffer has the id of the go that
        started it."""
        gos = [action for action in self.ledger.actions("buffer", number) if action["action"] == "go"]
        return f"i{number}-e{gos[-1]['id']}" if gos else None

    def _retried(self, subject: dict, parsed: ActionBody) -> dict:
        """What a `retry` names: a dataset whose row on the board of the buffer's round is `failed`, and the
        job that failed, by the address of its record. A diagnosis of one attempt may arrive after a person
        sent the dataset back and its next attempt failed for another reason, and a board row does not move
        the buffer's revision: so the job says which failure is meant, and a retry that names another than
        the row's is refused."""
        record, job = parsed.record or "", parsed.job or ""
        if not RECORD_ID_RE.fullmatch(record) or not job:
            raise HttpError(422, "`retry` names the dataset to stage again and the job that failed: `record`, `job`")
        self._accepts(subject, parsed)
        buffer = self._round_buffer(subject["number"])
        if parsed.key and (seen := self.ledger.action_by_key(parsed.key)) is not None and seen["state"] == "sent":
            return seen["payload"]  # the same retry again: its row has moved on since
        board = self.ledger.buffer_datasets(buffer) if buffer else []
        row = next((row for row in board if row["record"] == record), None)
        if row is None or row["status"] != "failed":
            status = f"`{row['status']}`" if row else "not in the pool"
            raise HttpError(
                409, f"`{record}` is {status} in {buffer or 'this buffer'}: only a failed dataset is tried again"
            )
        if row["job"] != job:
            raise HttpError(
                409, f"`{record}` failed again since, in another job: this retry is about one it has left behind"
            )
        return {"record": record, "job": job, "buffer": buffer}

    def _edit(self, subject: dict, parsed: ActionBody, actor: str) -> Response:
        """An `edit`: the buffer's definition becomes the `spec` sent with it, and its name the name in that text.
        The stage table says where (a buffer that rests); the action is recorded and carried out here, with its
        timeline entry, and no workflow hears of it. A key seen before is the same action again."""
        number = subject["number"]
        self._accepts(subject, parsed)
        if parsed.spec is None:
            raise HttpError(422, "an edit carries the buffer's new definition: `spec`")
        name = self._spec_name(parsed.spec)  # 422 for what is not a buffer spec, before anything is recorded
        self._check_hosts(parsed, None, "buffer", number)  # 422: nothing here starts a job
        try:
            action, _ = self.ledger.add_action(
                "buffer", number, "edit", actor, key=parsed.key, payload={"spec": parsed.spec}
            )
        except ValueError as error:
            raise HttpError(409, str(error)) from None
        if action["state"] != "sent":
            text = action["payload"]["spec"]
            changed = {**subject["data"], "spec": text, "name": name}
            self.ledger.set_subject_data("buffer", number, changed, revise=True)
            action = self.ledger.settle_action(action["id"], "sent", entry=_action_entry(action)) or action
            self._changed("buffer", number)
        return 202, action, {}

    def _dropped_record(self, subject: dict, parsed: ActionBody) -> str:
        """The record of a `dropped`, once its files look complete. The workflow takes any non-empty file and
        records its hash, so a click during a copy would record a truncated file as good: refuse while anything
        under `incoming/` changed in the last minute."""
        record = parsed.record or ""
        if not RECORD_ID_RE.fullmatch(record):
            raise HttpError(422, "`dropped` names the record whose files are in place: `record`")
        self._accepts(subject, parsed)
        incoming = self.raw_root / record / "incoming" if self.raw_root else None
        files = [path for path in incoming.rglob("*") if path.is_file()] if incoming and incoming.is_dir() else []
        if not files:
            raise HttpError(409, f"no file under {incoming}: copy the dataset's files there first")
        newest = max(path.stat().st_mtime for path in files)
        if time.time() - newest < DROP_QUIET_S:
            raise HttpError(409, f"a file under {incoming} is still being written; try again in a minute")
        return record

    def _file_prep(self, *, query: dict[str, str], body: bytes, headers: dict[str, str]) -> Response:
        """File a preparation request and run it: a new subject `prep-<number>` holding the request's text."""
        parsed = _parse(SpecBody, body)
        try:
            records = load_prep_text(parsed.spec).records
        except SpecError as error:
            raise HttpError(422, f"not a preparation request: {error}") from None
        if parsed.buffer is not None and not self.ledger.find_subjects(kind="buffer", number=parsed.buffer):
            raise HttpError(422, f"no buffer #{parsed.buffer} for this request to belong to")
        go = ActionBody(
            action="go",
            key=parsed.key,
            spec=parsed.spec,
            approve_hosts=parsed.approve_hosts,
            approve_for=parsed.approve_for,
        )
        needed = partial(self._needed, request=records)
        repeat = self.ledger.action_by_key(parsed.key) if parsed.key else None
        if repeat is not None and repeat["kind"] == "prep":  # a double click: the request filed by the first one
            subject = self.ledger.find_subjects(kind="prep", number=repeat["number"])[0]
        else:
            self._check_hosts(go, needed, "prep", None)
            owner = {} if parsed.buffer is None else {"buffer": parsed.buffer}
            subject = self.ledger.create_subject("prep", None, data={"spec": parsed.spec, **owner})
        return self._act_on(subject, go, self._actor(headers, go), {"spec": parsed.spec}, needed)

    def _prep_action(self, number: str, *, query: dict[str, str], body: bytes, headers: dict[str, str]) -> Response:
        parsed = _parse(ActionBody, body)
        subject = self._numbered("prep", number)
        payload: dict = {}
        needed = None
        if parsed.action in ("go", "resume"):  # both run the request: its datasets from scratch, or resumed
            text = parsed.spec if parsed.spec is not None else subject["data"].get("spec")
            if not text:
                raise HttpError(422, f"request {subject['key']} has no text to run: send one as `spec`")
            try:
                records = load_prep_text(text).records
            except SpecError as error:
                raise HttpError(422, f"not a preparation request: {error}") from None
            payload = {"spec": text}
            needed = partial(self._needed, request=records)
        return self._act_on(subject, parsed, self._actor(headers, parsed), payload, needed)

    def _stop(self, subject: dict, action: dict, stopped: bool) -> None:
        """The force stop, for a run that does not answer a cancel (one frozen by nondeterminism), once its
        workflow is terminated (`stopped`: one was running): retire the subject's buffers with their `retired`
        events and set the stage a stopped subject rests at (`retired`, `done` for a request, `cancelled` for a
        dataset). The entry says what was done and what is left running."""
        kind, number = subject["kind"], subject["number"]
        retired = []
        if kind == "buffer":
            for buffer in self.ledger.buffers():
                mine = re.fullmatch(rf"i{number}-e\d+", buffer["id"]) is not None
                if mine and (buffer.get("latest_event") or {}).get("kind") != "retired":
                    self.ledger.retire(buffer["id"], self.archive_dir)
                    self.ledger.add_event(buffer["id"], "retired", issue=number, event_id=None, detail="stopped")
                    retired.append(buffer["id"])
        what = "workflow stopped" if stopped else "no workflow was running"
        if retired:
            what += "; retired " + ", ".join(f"`{buffer}`" for buffer in retired)
        left = "A cluster job that was already running is not killed."
        if kind == "prep":
            left += " The dataset rounds this request started keep running: cancel them on their own pages."
        marker = f"<!-- mia: stopped {action['id']} -->"
        self.ledger.append_entry(
            kind,
            number,
            body=f"stopped: {what}. {left}\n\n{marker}",
            marker=marker,
            stage={"buffer": "retired", "prep": "done", "dataset": "cancelled"}[kind],
        )

    def _accepts(self, subject: dict, parsed: ActionBody) -> None:
        """Steps 1 and 2 of spec §5: the subject's stage accepts the action (409 with what it does take), and a
        verdict names the revision that was looked at (409 when the subject has moved on; so does any other
        action that names one). A key seen before is
        the same action: one already sent, or sent again within RETRY_WINDOW_S of the click, is not checked
        (the first try may have arrived and moved the stage; the workflow drops an event id it has handled).
        An older undelivered one is checked like a new click, so a stale Retry cannot pass the stage table."""
        if parsed.key and (seen := self.ledger.action_by_key(parsed.key)) is not None:
            age = time.time() - datetime.fromisoformat(seen["at"]).timestamp()
            if seen["state"] == "sent" or age < RETRY_WINDOW_S:
                return
        kind, key, stage = subject["kind"], subject["key"], subject["stage"]
        number = subject.get("number")  # none yet for a buffer spec that its first go creates
        hold = self.ledger.shelved().get((kind, number)) if number is not None else None
        phase, accepted = self._rules(subject, hold, self._gaps(key) if kind == "dataset" else [])
        if parsed.action not in accepted:
            takes = ", ".join(f"`{name}`" for name in sorted(accepted)) or "nothing"
            standing = "shelved" if hold else phase
            raise HttpError(
                409, f"{kind} {key!r} is at `{stage}` ({standing}): it takes {takes}, not `{parsed.action}`"
            )
        if parsed.action in ("approve", "reject") and parsed.revision is None:
            raise HttpError(422, f"`{parsed.action}` must carry the revision of what was looked at")
        if parsed.revision is not None and parsed.revision != subject["revision"]:
            raise HttpError(409, f"{kind} {key!r} changed since it was shown (reload it): nothing was sent")
        if kind == "dataset" and parsed.action in ("approve", "reject"):
            self._names_its_set(subject, parsed)

    @staticmethod
    def _names_its_set(subject: dict, parsed: ActionBody) -> None:
        """A dataset's verdict names the set it is about, and only the set the stage lets it be about (spec
        judge-decides §5.4): at `review` the set under review, at `done` (a reject) the saved set. A subject
        whose round wrote no sets (a run from before them) takes a verdict that names none."""
        sets = (subject.get("data") or {}).get("sets")
        if sets is None:
            return
        if not parsed.set:
            raise HttpError(422, "a verdict names the set it is about: `set`")
        if subject["stage"] == "review":
            allowed, refusal = sets.get("review"), "that set is not the one under review"
        else:
            allowed, refusal = (sets.get("saved") or {}).get("set"), "that set is not the saved one"
        if parsed.set != allowed:
            raise HttpError(409, f"{refusal}: nothing was sent")

    def _check_hosts(
        self, parsed: ActionBody, needed: Callable[[], Needed] | None, kind: str, number: int | None
    ) -> Needed | None:
        """Refuse approve_hosts that cannot be approved here: the action starts no job (422), the service has no
        policy (503), or a host is not one the run needs (422); a key used for another action is a 409. The key
        comes first: one that carried this same action is a repeat, whatever the stage is by now.
        Nothing is written. Returns the hosts the run needs, or None when there is nothing to approve: no hosts,
        or a key that already carried this action (the first try checked and approved them). `number` is None
        while the subject is not created."""
        if not parsed.approve_hosts:
            return None
        if parsed.key and (seen := self.ledger.action_by_key(parsed.key)) is not None:
            if (seen["kind"], seen["number"], seen["action"]) != (kind, number, parsed.action):
                raise HttpError(409, f"the key {parsed.key!r} was used for another action")  # as Ledger.add_action
            return None
        if needed is None:
            raise HttpError(422, "approve_hosts goes with an action that starts jobs")
        if self.hosts is None:
            raise HttpError(503, "this service has no csub policy to approve hosts in")
        hosts = needed()
        try:
            self.hosts.check(parsed.approve_hosts, hosts)
        except ValueError as error:
            raise HttpError(422, str(error)) from None
        return hosts

    def _approve(
        self,
        hosts: list[str],
        records: list[str] | None,
        *,
        by: str,
        kind: str | None,
        number: int | None,
        round_id: str = "",
        numbers: dict[str, int] | None = None,
    ) -> list[dict]:
        """Approve each host for each of the records (`records=None`: for all datasets): `_approve_pairs`."""
        scope = records if records is not None else [""]
        pairs = [(host, record) for host in hosts for record in scope]
        return self._approve_pairs(pairs, by=by, kind=kind, number=number, round_id=round_id, numbers=numbers)

    def _approve_pairs(
        self,
        pairs: list[tuple[str, str]],
        *,
        by: str,
        kind: str | None,
        number: int | None,
        round_id: str = "",
        numbers: dict[str, int] | None = None,
    ) -> list[dict]:
        """Approve each host for its record (`""`: for all datasets), writing a row where there is no approved one
        yet, then regenerate the policy once; returns the rows it wrote. The rows are committed before the policy
        is written, so a generation elsewhere (`mia up`) reads them; when the policy cannot be written they are
        put back as they were and the PolicyError is raised. ValueError, with nothing written, for a host that is
        never approved. `numbers` (record -> its dataset subject's
        number) gives a record's row its own subject; a row of a record not in it takes `kind` and `number`."""
        check = self.hosts
        assert check is not None
        for host, _ in pairs:
            if reason := check.never_approved(host):
                raise ValueError(f"{host!r} {reason} and is never approved")
        now = datetime.now(UTC).isoformat()
        numbers = numbers or {}
        with self._lock:
            rows = self.ledger.host_approvals()
            before = {(row["host"], row["record"]): row for row in rows}
            new = [pair for pair in dict.fromkeys(pairs) if (before.get(pair) or {}).get("state") != "approved"]
            if by == "auto":  # a withdrawal that landed after automatic approval chose its hosts stands
                new = [(host, record) for host, record in new if not check.withdrawn_over(host, record, rows)]
            fields = {"state": "approved", "at": now, "by": by, "round": round_id}
            written = [
                {
                    "host": host,
                    "record": record,
                    **fields,
                    **(
                        {"kind": "dataset", "number": numbers[record]}
                        if record in numbers
                        else {"kind": kind, "number": number}
                    ),
                }
                for host, record in new
            ]
            if not written:
                return []
            self.ledger.put_host_approvals(written)
            try:
                self._generate_policy()
            except PolicyError:
                kept = [before[pair] for pair in new if pair in before]
                self.ledger.put_host_approvals(kept, drop=[pair for pair in new if pair not in before])
                raise
        return written

    def _members(self, kind: str, number: int) -> list[str]:
        """The records of the dataset, request or buffer with this number: the dataset's own, the records a
        request names, the pools of a buffer's plans; none for a subject that is gone or a plan that is."""
        found = self.ledger.find_subjects(kind=kind, number=number)
        if not found:
            return []
        if kind == "dataset":
            return [found[0]["key"]]
        if kind == "prep":
            return _prep_records(found[0])
        check = self.hosts
        if kind != "buffer" or check is None:
            return []
        pools: list[str] = []
        for entry in self.ledger.timeline(kind, number):
            if entry["stage"] == "plan-review" and entry["round"]:
                try:
                    pools += check.pool(entry["round"])
                except (OSError, ValueError):
                    continue
        return pools

    def _generate_policy(self) -> None:
        """Write the csub policy: the base policy, every host with an approved row, the package hosts, and the
        model gateway's host if there is one."""
        check = self.hosts
        assert check is not None
        generate_policy(
            check.base_policy,
            check.policy_dir,
            check.writable,
            approved=lambda: [*self.ledger.approved_hosts(), *check.network.package_hosts],
            gateway=check.gateway,
        )

    def _act_on(
        self,
        subject: dict,
        parsed: ActionBody,
        actor: str,
        payload: dict,
        needed: Callable[[], Needed] | None = None,
    ) -> Response:
        """Steps 1 to 6 of spec §5 for one subject: check the stage and the revision (`_accepts`), record the
        action, send it to Temporal, and settle it with its timeline entry. A key seen before is the same action
        sent again under its id, whatever the stage is by now. `approve_hosts` (only with `needed`, the hosts this
        run needs) is checked, approved and written to the timeline after every other refusal and before the
        action is recorded: for each dataset of the run that needs the host, or with `approve_for: all` for all
        datasets."""
        kind, number = subject["kind"], subject["number"]
        self._accepts(subject, parsed)
        if parsed.action in HOLD_ACTIONS:
            return self._hold(subject, parsed, actor)
        if self.dispatcher is None:
            raise HttpError(503, "this service has no way to Temporal: no workflow can be started from it")
        if needed is not None and self.hosts is not None and self.hosts.network.auto_approve:
            try:
                starting = sorted({record for records in needed().values() for record in records})
            except HttpError as error:  # the run's hosts cannot be told: `_check_hosts` refuses a person's approval
                log.warning("no hosts approved automatically for %s %s: %s", kind, number, error)
                starting = []
            self._auto_approve(starting)
        if (wanted := self._check_hosts(parsed, needed, kind, number)) is not None:
            if parsed.approve_for == "all":
                pairs = [(host, "") for host in parsed.approve_hosts]
            else:
                pairs = [(host, record) for host in parsed.approve_hosts for record in wanted[host]]
            try:
                written = self._approve_pairs(pairs, by=actor, kind=kind, number=number)
            except PolicyError as error:
                raise HttpError(503, str(error)) from None
            if written:
                self.ledger.append_entry(
                    kind,
                    number,
                    body=f"**Hosts approved:** {_approved_scopes(written)} by `{neutralize(actor)}`",
                    marker=f"<!-- mia: hosts {time.time_ns()} -->",
                )
        try:
            action, _ = self.ledger.add_action(kind, number, parsed.action, actor, key=parsed.key, payload=payload)
        except ValueError as error:
            raise HttpError(409, str(error)) from None
        if action["state"] == "sent":
            return 202, action, {}
        payload = action["payload"]
        # the workflow's signal: a buffer's `plan` is a go that waits at the plan too (its event's kind says so)
        signal = "plan" if payload.get("plan_first") else parsed.action
        event = LabelEvent(signal, str(action["id"]), action["actor"], action["at"], payload.get("set") or "")
        running = True
        self._asked[(kind, number)] = (action, time.monotonic())  # before the send: the answer may beat this request
        try:
            if parsed.action == "cancel":  # only a running round can be cancelled: nothing is started for it
                running = self.dispatcher.signal_running(kind, number, "cancel", event)
            elif parsed.action == "dropped":  # the workflow's plain `dropped(record)`
                if not self.dispatcher.signal_running(kind, number, "dropped", payload["record"]):
                    raise DispatchError("no workflow is running for it")
            elif parsed.action == "retry":  # the workflow's `retry([record, job, buffer])`
                asked = [payload["record"], payload["job"], payload["buffer"]]
                if not self.dispatcher.signal_running(kind, number, "retry", asked):
                    raise DispatchError("no workflow is running for it")
            elif parsed.action == "stop":  # a terminate needs no replay: it also ends a run nondeterminism froze
                reason = f"stopped from the page (action {action['id']})"
                running = self.dispatcher.terminate(kind, number, reason, parsed.run)
                if parsed.run and not running and self.dispatcher.run_status(kind, number) == "RUNNING":
                    # the run it names is over and a later one is open: that one's round is not this stop's
                    self._asked.pop((kind, number), None)
                    detail = f"run {parsed.run} is over and a later run is open: nothing was stopped"
                    refused = self.ledger.settle_action(action["id"], "refused", detail)
                    self.changes.announce(kind, number)
                    return 409, {"error": detail, "action": refused}, {}
            elif parsed.action == "recheck":  # the request's plain `recheck()`: it looks at its datasets again
                if not self.dispatcher.signal_running(kind, number, "recheck"):
                    raise DispatchError("no workflow is running for it")
            else:
                # a dataset's go and its resume are its workflow's `restart`: the round runs in a new run, on
                # today's code, and the event's kind says which of the two it is
                # a request's resume is its workflow's `go`: its round reads from the action how it runs
                restarts = kind == "dataset" and signal in ("go", "resume")
                name = "restart" if restarts else "go" if signal == "resume" else signal
                self.dispatcher.send(kind, number, name, event)
        except DispatchError as error:
            self._asked.pop((kind, number), None)  # nothing was asked of any workflow
            failed = self.ledger.settle_action(action["id"], "failed", str(error))
            self.changes.announce(kind, number)
            return 503, {"error": f"not delivered: {error}", "action": failed}, {}
        sent = self.ledger.settle_action(action["id"], "sent", entry=_action_entry(action))
        if parsed.action in ("stop", "retry") or not running:
            # the service answers these itself, just below; a retry is answered by the dataset's row
            self._asked.pop((kind, number), None)
        if parsed.action == "stop":
            self._stop(subject, action, running)
        elif not running:
            # the registry says a round is in progress and Temporal has no run for it (terminated by hand, or
            # failed): the subject must not read "working" for ever, so the route ends the round itself
            marker = f"<!-- mia: cancelled {action['id']} -->"
            said = f"cancelled: no workflow was running for this {kind}\n\n{marker}"
            self.ledger.append_entry(kind, number, body=said, marker=marker, stage="cancelled")
        self._changed(kind, number)
        return 202, sent, {}

    def _hold(self, subject: dict, parsed: ActionBody, actor: str) -> Response:
        """A `shelve` (its `note` says why) or an `unshelve`: recorded like any action and carried out here, in
        the transaction that puts it on the timeline. A key seen before is the same action again. A shelve at a
        stage that takes `cancel` (a round waits there for a verdict) sends that cancel first, as an action of
        its own; one that is not delivered shelves nothing."""
        kind, number = subject["kind"], subject["number"]
        reason = parsed.note.strip()
        if parsed.action == "shelve" and not reason:
            raise HttpError(422, "a shelve says why the subject can wait: `note`")
        self._check_hosts(parsed, None, kind, number)  # 422: nothing here starts a job
        again = parsed.key is not None and self.ledger.action_by_key(parsed.key) is not None  # its cancel went
        if parsed.action == "shelve" and not again and "cancel" in SUBJECT_RULES[kind][subject["stage"]][1]:
            cancel = ActionBody(action="cancel", key=f"{parsed.key}:cancel" if parsed.key else None)
            answer = self._act_on(subject, cancel, actor, {})
            if answer[0] != 202:
                return answer
        payload = {"note": reason} if parsed.action == "shelve" else {}
        try:
            action, _ = self.ledger.add_action(kind, number, parsed.action, actor, key=parsed.key, payload=payload)
        except ValueError as error:
            raise HttpError(409, str(error)) from None
        if action["state"] != "sent":
            held = action["payload"].get("note") if parsed.action == "shelve" else None
            action = self.ledger.settle_hold(action["id"], held, _action_entry(action)) or action
            self._changed(kind, number)
            if (kind, parsed.action) == ("dataset", "shelve"):
                self._recheck_requests(subject["key"])
        return 202, action, {}

    def _get_action(self, action_id: str, *, query: dict[str, str], body: bytes) -> Response:
        action = self.ledger.action(int(action_id))
        if action is None:
            raise HttpError(404, f"no action {action_id}")
        return 200, action, {}

    def _refuse_action(self, action_id: str, *, query: dict[str, str], body: bytes) -> Response:
        """A workflow would not act on an action that reached it (a click that crossed a stage change)."""
        parsed = _parse(RefusalBody, body)
        action = self.ledger.settle_action(int(action_id), parsed.state, parsed.detail)
        if action is None:
            raise HttpError(404, f"no action {action_id}")
        self._asked.pop((action["kind"], action["number"]), None)
        self.changes.announce(action["kind"], action["number"])
        return 200, action, {}

    def _health(self, *, query: dict[str, str], body: bytes) -> Response:
        """Whether Temporal answers and whether a worker polls each task queue: the page's banner (spec §8.3)."""
        if self.dispatcher is None:
            return 200, {"temporal": False, "queues": {}}, {}
        return 200, self.dispatcher.health(), {}

    def _run_status(self, kind: str, number: str, *, query: dict[str, str], body: bytes) -> Response:
        """The Temporal status of the subject's latest run; with `?detail=1` what the repair agent reads of it (its
        run id, a workflow task that keeps failing, its pending activities)."""
        self._numbered(kind, number)
        if self.dispatcher is None:
            raise HttpError(503, "this service has no way to Temporal")
        try:
            if query.get("detail"):
                return 200, self.dispatcher.run(kind, int(number)) or {"status": None}, {}
            return 200, {"status": self.dispatcher.run_status(kind, int(number))}, {}
        except DispatchError as error:
            raise HttpError(503, str(error)) from None

    def _runs(self, *, query: dict[str, str], body: bytes) -> Response:
        """Every open run of every namespace the services use."""
        if self.dispatcher is None:
            raise HttpError(503, "this service has no way to Temporal")
        try:
            return 200, {"runs": self.dispatcher.open_runs()}, {}
        except DispatchError as error:
            raise HttpError(503, str(error)) from None

    def _terminate_run(self, *, query: dict[str, str], body: bytes) -> Response:
        """End one run by its ids: a run no worker can execute has no subject to stop it through."""
        parsed = _parse(TerminateBody, body)
        if self.dispatcher is None:
            raise HttpError(503, "this service has no way to Temporal")
        try:
            done = self.dispatcher.terminate_run(parsed.namespace, parsed.id, parsed.run_id, parsed.reason)
        except DispatchError as error:
            raise HttpError(503, str(error)) from None
        return 200, {"terminated": done}, {}

    def _schedules(self, *, query: dict[str, str], body: bytes) -> Response:
        """Every Temporal schedule and when it last fired; none when Temporal cannot be asked."""
        return 200, {"schedules": self.dispatcher.schedules() if self.dispatcher is not None else []}, {}

    # --- the repair agent: its cases, its last sweep and the commit each worker started on (spec cleaner §4.8) ---

    def _open_case(self, *, query: dict[str, str], body: bytes) -> Response:
        parsed = _parse(CaseBody, body)
        case = self.ledger.open_case(parsed.kind, parsed.number, parsed.key, parsed.rule, parsed.state, parsed.data)
        self._case_changed(case)
        return 201, case, {}

    def _update_case(self, case_id: str, *, query: dict[str, str], body: bytes) -> Response:
        parsed = _parse(CaseUpdate, body)
        case = self.ledger.update_case(int(case_id), state=parsed.state, rule=parsed.rule, data=parsed.data)
        if case is None:
            raise HttpError(404, f"no case {case_id}")
        self._case_changed(case)
        return 200, case, {}

    def _case_changed(self, case: dict) -> None:
        if case["kind"] in SUBJECT_RULES and case["number"] is not None:  # the subject's status may have changed
            self.changes.announce(case["kind"], case["number"])

    def _cases(self, *, query: dict[str, str], body: bytes) -> Response:
        """The cases, newest first: `state` (comma-separated; default: every state that is not over) and, with
        `days`, also every case updated within that many days. Without the records of their jobs, which are
        looked up on disk: `GET /cases/<id>` gives one case's."""
        states = tuple(part for part in query.get("state", ",".join(CASES_OPEN)).split(",") if part)
        if unknown := [state for state in states if state not in CASE_STATES]:
            raise HttpError(422, f"state must be among {list(CASE_STATES)}, got {unknown}")
        since = time.time() - self._number(query, "days", 0) * 86400 if "days" in query else None
        return 200, {"cases": self.ledger.cases(states, since)}, {}

    def _case(self, case_id: str, *, query: dict[str, str], body: bytes) -> Response:
        """One case with `jobs`, the addresses of the job records it is about (`_case_jobs`)."""
        case = self.ledger.case(int(case_id))
        if case is None:
            raise HttpError(404, f"no case {case_id}")
        return 200, {**case, "jobs": self._case_jobs(case)}, {}

    def _case_jobs(self, case: dict) -> list[str]:
        """The addresses of the job records a case is about, as they are on disk now: the jobs of the round it
        saw, autodev's jobs on the snippets issue it is about (a dataset's `party`, a left-over issue's key), then
        the repair agent's own jobs for it (its diagnoses). Only what `GET /jobs/<address>` serves."""
        data = case["data"]
        round_id, issue = data.get("round"), (data.get("party") or {}).get("issue")
        if case["kind"] == "snippets" and (named := re.fullmatch(r"issue-(\d+)", case["key"])):
            issue = int(named.group(1))
        places: list[tuple[Layout | None, str, str]] = []  # (whose records, directory of addresses, the records in it)
        if case["number"] is not None and isinstance(round_id, str) and UI_NAME_RE.fullmatch(round_id) and self.layout:
            places.append((self.layout, self.layout.subject_address(case["number"], round_id), "*.json.gz"))
        if isinstance(issue, int) and not isinstance(issue, bool):  # one directory per run of autodev on the issue
            places.append((self.snippets_layout, f"{self.snippets_slug}/issue-{issue}", "*/*.json.gz"))
        # its diagnoses: under `repair/`, and under `cleaner/` for a case whose diagnosis ran there
        places += [(self.layout, f"{name}/case-{case['id']}", "*.json.gz") for name in (WORK_DIR, "cleaner")]
        found = []
        for layout, directory, pattern in places:
            if layout is None:
                continue
            records = layout.record_dir(directory)
            for path in sorted(records.glob(pattern)):
                where = path.relative_to(records).as_posix().removesuffix(".json.gz")
                plain = all(UI_NAME_RE.fullmatch(segment) for segment in where.split("/"))
                if plain and path.is_file() and not path.is_symlink() and not path.parent.is_symlink():
                    found.append(f"{directory}/{where}")
        return found

    def _put_repair_report(self, *, query: dict[str, str], body: bytes) -> Response:
        return 200, self._put_report(REPAIR_REPORT, body), {}

    def _repair_report(self, *, query: dict[str, str], body: bytes) -> Response:
        """The repair agent's last sweep, without what a restart since has settled: a worker that started on other
        code after the sweep is not the one the sweep found on old code, so that finding is left out. Whether
        the new one owes a restart too is the next sweep's to say."""
        report = self.ledger.kv(REPAIR_REPORT)
        if report is None:
            return 200, *JSON_NULL
        swept, workers = report.get("at") or 0, self.ledger.kv("workers") or {}
        restarted = {f"restart {service}" for service, row in workers.items() if (row.get("since") or 0) > swept}
        findings = [finding for finding in report.get("findings") or [] if finding.get("id") not in restarted]
        return 200, {**report, "findings": findings}, {}

    def _put_report(self, name: str, body: bytes) -> dict:
        """Store a scheduled pass's last report whole under `name` (`at` added when absent)."""
        try:
            report = json.loads(body)
        except ValueError as error:
            raise HttpError(422, f"invalid JSON: {error}") from None
        if not isinstance(report, dict):
            raise HttpError(422, f"a {name} report is a JSON object")
        report.setdefault("at", time.time())
        self.ledger.put_kv(name, report)
        return report

    def _put_worker(self, service: str, *, query: dict[str, str], body: bytes) -> Response:
        """A worker says what it started on; the repair agent compares its code with the checkout's."""
        parsed = _parse(WorkerBody, body)
        now = time.time()
        with self._lock:
            workers = self.ledger.kv("workers") or {}
            known = workers.get(service) or {}
            # `since`: when the worker first started on this code; a restart on the same code keeps it
            since = known.get("since", now) if known.get("code") == parsed.code else now
            workers[service] = {"commit": parsed.commit, "code": parsed.code, "at": now, "since": since}
            self.ledger.put_kv("workers", workers)
        return 200, workers[service], {}

    def _workers(self, *, query: dict[str, str], body: bytes) -> Response:
        return 200, {"workers": self.ledger.kv("workers") or {}}, {}

    # --- assessments and budgets: what the gates decided and what each root request has spent ------

    def _put_assessment(self, assessment_id: str, *, query: dict[str, str], body: bytes) -> Response:
        parsed = _parse(AssessmentBody, body)
        if parsed.id != assessment_id:
            raise HttpError(422, f"the body's id {parsed.id!r} is not the path's {assessment_id!r}")
        for value, allowed, what in (
            (parsed.gate, GATES, "gate"),
            (parsed.subject.kind, SUBJECT_KINDS, "subject kind"),
            (parsed.verdict, VERDICTS, "verdict"),
        ):
            if value not in allowed:
                raise HttpError(422, f"{what} must be one of {list(allowed)}, got {value!r}")
        return 200, self.ledger.put_assessment(parsed.model_dump()), {}

    def _get_assessment(self, assessment_id: str, *, query: dict[str, str], body: bytes) -> Response:
        row = self.ledger.assessment(assessment_id)
        if row is None:
            raise HttpError(404, f"no assessment {assessment_id}")
        return 200, row, {}

    def _list_assessments(self, *, query: dict[str, str], body: bytes) -> Response:
        rows = self.ledger.assessments(
            subject_kind=query.get("subject_kind"),
            subject_ref=query.get("subject_ref"),
            gate=query.get("gate"),
            by=query.get("by"),
            before=query.get("before"),
            limit=_int(query, "limit", 200, low=1, high=1000),
        )
        return 200, {"assessments": rows}, {}

    def _decisions(self, *, query: dict[str, str], body: bytes) -> Response:
        """The page's Decisions view (spec autonomous-gates §10): the newest assessments and, per gate, how the
        judge and the humans agree."""
        gate = query.get("gate")
        if gate is not None and gate not in GATES:
            raise HttpError(422, f"gate must be one of {list(GATES)}, got {gate!r}")
        page = self._page_of({"limit": "50", **query}, {})
        assert page is not None
        # ponytail: reads every assessment of the gate to name its dataset; a record column when there are 100k
        rows = self.ledger.assessments(gate=gate, limit=100_000)
        numbers = {row["issue"]: row["id"] for row in self.ledger.datasets() if row.get("issue")}
        numbers |= {row["number"]: row["key"] for row in self.ledger.find_subjects(kind="dataset")}
        artifacts = {
            asset["key"].rsplit("/", 1)[-1]: asset["data"].get("record")
            for asset in self.ledger.assets("staged")
            if asset["data"]
        }
        heads: dict[str, str] = {}  # a snippet PR head -> the dataset whose crop set was made from it
        for row in rows if gate is None else self.ledger.assessments(limit=100_000):
            subject = row.get("subject") or {}
            if subject.get("kind") == "crop_set" and (head := head_of(subject)):
                if record := _assessed_record(subject, numbers, artifacts, {}):
                    heads.setdefault(head, record)
        approved = {row["assessment"]: row["id"] for row in self.ledger.datasets() if row.get("assessment")}
        rejected: set[tuple] = set()  # subjects with a reject among the rows seen so far, which are the newer ones
        for row in rows:
            subject = row.get("subject") or {}
            # an approve names its dataset on the dataset's row, whatever it is recorded on
            if record := _assessed_record(subject, numbers, artifacts, heads) or approved.get(row.get("id")):
                row["record"] = record
            about = (subject.get("kind"), subject.get("ref"))
            if row.get("verdict") == "approve" and about in rejected:
                row["overruled"] = True  # a later reject (a revocation, or a person disagreeing) stands instead
            elif row.get("verdict") == "reject":
                rejected.add(about)
        if "record" in query:
            rows = [row for row in rows if row.get("record") == query["record"]]
        found, total = paged(rows, page, {})
        for row in found:  # what a person wrote with their verdict is on the action the assessment names
            action = self.ledger.action(row["action"]) if row.get("action") is not None else None
            if action and (note := action["payload"].get("note")):
                row["note"] = note
        gates = [gate] if gate else list(GATES)
        agreement = {name: self.ledger.agreement(name) for name in gates}
        return 200, {"assessments": found, "total": total, "agreement": agreement}, {}

    def _host_slots(self) -> mia_data_config.HostSlotsCfg:
        """`network.host_slots` of the configuration, or its defaults for a service that was given none."""
        return self.hosts.network.host_slots if self.hosts is not None else mia_data_config.HostSlotsCfg()

    def _slot_limit(self, host: str) -> int:
        """How many jobs may hold a slot on the host at once: the limit learned for it with
        `network.host_slots.adaptive`, else `network.host_slots.start`."""
        slots = self._host_slots()
        return self._learned(host)["learned"] if slots.adaptive else slots.start

    def _forget_limits(self, hosts: Iterable[str]) -> None:
        """Drop what was kept of `_learned` for the hosts and for every pattern over one of them: a job of theirs
        ended or delivered its transfers, which is what a rest is read from."""
        names = set(hosts)
        for kept in [kept for kept in self._limits if any(_under(name, kept) for name in names)]:
            self._limits.pop(kept, None)

    def _rests(self, hosts: Iterable[str]) -> dict[str, dict]:
        """Of `hosts`, those that rest, each with its rest (`hostrest.rest`: since, until, jobs): what the
        ledger's slot decision is given beside the limits. It holds with `network.host_slots.adaptive` on or
        off."""
        return {host: rest for host in hosts if (rest := self._learned(host)["rest"]) is not None}

    def _learned(self, host: str) -> dict:
        """The limit the host's slots and transfers of the last seven days give it (`hostlimits`) and whether
        those say that it rests (`hostrest`): {learned, why, levels, rest}. It is computed when asked for and
        written nowhere; an answer is kept for the minute it was computed in, and until a job that read the host
        delivers its transfers (`_put_transfers`). A pattern's transfers are those of the hosts under its
        domain."""
        now = time.time()
        minute = int(now // 60)
        kept = self._limits.get(host)
        if kept is not None and kept[0] == minute:
            return kept[1]
        since = now - hostlimits.WINDOW_DAYS * 86400
        slots, rows = self.ledger.host_slots(host, since), []
        if slots and pattern_domain(host) is None:
            rows = self.ledger.transfers(int(since // 60), minute, host)
        elif slots:
            rows = [row for row in self.ledger.transfers(int(since // 60), minute) if covered(row["host"], host)]
        found = hostlimits.levels(slots, rows, now)
        cfg = self._host_slots()
        limit, why = hostlimits.learned(found, cfg.start, cfg.max)
        rest = hostrest.rest(slots, rows, now)
        self._limits[host] = (minute, {"learned": limit, "why": why, "levels": found, "rest": rest})
        return self._limits[host][1]

    def _disk(self) -> Room:
        """The room of the roots jobs fill (the layout's shared roots: never the state directory or the
        host-local root), read at most every DISK_READ_S seconds. One request reads at a time: while a file
        server does not answer, every other request gets the last reading, and with none a share that holds no
        job."""
        due = self._disk_kept is None or time.monotonic() - self._disk_kept[0] >= DISK_READ_S
        if due and self._disk_lock.acquire(blocking=False):
            try:
                found = room(self.layout.shared() if self.layout else {}, self.disk_usage)
                self._disk_kept = (time.monotonic(), found)
            finally:
                self._disk_lock.release()
        return self._disk_kept[1] if self._disk_kept else Room()

    def _short(self, kind: str = "") -> str:
        """Why a job of `kind` may not start now for want of room on the share, "" when it may: the share has
        less than `quota.headroom_bytes` free. A job of NEVER_SHORT is never told to wait, and neither is any job
        while the share cannot be read."""
        found = self._disk()
        if kind in NEVER_SHORT or not found.total or found.free >= self.headroom_bytes:
            return ""
        limit = human_bytes(int(self.headroom_bytes))
        return f"{found.root} has {human_bytes(found.free)} free, under quota.headroom_bytes ({limit})"

    def _room(self, root: str, *, query: dict[str, str], body: bytes) -> Response:
        """How many more jobs the root may run at once and how many slots each named host has free: what a round
        that was told to wait reads before it asks again. It reserves nothing, and it notes the reservations it is
        for as waiting, each for the hosts it names; a round that looks for many says each once, keeps them
        noted by the beginning of their names (`renew`) and names those that wait no longer (`gone`). While the
        share is short of room nothing is free: a reservation would be told to wait."""
        parsed = _parse(RoomBody, body)
        limits = {host: self._slot_limit(host) for host in sorted({host.lower() for host in parsed.hosts})}
        rests = self._rests(limits)
        waiting = {
            name: [host.lower() for host in hosts if is_host_or_pattern(host.lower())]
            for name, hosts in parsed.waiting.items()
        }
        waiter = (parsed.namespace, parsed.workflow)
        left = self.ledger.waited_hosts(root, parsed.gone)
        free = self.ledger.room(
            root, parsed.caps, limits, waiting, renew=parsed.renew, gone=parsed.gone, waiter=waiter, rests=rests
        )
        self._wake(left)
        if self._short():
            free = {
                "jobs": min(free["jobs"] or 0, 0),
                "hosts": {host: min(slots, 0) for host, slots in free["hosts"].items()},
            }
        return 200, free, {}

    def _reserve(self, root: str, *, query: dict[str, str], body: bytes) -> Response:
        """Charge a job to its root and take its slot on each host it names, each within the host's limit. A
        host the job names beside a pattern that covers it takes the pattern's slot alone."""
        parsed = _parse(ReserveBody, body)
        hosts = self._counted(parsed.hosts)
        limits = {host: self._slot_limit(host) for host in hosts}
        answer = self.ledger.reserve(
            root,
            parsed.reservation_id,
            parsed.kind,
            parsed.usd,
            parsed.caps,
            hosts=hosts,
            record=parsed.record,
            limits=limits,
            short=self._short(parsed.kind),
            waiter=(parsed.namespace, parsed.workflow),
            rests=self._rests(limits),
        )
        self._wake(answer["hosts"])
        return 200, answer, {}

    @staticmethod
    def _counted(named: list[str]) -> list[str]:
        """The hosts a job that is given `named` takes a slot on, lowercase and sorted. A name under a pattern
        the job also names is counted under the pattern: one slot, and one limit."""
        hosts = sorted({host.lower() for host in named})
        if strange := [host for host in hosts if not is_host_or_pattern(host)]:
            raise HttpError(422, f"not a host name or a pattern: {', '.join(strange)[:200]}")
        patterns = [host for host in hosts if pattern_domain(host) is not None]
        return [host for host in hosts if host in patterns or not any(covered(host, over) for over in patterns)]

    def _turns(self, root: str, *, query: dict[str, str], body: bytes) -> Response:
        """Write, change or close a round's waiting list (`Ledger.open_turns`): the jobs of a sourcing pass that
        wait for their turn, each with the hosts it takes a slot on. Where a wait was given up or a reservation
        released, the round that comes next on the host is told (`_wake`)."""
        parsed = _parse(TurnsBody, body)
        joined = [{**job.model_dump(), "hosts": self._counted(job.hosts)} for job in parsed.joined]
        answer = self.ledger.open_turns(
            root,
            parsed.name,
            parsed.generation,
            joined=joined,
            left=parsed.left,
            whole=parsed.whole,
            closed=parsed.closed,
        )
        self._wake(answer["hosts"])
        return 200, answer, {}

    def _turn(self, root: str, *, query: dict[str, str], body: bytes) -> Response:
        """Give the jobs of a round's waiting list their reservations, the heaviest dataset's first, each within
        the root's caps and its hosts' limits (`Ledger.turn`). The answer says of every job of the list whether
        its reservation is open, waits, is closed or is refused, and which dataset it stages. While the share is short of room every job
        the caps allow waits."""
        parsed = _parse(TurnBody, body)
        limits = {host: self._slot_limit(host) for host in self.ledger.turn_hosts(root, parsed.name)}
        answer = self.ledger.turn(
            root,
            parsed.name,
            parsed.generation,
            parsed.caps,
            limits,
            skip=parsed.skip,
            give=parsed.give,
            short=self._short("stage"),
            rests=self._rests(limits),
        )
        self._wake(answer["hosts"])
        return 200, answer, {}

    def _started(self, root: str, *, query: dict[str, str], body: bytes) -> Response:
        """The job of a reservation a waiting list gave was submitted: the list holds it no longer."""
        parsed = _parse(StartedBody, body)
        self.ledger.turn_started(root, parsed.name, parsed.reservation_id)
        return 200, {}, {}

    def _release(self, root: str, *, query: dict[str, str], body: bytes) -> Response:
        """Give back a reservation whose job was never started (`Ledger.release`), and tell the round that comes
        next on each host it held a slot on."""
        hosts = self.ledger.release(root, _parse(ReservationBody, body).reservation_id)
        self._wake(hosts)
        return 200, {"hosts": hosts}, {}

    def _reservation(self, root: str, *, query: dict[str, str], body: bytes) -> Response:
        """What a reservation is: `open`, `closed` or `unknown`, and the hosts it holds a slot on. A POST only
        to carry the id; it writes nothing."""
        reservation = _parse(ReservationBody, body).reservation_id
        answer = {
            "state": self.ledger.reservation_state(root, reservation),
            "hosts": self.ledger.slot_hosts(root, reservation),
        }
        return 200, answer, {}

    def _settle(self, root: str, *, query: dict[str, str], body: bytes) -> Response:
        """Close a job's reservation and free its slots, then tell the round that comes next on each host it
        held a slot on or was noted as waiting for (`_wake`): a round that is cancelled while it waits settles
        the job it never started."""
        parsed = _parse(SettleBody, body)
        held = self.ledger.slot_hosts(root, parsed.reservation_id)
        freed = sorted({*held, *self.ledger.waited_hosts(root, [parsed.reservation_id])})
        row = self.ledger.settle(
            root,
            parsed.reservation_id,
            usd=parsed.usd,
            fetched_bytes=parsed.fetched_bytes,
            staged_bytes=parsed.staged_bytes,
        )
        self._wake(freed)
        return 200, row, {}

    def _wake(self, hosts: list[str]) -> None:
        """Tell one waiting round for each of `hosts` to look now and not at its next interval: the first running
        one of `Ledger.next_waiters`, which names nobody while the host is full. Called for the hosts on which
        who may take a slot just changed: a slot was freed, a slot was taken (the turn moves on while another is
        free), or a waiting round gave up its wait. The round takes the slot through a reservation like any
        other; nothing is kept for it. Choosing the round reads the ledger alone, never the share, and the
        signal is sent apart from the request. A wake that fails is logged: the round's timed look finds the
        slot."""
        self._forget_limits(hosts)
        if self.dispatcher is None or not hosts:
            return
        try:
            for host in hosts:
                rest = self._learned(host)["rest"]
                if rounds := self.ledger.next_waiters(host, self._slot_limit(host), rest=rest):
                    self.dispatcher.wake(rounds, SLOT_FREED)
        except Exception as error:  # the request is an accounting write: it never fails for a wake
            log.warning("no wake on %s: %s", ", ".join(hosts), error, exc_info=True)

    def _get_budget(self, root: str, *, query: dict[str, str], body: bytes) -> Response:
        row = self.ledger.budget(root)
        if row is None:
            raise HttpError(404, f"no budget for {root}")
        return 200, row, {}

    def _list_budgets(self, *, query: dict[str, str], body: bytes) -> Response:
        return 200, {"budgets": self.ledger.budgets()}, {}

    def _delete_volume(self, buffer: str, volume_id: str, *, query: dict[str, str], body: bytes) -> Response:
        self._config(buffer)
        if not self.ledger.delete_volume(buffer, volume_id):
            raise HttpError(404, f"no volume {volume_id} in {buffer}")
        return 200, {"deleted": volume_id}, {}

    def _volumes(self, buffer: str, *, query: dict[str, str], body: bytes) -> Response:
        self._config(buffer)
        page = self._page_of(query, VOLUME_SORTS)
        volumes = self.ledger.volume_rows(buffer)
        if page is None:
            return 200, {"volumes": volumes}, {}
        draws = self.ledger.draws_per_volume(buffer)
        for volume in volumes:
            volume["draws"] = draws.get(volume["id"], 0)
        rows, total = paged(volumes, page, VOLUME_SORTS, lambda row: (row["id"], row["artifact"]))
        return 200, {"volumes": rows, "total": total}, {}

    def _consumers(self, buffer: str, *, query: dict[str, str], body: bytes) -> Response:
        """The training jobs registered with the buffer: one page of them."""
        self._config(buffer)
        page = self._page_of({"limit": "50", **query}, CONSUMER_SORTS)
        assert page is not None
        consumers = self.ledger.consumers(buffer, self.stale_s)
        rows, total = paged(consumers, page, CONSUMER_SORTS, lambda row: (row.get("name"), row.get("host")))
        return 200, {"consumers": rows, "total": total}, {}

    def _crop_png(self, folder: str, crop_id: str, name: str, *, query: dict[str, str], body: bytes) -> Response:
        """A published crop's raw.png or overlay.png from storage_root: the page's previews."""
        if self.storage_root is None:
            raise HttpError(503, "the service has no storage_root")
        if not (UI_NAME_RE.match(folder) and UI_NAME_RE.match(crop_id)):
            raise HttpError(404, "no such crop")
        data = read_untrusted(self.storage_root, f"{folder}/{crop_id}/{name}.png", CROP_PNG_LIMIT, binary=True)
        if data is None:
            raise HttpError(404, "no such crop")
        return 200, data, {"Content-Type": "image/png", "Cache-Control": "public, max-age=3600"}

    def _gallery_png(
        self, issue: str, event: str, sha: str, crop_id: str, name: str, *, query: dict[str, str], body: bytes
    ) -> Response:
        """A crop picture of a dataset round, as its crops table names it, from the round's workspace
        under work_root: raw.png as its crop job at snippets commit `sha` wrote it, overlay.png as its verify job
        drew it, each from the newest attempt that has the file. The page shows them in the round's timeline."""
        if self.layout is None:
            raise HttpError(503, "the service has no work_root")
        if not UI_NAME_RE.match(crop_id):
            raise HttpError(404, "no such crop")
        job, rel = (
            ("crop", f"crops/{crop_id}/raw.png") if name == "raw" else ("verify", f"preview/{crop_id}/overlay.png")
        )
        attempts = sorted(
            self.layout.round(int(issue), f"i{issue}-e{event}").glob(f"{job}-{sha}-*"),
            key=lambda path: (len(path.name), path.name),
            reverse=True,
        )
        for workspace in attempts:  # job output is untrusted: no symlink, nothing outside its workspace, a size cap
            data = None if workspace.is_symlink() else read_untrusted(workspace, rel, CROP_PNG_LIMIT, binary=True)
            if data is not None:
                return 200, data, {"Content-Type": "image/png", "Cache-Control": "public, max-age=3600"}
        raise HttpError(404, "no such crop")

    def _job_record(self, where: str, *, query: dict[str, str], body: bytes) -> Response:
        """A job's record (`mia_core.jobrecord`) as its file is on disk, gzip passed through: `where` is the record's
        address, the job's workspace relative to work_root. Every segment of it is a plain name (none empty, none
        starting with a dot, so no `.` or `..`), and the file is a regular file inside the records root:
        a symlink is not followed to one, nor out of the root. Nothing here writes or deletes a record."""
        layouts = [layout for layout in (self.layout, self.snippets_layout) if layout is not None]
        if not layouts:
            raise HttpError(503, "the service has no work_root")
        if not all(UI_NAME_RE.fullmatch(segment) for segment in where.split("/")):
            raise HttpError(404, "no record for this job")
        data = None
        for layout in layouts:  # the rounds' records, then those of autodev's jobs on the snippets repo
            data = read_untrusted(layout.record_dir(), f"{where}.json.gz", JOB_RECORD_LIMIT + 1, binary=True)
            if data is not None:
                break
        if data is None:
            raise HttpError(404, "no record for this job")
        if len(data) > JOB_RECORD_LIMIT:
            # ponytail: a record over the cap is refused, since a gzip cut short is no JSON; stream the file in
            # chunks when records outgrow the cap
            raise HttpError(500, f"the record of this job is over {JOB_RECORD_LIMIT >> 20} MB")
        return 200, data, {"Content-Type": "application/json", "Content-Encoding": "gzip", "Cache-Control": "no-cache"}

    def _list_datasets(self, *, query: dict[str, str], body: bytes) -> Response:
        """Every dataset's row, or those whose row reads `state`, each with its subject's `status` when it has
        a subject: the row says what holds of the data, the status who moves the dataset next."""
        statuses = self._dataset_statuses()
        return 200, {"datasets": [with_status(row, statuses) for row in self.ledger.datasets(query.get("state"))]}, {}

    def _plan(self, *, query: dict[str, str], body: bytes) -> Response:
        parsed = _parse(PlanBody, body)
        text = parsed.spec
        try:
            spec = load_spec_text(text)
        except SpecError as error:
            raise HttpError(422, str(error)) from None
        ref = spec.catalog.ref
        rows = self.ledger.datasets()
        states = {row["id"]: row.get("state", "unprepared") for row in rows}
        ready = [row for row in rows if row.get("state") == "prepared"]
        bound, labels, access = bound_shapes(ready), bound_labels(ready), bound_access(ready)
        scales = bound_scales(ready)
        # the designer asks for the same plan once per page turn and sort: keep the last one while nothing it
        # depends on has changed (the spec's text, which names the ref, every dataset's state, and the shapes,
        # labels, access and scales of the arrays the prepared ones' bindings read)
        key = (text, frozenset(states.items()), json.dumps([bound, labels, access, scales], sort_keys=True))
        kept_for, plan = self._last_plan  # read once: another request may replace it meanwhile
        if kept_for != key:
            records = self.ledger.records(ref)
            if not records:
                raise HttpError(409, f"catalog ref {ref} is not synced; run: mia-buffers catalog sync --ref {ref}")
            prepared = {record for record, state in states.items() if state == "prepared"}
            plan = build_plan(
                spec,
                spec_text_hash(text),
                ref,
                records,
                prepared=prepared,
                bound=bound,
                labels=labels,
                access=access,
                scales=scales,
            ).to_dict(states)
            self._last_plan = (key, plan)
        if parsed.page is None:
            return 200, plan, {}
        asked = parsed.page
        fields = {"limit": str(asked.limit), "offset": str(asked.offset), "dir": asked.dir, "q": asked.q}
        page = self._page_of(fields | ({"sort": asked.sort} if asked.sort else {}), PLAN_SORTS)
        assert page is not None
        datasets = {row["id"]: row for row in self._dataset_rows()[1]}
        edge = int((spec.patch_for("2D") or {}).get("y") or 0)
        staged_as = {dims: levels_key(edge, spec.sampling.levels, spec.crop_size(dims)) for dims in DIMS}
        view = plan_view(plan, datasets, staged_as, page, spec.sampling.weighting, preparation=asked.preparation)
        # the crop of each dimensionality that fits, as the page names it beside the buffer's axes
        sizes = {dims: crop_text({"patch": edge, "size": spec.crop_size(dims)}) for dims in view["summary"]["dims"]}
        return 200, {**plan, **view, "crop_sizes": sizes}, {}

    def _sync_datasets(self, *, query: dict[str, str], body: bytes) -> Response:
        root = self.storage_root
        if root is None:
            raise HttpError(503, "the service has no storage_root")
        if not self._sync_lock.acquire(blocking=False):
            raise HttpError(409, "a sync is running")
        try:
            # an unmounted or empty storage_root would demote every prepared row
            if not (root.is_dir() and any(root.iterdir())):
                raise HttpError(503, f"storage_root {root} is missing or empty; not syncing")
            started = time.time()
            return 200, self.ledger.sync_datasets(scan_storage(root), older_than=started), {}
        finally:
            self._sync_lock.release()

    # --- a buffer's status board, events, summary and retire: the page and the lifecycle -----------

    def _list_buffers(self, *, query: dict[str, str], body: bytes) -> Response:
        """Every buffer's summary. Paged, each also names its spec and, when its spec has a newer round, that
        round (`superseded_by`); filters: `spec` (a spec's number), `record` (a dataset on the buffer's board, whose
        row is added as `board`). Without a sort: the newest spec first, its newest round first."""
        page = self._page_of(query, BUFFER_SORTS)
        buffers = self.ledger.buffers()
        if page is None:
            return 200, {"buffers": buffers}, {}
        specs = {row["number"]: row["key"] for row in self.ledger.find_subjects(kind="buffer")}
        buffers.sort(key=lambda row: _round_of(row["id"]), reverse=True)
        newest: dict[int, str] = {}
        for buffer in buffers:
            number = _round_of(buffer["id"])[0]
            newest.setdefault(number, buffer["id"])
            buffer["spec"] = specs.get(number)  # its spec's page; a buffer whose spec has no subject has none
            buffer["superseded_by"] = newest[number] if number and newest[number] != buffer["id"] else None
        if "spec" in query:
            if not query["spec"].isdigit():
                raise HttpError(422, "query spec must be a spec's number")
            buffers = [buffer for buffer in buffers if _round_of(buffer["id"])[0] == int(query["spec"])]
        if "record" in query:
            boards = {board["buffer"]: board for board in self.ledger.boards_of(query["record"])}
            buffers = [{**buffer, "board": boards[buffer["id"]]} for buffer in buffers if buffer["id"] in boards]
        rows, total = paged(buffers, page, BUFFER_SORTS, lambda row: (row["id"], _spec_name(row)))
        return 200, {"buffers": rows, "total": total}, {}

    def _put_board(self, buffer: str, record: str, *, query: dict[str, str], body: bytes) -> Response:
        self._config(buffer)
        row = _parse(BoardBody, body)
        if row.status not in BOARD_STATUSES:
            raise HttpError(422, f"status must be one of {list(BOARD_STATUSES)}, got {row.status!r}")
        number = _round_of(buffer)[0]
        was_staging = self.ledger.still_staging(number)
        held = self.ledger.put_buffer_dataset(buffer, record, row.status, row.reason, row.job, row.at, row.host)
        if self.ledger.still_staging(number) != was_staging:  # the buffer's status changed with the row (`_busy`)
            self._changed("buffer", number)
        return 200, held, {}

    def _board(self, buffer: str, *, query: dict[str, str], body: bytes) -> Response:
        self._config(buffer)
        page = self._page_of(query, BOARD_SORTS)
        board = self.ledger.buffer_datasets(buffer)
        plan = self._plan_rows(buffer)
        for row in board:  # the plan's weight: what the shares at the staged gate are taken over
            row["weight"] = (plan.get(row["record"]) or {}).get("weight")
        if page is None:
            return 200, {"buffer": buffer, "datasets": board}, {}
        # the page's row names its dataset: its issue, its crops, the staged artifact this buffer draws from, what
        # the plan gave it (size upstream, crops per split, notes), and what its raw cache and its pyramid hold
        datasets = {row["id"]: row for row in self.ledger.datasets()}
        staged = {
            asset["data"].get("record"): asset
            for asset in self.ledger.assets("staged")
            if asset["data"] and buffer in asset["refs"] and asset["data"].get("levels_key")
        }
        raw = {asset["key"]: asset["data"] or {} for asset in self.ledger.assets("raw")}
        issues = self._dataset_issues()
        revoked = self._revoked(buffer)
        for row in board:
            record = row["record"]
            known, pyramid, planned = datasets.get(record) or {}, staged.get(record), plan.get(record) or {}
            row.update({name: known.get(name) for name in ("folder", "previews", "crops")})
            row["issue"] = issues.get(record)
            row["staged"] = f"{pyramid['data']['levels_key']}/{record}/{pyramid['key']}" if pyramid else None
            row["staged_bytes"] = pyramid["data"].get("bytes") if pyramid else None
            row["raw_bytes"] = (raw.get(record) or {}).get("bytes")
            row.update(
                bytes=planned.get("bytes"), planned=planned.get("planned") or {}, notes=planned.get("notes") or []
            )
            row["revoked"] = row["status"] != "servable" and record in revoked
        if query.get("included"):  # what the version serves, and what a person took out of it
            board = [row for row in board if row["status"] == "servable" or row["revoked"]]
        rows, total = paged(
            board, page, BOARD_SORTS, lambda row: (row["record"], row["status"], row["reason"], row["job"])
        )
        return 200, {"buffer": buffer, "datasets": rows, "total": total}, {}

    def _plan_rows(self, buffer: str) -> dict[str, dict]:
        """The plan's row of each dataset of the buffer's pool (a buffer's id is its round's); none when the plan
        cannot be read."""
        if self.hosts is None:
            return {}
        try:
            return self.hosts.plan_rows(buffer)
        except ValueError:
            return {}

    def _revoked(self, buffer: str) -> set[str]:
        """The records a person's `revoke` named since this version was created."""
        # ponytail: a revocation that reaches the buffer from a dataset's reject (the keeper's signal) names no
        # record here and its row reads `failed`; a board status of its own is the upgrade
        events = self.ledger.events(buffer)
        if not events or events[0]["issue"] is None:
            return set()
        return {
            str(record)
            for action in self.ledger.actions("buffer", events[0]["issue"])
            if action["action"] == "revoke" and datetime.fromisoformat(action["at"]).timestamp() >= events[0]["at"]
            for record in action["payload"].get("records", [])
        }

    def _add_event(self, buffer: str, *, query: dict[str, str], body: bytes) -> Response:
        # no config check: `planning` and `plan-review` precede the buffer's config (create_buffer runs at sourcing)
        event = _parse(EventBody, body)
        kind = stage_word(event.kind)  # a stage write from before a rename sends the event under its old name
        if kind not in EVENT_KINDS:
            raise HttpError(422, f"kind must be one of {list(EVENT_KINDS)}, got {event.kind!r}")
        added = self.ledger.add_event(buffer, kind, issue=event.issue, event_id=event.event_id, detail=event.detail)
        return 200, added, {}

    def _events(self, buffer: str, *, query: dict[str, str], body: bytes) -> Response:
        page = self._page_of(query, EVENT_SORTS)
        events = self.ledger.events(buffer)
        if page is None:
            return 200, {"buffer": buffer, "events": events}, {}
        events.reverse()  # the page reads the newest first
        rows, total = paged(events, page, EVENT_SORTS, lambda row: (row["kind"], row["detail"]))
        return 200, {"buffer": buffer, "events": rows, "total": total}, {}

    def _retire(self, buffer: str, *, query: dict[str, str], body: bytes) -> Response:
        self._config(buffer)
        return 200, self.ledger.retire(buffer, self.archive_dir), {}

    def _add_consumer(self, buffer: str, *, query: dict[str, str], body: bytes) -> Response:
        self._serving(buffer)
        info = _parse(ConsumerBody, body)
        return 201, {"consumer_id": self.ledger.add_consumer(buffer, info.model_dump())}, {}

    def _split_of(self, buffer: str, consumer_id: str) -> str:
        consumer = self.ledger.consumer(buffer, consumer_id)
        if consumer is None:
            raise HttpError(404, f"unknown consumer {consumer_id!r}")
        return str(consumer["split"])

    def _next(self, buffer: str, *, query: dict[str, str], body: bytes) -> Response:
        config = self._serving(buffer)
        consumer_id = self._consumer(buffer, query)
        n = _int(query, "n", 1, low=1, high=MAX_N)
        split = self._split_of(buffer, consumer_id)
        # a quarantined (revoked) volume is never drawn; a consumer that names dimensionalities draws among theirs
        volumes = of_dims(self.ledger.live_volumes(buffer), _dims(query))
        with self._lock:
            if buffer not in self._rng:  # seed from what the ledger already served, so a restart draws fresh crops
                self._rng[buffer] = random.Random(f"{config.seed}:{self.ledger.max_seq(buffer)}")
            rng = self._rng[buffer]
            draws = Draws(volumes, split, patch=config.patch, levels=config.levels, channels=config.channels)
            descriptors = [d for _ in range(n) if (d := draws.draw(rng))]
        if not descriptors:
            return self._no_content(buffer)
        return 200, {"descriptors": self.ledger.record_draws(buffer, consumer_id, descriptors)}, {}

    def _split(self, buffer: str, split: str, *, query: dict[str, str], body: bytes) -> Response:
        """A window of the split's frozen list, appended to and never reordered; a planned candidate is listed at most
        once. `exhausted` means the list is capped by the candidates, shorter than the configured size: it is set from
        the first read on (every drawable volume has samples and they number fewer than the size), with `size` the
        capped length, so a client sizes itself from any read. `size` never drops below the rows already frozen: a
        volume flagged missing later takes its candidates out of the cap, never its listed rows out of reach.
        With `dims` the window is of the list's rows from volumes of those dimensionalities, in the list's order
        (`_split_of_dims`)."""
        config = self._serving(buffer)
        self._consumer(buffer, query)
        if dims := _dims(query):
            return self._split_of_dims(buffer, split, dims, query)
        start, n = _int(query, "from", 0, low=0, high=10**9), _int(query, "n", 1, low=1, high=MAX_N)
        size = config.split_sizes.get(split, DEFAULT_SPLIT_SIZE)
        if start >= size:
            raise HttpError(416, f"from {start} is past the {split} list of {size}")
        volumes = self.ledger.live_volumes(buffer)  # a quarantined (revoked) volume is never listed
        if not servable(volumes, split):
            return self._no_content(buffer)
        candidates, exhausted = capacity(volumes, split), False
        if candidates == 0:  # only zero-weight volumes hold candidates: nothing drawable yet
            return self._no_content(buffer)
        if candidates is not None and candidates < size:  # capped by the candidates, shorter than the configured size
            size, exhausted = candidates, True
        patch, levels, channels = config.patch, config.levels, config.channels
        # ponytail: the replay reproduces the frozen prefix only while the volumes' candidates are those it was drawn
        # from; a re-PUT with other candidates keeps the listed rows (never re-drawn) but draws the rest from a
        # diverged sequence, and a re-PUT that drops `samples` turns the volume legacy, so its new rows are uniform
        # centres over a staged box. Freeze the candidate lists per list if a re-planned record must be re-registered.
        with self._lock:
            for revoked in self.ledger.quarantined_volumes(buffer):  # never served again: its frozen rows leave too
                self.ledger.drop_frozen_of(buffer, revoked)
            frozen = self.ledger.frozen(buffer, split)
            # a frozen row stays addressable: a volume flagged missing drops its candidates from `capacity`, not rows
            size = max(size, len(frozen))
            if start >= size:
                raise HttpError(416, f"from {start} is past the {split} list of {size}, every candidate listed")
            end = min(start + n, size)
            if len(frozen) < end:
                rng = random.Random(f"{config.seed}:{split}")
                draws = FrozenDraws(volumes, split, patch=patch, levels=levels, channels=channels)
                fresh = []
                for index in range(end):  # replay the whole prefix so the list never depends on request order
                    d = draws.draw(rng)
                    if d is None:  # a defence: unreachable while the candidates are unchanged (capacity caps end)
                        break
                    entry = frozen[index] if index < len(frozen) else {**d, "seq": index}
                    if index >= len(frozen):
                        fresh.append(entry)
                    if "candidate" in entry:
                        draws.use(entry["volume"], entry["candidate"])
                self.ledger.extend_frozen(buffer, split, fresh)
                frozen += fresh
        return 200, {"descriptors": frozen[start:end], "size": size, "exhausted": exhausted}, {}

    def _split_of_dims(self, buffer: str, split: str, dims: list[str], query: dict[str, str]) -> Response:
        """A window of the split's frozen list with the rows of other dimensionalities left out: the whole list is
        frozen first, page by page as any consumer reads it, so the rows a dimensionality has never depend on who
        asked. `size` is how many rows the named dimensionalities have."""
        whole: list[dict] = []
        size, exhausted = 1, False
        while len(whole) < size:
            window = {**query, "dims": "", "from": str(len(whole)), "n": str(MAX_N)}
            status, page, headers = self._split(buffer, split, query=window, body=b"")
            if status != 200 or not isinstance(page, dict):
                return status, page, headers
            whole, size, exhausted = whole + page["descriptors"], page["size"], page["exhausted"]
        named = {volume.id for volume in of_dims(self.ledger.live_volumes(buffer), dims)}
        rows = [row for row in whole if row["volume"] in named]
        if not rows:
            return self._no_content(buffer)
        start, n = _int(query, "from", 0, low=0, high=10**9), _int(query, "n", 1, low=1, high=MAX_N)
        if start >= len(rows):
            raise HttpError(416, f"from {start} is past the {split} list of {len(rows)} for {', '.join(dims)}")
        return 200, {"descriptors": rows[start : start + n], "size": len(rows), "exhausted": exhausted}, {}

    def _peek(self, buffer: str, *, query: dict[str, str], body: bytes) -> Response:
        """One crop of a split as the tensorizer returns it, for the page to show: the descriptor a consumer would
        have been handed, the pictures of every level and label layer, and the dataset's facts. The buffer keeps
        no trace of it: the draw has a generator of its own, no consumer is registered, nothing is recorded or
        counted, and a `val` or `test` crop is one of the split's candidates, not a row of its frozen list."""
        config = self._serving(buffer)
        split = query.get("split", "train")
        if split not in PEEK_SPLITS:
            raise HttpError(422, f"split must be train, val or test, got {split!r}")
        if self.peeker is None:
            raise HttpError(503, "no harness configured")
        volumes = self.ledger.live_volumes(buffer)
        descriptor = draw(
            random.Random(), volumes, split, patch=config.patch, levels=config.levels, channels=config.channels
        )
        if descriptor is None:
            return 204, None, {}
        volume = next(volume for volume in volumes if volume.id == descriptor["volume"])
        # what `BufferDataset._tensorize` hands the tensorizer
        params = {**config.tensorizer_params, "channels": descriptor["channels"], "stats": descriptor["normalize"]}
        if not self._peek_lock.acquire(timeout=PEEK_WAIT_S):
            raise HttpError(503, "another peek is being drawn; try again")
        try:
            pictures = self.peeker.render(volume.path, descriptor, config.tensorizer, params, sorted(volume.labels))
        except PeekFailed as error:
            raise HttpError(502, str(error)) from None
        finally:
            self._peek_lock.release()
        pixel_nm = {level.factor: level.scale_nm["x"] for level in volume.levels}
        return (
            200,
            {
                "split": split,
                "descriptor": descriptor,
                "dataset": self._peek_dataset(volume.record),
                "samples": len(volume.samples[split]) if volume.samples else None,
                "levels": [
                    {"factor": factor, "pixel_nm": pixel_nm.get(factor), "img": base64.b64encode(picture).decode()}
                    for factor, picture in zip(descriptor["levels"], pictures["img"], strict=True)
                ],
                "labels": [
                    {
                        "key": key,
                        "levels": [base64.b64encode(picture).decode() for picture in layer],
                    }
                    for key, layer in pictures["labels"].items()
                ],
            },
            {"Cache-Control": "no-store"},
        )

    def _peek_dataset(self, record_id: str) -> dict:
        """What a peek says about its crop's dataset, from the newest catalog's record; the id alone when the
        record is in no synced catalog or cannot be read."""
        ref = self.ledger.latest_catalog()
        found = self.ledger.record(ref, record_id) if ref else None
        if found is None:
            return {"id": record_id}
        try:
            known = facts(*found)
        except (TypeError, ValueError, AttributeError):
            return {"id": record_id}
        return {
            "id": record_id,
            "title": str(found[1].get("title") or ""),
            "modality": known.modality_group,
            "dims": known.dims,
            "organisms": known.organisms,
            "annotation_types": known.annotation_types,
        }

    def _no_content(self, buffer: str) -> Response:
        """A 204 (nothing servable yet), counted for the buffer's usage: the day's row and the last hour's window."""
        now = time.time()
        with self._lock:
            self._empty_window(buffer, now).append(now)
        self.ledger.count_empty(buffer, datetime.fromtimestamp(now, UTC).strftime("%Y-%m-%d"))
        return 204, None, {"Retry-After": str(RETRY_AFTER_S)}

    def _empty_window(self, buffer: str, now: float) -> deque[float]:
        """The buffer's 204 times within the last hour, older ones dropped; call under `_lock`."""
        window = self._empty.setdefault(buffer, deque())
        while window and window[0] < now - EMPTY_WINDOW_S:
            window.popleft()
        return window

    # --- the page: its files, what it needs from mia.yaml, usage and the keeper's last pass --------

    def _page(self, *, query: dict[str, str], body: bytes) -> Response:
        return self._ui("index.html", query=query, body=body)

    def _ui(self, name: str, *, query: dict[str, str], body: bytes) -> Response:
        """A file of the page by basename only (the segment is unquoted already, so check it here). The browser
        asks again on every load, so the page's modules are never a mix of two deployments."""
        content_type = UI_TYPES.get(PurePosixPath(name).suffix)
        if self.ui_dir is None or not UI_NAME_RE.match(name) or content_type is None:
            raise HttpError(404, "no such file")
        path = self.ui_dir / name
        if not path.is_file():
            raise HttpError(404, "no such file")
        # ponytail: no validator, so each load sends every file again (about 250 kB); an ETag when that is felt
        return 200, path.read_bytes(), {"Content-Type": content_type, "Cache-Control": "no-cache"}

    def _meta(self, *, query: dict[str, str], body: bytes) -> Response:
        """What the page reads from mia.yaml, and with the quotas the room of the share as it was last read
        (`disk`: `short` while it has less free than the headroom)."""
        disk = {**asdict(self._disk()), "short": bool(self._short())}
        if self.meta is not None:
            return 200, {**self.meta, "disk": disk}, {}
        names = (
            "buffers_repo",
            "datasets_repo",
            "catalog_repo",
            "service_url",
            "datasets_workflow_url",
            "version",
            "address_pattern",
            "snippet_address_pattern",
        )
        empty: dict[str, dict] = {
            "roots": {},
            "root_paths": {},
            "quota": {},
            "keeper": {},
            "sourcing": {},
            "host_slots": {},
        }
        return 200, {**dict.fromkeys(names), **empty, "disk": disk, "auto_approve": False, "lines": LINES}, {}

    def _usage(self, buffer: str, *, query: dict[str, str], body: bytes) -> Response:
        config = self._config(buffer)
        with self._lock:
            empty = len(self._empty_window(buffer, time.time()))
        last_hour = {**self.ledger.last_hour(buffer), "empty": empty}
        days = self.ledger.usage(buffer)
        out = {"buffer": buffer, "last_hour": last_hour, "max_empty_fraction": config.max_empty_fraction}
        page = self._page_of(query, USAGE_SORTS)
        if page is None:
            return 200, {**out, "days": days}, {}
        days.sort(key=lambda day: day["day"], reverse=True)  # the page's table reads the newest day first
        rows, total = paged(days, page, USAGE_SORTS)
        return 200, {**out, "days": rows, "total": total}, {}

    def _put_keeper(self, *, query: dict[str, str], body: bytes) -> Response:
        return 200, self._put_report("keeper", body), {}

    def _keeper(self, *, query: dict[str, str], body: bytes) -> Response:
        report = self.ledger.kv("keeper")
        if report is None:
            return 200, *JSON_NULL
        return 200, report, {}

    def _status(self, buffer: str, *, query: dict[str, str], body: bytes) -> Response:
        """The buffer's summary; with a staged root, first stats each volume's pyramid once and flags the missing."""
        config = self._config(buffer)
        volumes = self.ledger.volumes(buffer)
        if self.staged_root is not None:  # a service without one (tests, a dev service) has no view of the disk
            for index, volume in enumerate(volumes):
                missing = not os.path.exists(volume.path)
                if missing != volume.missing:
                    self.ledger.set_volume_missing(buffer, volume.id, missing, volume.path)
                    volumes[index] = replace(volume, missing=missing)
        splits = sorted({split for volume in volumes for split in volume.split_planes})
        quarantined = self.ledger.quarantined_volumes(buffer)
        live = [volume for volume in volumes if volume.id not in quarantined]
        return (
            200,
            {
                "buffer": buffer,
                "config": config.model_dump(),
                "volumes": len(volumes),
                "servable": {split: len(servable(live, split)) for split in splits},
                "missing": [volume.id for volume in volumes if volume.missing],
                "quarantined": quarantined,
                "draws": self.ledger.draws_per_volume(buffer),
                "consumers": self.ledger.consumers(buffer, self.stale_s),
            },
            {},
        )


SLOW_S = 0.5  # a request that took longer leaves a line in the service's output


def make_server(
    service: BufferService, host: str, port: int, clock: Callable[[], float] = time.monotonic
) -> ThreadingHTTPServer:
    """The service over HTTP, a thread per request. A request slower than `SLOW_S` by `clock` prints one line:
    what was asked, the status, the seconds from the handler's start to the answer's last byte, and its size."""

    class Handler(BaseHTTPRequestHandler):
        def _dispatch(self) -> None:
            started = clock()
            parts = urlsplit(self.path)
            length = int(self.headers.get("Content-Length") or 0)
            body = self.rfile.read(length) if length else b""
            status, payload, headers = service.handle(
                self.command, parts.path, dict(parse_qsl(parts.query)), body, dict(self.headers.items())
            )
            if payload is not None and not isinstance(payload, (bytes, dict)):
                # a stream: no Content-Length, one flushed write per chunk, until the reader leaves
                self.send_response(status)
                for key, value in headers.items():
                    self.send_header(key, value)
                self.end_headers()
                self.close_connection = True
                try:
                    for chunk in payload:
                        self.wfile.write(chunk)
                        self.wfile.flush()
                except OSError:
                    pass  # the reader left; its thread ends here
                return
            if isinstance(payload, bytes):
                data = payload  # the handler's headers carry its Content-Type
            else:
                data = json.dumps(payload).encode() if payload is not None else b""
                if data:
                    headers = {**headers, "Content-Type": "application/json"}
            self.send_response(status)
            for key, value in headers.items():
                self.send_header(key, value)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            if data:
                self.wfile.write(data)
            if (took := clock() - started) > SLOW_S:
                print(f"slow {self.command} {self.path} {status} {took:.2f}s {len(data)}B", flush=True)

        do_GET = do_PUT = do_POST = do_DELETE = _dispatch

        def log_message(self, format: str, *args: object) -> None:  # quiet; the ledger is the record
            return

    class Server(ThreadingHTTPServer):
        # the page sends its requests in bursts, each on a connection of its own: a queue it overflows drops the
        # attempt, and the kernel tries again a second later
        request_queue_size = 128

    return Server((host, port), Handler)


def ledger_path(cfg: Config) -> Path:
    """Where buffer-api keeps its SQLite file: host-local disk, never the shared state directory."""
    if (path := cfg.paths.ledger_file) is None:
        raise RuntimeError("set paths.local_root in mia.yaml: buffer-api keeps its SQLite file on host-local disk")
    return path


def open_ledger(cfg: Config) -> Ledger:
    """The ledger on the local root; a missing ledger beside existing backups is refused, never silently started
    empty."""
    path = ledger_path(cfg)
    require_local_dir(path.parent)
    if not path.exists():
        backups = sorted(cfg.paths.state("backups").glob("buffers-*.sqlite"))
        if backups:
            raise RuntimeError(
                f"the ledger {path} is missing but backups exist; the newest is {backups[-1]}: "
                f"copy it to {path} to restore it"
            )
    return Ledger(path)


def prune_backups(directory: Path, keep: int = 48) -> None:
    """Delete the oldest `buffers-*.sqlite` files beyond `keep` (the UTC stamp in the name sorts by age)."""
    for stale in sorted(directory.glob("buffers-*.sqlite"))[:-keep]:
        stale.unlink(missing_ok=True)


def backup_forever(ledger: Ledger, directory: Path, minutes: int, stop: threading.Event) -> None:
    """Back the ledger up every `minutes` until `stop` is set; a failed backup is logged, never raised."""
    while not stop.wait(minutes * 60):
        try:
            stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
            ledger.backup(directory / f"buffers-{stamp}.sqlite")
            prune_backups(directory)
        except Exception:
            log.exception("ledger backup failed")


def page_meta(cfg: Config) -> dict:
    """What the page reads from mia.yaml (`GET /meta`): the repos, the service URL, the Temporal UI prefix of a
    dataset's workflow (append the issue number; None without `temporal.ui_url`), the browser URL (None when unset)
    and the place on disk of each root and of the harness checkout (so the page can link a directory a job's record
    names), the quota, the keeper's cadence, the stage jobs a round runs at once, whether hosts are approved
    automatically (`network.auto_approve`), each kind's lifecycle line and the code this process started on
    (`mia_core.checkout.code_version`)."""
    github, paths, ui_url = cfg.github, cfg.paths, cfg.temporal.ui_url
    places = paths.shared()  # each root the installation has, by its setting
    # ponytail: mia-data's namespace is its default; read services.mia-data.temporal.namespace when a deployment renames it
    workflow_prefix = quote(f"mia-data/{github.datasets_repo}/issue-", safe="")
    return {
        "buffers_repo": github.buffers_repo,
        "datasets_repo": github.datasets_repo,
        "catalog_repo": github.catalog_repo,
        "service_url": cfg.service.page_url,
        "datasets_workflow_url": f"{ui_url.rstrip('/')}/namespaces/mia-data/workflows/{workflow_prefix}"
        if ui_url
        else None,
        "version": code_version(),
        "roots": {**{root: getattr(paths, f"{root}_url") for root in places}, "harness_dir": cfg.harness.dir_url},
        "root_paths": {**{root: str(path) for root, path in places.items()}, "harness_dir": str(cfg.harness.dir)},
        "address_pattern": paths.ADDRESS_RE,
        "snippet_address_pattern": paths.SNIPPET_ADDRESS_RE,
        "quota": cfg.quota.model_dump(),
        "keeper": cfg.keeper.model_dump(),
        "sourcing": {"parallel": cfg.autonomy.root.max_concurrent_jobs},  # the jobs a round runs at once
        "host_slots": cfg.network.host_slots.model_dump(),
        "auto_approve": cfg.network.auto_approve,
        "lines": LINES,
    }


def _approved_scopes(written: list[dict]) -> str:
    """The hosts of the written approval rows by scope, for one timeline entry: "`a.org` for all datasets, and
    `b.org` for the datasets that need them,"."""
    system = dict.fromkeys(row["host"] for row in written if not row["record"])
    own = dict.fromkeys(row["host"] for row in written if row["record"])
    parts = [
        ", ".join(f"`{neutralize(host)}`" for host in hosts) + f" for {scope}"
        for hosts, scope in ((system, "all datasets"), (own, "the datasets that need them"))
        if hosts
    ]
    return ", and ".join(parts) + ("," if len(parts) > 1 else "")


def prepare_hosts(ledger: Ledger, check: HostCheck, service: BufferService) -> None:
    """At start: take the approvals file and the `dataset_hosts` entry into the ledger the first time
    (`upgrade_rows`, marked done by the `kv` entry IMPORTED_KEY; the file and the entry are left as they are), then
    generate the csub policy from the ledger. A policy directory in the wrong place or an approvals file that
    cannot be read ends the process (SystemExit) with nothing written; so does a policy that cannot be written,
    after the upgrade's rows are kept."""
    if problem := placement_problem(check.base_policy, check.policy_dir, check.writable):
        raise SystemExit(problem)  # a misplaced directory's approvals file may have been written by a job
    try:
        if ledger.kv(IMPORTED_KEY) is None:
            lines = approval_lines(check.policy_dir)
            latest = ledger.latest_catalog()
            catalog = {str(record.get("id")): record for _, record in ledger.records(latest)} if latest else {}
            refused = ledger.kv("refused_hosts") or {}
            # run before: a dataset subject, or a registry row that a round or the datasets sync wrote
            started = {row["key"] for row in ledger.find_subjects(kind="dataset")} | ledger.dataset_ids()
            older = service._catalog_records(sorted(started - set(catalog)))  # a run record the newest lacks
            named = check.named_by({**dict.fromkeys(refused, {}), **older, **catalog}, refused)
            packages = {host.lower() for host in check.network.package_hosts}  # open to every dataset: no row
            needed = {host: records for host, records in check.group(named).items() if host not in packages}
            raw_github = ledger.kv("dataset_hosts") or {}
            rows = upgrade_rows(lines, raw_github, needed, service._members, started, named=named)
            ledger.put_host_approvals(rows)
            ledger.put_kv(IMPORTED_KEY, {"at": datetime.now(UTC).isoformat(), "rows": len(rows)})
        service._generate_policy()
    except PolicyError as error:
        raise SystemExit(str(error)) from error


def serve(cfg: Config) -> None:
    """Run buffer-api until interrupted, as configured: URL, ledger on the local root, backups, worker token."""
    if cfg.service.token_file is None:
        raise SystemExit("set service.token_file in mia.yaml and run `mia init-token`")
    token = read_token(cfg.service.token_file)
    if (locks := cfg.paths.locks) is None:
        raise SystemExit("set paths.local_root in mia.yaml")
    try:
        ledger = open_ledger(cfg)
    except RuntimeError as error:
        raise SystemExit(str(error)) from error
    url = urlparse(cfg.service.url)
    assert url.port is not None  # ServiceCfg requires an explicit port

    check = HostCheck.from_config(cfg)
    service = BufferService(
        ledger,
        token=token,
        storage_root=cfg.paths.storage_root,
        layout=cfg.paths,
        snippets_layout=cfg.snippets_paths,
        snippets_repo=cfg.github.snippets_repo,
        raw_root=cfg.paths.raw_root,
        staged_root=cfg.paths.staged_root,
        locks=LockDir(locks),
        archive_dir=cfg.paths.state("archive"),
        meta=page_meta(cfg),
        headroom_bytes=cfg.quota.headroom_bytes,
        ui_dir=Path(__file__).parent / "ui",
        dispatcher=dispatcher_for(cfg),
        hosts=check,
        peeker=Peeker.from_config(cfg),
    )
    prepare_hosts(ledger, check, service)
    # a request whose datasets settled with nobody telling it; beside the start, which Temporal being away must not hold
    threading.Thread(target=service.recheck_resting, daemon=True).start()
    threading.Thread(target=service.write_boards, daemon=True).start()  # what a board write that never arrived left
    server = make_server(service, url.hostname or "127.0.0.1", url.port)
    backups = cfg.paths.state("backups")
    stop = threading.Event()
    threading.Thread(target=backup_forever, args=(ledger, backups, cfg.keeper.minutes, stop), daemon=True).start()
    host_name, port_number = server.server_address[0], server.server_address[1]
    print(f"buffer-api on http://{host_name!s}:{port_number} ledger {ledger_path(cfg)} backups {backups}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        stop.set()
        server.server_close()
