"""The mia-buffers Temporal activities: the only code that touches GitHub, csub, buffer-api and the filesystem.

The worker keeps each round's trusted inputs (spec, pins, plan, checked bindings) under state_dir/rounds/<round>,
never mounted into a job. A stage job gets copies in its workspace under work_root and writes into the raw cache
and the staged directory; everything it wrote is read back with `read_untrusted` and reduced to the small
dataclasses in models.py before it enters workflow history.
"""

from __future__ import annotations

import asyncio
import dataclasses
import functools
import hashlib
import itertools
import json
import logging
import math
import os
import re
import shutil
import time
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any
from urllib.parse import quote, urlsplit

import yaml
from temporalio import activity
from temporalio.exceptions import ApplicationError

from autodev.activities import PERMANENT_CSUB
from autodev.jobs import JobSpec
from mia_core import autonomy
from mia_core.assets import cache_key, cache_missing, raw_asset, read_files_json
from mia_core.config import manifest_path
from mia_core.fs import dir_bytes
from mia_core.jobrecord import job_link
from mia_core.judge import policy
from mia_core.locks import LockLost, heartbeat_through, release_or_log, take_or_holder
from mia_core.registry import Registry, RegistryError, best_effort
from mia_core.temporal import heartbeats, this_round
from mia_core.untrusted import loads, neutralize, read_untrusted, text, texts, write_atomic
from mia_data.activities import PERMANENT, mia_permanent_errors
from mia_data.binding import hosts as job_hosts
from mia_data.binding import missing_hosts
from mia_data.catalog import ID_RE, dataset_folder
from mia_data.config import round_open
from mia_data.jobspec import (
    COPY_DAYS,
    SHA_RE,
    check_hosts_allowed,
    drop_copy,
    drop_left_copies,
    harness_pin,
    harness_snapshot,
    lock_dir,
    snapshot,
    unused_copies,
)
from mia_data.models import RERUNNERS, JobDone, LockTaken, Reservation
from mia_data.publish import prepared_row
from mia_data.status import render_jobs, render_links, render_result, stage_entries

from .api import BufferConfig
from .assume import VOXEL_NM
from .config import (
    HUMAN_LABELS,
    PREP_HUMAN_LABELS,
    PREP_STAGE_ACTIONS,
    PREP_STAGE_SENTENCES,
    PREP_STAGES,
    STAGE_SENTENCES,
    STAGES,
    VERSION_STATES,
    stage_pass,
    stage_word,
)
from .drop import drop_names, merge_manifest, read_manifest
from .explore import start_gaps
from .jobspec import (
    PLAN_FILE,
    PLANE_TENSORIZER,
    VOXEL_FILE,
    artifact_id,
    catalog_snapshot,
    harness_axes,
    keeps_blocks,
    levels_key,
    parts_round,
    plane_round,
    reads_scales,
    rule_levels_key,
    stage_job,
    stage_version,
    time_round,
)
from .keeper import BLOCK_DAYS, evict_path, free_assets, kept_blocks, live_bytes, plan_evictions, stale_builds
from .models import (
    BACK_ON_DISK,
    GAVE_UP,
    HOST_RESTS,
    LOCK_HELD,
    LOCK_LAPSED,
    MAX_POLL_MINUTES,
    NAMED,
    NO_HOST_SLOT,
    NO_JOB_SLOT,
    NOT_PREPARED,
    OVER_QUOTA_BY,
    PAUSED,
    POOL_PAGE,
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
    KeeperReport,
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
    stage_dir,
    turn_key,
    unpack,
)
from .plan import (
    NO_TIME,
    UNREADABLE,
    _group_key,
    bound_access,
    bound_labels,
    bound_scales,
    bound_shapes,
    build_plan,
    load_records,
    plan_hash,
    pool_of,
)
from .register import buffer_config, recipe_for, scales_read, shortfall, volume_bodies
from .repair import standing
from .select import decide_all
from .spec import SpecError, load_prep_text, load_spec
from .specmap import facts
from .status import COMMENT_LIMIT, counted, listed, render_drop_comment, render_plan_comment

if TYPE_CHECKING:
    from temporalio.client import Client

    from autodev.github import GitHub
    from autodev.jobs import CsubJobs

    from .config import Config

log = logging.getLogger(__name__)
ROUND_RE = re.compile(r"[ip]\d+-e\d+")  # i<issue>-e<event>: a buffer round; p<issue>-e<event>: a preparation request
BUILDING_DIR_RE = re.compile(r"\.building-([0-9a-f]{16})-buf-.+")  # a stage job's build: the artifact id, the job key
MANIFEST_SOURCE_MANUAL = "manual"
UNCHECKED_BUILD = "stage.json says ok but records no check: the job ended before harness check-stage finished"
STAGE_JSON_LIMIT = 64 << 20  # stage.json carries a 4,096-value sample per channel per volume: ~150 KB per RGB volume
KEEPER = "keeper"  # the cache keeper's lock owner
KEEPER_LOCK_TTL_S = 900
KEEPER_HEARTBEAT_S = 60  # the keep activity heartbeats at least this often, whatever step it is in
COPY_PASS_S = 600  # a keeper pass starts no removal of a copy after this long: the rest goes with the next passes
# The stages whose write also writes the event of the round's version, under the same word (the buffer id is the
# round id; spec buffer-states §3.1). `retired` is retire_buffer's: a version a newer round left serving is
# retired with no stage write.
STAGE_EVENTS = frozenset(VERSION_STATES) - {"retired"}
TURN_POLL_S = 30.0  # how often a round that waits asks for its turn
TURN_NEWS_S = (
    600.0  # a wait that changed kind is told to the round once its ask has run this long, or at once at its start
)
QUOTA_POLLS = 10  # the raw cache's quota is read with every so many asks: it moves by the hour
LOCK_TTL_S = SourcingLimits.lock_ttl_s
REASON_MAX = 1000  # the characters of a reason an activity writes and answers
SAID = 200  # the characters of each reason in an answer about a page of datasets
JOBS_ROOM = 55_000  # the characters of the job links under a pass's result, about 400 links: the rest are counted
OVER_QUOTA = (
    "The {kind} root is over quota by {over_by} bytes and nothing is evictable (every asset is referenced, held or "
    "building). Raise `quota.{kind}_bytes`, retire a buffer, or wait for `quota.hold_hours`."
)


def _voxel(row: dict) -> dict[str, float]:
    """The stage job's voxel size: the plan row's per-axis nm, plus 1 nm for the plane axis a 2D stack keeps (its
    fields of view, not a physical z; the harness has no other source for it and refuses to write a pyramid
    without)."""
    known = {axis: float(value) for axis, value in row["voxel_size_nm"].items() if value is not None}
    return {"z": 1.0, **known} if row["dims"] == "2D" else known


KEPT_PLANS = 4  # the rounds whose plan a worker keeps read


@dataclasses.dataclass
class StoredPlan:
    """A round's plan as its file holds it, read once by a worker: the plan, its hash and each row by its
    record. Of a buffer round's plan also the pool in its order (`Activities._pool`), where a dataset's place
    is its position in the round."""

    stamp: tuple[int, int]  # the file's mtime and size when it was read
    hash: str
    plan: dict
    rows: dict[str, dict]
    pooled: bool = False  # the pool was made
    pool: list[DatasetPlan] = dataclasses.field(default_factory=list)
    places: dict[str, int] = dataclasses.field(default_factory=dict)  # record → its position in the pool


def voxel_size_json(row: dict) -> dict[str, dict]:
    """The stage job's voxel_size.json from a plan row: each known axis in nm with where it came from (`record`, or
    `assumed` from the catalog median `mia_buffers.assume` used), plus the synthetic 1 nm plane axis of a 2D stack."""
    sizes: dict[str, dict] = {}
    if row["dims"] == "2D" and row["voxel_size_nm"].get("z") is None:
        sizes["z"] = {"nm": 1.0, "source": "synthetic"}  # as _voxel: the harness needs a z to write a pyramid
    for axis, value in row["voxel_size_nm"].items():
        if value is None:
            continue
        if axis in row.get("assumed", []):
            family, modality = row.get("family") or "other", row.get("modality_group") or ""
            basis = (
                f"({family}, {modality}) catalog median"
                if (family, modality) in VOXEL_NM
                else f"{family} family median"
            )
            sizes[axis] = {"nm": float(value), "source": "assumed", "basis": basis}
        else:
            sizes[axis] = {"nm": float(value), "source": "record"}
    return sizes


class Activities:
    """The activity implementations, bound to the GitHub clients (issue, snippets and catalog repos), the csub
    job runner, buffer-api's registry (from the config's `service`) and the Temporal client (the keeper signals
    the buffers' workflows with it)."""

    def __init__(
        self,
        cfg: Config,
        gh_issues: GitHub,
        gh_snippets: GitHub,
        gh_catalog: GitHub,
        jobs: CsubJobs | None,
        bot: str,
        client: Client | None = None,
        probe: Callable[[], list[str]] | None = None,
    ):
        self.cfg, self.gh_issues, self.gh_snippets, self.gh_catalog = cfg, gh_issues, gh_snippets, gh_catalog
        self.jobs, self.bot, self.client = jobs, bot, client
        self.registry = Registry.from_config(cfg.service)  # synchronous: call it through asyncio.to_thread
        self._plans: dict[str, StoredPlan] = {}  # round → its plan as read (`_stored`)
        if jobs is not None:  # a job's transfer rows go to the ledger at its end
            jobs.transfers_sink = self.registry.put_transfers
        self.probe = probe or (lambda: list(jobs.client.probe().allowed_hosts) if jobs else [])

    def all(self) -> list:
        """The main queue's activities; await_job runs on the -await queue, await_turn on the -turns queue."""
        return [
            self.admit,
            self.plan,
            self.limits,
            self.set_stage,
            self.stage_result,
            self.comment,
            self.comment_plan,
            self.refuse_label,
            self.read_binding,
            self.prepare_stage,
            self.submit,
            self.read_stage,
            self.take_lock,
            self.release_lock,
            self.check_quota,
            self.mark_asset,
            self.verify_drop,
            self.create_buffer,
            self.register_dataset,
            self.mark_dataset,
            self.mark_board,
            self.staged_summary,
            self.buffer_event,
            self.retire_buffer,
            self.live_buffers,
            self.raw_ready,
            self.missing_records,
            self.comment_drop,
            self.nudge_dataset,
            self.prep_admit,
            self.prep_nudge,
            self.prep_status,
            self.set_prep_stage,
            self.prep_stage_result,
            self.comment_prep,
            self.keep,
            self.sweep,
            self.paused,
            self.reserve,
            self.slot_room,
            self.settle,
            self.assess_board,
            self.unregister_volumes,
            self.revoke_targets,
            self.revoke_artifacts,
            self.kill_job,
            self.prep_cancel,
            self.read_bindings,
            self.reuse_stages,
            self.open_turns,
            self.start_stage,
            self.finish_stage,
            self.write_plan,
            self.read_pool,
            self.mark_positions,
            self.write_turns,
            self.comment_plan_at,
            self.assess_pool,
            self.fail_positions,
            self.fail_superseded,
            self.revoke_places,
            self.revoke_positions,
            self.missing_places,
        ]

    # --- assessments at the staged gate (spec autonomous-gates §5) -----------------------------------

    @activity.defn(name="assess_board")
    @mia_permanent_errors
    async def assess_board(self, issue: int, round_id: str, buffer_id: str, verdict: str, by: str) -> BoardAssessed:
        """Write the gate verdict as one assessment per staged artifact among the buffer's volumes, then ask the
        policy per artifact; the records of an artifact it does not authorize come back in `refused`. An artifact
        whose newest assessment is a reject (a revocation) gets no approve: only a deliberate re-judgment or a repair
        publication supersedes that. `issue` and `round_id` are recorded in histories and not read."""
        registry = self.registry
        rows = await asyncio.to_thread(registry.volumes, buffer_id)
        records: dict[str, list[str]] = {}
        for row in rows:
            if row.get("artifact"):
                records.setdefault(str(row["artifact"]), []).append(str(row["record"]))
        out = BoardAssessed()
        for artifact in sorted(records):
            prior = await asyncio.to_thread(
                functools.partial(registry.assessments, subject_kind="artifact", subject_ref=artifact)
            )
            if standing := policy.refused(prior):  # a revocation stands: a board approve never writes over it
                out.refused.update(dict.fromkeys(records[artifact], f"rejected by {standing}"))
                continue
            asset = await asyncio.to_thread(registry.asset, "staged", artifact) or {}
            assessment = policy.new_assessment(
                gate="staged",
                subject_kind="artifact",
                subject_ref=artifact,
                verdict=verdict,
                by=by,
                at=time.time(),
                source_digest=str(asset.get("source_digest") or ""),
                summary=f"buffer:{verdict} on {buffer_id} by {by.removeprefix('human:')}",
            )
            await asyncio.to_thread(registry.put_assessment, assessment)
            out.assessments.append(assessment["id"])
            written = await asyncio.to_thread(
                functools.partial(registry.assessments, subject_kind="artifact", subject_ref=artifact)
            )
            auth = policy.authorized(written)
            if not auth.ok:
                out.refused.update(dict.fromkeys(records[artifact], auth.reason))
        return out

    @activity.defn(name="assess_pool")
    @mia_permanent_errors
    @heartbeats
    async def assess_pool(self, issue: int, round_id: str, buffer_id: str, verdict: str, by: str) -> PoolAssessed:
        """`assess_board` for a round that names its datasets by position. A dataset whose artifact the policy
        does not authorize is `failed` here, with its board row and its entry; its volumes stay until the round
        takes them out (`fail_positions`), so an attempt that runs again finds the same datasets."""
        board = await self.assess_board(issue, round_id, buffer_id, verdict, by)
        for record, reason in sorted(board.refused.items()):
            await self._dataset_failed(StageOf(issue, round_id, buffer_id, "", record), f"refused: {reason}")
        places = self._pool(round_id).places
        return PoolAssessed(len(board.assessments), sorted(places[record] for record in board.refused))

    async def _unregister(self, buffer_id: str, records: set[str]) -> None:
        """Delete every volume of the records from the buffer's registration."""
        for row in await asyncio.to_thread(self.registry.volumes, buffer_id):
            if str(row["id"]).split("/", 1)[0] in records:
                await asyncio.to_thread(self.registry.delete_volume, buffer_id, str(row["id"]))

    @activity.defn(name="fail_positions")
    @mia_permanent_errors
    @heartbeats
    async def fail_positions(
        self,
        issue: int,
        round_id: str,
        buffer_id: str,
        positions: list[int],
        reason: str,
        unregister: bool = True,
        attempt: int = 0,
    ) -> None:
        """The datasets at `positions` leave the buffer's registration, and each fails for `reason` with its
        board row and its entry. Without a reason only the volumes leave: the row and the entry say why
        already. Without `unregister` the volumes stay: the datasets were refused their jobs, and what a
        buffer holds of them from before is as it was. `attempt`: the attempt each of them was staged on,
        which its entry names."""
        pool = self._pool(round_id).pool
        records = [pool[at].record for at in positions]
        if unregister:
            await self._unregister(buffer_id, set(records))
        for record in records if reason else []:
            await self._dataset_failed(StageOf(issue, round_id, buffer_id, "", record, attempt=attempt), reason)

    @activity.defn(name="fail_superseded")
    @mia_permanent_errors
    @heartbeats
    async def fail_superseded(self, buffer_id: str, records: list[str], reason: str) -> None:
        """The records leave the registration of a buffer an earlier round left serving, and its board says why
        of each: the page still shows that board."""
        await self._unregister(buffer_id, set(records))
        for record in records:
            await self._board(buffer_id, record, "failed", _cut(reason))

    @activity.defn(name="unregister_volumes")
    @mia_permanent_errors
    async def unregister_volumes(self, buffer_id: str, record: str) -> list[str]:
        """Delete every volume of the record from the buffer's registration; returns the ids removed."""
        registry = self.registry
        rows = await asyncio.to_thread(registry.volumes, buffer_id)
        removed = [str(row["id"]) for row in rows if str(row["id"]).startswith(f"{record}/")]
        for volume_id in removed:
            await asyncio.to_thread(registry.delete_volume, buffer_id, volume_id)
        return removed

    # --- buffer:revoke: the records a human named, and their artifacts (spec autonomous-gates §6) -----

    @activity.defn(name="revoke_targets")
    @mia_permanent_errors
    async def revoke_targets(self, issue: int, actor: str, until: str) -> list[str]:
        """The records a revoke names: those of the revoke action whose time is `until` (the workflow passes the
        event's own time, which is why an action's `at` is stored exactly as sent; spec webapp-actions §6).
        `actor` is recorded in histories and not read."""
        found_subject = await asyncio.to_thread(self.registry.timeline, "buffer", issue)
        for action in (found_subject or {}).get("actions", []):
            if action["action"] == "revoke" and action["at"] == until:
                return [str(record) for record in action["payload"].get("records", [])]
        return []

    @activity.defn(name="revoke_places")
    @mia_permanent_errors
    async def revoke_places(self, issue: int, round_id: str, actor: str, until: str) -> list[int]:
        """`revoke_targets` by position: where the records a revoke names are in the round's pool. A record
        that is not in the pool is left out."""
        places = self._pool(round_id).places
        targets = await self.revoke_targets(issue, actor, until)
        return sorted({places[record] for record in targets if record in places})

    @activity.defn(name="revoke_positions")
    @mia_permanent_errors
    async def revoke_positions(
        self, round_id: str, buffer_id: str, positions: list[int], by: str, summary: str
    ) -> RevokedAt:
        """`revoke_artifacts` by position: the artifacts of the datasets at `positions` are rejected and
        quarantined, and the answer counts what was written and says which datasets have a volume here."""
        stored = self._pool(round_id)
        records = [stored.pool[at].record for at in positions]
        out = await self.revoke_artifacts(round_id, buffer_id, records, by, summary)
        return RevokedAt(len(out.assessments), len(out.volumes), sorted(stored.places[r] for r in out.records))

    @activity.defn(name="revoke_artifacts")
    @mia_permanent_errors
    async def revoke_artifacts(
        self, round_id: str, buffer_id: str, records: list[str], by: str, summary: str
    ) -> RevokedArtifacts:
        """For each distinct artifact among the buffer's volumes of `records`: a reject assessment (gate `staged`)
        and the quarantine mark on its asset row. Records with no volume in this buffer are left out. `round_id`
        is recorded in histories and not read."""
        registry, at = self.registry, time.time()
        rows = await asyncio.to_thread(registry.volumes, buffer_id)
        wanted = set(records)
        hit = [row for row in rows if row.get("record") in wanted and row.get("artifact")]
        out = RevokedArtifacts(volumes=[str(row["id"]) for row in hit])
        out.records = list(dict.fromkeys(str(row["record"]) for row in hit))
        for artifact in dict.fromkeys(str(row["artifact"]) for row in hit):
            reject = policy.new_assessment(
                gate="staged",
                subject_kind="artifact",
                subject_ref=artifact,
                verdict="reject",
                by=by,
                at=at,
                summary=summary,
            )
            await asyncio.to_thread(registry.put_assessment, reject)
            quarantine = {"quarantined": True, "quarantined_at": at, "quarantined_by": by}
            await asyncio.to_thread(registry.put_asset, "staged", artifact, quarantine)
            out.assessments.append(reject["id"])
        return out

    # --- the operator's switches: the pause and the root budget (spec autonomous-gates §8) -----------

    @activity.defn(name="paused")
    async def paused(self) -> bool:
        """Whether `autonomy.pause` is set in mia.yaml now (re-read: `mia pause` edits the file in place)."""
        return await asyncio.to_thread(autonomy.paused, manifest_path())

    @activity.defn(name="reserve")
    async def reserve(
        self,
        root: str,
        reservation_id: str,
        kind: str,
        usd: float,
        hosts: list[str] | None = None,
        workspace: str = "",
    ) -> Reservation:
        """Charge a job to its root before it launches and take its slot on each of `hosts`, the hosts the job is
        given, the package hosts aside: every job reads those, and they count for none. `workspace` gives the
        address the job's record will have. A refusal names the cap or the host. A round from before the root
        pins (empty root) has no budget to check."""
        if not root:
            return Reservation(True, "no budget")
        caps = self.cfg.autonomy.caps()
        packages = {host.lower() for host in self.cfg.network.package_hosts}
        named = [host for host in hosts or [] if host.lower() not in packages]
        record = (self.cfg.paths.address(workspace) or "") if workspace else ""
        asked = (root, reservation_id, kind, usd, caps, named, record, this_round())
        out = await asyncio.to_thread(self.registry.reserve, *asked)
        ok = bool(out.get("ok"))
        if ok:
            return Reservation(True)
        return Reservation(False, str(out.get("reason", "")), wait=bool(out.get("wait")), host=str(out.get("host", "")))

    @activity.defn(name="slot_room")
    async def slot_room(
        self,
        root: str,
        names: list[str],
        waiting: dict[str, list[str]] | None = None,
        renew: str = "",
        gone: list[str] | None = None,
    ) -> dict[str, int]:
        """How many more jobs may start now under each of `names`: "" is the root's concurrency cap, any other
        name a host's slots. A round that was told to wait reads this before it asks again; `waiting` are the
        reservations that began to wait or wait for other hosts since its last look, each with the hosts it waits
        for a slot on: the ledger notes them as waiting. It keeps as waiting every noted reservation whose name
        begins with `renew`, the round's, and takes away the notes of `gone`, which wait no longer."""
        caps = self.cfg.autonomy.caps()
        look = (root, caps, names, waiting or {}, renew, gone or [], this_round())
        return await asyncio.to_thread(self.registry.free, *look)

    @activity.defn(name="settle")
    async def settle(self, root: str, reservation_id: str, usd: float | None = None, fetched_bytes: int = 0) -> None:
        """Close the job's reservation with what it cost and moved; an accounting write never fails a round."""
        if not root:
            return
        registry = self.registry
        await asyncio.to_thread(
            best_effort,
            lambda: registry.settle(root, reservation_id, usd=usd, fetched_bytes=fetched_bytes),
            f"settle {reservation_id}",
            log,
        )

    # --- helpers -----------------------------------------------------------------------------

    def _clean(self, text: str) -> str:
        return neutralize(text, self.gh_issues.tokens())

    async def _post(
        self,
        kind: str,
        issue: int,
        body: str,
        marker: str,
        *,
        round_id: str | None = None,
        stage: str | None = None,
    ) -> None:
        """Write what a round has to say about its buffer spec (`buffer`) or preparation request (`prep`): a
        stage, a text (once per marker), or both. It is the subject's stage and a timeline entry in the registry,
        a required write, and no GitHub call (spec webapp-actions §6)."""
        write = functools.partial(
            self.registry.append_entry, kind, issue, body=body, marker=marker, round_id=round_id, stage=stage
        )
        await asyncio.to_thread(write)

    async def _action(self, kind: str | None, number: int, event_id: str) -> dict | None:
        """The action whose id is this event id; None when the event is not an action (a signal of the keeper's).
        An action of another subject is an error. `kind` None: either kind."""
        action = await asyncio.to_thread(self.registry.action, event_id)
        if action is None:
            return None
        if action["number"] != number or (kind is not None and action["kind"] != kind):
            raise ValueError(f"event {event_id} is not an action on {kind or 'subject'} #{number}")
        return action

    async def _spec_text(self, kind: str, issue: int, event_id: str, what: str) -> str:
        """The YAML a round runs: the `spec` its action carries, exactly as it was sent (spec webapp-actions §6)."""
        action = await self._action(kind, issue, event_id)
        if action is None:
            raise ValueError(f"event {event_id} is not an action: a round runs the {what} its action carries")
        text = action["payload"].get("spec")
        if not text:
            raise ValueError(f"action {event_id} carries no {what}")
        return str(text)

    def _round_dir(self, round_id: str) -> Path:
        if not ROUND_RE.fullmatch(round_id):
            raise ValueError(f"bad round id {round_id!r}")
        return self.cfg.paths.state("rounds") / round_id

    def _round_workspace(self, issue: int, round_id: str) -> Path:
        return self.cfg.paths.round(issue, self._round_dir(round_id).name)

    def _pins(self, round_id: str) -> BufferPins:
        return BufferPins(**json.loads((self._round_dir(round_id) / "pins.json").read_text()))

    def _spec(self, round_id: str):
        return load_spec(self._round_dir(round_id) / "spec.yaml")

    def _stored(self, round_id: str) -> StoredPlan:
        """The round's plan, read from its file once and kept: a lookup of a row or a position costs the same
        whatever the pool's size. The file is written once (`_planned`); one that changed all the same is read
        again."""
        path = self._round_dir(round_id) / "plan.json"
        about = path.stat()
        stamp = (about.st_mtime_ns, about.st_size)
        kept = self._plans.get(round_id)
        if kept is None or kept.stamp != stamp:
            text = path.read_text()
            plan = json.loads(text)
            kept = StoredPlan(stamp, plan_hash(text), plan, {row["id"]: row for row in plan["rows"]})
            self._plans.pop(round_id, None)
            self._plans[round_id] = kept
            # ponytail: a worker keeps the last few rounds' plans, some megabytes each at thousands of
            # datasets; a round that leaves the few is read again at its next lookup
            while len(self._plans) > KEPT_PLANS:
                del self._plans[next(iter(self._plans))]
        return kept

    def _plan(self, round_id: str) -> dict:
        return self._stored(round_id).plan

    def _pool(self, round_id: str) -> StoredPlan:
        """The buffer round's plan with its pool: each dataset's record, weighting group and weight, in the
        plan's order. The one place that makes a round's pool, for the plan's answer and every later read."""
        stored = self._stored(round_id)
        if not stored.pooled:
            level = self._spec(round_id).sampling.weighting.over[0]
            rows = pool_of(stored.plan)
            pool = [DatasetPlan(row["id"], _group_key(row, level), row["weight"], False) for row in rows]
            stored.places = {dataset.record: place for place, dataset in enumerate(pool)}
            stored.pool, stored.pooled = pool, True
        return stored

    def _row(self, round_id: str, record: str) -> dict:
        if not ID_RE.fullmatch(record):
            raise ValueError(f"bad record id {record!r}")
        row = self._stored(round_id).rows.get(record)
        if row is None:
            raise ValueError(f"{record} is not in round {round_id}'s plan")
        return row

    def _record(self, round_id: str, record: str) -> dict:
        """The catalog record, from the round's catalog snapshot (the path the plan saw it at), which is made
        again when the keeper removed it."""
        snapshot = catalog_snapshot(self.cfg, self._pins(round_id).catalog_ref, self.gh_catalog.tokens)
        path = snapshot / self._row(round_id, record)["path"]
        return yaml.safe_load(path.read_text()) or {}

    def _binding_path(self, round_id: str, record: str) -> Path:
        return self._round_dir(round_id) / "bindings" / f"{record}.yaml"

    def _hosts_path(self, round_id: str, record: str) -> Path:
        """Where the round keeps the hosts the record's stage job is given, as `read_binding` last found them:
        none for files a person drops."""
        return self._round_dir(round_id) / "bindings" / f"{record}.hosts.json"

    def _slot_hosts(self, hosts: list[str]) -> list[str]:
        """The hosts of `hosts` a job takes a slot on: every job reads the package hosts, and they count for
        none."""
        packages = {host.lower() for host in self.cfg.network.package_hosts}
        return sorted({host.lower() for host in hosts} - packages)

    def _stage_workspace(self, issue: int, round_id: str, record: str, rebuild: int = 0, attempt: int = 0) -> Path:
        """The workspace of the record's stage job in the round; a rebuild has its own, and so has each
        attempt after the first (`stage_dir`)."""
        return self._round_workspace(issue, round_id) / stage_dir(record, rebuild, attempt)

    def _blocks(self, issue: int, round_id: str, record: str) -> str:
        """The directory a stage job of the record keeps its blocks in, the same for every attempt in the
        round, made and marked as given to a job now (the keeper removes one no job was given for BLOCK_DAYS);
        "" in a round whose harness keeps none."""
        if not self._pins(round_id).retries:
            return ""
        held = self.cfg.paths.blocks(issue, round_id, record)
        held.mkdir(parents=True, exist_ok=True)
        os.utime(held)
        return str(held)

    def _levels_key(self, round_id: str, record: str) -> str:
        """The record's levels key, from its row's rule in the round's plan: a record's crop is its own, so a
        plane record of a buffer that also holds deeper crops shares its pyramid with a buffer of planes."""
        rule = self._row(round_id, record).get("plan_rule")
        if rule:
            return rule_levels_key(rule)
        spec = self._spec(round_id)  # a row without a rule: the plane key of the definition
        return levels_key(int((spec.patch_for("2D") or {}).get("y") or 0), spec.sampling.levels)

    def _levels_keys(self, round_id: str) -> set[str]:
        """The levels keys of the round's plan rows that have a rule; empty before the round has a plan."""
        if not (self._round_dir(round_id) / "plan.json").is_file():
            return set()
        return {rule_levels_key(row["plan_rule"]) for row in self._plan(round_id)["rows"] if row.get("plan_rule")}

    def _artifact(self, round_id: str, record: str) -> str:
        """The record's staged artifact id: the round's binding copy, the levels key, the plan row's voxel size
        (the value the stage job is given), the round's harness pins and the row's plan digest."""
        binding = self._binding_path(round_id, record)
        if not binding.is_file():
            raise ValueError(f"{record}: no binding copied into round {round_id}")
        row = self._row(round_id, record)
        voxel = row.get("voxel_size_nm") or {}
        pins = self._pins(round_id)
        return artifact_id(
            hashlib.sha256(binding.read_bytes()).hexdigest(),
            self._levels_key(round_id, record),
            {axis: size for axis, size in voxel.items() if size is not None},  # the plan keeps unknown axes as None
            pins.harness_commit,
            pins.env_digest,
            row.get("plan_digest", ""),
            pins.stage_version,
        )

    def _staged_dir(self, round_id: str, record: str) -> Path:
        """<staged_root>/<levels key>/<record>/<artifact id>: one immutable directory per distinct pyramid."""
        key = self._levels_key(round_id, record)
        return self.cfg.paths.staged_root / key / record / self._artifact(round_id, record)

    def _building_dir(self, round_id: str, record: str, rebuild: int = 0, attempt: int = 0) -> Path:
        """Where the round's stage job writes the pyramid, next to its final directory; read_stage renames it there
        once the job says ok (`.building-<artifact>-<stage job key>`, so two rounds, a rebuild or two attempts
        never share one)."""
        staged = self._staged_dir(round_id, record)
        key = job_key(_issue_of(round_id), round_id, record, rebuild, attempt)
        return staged.parent / f".building-{staged.name}-{key}"

    def failed_stage(self, round_id: str, record: str, job_key: str) -> dict | None:
        """What the round's own files hold about one record's stage, for the repair agent: the artifact id, the binding
        copy and its hash, the plan row, and the text of the stage job's stage.json (untrusted job output, cut to
        STAGE_JSON_LIMIT; None when its build directory is gone). None when the round directory, its plan.json, the
        plan's row for the record or the round's binding copy of it is missing; anything else raises (a malformed
        round or record id, a corrupt pins.json, plan.json or spec.yaml)."""
        if not ID_RE.fullmatch(record):
            raise ValueError(f"bad record id {record!r}")
        binding_path = self._binding_path(round_id, record)
        if not binding_path.is_file() or not (self._round_dir(round_id) / "plan.json").is_file():
            return None
        if record not in self._stored(round_id).rows:
            return None
        row = self._row(round_id, record)
        artifact = self._artifact(round_id, record)
        binding = binding_path.read_bytes()
        building = self._staged_dir(round_id, record).parent / f".building-{artifact}-{job_key}"
        return {
            "artifact": artifact,
            "binding_hash": hashlib.sha256(binding).hexdigest(),
            "binding": binding.decode(errors="replace"),
            "row": row,
            "report": None if "/" in job_key else read_untrusted(building, "stage.json", STAGE_JSON_LIMIT),
        }

    def _cache_dir(self, record: str) -> Path:
        if not ID_RE.fullmatch(record):
            raise ValueError(f"bad record id {record!r}")
        return self.cfg.paths.raw_root / record

    def _binding_urls(self, round_id: str, record: str) -> list[str]:
        """Every url of the round's copy of the record's binding (trusted: read_binding checked it), raw then labels."""
        binding = yaml.safe_load(self._binding_path(round_id, record).read_text()) or {}
        return [
            str(url)
            for array in (binding.get("raw") or []) + (binding.get("labels") or [])
            for url in (array.get("urls") or [])
        ]

    # --- admission and planning --------------------------------------------------------------

    @activity.defn(name="admit")
    @mia_permanent_errors
    async def admit(self, issue: int, event_id: str) -> BufferPins:
        """Pin the round: the spec its action carries (see `_spec_text`), the catalog at the spec's ref and the
        harness checkout. Written once to state_dir/rounds/<round>/; a retry returns the same pins."""
        if not re.fullmatch(r"\d+", str(event_id)):
            raise ValueError(f"bad event id {event_id!r}")
        round_dir = self._round_dir(f"i{int(issue)}-e{event_id}")
        if (round_dir / "pins.json").is_file():
            return self._pins(round_dir.name)
        text = await self._spec_text("buffer", issue, event_id, "buffer spec")
        round_dir.mkdir(parents=True, exist_ok=True)
        spec_path = round_dir / "spec.yaml"
        write_atomic(spec_path, text)
        try:
            spec = load_spec(spec_path)
        except SpecError as error:
            raise ValueError(f"spec refused: {error}") from error
        await asyncio.to_thread(catalog_snapshot, self.cfg, spec.catalog.ref, self.gh_catalog.tokens)
        commit, env_digest = await asyncio.to_thread(harness_pin, self.cfg)
        snapshot = await asyncio.to_thread(harness_snapshot, self.cfg, commit)  # freeze the source now
        pins = BufferPins(
            hashlib.sha256(spec_path.read_bytes()).hexdigest(),
            spec.catalog.ref,
            commit,
            env_digest,
            root=self.cfg.root_of(issue),
            stage_version=stage_version(snapshot),
            axes=harness_axes(snapshot),
            reads_scales=reads_scales(snapshot),
            retries=keeps_blocks(snapshot),
        )
        write_atomic(round_dir / "pins.json", json.dumps(dataclasses.asdict(pins)))  # last: marks the round admitted
        return pins

    @activity.defn(name="plan")
    @mia_permanent_errors
    async def plan(self, issue: int, round_id: str, pins: BufferPins) -> PlanResult:
        """Plan the round (`_planned`) and answer the summary the workflow needs, with the pool: for a round that
        keeps its pool in its state."""
        stored = await self._planned(issue, round_id, pins)
        receipt = self._receipt(round_id, stored)
        receipt.pool = [
            dataclasses.replace(dataset, voxel_size_nm=_voxel(stored.rows[dataset.record])) for dataset in stored.pool
        ]
        return receipt

    @activity.defn(name="write_plan")
    @mia_permanent_errors
    async def write_plan(self, issue: int, round_id: str, pins: BufferPins) -> PlanResult:
        """Plan the round (`_planned`) and answer its receipt: whether the plan is valid, its settings, its hash
        and how many datasets its pool holds, and no pool. The round reads that in pages (`read_pool`)."""
        stored = await self._planned(issue, round_id, pins)
        receipt = self._receipt(round_id, stored)
        receipt.pool_size = len(stored.pool)
        return receipt

    @activity.defn(name="read_pool")
    @mia_permanent_errors
    async def read_pool(self, round_id: str, plan_hash: str, first: int, count: int) -> PoolPage:
        """The datasets of the round's pool from position `first`, `count` of them at most (and never more
        than `POOL_PAGE`), from the plan the round wrote. A plan with another hash than the round's is an
        error, never another pool."""
        stored = await asyncio.to_thread(self._pool, round_id)
        if stored.hash != plan_hash:
            raise ValueError(f"round {round_id}'s plan.json is not the plan the round wrote ({plan_hash[:12]})")
        page = stored.pool[first : first + min(count, POOL_PAGE)]
        return PoolPage(
            [dataset.record for dataset in page],
            ["" if dataset.group == dataset.record else dataset.group for dataset in page],
            [dataset.weight for dataset in page],
        )

    async def _planned(self, issue: int, round_id: str, pins: BufferPins) -> StoredPlan:
        """The round's plan, written once. The first call builds it over buffer-api's records at the round's
        catalog ref (synced into it first when it has never seen the ref) and its prepared datasets; plan.json
        and plan.md go to the round's browsable workspace and to the round dir, the round dir's plan.json last.
        A call that finds that file plans nothing anew, whatever was prepared since: a round has one pool. A
        registry outage raises: the activity retries."""
        if not (self._round_dir(round_id) / "plan.json").is_file():
            await self._write_plan(issue, round_id, pins)
        stored = await asyncio.to_thread(self._pool, round_id)
        spec, registry = self._spec(round_id), self.registry
        if not stored.plan["errors"] and spec.plan.auto_approve:
            # no stage write says `plan-review`: the version's events need it
            await asyncio.to_thread(
                best_effort,
                lambda: registry.event(round_id, "plan-review", issue=issue, event_id=None, detail="auto-approved"),
                f"plan-review event of {round_id}",
                log,
            )
        return stored

    def _receipt(self, round_id: str, stored: StoredPlan) -> PlanResult:
        """What a round is told of its plan beside the pool: from the stored plan and the round's definition."""
        spec, plan = self._spec(round_id), stored.plan
        patch = (spec.patch_for("2D") or {}).get("y") or 0
        return PlanResult(
            not plan["errors"],
            plan["errors"][:20],
            [],
            plan["n_seen"],
            spec.ready.min_fraction,
            spec.sourcing.dataset_timeout_days,
            list(spec.sampling.levels),
            int(patch),
            auto_approve=spec.plan.auto_approve,
            finished_weight=spec.ready.finished_weight,
            plan_hash=stored.hash,
            idle_hours=spec.idle.hours,
            retire_after_days=spec.retire_after_days,
        )

    async def _write_plan(self, issue: int, round_id: str, pins: BufferPins) -> None:
        """Build the round's plan and write its files."""
        from .cli import catalog_sync  # the `catalog sync` command's body; imported here, not with the activities

        spec, ref, registry = self._spec(round_id), pins.catalog_ref, self.registry
        if ref not in {catalog["ref"] for catalog in await asyncio.to_thread(registry.catalogs)}:
            await catalog_sync(self.cfg, self.gh_catalog, registry, ref)
        records = await asyncio.to_thread(registry.records, ref)
        rows = await asyncio.to_thread(registry.datasets, "prepared")
        prepared, bound, labels = {row["id"] for row in rows}, bound_shapes(rows), bound_labels(rows)
        planes = plane_round(pins.stage_version)  # the pinned harness says what the round can be asked
        plan = await asyncio.to_thread(
            build_plan,
            spec,
            pins.spec_hash,
            ref,
            records,
            prepared,
            bound,
            labels,
            planes,
            bound_access(rows),
            parts_round(pins.stage_version),
            time_round(pins.axes),
            bound_scales(rows) if pins.reads_scales else None,
        )
        plan.tensorizer = tensorizer = PLANE_TENSORIZER if planes else self.cfg.sourcing.tensorizer
        manifest = self.cfg.harness.dir / "tensorizers" / tensorizer / "tensorizer.yaml"
        if not manifest.is_file():
            plan.errors.append(f"no tensorizer {tensorizer} in the harness checkout")
        elif plan.size and "axes" not in ((yaml.safe_load(manifest.read_text()) or {}).get("params") or {}):
            plan.errors.append(
                f"tensorizer {tensorizer} takes no axes beyond y, x and the definition's are {', '.join(plan.axes)}: "
                "set sourcing.tensorizer to one that takes `axes`"
            )
        plan_json, plan_md = json.dumps(plan.to_dict(), indent=1), plan.render_markdown()
        workspace = self._round_workspace(issue, round_id)
        workspace.mkdir(parents=True, exist_ok=True)
        for directory in (workspace, self._round_dir(round_id)):
            write_atomic(directory / "plan.md", plan_md)
            write_atomic(directory / "plan.json", plan_json)  # the round dir's, last: the round is planned

    @activity.defn(name="limits")
    async def limits(self) -> SourcingLimits:
        cfg = self.cfg
        return SourcingLimits(
            cfg.sourcing.parallel,
            cfg.limits.job_walltime_min,
            cfg.service.page_url,
            poll_minutes=cfg.temporal.poll_minutes,
            max_tick_minutes=MAX_POLL_MINUTES,
        )

    # --- the timeline ------------------------------------------------------------------------

    @activity.defn(name="set_stage")
    @mia_permanent_errors
    async def set_stage(
        self, issue: int, stage: str, state: BufferState | None = None, detail: str = "", extra: str = ""
    ) -> None:
        """Write the buffer spec's stage and, within a round, the timeline entries of the stage passes involved
        (`stage_entries`), each once.

        A stage a round works or waits at starts a pass: its entry has the stage line, what the stage is doing
        (`detail`, or the stage's sentence), the caller's `extra` and links to the folders to look at. A pass still
        open in `state` gets its result entry first: what it found (`state.result`) and the records of its jobs. A
        stage the buffer spec rests at is written by the open pass's result itself, which says how the pass ended
        and where the spec rests; with no pass open it has an entry of its own."""
        stage = stage_word(stage)  # a write scheduled before a rename still says the old word
        if stage not in STAGES:
            raise ValueError(f"unknown stage {stage!r}")
        if not (state and state.round_id):
            await self._post("buffer", issue, "", "", stage=stage)
            return
        if stage in STAGE_EVENTS:
            buffer, registry = state.buffer_id or state.round_id, self.registry
            await asyncio.to_thread(
                best_effort,
                lambda: registry.event(buffer, stage, issue=issue, event_id=None, detail=detail[:200]),
                f"{stage} event of {buffer}",
                log,
            )
        paths = self.cfg.paths
        links = {"Workspace": paths.link(self._round_workspace(issue, state.round_id))}
        if state.levels and state.patch:
            keys = self._levels_keys(state.round_id) or {levels_key(state.patch, state.levels)}
            links["Staged"] = paths.link(paths.staged_root / keys.pop() if len(keys) == 1 else paths.staged_root)
        is_pass = stage_pass(stage)
        entries = stage_entries(
            "buffer",
            state.round_id,
            stage,
            is_pass=is_pass,
            start_n=state.passes.get(stage, 0) + 1 if is_pass else 1,
            sentence=STAGE_SENTENCES.get(stage, ""),
            detail=self._clean(detail),
            extra=self._clean(extra) if extra else "",
            links=render_links(links),
            open_stage=state.pass_stage,
            open_n=state.passes.get(state.pass_stage, 1),
            result=self._clean(state.result),
            shown=self._shown(state) if state.pass_stage else "",
            noun="buffer spec",
        )
        for body, marker_text, sets in entries:
            marker = self.cfg.marker(marker_text)
            await self._post("buffer", issue, f"{body}\n{marker}", marker, round_id=state.round_id, stage=sets)

    def _shown(self, state: BufferState | PrepState) -> str:
        """What goes under the result of the pass open in `state`: a link to the record of each job the pass
        submitted. A buffer round that works in steps keeps no list of them: each dataset's row names its job
        until a result has linked it (`DatasetStatus.in_pass`)."""
        if isinstance(state, BufferState) and state.pool_size:
            try:
                return self._jobs_line([str(workspace) for workspace in self._in_pass(state)])
            except (OSError, ValueError):  # the plan is what failed: the result is written all the same
                return "The pass's jobs are not listed: the round's plan could not be read.\n"
        if isinstance(state, BufferState) and state.steps:
            return self._jobs_line([dataset.jobs[-1] for dataset in state.datasets if dataset.in_pass and dataset.jobs])
        return self._jobs_line(state.pass_jobs)

    def _in_pass(self, state: BufferState) -> list[Path]:
        """The workspaces of the jobs the open pass of a round that reads its pool from its plan has yet to
        link: such a state names positions (`pack`), and a dataset's job ran in the workspace of its record,
        its rebuild and its attempt."""
        assert state.round_id
        rows = unpack(state.rows, self._rows(state.round_id))
        heaviest = sorted((row for row in rows if row.in_pass), key=lambda row: -row.weight)  # they are listed first
        return [
            self._stage_workspace(state.issue, state.round_id, row.record, row.rebuilds, row.attempts)
            for row in heaviest
        ]

    def _rows(self, round_id: str) -> list[DatasetStatus]:
        """A row for each dataset of the round's pool, as its plan left it."""
        pool = self._pool(round_id).pool
        return [
            DatasetStatus(dataset.record, dataset.group, False, weight=dataset.weight, position=place)
            for place, dataset in enumerate(pool)
        ]

    def _jobs_line(self, workspaces: list[str]) -> str:
        """`**Jobs:**` with a link to the record of each job run in `workspaces` (a job that left none is not
        listed); empty when there is none. The line links as many as fit an entry (`JOBS_ROOM`), in the order
        given, and counts the rest: each of those is linked from its dataset's entry and its row on the board."""
        links: dict[str, str] = {}
        room, rest = JOBS_ROOM, 0
        for index, workspace in enumerate(workspaces):
            where = self.cfg.paths.address(workspace)
            if where and self.cfg.paths.record_file(where).is_file():
                name, link = Path(workspace).name, job_link(self.cfg.service.page_url, where)
                if (room := room - len(name) - len(link) - 7) < 0:
                    rest = len(workspaces) - index
                    break
                links[name] = link
        more = f"Not listed: up to {counted(rest, 'more job')}, each linked from its dataset's row on the board.\n"
        return render_jobs(links) + (more if rest else "")

    async def _result(self, kind: str, issue: int, state: BufferState | PrepState) -> None:
        """Write the result entry of the pass open in `state`, once, and no stage: for a buffer spec (`buffer`) or
        a request (`prep`)."""
        if not (state.round_id and state.pass_stage):
            return
        body = render_result(state.pass_stage, self._clean(state.result), prefix=kind)
        count = state.passes.get(state.pass_stage, 1)
        tag = "prep " if kind == "prep" else ""
        marker = self.cfg.marker(f"{tag}result {state.round_id} {state.pass_stage} {count}")
        text = "\n".join(part for part in (body, self._shown(state)) if part)
        await self._post(kind, issue, f"{text}\n{marker}", marker, round_id=state.round_id)

    @activity.defn(name="stage_result")
    @mia_permanent_errors
    async def stage_result(self, issue: int, state: BufferState) -> None:
        """Write the result entry of the pass open in `state`, once: for a pass that ended where no stage write
        follows (a new round started while the one before waited at a gate)."""
        await self._result("buffer", issue, state)

    @activity.defn(name="comment")
    @mia_permanent_errors
    async def comment(self, issue: int, body: str, marker: str, jobs: list[str] | None = None) -> str | None:
        """Add an entry to the buffer spec's timeline, once per marker, linking the records of the jobs run in
        `jobs` (a dataset's own). Returns None; the return type is recorded in histories."""
        full_marker = self.cfg.marker(marker)
        text = "\n\n".join(part for part in (self._clean(body), self._jobs_line(jobs or [])) if part)
        await self._post("buffer", issue, f"{text}\n\n{full_marker}", full_marker)
        return None

    @activity.defn(name="comment_plan")
    @mia_permanent_errors
    async def comment_plan(self, issue: int, round_id: str, dropped: dict[str, str] | None = None) -> None:
        """Post the round's plan (errors, warnings, the pool) once, linking the browsable plan files; with
        `dropped` (record -> reason), re-post it without those datasets, once per distinct dropped set."""
        suffix = ""
        if dropped:
            suffix = " minus " + hashlib.sha256("\n".join(sorted(dropped)).encode()).hexdigest()[:8]
        marker = self.cfg.marker(f"plan {round_id}{suffix}")
        link = self.cfg.paths.link(self._round_workspace(issue, round_id))
        body = render_plan_comment(self._plan(round_id), link, dropped)
        await self._post("buffer", issue, f"{self._clean(body)}\n{marker}", marker, round_id=round_id)

    @activity.defn(name="comment_plan_at")
    @mia_permanent_errors
    async def comment_plan_at(self, issue: int, round_id: str, dropped: dict[str, list[int]]) -> None:
        """Re-post the round's plan without the datasets that were dropped from it, once per distinct dropped
        set: `dropped` names them by position, under the wait each was dropped from. The entry lists the
        first of them and counts the rest."""
        pool = self._pool(round_id).pool
        days = f"{self._spec(round_id).sourcing.dataset_timeout_days:g} days"
        named = {pool[at].record: f"still {wait} after {days}" for wait, places in dropped.items() for at in places}
        said = json.dumps({wait: sorted(places) for wait, places in sorted(dropped.items())})
        marker = self.cfg.marker(f"plan {round_id} minus {hashlib.sha256(said.encode()).hexdigest()[:8]}")
        link = self.cfg.paths.link(self._round_workspace(issue, round_id))
        body = render_plan_comment(self._plan(round_id), link, named, NAMED)
        await self._post("buffer", issue, f"{self._clean(body)}\n{marker}", marker, round_id=round_id)

    @activity.defn(name="nudge_dataset")
    @mia_permanent_errors
    async def nudge_dataset(self, round_id: str, record: str) -> DatasetIssue:
        """Hand a dataset without a binding to mia-data (spec §3 step 1): send its dataset a `go` unless mia-data
        is already working on it or has finished (see `_nudge`)."""
        return (await self._nudge(round_id, record))[0]

    async def _nudge(self, round_id: str, record: str, again: bool = False) -> tuple[DatasetIssue, bool]:
        """nudge_dataset's work, and whether the dataset was started for the first time. The dataset's subject
        says where it stands; a dataset that needs a round gets a `go` sent to buffer-api with the worker token:
        actor `buffer:<number>` or `prep:<number>`, the round's root (who is charged), and the key
        `<round id>/<record>`, so a retried activity sends no second go (spec webapp-actions §6). A stopped
        dataset whose jobs were refused a host that is still unapproved gets none. No issue is searched, opened
        or labelled. `DatasetIssue.number` is the dataset's number.

        What is sent (spec resume-restart §5): a dataset that never ran gets a `go`. One that stopped, or whose
        set waits at review, gets a `resume`, which keeps what its round has; where its stage takes none (its
        saved crops were revoked) it gets a `go`. `again`: every dataset gets a `go`, a round from scratch,
        also one that is done or at review."""
        entry = await asyncio.to_thread(self._record, round_id, record)
        if gaps := start_gaps(entry):  # buffer-api refuses a go for it: say why, once, instead of asking
            raise ValueError(f"{record}: the record cannot be run: {'; '.join(gaps)}")
        registry, folder = self.registry, dataset_folder(entry, record)
        subject = await asyncio.to_thread(registry.subject, "dataset", record)
        number, stage = (subject["number"], subject["stage"]) if subject else (0, "new")
        if stage == "done" and not again:  # `again`: a dataset that is done gets a new round all the same
            path = self.cfg.paths.storage_root / folder
            note = (
                f"the dataset is `done` but `{path}` has no binding.yaml with a matching manifest.json: "
                "run it again from its page so mia-data saves both"
            )
            return DatasetIssue(number, stage, False, note, folder), False
        if subject and standing(subject) == "working":  # a round that is running is left to it
            return DatasetIssue(number, stage, False, folder=folder), False
        resumes = not again and subject is not None and "resume" in subject["actions"]
        if subject and standing(subject) == "stopped" and (waiting := subject.get("hosts")):
            # a new round would be refused the same hosts until they are approved for the dataset
            raise ValueError(
                f"{record}: its jobs were refused hosts no one approved yet: {', '.join(waiting)}; "
                "approve them on its page, under Hosts"
            )
        pins = self._pins(round_id)
        kind = "prep" if round_id.startswith("p") else "buffer"
        go = functools.partial(
            registry.send_action,
            f"/datasets/{record}/actions",
            "resume" if resumes else "go",
            key=f"{round_id}/{record}",
            actor=f"{kind}:{_issue_of(round_id)}",
            root=pins.root,
        )
        try:
            try:
                action = await asyncio.to_thread(go)
            except RegistryError as error:
                if error.status != 404:
                    raise
                # buffer-api has not seen this record: load the round's catalog ref into it, as the plan does
                from .cli import catalog_sync

                await catalog_sync(self.cfg, self.gh_catalog, registry, pins.catalog_ref)
                action = await asyncio.to_thread(go)
        except RegistryError as error:
            if error.status != 409:
                raise
            return DatasetIssue(number, stage, False, folder=folder), False  # a round began meanwhile
        return DatasetIssue(int(action["number"]), stage, True, folder=folder), subject is None

    # --- preparation requests ----------------------------------------------------------------

    @activity.defn(name="prep_admit")
    @mia_permanent_errors
    async def prep_admit(self, issue: int, event_id: str) -> PrepPins:
        """Pin a preparation request: the prep spec its action carries, the catalog at its ref
        and the records it names (or its `select` admits there). Written once to state_dir/rounds/p<issue>-e<event>/
        with a plan.json of {id, path} rows and buffer-shaped pins, so nudge_dataset reads the records as it does a
        buffer round's; a retry returns the same pins.

        `PrepPins.again` says how the round runs its datasets (spec resume-restart §5): the text's `restart` for
        the request's first round; after that the action decides, a `resume` resuming them and a `go` starting
        each over."""
        if not re.fullmatch(r"\d+", str(event_id)):
            raise ValueError(f"bad event id {event_id!r}")
        round_dir = self._round_dir(f"p{int(issue)}-e{event_id}")
        if (round_dir / "prep.json").is_file():
            return PrepPins(**json.loads((round_dir / "prep.json").read_text()))
        text = await self._spec_text("prep", issue, event_id, "preparation request")
        action = await self._action("prep", issue, event_id)
        ran_before = any(round_dir.parent.glob(f"p{int(issue)}-e*/prep.json"))
        try:
            spec = load_prep_text(text)
        except SpecError as error:
            raise ValueError(f"preparation request refused: {error}") from error
        ref = spec.catalog.ref
        snapshot = await asyncio.to_thread(catalog_snapshot, self.cfg, ref, self.gh_catalog.tokens)
        readable = [
            (path, record)
            for path, record in await asyncio.to_thread(load_records, snapshot)
            if UNREADABLE not in record
        ]
        paths = {record["id"]: path for path, record in readable}
        if spec.select is None:
            records = list(dict.fromkeys(spec.records))
            if unknown := [record for record in records if record not in paths]:
                raise ValueError(f"records not in the catalog at {ref}: {', '.join(unknown)}")
        else:
            decisions = decide_all([facts(path, record) for path, record in readable], spec.select)
            records = [decision.id for decision in decisions if decision.admitted]
            if not records:
                raise ValueError(f"the select block admits no record at {ref}")
        if len(records) > spec.max_records:  # a human wrote (or left) the number; each record is an agent run
            raise ValueError(
                f"the request names {len(records)} records, more than max_records {spec.max_records}: "
                f"set max_records: {len(records)} in the request to confirm, or split it"
            )
        round_dir.mkdir(parents=True, exist_ok=True)
        write_atomic(round_dir / "spec.yaml", text)
        write_atomic(
            round_dir / "plan.json", json.dumps({"rows": [{"id": id_, "path": paths[id_]} for id_ in records]})
        )
        spec_hash, root = hashlib.sha256(text.encode()).hexdigest(), self.cfg.root_of(issue)
        buffer_pins = BufferPins(spec_hash, ref, "", "", root=root)
        write_atomic(round_dir / "pins.json", json.dumps(dataclasses.asdict(buffer_pins)))
        asked = action["action"] if action else "go"
        again = asked != "resume" and (ran_before or spec.restart)
        pins = PrepPins(round_dir.name, ref, records, spec.timeout_days, int(issue), root=root, again=again)
        write_atomic(round_dir / "prep.json", json.dumps(dataclasses.asdict(pins)))  # last: marks the request admitted
        return pins

    @activity.defn(name="prep_nudge")
    @mia_permanent_errors
    async def prep_nudge(self, round_id: str, record: str) -> PrepOutcome:
        """Hand one requested record to mia-data unless the registry says it is prepared or shelved; otherwise
        nudge_dataset, its result named for the request's entry. A dataset whose round ended (its row says
        `stopped`) is handed over, and so is a prepared one when the round restarts its datasets
        (`PrepPins.again`): its row says `in-progress` at once, so the request follows that round instead of
        settling on what the last one left (`_followed_state`). A dataset at review that is resumed keeps its
        row: it waits for a verdict unless its judge still has to look, and the request hears of a dataset that
        becomes prepared. A dataset whose round is running is left to it."""
        again = PrepPins(**json.loads((self._round_dir(round_id) / "prep.json").read_text())).again
        try:
            row = await asyncio.to_thread(self.registry.dataset, record)
        except RegistryError as error:  # best effort: the dataset's subject tells the rest
            log.warning("prep_nudge: registry row of %s unread: %s", record, error)
            row = None
        state = _followed_state(row)
        if state == "shelved" or (state == "prepared" and not again):  # a shelved dataset is never asked
            issue = (row or {}).get("issue")
            return PrepOutcome(record, str(state), issue if isinstance(issue, int) else None)
        found, created = await self._nudge(round_id, record, again=again)
        kept_at_review = found.stage == "review" and not again
        if (row or {}).get("state") in ("prepared", "stopped") and found.nudged and not kept_at_review:
            await asyncio.to_thread(self.registry.put_dataset, record, state="in-progress")
        if found.nudged:
            outcome = "opened" if created else "nudged"
        elif found.stage == "done":
            outcome = "done-unpublished"
        else:  # mia-data is working on it, or it waits for a review
            outcome = "in-progress"
        return PrepOutcome(record, outcome, found.number, found.note)

    @activity.defn(name="prep_status")
    @mia_permanent_errors
    async def prep_status(self, records: list[str]) -> dict[str, str]:
        """Each record's word as a request follows it (`_followed_state`), `unprepared` when it has no row. A
        registry outage raises."""
        states = {row["id"]: _followed_state(row) for row in await asyncio.to_thread(self.registry.datasets)}
        return {record: states.get(record, "unprepared") for record in records}

    @activity.defn(name="set_prep_stage")
    @mia_permanent_errors
    async def set_prep_stage(self, issue: int, stage: str, state: PrepState | None = None, detail: str = "") -> None:
        """Write the request's stage and, within its round, the timeline entries of the stage passes involved, each
        once, as `set_stage` does for a buffer spec: the start of a pass, the result of the pass still open in
        `state`, or that result alone when it ends the round at the stage the request rests at."""
        stage = stage_word(stage)  # a write scheduled before the rename still says the old word
        if stage not in PREP_STAGES:
            raise ValueError(f"unknown preparation stage {stage!r}")
        if not (state and state.round_id):
            await self._post("prep", issue, "", "", stage=stage)
            return
        is_pass = stage_pass(stage, PREP_STAGE_ACTIONS)
        entries = stage_entries(
            "prep",
            state.round_id,
            stage,
            is_pass=is_pass,
            start_n=state.passes.get(stage, 0) + 1 if is_pass else 1,
            sentence=PREP_STAGE_SENTENCES.get(stage, ""),
            detail=self._clean(detail),
            open_stage=state.pass_stage,
            open_n=state.passes.get(state.pass_stage, 1),
            result=self._clean(state.result),
            shown=self._shown(state) if state.pass_stage else "",
            tag="prep ",
            noun="request",
        )
        for body, marker_text, sets in entries:
            marker = self.cfg.marker(marker_text)
            await self._post("prep", issue, f"{body}\n{marker}", marker, round_id=state.round_id, stage=sets)

    @activity.defn(name="prep_stage_result")
    @mia_permanent_errors
    async def prep_stage_result(self, issue: int, state: PrepState) -> None:
        """Write the result entry of the request's pass open in `state`, once: for a pass no stage write follows."""
        await self._result("prep", issue, state)

    @activity.defn(name="comment_prep")
    @mia_permanent_errors
    async def comment_prep(self, issue: int, round_id: str, outcomes: list[PrepOutcome]) -> None:
        """Write, once per round, what was done for each requested record, with a link to its dataset's page
        (a dataset's number is not an issue number, so it is never written as `<repo>#<n>`; spec §4.1)."""
        base = self.cfg.service.page_url
        lines = ["| record | outcome | page |", "|---|---|---|"]
        for entry in outcomes:
            outcome = f"{entry.outcome}: {entry.note}" if entry.note else entry.outcome
            page = f"[open]({base}/#datasets/{quote(entry.record, safe='')})" if entry.issue else ""
            lines.append(f"| `{entry.record}` | {outcome} | {page} |")
        marker = self.cfg.marker(f"prep outcomes {round_id}")
        body = "\n".join(lines)
        await self._post("prep", issue, f"{self._clean(body)}\n\n{marker}", marker, round_id=round_id)

    @activity.defn(name="comment_drop")
    @mia_permanent_errors
    async def comment_drop(self, issue: int, round_id: str, record: str, missing: list[str]) -> None:
        """Ask for a dataset's files (once), or list the ones still missing after a failed verification (once
        per distinct missing set)."""
        files = [list(pair) for pair in drop_names(self._binding_urls(round_id, record))]
        link = self.cfg.paths.link(self._cache_dir(record) / "incoming")
        suffix = " " + hashlib.sha256("\n".join(sorted(missing)).encode()).hexdigest()[:8] if missing else ""
        marker = self.cfg.marker(f"drop {round_id} {record}{suffix}")
        body = render_drop_comment(record, link, files, list(missing))
        await self._post("buffer", issue, f"{self._clean(body)}\n{marker}", marker, round_id=round_id)

    @activity.defn(name="refuse_label")
    @mia_permanent_errors
    async def refuse_label(self, issue: int, label: str, reason: str, event_id: str) -> None:
        """Refuse an action we won't act on and say why, once per event; an event that is no action (a signal of
        the keeper's) gets the entry alone."""
        # `keep` is no action any more: a run that began while it was one may still refuse one it was sent
        humans = {self.cfg.label(kind) for kind in (*HUMAN_LABELS, "cancel", "keep")} | {
            self.cfg.prep_label(kind) for kind in (*PREP_HUMAN_LABELS, "cancel")
        }  # every action a person can send to a request
        if label not in humans or not re.fullmatch(r"\d+", str(event_id)):
            raise ValueError(f"refuse_label: bad label/event {label!r}/{event_id!r}")
        kind = "prep" if label.startswith(self.cfg.prep_label("")) else "buffer"
        said = f"Ignoring `{label}`: {self._clean(reason)}"
        if await self._action(kind, issue, event_id) is not None:  # a click: the page shows the reason against it
            await asyncio.to_thread(self.registry.refuse_action, event_id, self._clean(reason))
            said = f"Refused `{label.partition(':')[2]}`: {self._clean(reason)}"
        marker = self.cfg.marker(f"refused {label} {event_id}")
        await self._post(kind, issue, f"{said}\n\n{marker}", marker)

    @activity.defn(name="kill_job")
    async def kill_job(self, job_id: str) -> None:
        """Kill a cluster job by id: a job of a round that was cancelled (spec webapp-actions §5). The wait on it
        is cancelled by the workflow; a job that already ended is not an error to the runner."""
        if self.jobs is None:
            raise RuntimeError("no job runner: this activity runs only inside the worker")
        await asyncio.to_thread(self.jobs.client.kill, [job_id])

    @activity.defn(name="prep_cancel")
    @mia_permanent_errors
    async def prep_cancel(self, issue: int, records: list[str]) -> list[str]:
        """A request was cancelled: cancel the dataset rounds it runs and no others. A record counts when its
        dataset is still in a round and what last ran that round, a `go` or a `resume`, was sent by this request
        (`prep:<issue>`); a dataset somebody else started or resumed, or one that has settled, is left alone.
        Returns the records cancelled."""
        registry, actor, cancelled = self.registry, f"prep:{int(issue)}", []
        for record in records:
            subject = await asyncio.to_thread(registry.subject, "dataset", record)
            if subject is None or "cancel" not in subject["actions"]:
                continue
            found = await asyncio.to_thread(registry.timeline, "dataset", subject["number"])
            # the debugger and the repair agent run a round again for whoever asked for the one before: theirs is
            # not looked at
            gos = [
                a
                for a in (found or {}).get("actions", [])
                if a["action"] in ("go", "resume") and a["state"] == "sent" and a["actor"] not in RERUNNERS
            ]
            if not gos or gos[-1]["actor"] != actor:
                continue
            cancel = functools.partial(
                registry.send_action,
                f"/datasets/{record}/actions",
                "cancel",
                key=f"cancel {actor} {gos[-1]['id']}",
                actor=actor,
            )
            try:
                await asyncio.to_thread(cancel)
            except RegistryError as error:
                if error.status != 409:  # its round ended meanwhile: nothing to cancel
                    raise
                continue
            cancelled.append(record)
        return cancelled

    # --- sourcing: binding, drop, stage job, registration ------------------------------------

    @activity.defn(name="read_binding")
    @mia_permanent_errors
    async def read_binding(self, round_id: str, record: str) -> BindingInfo:
        """The dataset's approved binding from <storage_root>/<dataset folder>/binding.yaml (mia-data's output,
        trusted; prepared means a manifest.json published for that binding), copied into the round dir. Hosts the
        stage job needs, or the files a human must drop when a host is not allowed to jobs or a URL is manual://."""
        try:
            folder = dataset_folder(await asyncio.to_thread(self._record, round_id, record), record)
        except ValueError as error:
            return BindingInfo(False, errors=[str(error)])
        dataset_dir = self.cfg.paths.storage_root / folder
        source = dataset_dir / "binding.yaml"
        if (row := prepared_row(dataset_dir)) is None:  # spec §4.2: the registry's rule, a hand-placed binding is not
            return BindingInfo(
                False,
                errors=[
                    f"no prepared dataset at {dataset_dir}: mia-data saves binding.yaml with a matching manifest.json"
                    " (the dataset is not at `done`)"
                ],
            )
        if row["record"] != record:
            return BindingInfo(False, errors=[f"{source} names record {row['record']!r}, not {record}"])
        # the dataset may have been bound again since the round planned it: a harness that reads no time axis is
        # handed no reader of a series
        if not time_round(self._pins(round_id).axes) and any("t" in shape for shape in row.get("raw_shapes") or []):
            return BindingInfo(False, errors=[f"{record}: {NO_TIME}"])
        binding = yaml.safe_load(source.read_text())
        urls = [
            str(url)
            for array in (binding.get("raw") or []) + (binding.get("labels") or [])
            for url in (array.get("urls") or [])
        ]
        dest = self._binding_path(round_id, record)
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source, dest)
        digest = hashlib.sha256(dest.read_bytes()).hexdigest()
        url_hosts = sorted({host for url in urls if (host := (urlsplit(url).hostname or "").lower())})
        # what is approved for this dataset, of its URLs' hosts and the hosts its rounds were refused (redirect
        # targets); buffer-api not asked or not able to say: the read fails and is run again
        noted = await asyncio.to_thread(self.registry.dataset_hosts, record, url_hosts)
        usable, package_hosts = noted["usable"], self.cfg.network.package_hosts
        not_usable = missing_hosts(url_hosts, [*noted["usable"], *package_hosts])
        manual = any(url.startswith("manual://") for url in urls) or bool(not_usable)
        staged, artifact, refused = await self._staged_before(round_id, record)
        if manual:
            drops = [list(pair) for pair in drop_names(urls)]
            write_atomic(self._hosts_path(round_id, record), "[]")
            return BindingInfo(True, str(dest), digest, [], drops, staged=staged, artifact=artifact, refused=refused)
        hosts = sorted({*job_hosts(urls, self.cfg), *usable})
        write_atomic(self._hosts_path(round_id, record), json.dumps(hosts))
        return BindingInfo(
            True, str(dest), digest, hosts, sources=url_hosts, staged=staged, artifact=artifact, refused=refused
        )

    async def _staged_before(self, round_id: str, record: str) -> tuple[bool, str, str]:
        """(found, artifact id, refused): found when buffer-api's registry holds an `ok` pyramid under this artifact
        id and its stage.json is still on disk (its `last_used` is then touched); `refused` names the newest
        assessment of a found artifact when it is a reject (a revocation: never reuse it). Buffer-api unreachable
        or refusing: not found (stage again)."""
        artifact = self._artifact(round_id, record)
        registry = self.registry
        try:
            data = await asyncio.to_thread(registry.asset, "staged", artifact)
        except RegistryError as error:
            activity.logger.warning("%s: registry unavailable, staging again: %s", record, error)
            return False, artifact, ""
        found = isinstance(data, dict) and data.get("ok") is True
        found = found and (self._staged_dir(round_id, record) / "stage.json").is_file()
        if not found:
            return False, artifact, ""
        written = await asyncio.to_thread(lambda: registry.assessments(subject_kind="artifact", subject_ref=artifact))
        refused = policy.refused(written) or ""
        if not refused:  # a buffer is about to reuse it: the keeper's hold rule spares it
            await self.mark_asset("staged", artifact, {"last_used": time.time()})
        return True, artifact, refused

    @activity.defn(name="prepare_stage")
    @mia_permanent_errors
    async def prepare_stage(self, issue: int, round_id: str, record: str, rebuild: int = 0, attempt: int = 0) -> str:
        """The stage job's workspace with record.yaml, binding.yaml, plan-rule.json (the row's sample rule and the
        artifact id the job must write) and voxel_size.json; the raw cache and the round's building directory exist
        afterwards (a mount must). A rebuild and an attempt after the first get their own (`_stage_workspace`).
        Returns the workspace path."""
        row = self._row(round_id, record)
        if not row.get("plan_rule"):
            raise ValueError(
                f"{record}: plan row has no sample rule (planned before sparse staging): re-plan the buffer"
            )
        pins = self._pins(round_id)
        plan_rule = {
            "artifact_id": self._artifact(round_id, record),
            "levels_key": self._levels_key(round_id, record),
            "harness_commit": pins.harness_commit,
            "env_digest": pins.env_digest,
            "rule": row["plan_rule"],
        }
        workspace = self._stage_workspace(issue, round_id, record, rebuild, attempt)
        workspace.mkdir(parents=True, exist_ok=True)
        entry = await asyncio.to_thread(self._record, round_id, record)
        write_atomic(workspace / "record.yaml", yaml.safe_dump(entry, sort_keys=False))
        shutil.copyfile(self._binding_path(round_id, record), workspace / "binding.yaml")
        write_atomic(workspace / PLAN_FILE, json.dumps(plan_rule, indent=2))
        write_atomic(workspace / VOXEL_FILE, json.dumps(voxel_size_json(row), indent=2))
        self._cache_dir(record).mkdir(parents=True, exist_ok=True)
        self._building_dir(round_id, record, rebuild, attempt).mkdir(parents=True, exist_ok=True)
        return str(workspace)

    @activity.defn(name="submit")
    @mia_permanent_errors
    @heartbeats
    async def submit(self, key: str, args: StageJobArgs) -> str:
        """Build the stage job (snippets at the binding's commit, the round's building directory as `out`), refuse
        hosts a fresh `csub probe` doesn't allow, and submit at most once per key. Returns the job id; the staged
        asset row says `staging` under it (best effort), at the final path read_stage publishes to."""
        staged = self._staged_dir(args.round_id, args.record)
        args.out = str(self._building_dir(args.round_id, args.record, args.rebuild, args.attempt))
        Path(args.out).mkdir(parents=True, exist_ok=True)  # a mount must exist; the sweep may have taken it since
        job_id = await self._submit_job(key, args.workspace, args.record, lambda snap: stage_job(self.cfg, args, snap))
        fields = {
            "state": "staging",
            "ok": False,  # until read_stage says otherwise: an earlier round's `ok` must not make this one reusable
            "job": job_id,
            "record": args.record,
            "levels_key": self._levels_key(args.round_id, args.record),
        }
        await self.mark_asset("staged", staged.name, {**fields, "path": str(staged)})
        return job_id

    async def _submit_job(self, key: str, workspace: str, record: str, build_spec: Callable[[Path], JobSpec]) -> str:
        """Submit `build_spec(snippets snapshot at the binding's commit)` at most once per key, refusing hosts a
        fresh `csub probe` doesn't allow. Returns the job id."""
        from csub import CsubError  # pixi-only dependency, imported where used (as autodev does)

        if self.jobs is None:
            raise RuntimeError("no job runner: submit runs only inside the worker")
        binding = yaml.safe_load(Path(workspace, "binding.yaml").read_text()) or {}
        sha = str(binding.get("snippets_commit") or "")
        if not SHA_RE.fullmatch(sha):
            raise ValueError(f"binding of {record} has no snippets_commit")
        patterns = await asyncio.to_thread(self.probe)
        snapshot_dir = await asyncio.to_thread(snapshot, self.cfg, sha, self.gh_snippets.tokens)

        def build() -> JobSpec:
            spec = build_spec(snapshot_dir)
            check_hosts_allowed(spec, patterns)
            return spec

        try:
            return await self.jobs.submit(key, build)
        except CsubError as error:
            if error.code in PERMANENT_CSUB:
                raise ApplicationError(str(error), non_retryable=True) from error
            raise

    @activity.defn(name="await_job")
    async def await_job(self, job_id: str, workspace: str, lock: list[str] | None = None) -> JobDone:
        """Wait for the job, heartbeating; with `lock` ([kind, key, owner]) each heartbeat also refreshes that lock.
        A lock found gone kills the job and fails the activity permanently (spec autonomous-gates §3)."""
        if self.jobs is None:
            raise RuntimeError("no job runner: await_job runs only inside the worker")
        heartbeat = heartbeat_through(lock_dir(self.cfg), lock, activity.heartbeat) if lock else activity.heartbeat
        try:
            outcome = await self.jobs.wait(job_id, workspace, heartbeat)
        except LockLost as error:  # the runner killed the job; the round fails for good rather than retrying the wait
            raise ApplicationError(str(error), type="LockLost", non_retryable=True) from error
        return JobDone(outcome.job_id, outcome.state, outcome.exit_code, exit_reason=outcome.exit_reason)

    @activity.defn(name="read_stage")
    @mia_permanent_errors
    async def read_stage(
        self, round_id: str, record: str, rebuild: int = 0, attempt: int = 0, on_disk: bool = False
    ) -> StageResult:
        """The stage job's stage.json, reduced; tolerant of any shape. An ok build naming the expected artifact id is
        published: the building directory renamed to the final one (when that exists already, an identical pyramid
        won: the build is removed and the final one reused). A failed or foreign build stays where it is, for the
        keeper's `.building-*` rule. A pyramid is ok only once `harness check-stage` passed it: `harness stage`
        writes `ok` with a `verification` whose `ok` is null, and the check sets it true, so a report with the one
        and not the other is a job that ended between the two; neither a build nor a published pyramid with such a
        report is served. `on_disk`: the pyramid that is on disk is read, whatever a job of the round built
        (a build that failed stays beside it). Idempotent on retry."""
        final = self._staged_dir(round_id, record)
        building = self._building_dir(round_id, record, rebuild, attempt)
        report = _stage_json(building if building.exists() and not on_disk else final)
        if isinstance(report, dict) and report.get("ok") is True:
            verification = report.get("verification")
            if not (isinstance(verification, dict) and verification.get("ok") is True):
                report = {**report, "ok": False, "errors": [UNCHECKED_BUILD, *texts(report.get("errors"))]}
            elif building.exists() and not on_disk:
                report = await asyncio.to_thread(self._publish, round_id, record, report, building, final, rebuild > 0)
        if not isinstance(report, dict):
            return StageResult(False, errors=["stage.json is missing, unreadable or not a JSON object"])
        fetched = report.get("bytes_fetched")
        fetched = fetched if type(fetched) is int and fetched >= 0 else 0
        blocked, gave_up, kept = report.get("host_not_allowed"), report.get("unserved"), report.get("bytes_kept")
        volumes = report.get("volumes")
        result = StageResult(
            report.get("ok") is True,
            len(volumes) if isinstance(volumes, list) else 0,
            texts(report.get("errors")),
            fetched,
            text(blocked.get("host"), 300) if isinstance(blocked, dict) and blocked.get("host") else None,
            [text(gave_up.get("host"), 300), text(gave_up.get("outcome"), 40)]
            if isinstance(gave_up, dict) and gave_up.get("host")
            else [],
            kept if type(kept) is int and 0 <= kept <= fetched else 0,
        )
        await self._record_assets(round_id, record, result, rebuild > 0)
        return result

    def _artifact_block(self, round_id: str, record: str) -> dict:
        """Every input the staged artifact id hashes, as the staged asset row keeps them."""
        pins = self._pins(round_id)
        row = self._row(round_id, record)
        return {
            "id": self._artifact(round_id, record),
            "binding_hash": hashlib.sha256(self._binding_path(round_id, record).read_bytes()).hexdigest(),
            "levels_key": self._levels_key(round_id, record),
            "voxel_size_nm": row.get("voxel_size_nm"),
            "harness_commit": pins.harness_commit,
            "env_digest": pins.env_digest,
            "stage_version": pins.stage_version,
            "plan_digest": row.get("plan_digest", ""),
        }

    def _publish(
        self, round_id: str, record: str, report: dict, building: Path, final: Path, replace: bool = False
    ) -> Any:
        """Rename the build to its final directory; the build is never written (the harness wrote its stage.json,
        artifact block included). Returns the published report: the build's, or the final directory's when that was
        there first. A build whose stage.json names another artifact id is not renamed: the report comes back
        `ok: False` with the mismatch as an error, the build left for the `.building-*` sweep. `replace` (a rebuild
        of a degraded pyramid): the final directory, broken though its stage.json says ok, is set aside first."""
        block = report.get("artifact")
        found, expected = block.get("id") if isinstance(block, dict) else None, self._artifact(round_id, record)
        if found != expected:
            shown = repr(text(found, 64)) if isinstance(found, str) else text(repr(found), 64)  # None stays None
            error = f"stage.json artifact id {shown} is not the expected {expected!r}"
            return {**report, "ok": False, "errors": [error, *texts(report.get("errors"))]}  # first: texts() caps
        if replace and final.exists():  # for the `.building-*` sweep
            os.rename(final, final.with_name(f".building-stale-{final.name}-{time.time_ns()}"))
        try:
            os.rename(building, final)
        except OSError:
            if not final.exists():  # not a lost race: the rename itself failed
                raise
            published = _stage_json(final)
            if isinstance(published, dict) and published.get("ok") is True:
                log.info("%s: %s was published already; reusing it, removing %s", record, final, building.name)
                shutil.rmtree(building)
                return published
            # what is in place is no finished artifact (no stage.json saying ok): aside, for the `.building-*` sweep
            os.rename(final, final.with_name(f".building-stale-{final.name}-{time.time_ns()}"))
            os.rename(building, final)
        return report

    async def _record_assets(self, round_id: str, record: str, result: StageResult, rebuild: bool = False) -> None:
        """Register with buffer-api what the stage job left on disk: the staged artifact under its id (with every
        input the id hashes, so a later round can reuse it; `ready`, or `partial` when the job failed) and the
        record's raw cache as it is on disk (`ready`: at rest, whatever the job left in it), both just used. A failed build beside a published artifact (not
        a rebuild of it) leaves that artifact's row as it was before submit marked it `staging`."""
        block, cache = self._artifact_block(round_id, record), self._cache_dir(record)
        binding = yaml.safe_load(self._binding_path(round_id, record).read_text())
        staged_dir, now, artifact = self._staged_dir(round_id, record), time.time(), block["id"]
        published = _stage_json(staged_dir)
        if not result.ok and not rebuild and isinstance(published, dict) and published.get("ok") is True:
            log.info("%s: the build failed; %s stays published and reusable", record, staged_dir)
            staged: dict[str, Any] = {"state": "ready", "ok": True, "job": None, "last_used": now}  # undo `staging`
        else:
            staged = {
                "record": record,
                "levels_key": block["levels_key"],
                "path": str(staged_dir),
                "artifact": artifact,
                "binding_hash": block["binding_hash"],
                "harness_commit": block["harness_commit"],
                "env_digest": block["env_digest"],
                "stage_version": block["stage_version"],
                "voxel_size_nm": block["voxel_size_nm"],
                "plan_digest": block["plan_digest"],
                "round": round_id,
                "ok": result.ok,
                "volumes": result.volumes,
                "bytes_fetched": result.bytes_fetched,
                "snippets_commit": str(binding.get("snippets_commit") or "") if isinstance(binding, dict) else "",
                "state": "ready" if result.ok else "partial",
                "bytes": await asyncio.to_thread(dir_bytes, staged_dir),
                "last_used": now,
                "job": None,
            }
        raw = await asyncio.to_thread(raw_asset, cache)  # at rest: while a job writes it, the lock spares it
        raw["last_used"] = now
        await asyncio.to_thread(self.registry.put_asset, "staged", artifact, staged)
        await asyncio.to_thread(self.registry.put_asset, "raw", record, raw)

    # --- locks, the quota, raw-cache state -------------------------------------------------------

    @activity.defn(name="take_lock")
    @mia_permanent_errors
    async def take_lock(self, kind: str, key: str, owner: str, ttl_s: int) -> LockTaken:
        """Take the lock file `<local_root>/locks/<kind>/<key>`; when someone else holds it, say who."""
        return LockTaken(*await asyncio.to_thread(take_or_holder, lock_dir(self.cfg), kind, key, owner, ttl_s))

    @activity.defn(name="release_lock")
    @mia_permanent_errors
    async def release_lock(self, kind: str, key: str, owner: str) -> None:
        """Release the lock if `owner` still holds it; a lock that lapsed or changed hands is logged and left."""
        await asyncio.to_thread(release_or_log, lock_dir(self.cfg), kind, key, owner)

    @activity.defn(name="raw_ready")
    @mia_permanent_errors
    async def raw_ready(self, round_id: str, record: str) -> bool:
        """Whether the record's raw cache holds every file of the round's binding (`cache_missing`): asked for a
        record whose files a person dropped, which a rebuild can only take from there. The row's `last_used` is
        touched, so the keeper's hold rule spares what this buffer is about to use."""
        await self.mark_asset("raw", record, {"last_used": time.time()})
        cache = self._cache_dir(record)
        manifest = await asyncio.to_thread(read_files_json, cache)
        ready, _ = await asyncio.to_thread(cache_missing, cache, manifest, self._binding_urls(round_id, record))
        return ready

    @activity.defn(name="check_quota")
    @mia_permanent_errors
    async def check_quota(self, round_id: str, record: str) -> QuotaCheck:
        """Whether the raw cache, as the registry sums it, is within `quota.raw_bytes` (0 is no limit). The record
        is charged nothing: what its stage adds is known only once its readers have run. A RegistryError
        propagates: the workflow retries rather than stage past the quota. `round_id` and `record` are recorded
        in histories and not read."""
        limit = int(self.cfg.quota.raw_bytes)
        if limit == 0:
            return QuotaCheck(True)
        listing = await asyncio.to_thread(self.registry.assets, "raw")
        over_by = int(listing["bytes"]) - limit
        return QuotaCheck(over_by <= 0, max(over_by, 0))

    @activity.defn(name="mark_asset")
    @mia_permanent_errors
    async def mark_asset(self, kind: str, key: str, fields: dict) -> None:
        """Merge `fields` into buffer-api's asset row, best effort: an outage is logged, never raised."""
        registry = self.registry
        await asyncio.to_thread(best_effort, lambda: registry.put_asset(kind, key, fields), f"{kind} asset {key}", log)

    @activity.defn(name="verify_drop")
    @mia_permanent_errors
    async def verify_drop(self, round_id: str, record: str) -> DropResult:
        """Move the files a human placed under raw_root/<record>/incoming/ into the cache under the harness's
        key and list them in files.json. A file the cache holds already (`cache_missing`: its entry and its bytes,
        not an entry alone, which a HEAD leaves) is skipped. A listed file that is missing, empty or a symlink stays
        missing. When none is, the raw row becomes `ready` and just used (best effort): these files exist nowhere
        else, and the keeper's hold rule spares them while the record waits for its stage slot."""
        urls = self._binding_urls(round_id, record)
        cache, known = self._cache_dir(record), read_manifest(self._cache_dir(record))
        wanted = drop_names(urls)
        _, uncached = cache_missing(cache, known, [url for url, _name in wanted])
        placed, missing, entries = [], [], {}
        for url, name in wanted:
            if url not in uncached:
                continue
            path = cache / "incoming" / name
            try:
                info = os.lstat(path)
            except OSError:
                missing.append(name)
                continue
            if not os.path.isfile(path) or os.path.islink(path) or info.st_size == 0:
                missing.append(name)
                continue
            digest = hashlib.sha256()
            with open(path, "rb") as handle:
                for chunk in iter(lambda: handle.read(1 << 20), b""):
                    digest.update(chunk)
            validators = {"size": info.st_size, "sha256": digest.hexdigest()}
            os.replace(path, cache / cache_key(url, validators))
            entries[url] = {
                "validators": validators,
                "source": MANIFEST_SOURCE_MANUAL,
                "at": datetime.now(UTC).isoformat(),
            }
            placed.append(name)
        if entries:
            merge_manifest(cache, entries)
        if not missing:  # the row said waiting-drop: the files are in, and about to be used (best effort)
            await self.mark_asset("raw", record, {"state": "ready", "last_used": time.time()})
        return DropResult(not missing, placed, missing)

    @activity.defn(name="create_buffer")
    @mia_permanent_errors
    async def create_buffer(self, round_id: str, buffer_id: str) -> None:
        """`PUT buffers/<id>` from the round's plan and spec, pinned to the round's harness and plan.json; no event
        (the round's stage writes are its events: `STAGE_EVENTS`)."""
        spec, pins = self._spec(round_id), self._pins(round_id)
        plan_text = (self._round_dir(round_id) / "plan.json").read_text()
        plan = json.loads(plan_text)
        # the round's plan says the buffer's shape and tensorizer, never the configuration as it is now
        tensorizer = plan.get("tensorizer") or PLANE_TENSORIZER
        body = buffer_config(
            plan,
            spec,
            tensorizer=tensorizer,
            recipe=recipe_for(
                spec,
                tensorizer=tensorizer,
                harness_commit=pins.harness_commit,
                env_digest=pins.env_digest,
                axes=plan.get("axes") or "yx",
            ),
            plan_hash=plan_hash(plan_text),
        )
        await asyncio.to_thread(self.registry.request, "PUT", f"/buffers/{quote(buffer_id, safe='')}", json=body)

    @activity.defn(name="register_dataset")
    @mia_permanent_errors
    async def register_dataset(
        self, round_id: str, record: str, buffer_id: str, lock: list[str] | None = None
    ) -> RegisterResult:
        """`PUT volumes/<vol>` for every volume the stage job wrote for this record.

        `lock` ([kind, key, owner]) is the record's lock the round holds: the keeper takes it before it deletes a
        pyramid no buffer references, so the references are written under a lease this attempt has just
        renewed (an attempt is shorter than the lease). A lock that is gone or another owner's, before or after
        the writes, answers `lost`: the pyramid may have been evicted, and the round looks again."""
        locks = lock_dir(self.cfg)
        if lock and not await asyncio.to_thread(locks.heartbeat, *lock):
            return RegisterResult(lost=True)
        staged = self._staged_dir(round_id, record)
        report = _stage_json(staged)
        if not isinstance(report, dict):
            return RegisterResult(refused={record: "stage.json is missing, unreadable or not a JSON object"})
        result = RegisterResult(short=shortfall(report) + scales_read(report))
        bodies = volume_bodies(
            self._row(round_id, record),
            staged,
            self._spec(round_id),
            report=report,
            refused=result.refused,
            artifact=staged.name,
            planes=plane_round(self._pins(round_id).stage_version),  # the pin says how the volumes were split
        )
        for volume_id, body in bodies:
            path = f"/buffers/{quote(buffer_id, safe='')}/volumes/{quote(volume_id, safe='')}"
            try:
                await asyncio.to_thread(self.registry.request, "PUT", path, json=body)
            except RegistryError as error:
                if error.status is None or error.status == 401 or error.status >= 500:
                    raise  # buffer-api down, our token refused, or its own fault: retry, never refuse the volume
                result.refused[volume_id] = text(error.message, 500)
            else:
                result.registered.append(volume_id)
        if lock and not await asyncio.to_thread(locks.heartbeat, *lock):
            result.lost = True
        return result

    def _put_board_row(
        self,
        buffer: str,
        record: str,
        status: str,
        reason: str | None,
        job: str | None,
        at: float | None,
        host: str = "",
    ) -> None:
        """Put one row on the buffer's status board. `job`: the workspace of the dataset's last job; the row
        names its record's address, if it left one. `host`: the host the dataset waits for. `reason` None: the
        writer holds the status alone, and a row that has it keeps its reason, its job and its host. A write
        buffer-api refuses is logged and dropped; one that does not reach it is raised, so Temporal runs the
        activity again, which keeps its scheduled time."""
        where = self.cfg.paths.address(job) if job else None
        if where and not self.cfg.paths.record_file(where).is_file():
            where = None
        try:
            self.registry.put_buffer_dataset(buffer, record, status, reason, where, at, host)
        except RegistryError as error:
            if error.status is None or error.status >= 500:
                raise
            log.warning("board %s %s: registry write skipped: %s", buffer, record, error)

    @activity.defn(name="mark_dataset")
    @mia_permanent_errors
    async def mark_dataset(
        self, buffer: str, record: str, status: str, reason: str = "", job: str | None = None
    ) -> None:
        """Put the dataset's row on the buffer's status board (`_put_board_row`). The row carries the time the
        workflow scheduled this write: a run's board writes are activities of their own and start in any order,
        and the board keeps the row scheduled last."""
        at = activity.info().scheduled_time.timestamp() if activity.in_activity() else None
        await asyncio.to_thread(self._put_board_row, buffer, record, status, reason, job, at)

    @activity.defn(name="mark_board")
    @mia_permanent_errors
    async def mark_board(self, buffer: str, rows: list[list[str | None]]) -> None:
        """Put every row of the buffer's status board as the workflow holds it: (record, status, reason, job)
        each; a row with no reason (None) is a status the board's own reason and job stay with. The rows carry
        the instant before the time the workflow scheduled this write, so a row's own write
        scheduled at that time, which the workflow decided with or after the board, is the one kept."""
        at = math.nextafter(activity.info().scheduled_time.timestamp(), 0) if activity.in_activity() else None

        def put() -> None:
            for record, status, reason, job in rows:
                self._put_board_row(buffer, str(record), str(status), reason, job, at)

        await asyncio.to_thread(put)

    @activity.defn(name="mark_positions")
    @mia_permanent_errors
    async def mark_positions(self, issue: int, round_id: str, buffer: str, rows: list[BoardRows]) -> None:
        """`mark_board` for a round that names its datasets by position: each of `rows` says a status, and a
        reason or none, of the datasets at its positions; a row that links a job links the record's stage job
        of the rebuild it names."""
        pool = self._pool(round_id).pool
        named: list[list[str | None]] = []
        for group in rows:
            for at in group.positions:
                record = pool[at].record
                job = None
                if group.rebuild >= 0:
                    job = str(self._stage_workspace(issue, round_id, record, group.rebuild, group.attempt))
                named.append([record, group.status, group.reason, job])
        await self.mark_board(buffer, named)

    # --- a round's steps: one activity per step of a dataset (spec buffer-round-history §5.2) ----------

    async def _board(
        self, buffer: str, record: str, status: str, reason: str = "", job: str | None = None, host: str = ""
    ) -> None:
        """Put the dataset's row on the buffer's board, decided now. `host`: the host it waits for."""
        await asyncio.to_thread(self._put_board_row, buffer, record, status, reason, job, None, host)

    async def _dataset_failed(self, stage: StageOf, reason: str, workspace: str = "") -> str:
        """Say that the dataset failed: its board row and its entry, which links the record of the job run in
        `workspace`. Returns the reason as it was written."""
        reason = _cut(reason)
        await self._board(stage.buffer_id, stage.record, "failed", reason, workspace or None)
        marker = failed_marker(stage.round_id, stage.record, stage.attempt)
        await self.comment(
            stage.issue, f"`{stage.record}` failed: {reason}", marker, [workspace] if workspace else None
        )
        return reason

    async def _stage_failed(self, stage: StageOf, staged: StageResult, why: str, workspace: str) -> Finished:
        """A stage job ran and failed. In a round whose datasets retry, a job that ended on a request its host
        never served is followed by another attempt: the dataset is `waiting-retry`, its row says how often
        it was tried, what ended this attempt and when the next is due, and the attempt has an entry of its
        own that links its job. Any other failure fails the dataset. The time on the row is this worker's:
        the round computes the one the waiting list goes by from its own clock."""
        if not (stage.retries and staged.unserved):
            return Finished("failed", await self._dataset_failed(stage, why, workspace))
        host, outcome = staged.unserved
        tried = stage.attempt + 1
        due = clock(time.time() + retry_minutes(tried) * 60)
        reason = _cut(GAVE_UP.format(tried=tried, host=host, outcome=outcome, next=tried + 1, due=due))
        await self._board(stage.buffer_id, stage.record, "waiting-retry", reason, workspace, host)
        await self.comment(
            stage.issue,
            f"`{stage.record}`: attempt {tried} failed: {_cut(why)}\n\n"
            f"`{host}` did not serve a request ({outcome}). The dataset is staged again: attempt {tried + 1} is "
            f"due {due}.",
            f"dataset {stage.round_id} {stage.record} attempt {stage.attempt}",
            [workspace],
        )
        return Finished("waiting-retry", reason)

    @activity.defn(name="read_bindings")
    @mia_permanent_errors
    @heartbeats
    async def read_bindings(
        self,
        issue: int,
        round_id: str,
        buffer_id: str,
        records: list[str],
        rebuild: bool = False,
        attempts: dict[str, int] | None = None,
    ) -> list[Bound]:
        """Read each dataset's binding (`read_binding`) and say what the round does with it next (`Bound`). A
        dataset that cannot be staged is `failed` here, and one whose files a person drops is asked for them:
        both with their board row and their entry. `rebuild`: the datasets' pyramids went missing, so each is
        staged again, from the raw cache where a person dropped its files. `attempts`: the datasets of these
        that have attempts behind them, each with their number: its failure's entry names it."""
        found = []
        for record in records:
            stage = StageOf(issue, round_id, buffer_id, "", record, attempt=(attempts or {}).get(record, 0))
            try:
                binding = await self.read_binding(round_id, record)
            except Exception as error:
                if not _permanent(error):
                    raise
                found.append(Bound(record, "failed", reason=await self._dataset_failed(stage, str(error))))
                continue
            if not binding.found:
                found.append(Bound(record, "failed", reason=await self._dataset_failed(stage, NOT_PREPARED)))
            elif binding.refused:
                why = REFUSED_ARTIFACT.format(artifact=binding.artifact, why=binding.refused)
                found.append(Bound(record, "failed", binding.artifact, await self._dataset_failed(stage, why)))
            elif rebuild:
                found.append(Bound(record, "stage", binding.artifact))
            elif binding.staged:
                found.append(Bound(record, "reuse", binding.artifact))
            elif binding.manual:
                await self.mark_asset("raw", record, {"state": "waiting-drop"})
                await self.comment_drop(issue, round_id, record, [])
                await self._board(buffer_id, record, "waiting-drop")
                found.append(Bound(record, "drop", binding.artifact))
            else:
                found.append(Bound(record, "stage", binding.artifact))
        for bound in found:  # the row and the entry have the words: a page answers the first of them
            bound.reason = bound.reason[:SAID]
        return found

    async def _register_staged(
        self, stage: StageOf, staged: StageResult, note: str, workspace: str, lock: list[str]
    ) -> Finished:
        """Register a staged pyramid's volumes with the round's buffer under the record's lock and say so: the
        board row and the entry. A failed stage or a refusal of every volume fails the dataset. `lost`: the
        lock was not the round's, and nothing is said."""
        if not staged.ok:
            why = "; ".join(staged.errors) or "no errors reported"
            if staged.host_not_allowed:
                why += f" (host not allowed: {staged.host_not_allowed})"
            return await self._stage_failed(stage, staged, f"stage failed: {why}", workspace)
        registered = await self.register_dataset(stage.round_id, stage.record, stage.buffer_id, lock)
        if registered.lost:
            return Finished("lost", LOCK_LAPSED)
        if not registered.registered:
            refused = "; ".join(f"{volume}: {why}" for volume, why in registered.refused.items())
            why = f"buffer-api refused every volume: {refused or 'none staged'}"
            return Finished("failed", await self._dataset_failed(stage, why, workspace))
        volumes = len(registered.registered)
        await self._board(stage.buffer_id, stage.record, "servable", "", workspace or None)
        await self.comment(
            stage.issue,
            f"`{stage.record}` is servable: {volumes} volume(s) registered with buffer `{stage.buffer_id}`."
            f"{note}{registered.short}",
            f"dataset {stage.round_id} {stage.record} servable",
            [workspace] if workspace else None,
        )
        return Finished("servable", volumes=volumes)

    @activity.defn(name="reuse_stages")
    @mia_permanent_errors
    @heartbeats
    async def reuse_stages(
        self,
        issue: int,
        round_id: str,
        buffer_id: str,
        records: list[str],
        rebuilds: dict[str, int] | None = None,
        attempts: dict[str, int] | None = None,
    ) -> list[Reused]:
        """Register the pyramid each dataset has on disk, with no job: under the record's lock, which the keeper
        takes before it evicts one, the binding is read again and the volumes are registered (`Reused`). A
        pyramid that is no longer there is `gone`, and a dataset whose lock another owner holds is `held`, with
        its board row. `rebuilds`: the datasets of these whose pyramid went missing and is back, each with the
        number of its rebuild; `attempts`: those that have attempts behind them, each with their number."""
        locks, out = lock_dir(self.cfg), []
        for record in records:
            rebuild, attempt = (rebuilds or {}).get(record, 0), (attempts or {}).get(record, 0)
            stage = StageOf(issue, round_id, buffer_id, "", record, rebuild, attempt=attempt)
            owner = lock_owner(round_id, record)
            taken, holder = await asyncio.to_thread(take_or_holder, locks, "raw", record, owner, LOCK_TTL_S)
            if not taken:
                reason = LOCK_HELD.format(holder=holder)
                await self._board(buffer_id, record, "waiting-lock", reason)
                out.append(Reused(record, "held", reason))
                continue
            try:
                out.append(await self._reuse(stage, ["raw", record, owner]))
            except Exception as error:
                if not _permanent(error):
                    raise
                out.append(Reused(record, "failed", await self._dataset_failed(stage, str(error))))
            finally:
                await asyncio.to_thread(release_or_log, locks, "raw", record, owner)
        return out

    async def _reuse(self, stage: StageOf, lock: list[str]) -> Reused:
        """With the record's lock in hand: register the pyramid on disk, if the binding as it is now still has
        one there."""
        round_id, record = stage.round_id, stage.record
        binding = await self.read_binding(round_id, record)
        if not binding.found:
            return Reused(record, "failed", await self._dataset_failed(stage, NOT_PREPARED))
        if binding.refused:
            why = REFUSED_ARTIFACT.format(artifact=binding.artifact, why=binding.refused)
            return Reused(record, "failed", await self._dataset_failed(stage, why))
        if not await self._on_disk(stage, binding):
            return Reused(record, "gone")
        staged = await self.read_stage(round_id, record, stage.rebuild, on_disk=True)
        done = await self._register_staged(stage, staged, BACK_ON_DISK if stage.rebuild else REUSED, "", lock)
        if done.status == "lost":
            await self._board(stage.buffer_id, record, "waiting-lock", done.reason)
            return Reused(record, "held", done.reason)
        return Reused(record, done.status, done.reason, done.volumes)

    async def _on_disk(self, stage: StageOf, binding: BindingInfo) -> bool:
        """Whether the dataset's pyramid can be registered as it is: the registry holds the binding's, or, for
        a rebuild, the buffer's volumes of the record are on disk again."""
        if not stage.rebuild:
            return binding.staged
        return stage.record not in await self.missing_records(stage.buffer_id)

    @activity.defn(name="open_turns")
    @mia_permanent_errors
    async def open_turns(
        self,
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
        """Write the round's waiting list `name` to the ledger under `generation`, or say what changed in it:
        the datasets that `joined` (`whole`: these are the list) and the reservations that `left`. A dataset
        waits with the hosts its binding's job is given, as they were last read, and the address its job's
        record will have; one whose job gave up on a host waits with the time of its next attempt (`Waiter`).
        `closed` ends the list: the ledger gives back every reservation it gave whose job was never started."""
        entries = []
        for waiter in joined:
            hosts_file = self._hosts_path(round_id, waiter.record)
            if not hosts_file.is_file():
                raise ValueError(f"{waiter.record}: its binding was not read in round {round_id}")
            workspace = self._stage_workspace(issue, round_id, waiter.record, waiter.rebuild, waiter.attempt)
            key = turn_key(issue, round_id, waiter.record, waiter.rebuild, waiter.tries, waiter.attempt)
            entries.append(
                {
                    "reservation": key,
                    "kind": "stage",
                    "hosts": self._slot_hosts(json.loads(hosts_file.read_text())),
                    "weight": waiter.weight,
                    "record": self.cfg.paths.address(str(workspace)) or "",
                    "dataset": waiter.record,
                    # of a dataset that is staged again: its attempt, and the time before which it asks for nothing
                    **({"attempt": waiter.attempt, "due": float(waiter.due)} if waiter.attempt else {}),
                }
            )
        write = functools.partial(self.registry.open_turns, root, name, generation, entries, left or [], whole, closed)
        answer = await asyncio.to_thread(write)
        return TurnList(bool(answer["stale"]), len(answer["released"]))

    @activity.defn(name="await_turn")
    @mia_permanent_errors
    async def await_turn(
        self,
        root: str,
        name: str,
        generation: int,
        round_id: str,
        buffer_id: str,
        outside: dict[str, str] | None = None,
        known: list[str] | None = None,
        parks: bool = False,
    ) -> Turns:
        """Wait until a dataset of the round's waiting list may start, asking buffer-api for the round's turn
        every TURN_POLL_S. A dataset whose lock another owner holds, or whose stage the raw cache's quota
        keeps, is not asked for: it could not start whatever is free. The board row of each dataset that waits
        says what it waits for, written when that changes.

        It returns when a reservation is open that the round does not know of (`known`: the datasets it holds
        as started), when one has closed or is refused, and when a wait is of another kind than the round
        holds it to be (`outside`: the status of each dataset it does not hold to wait for a slot), which it
        says at its first ask and then once it has run TURN_NEWS_S. An ask the ledger calls
        stale ends it: a newer generation of the list is open, or the list is closed. It says that it is alive
        after each ask and each row it writes.

        `parks`: the round's datasets retry. A dataset that a host which rests keeps waiting is then
        `waiting-host`, and its row says the host and since when its jobs give up, never the time of the
        host's next job: a host's rows are written when it starts to rest and when it takes jobs again. A
        dataset whose next attempt is not due is asked for nothing and keeps the row its failed attempt
        wrote."""
        outside, held = outside or {}, set(known or [])
        caps, locks, registry = self.cfg.autonomy.caps(), lock_dir(self.cfg), self.registry
        began, asks, quota = time.monotonic(), 0, QuotaCheck(True)
        on_board = {
            row["record"]: row["status"] for row in await asyncio.to_thread(registry.buffer_datasets, buffer_id)
        }
        said: dict[str, tuple[str, str]] = {}  # dataset → (status, what it waits for) as this activity wrote its row
        look = await asyncio.to_thread(registry.turn, root, name, generation, caps, (), False)
        while True:
            if look["stale"]:
                return Turns(stale=True)
            waiting = {
                key: job for key, job in look["jobs"].items() if job["state"] == "waiting" and not job.get("due")
            }
            if asks % QUOTA_POLLS == 0 and any(job["online"] for job in waiting.values()):
                quota = await self.check_quota(round_id, "")
            kinds: dict[str, tuple[str, str, str]] = {}  # dataset → (status, reason, what it waits for)
            skip = []
            for key, job in waiting.items():
                record = job["dataset"]
                holder = await asyncio.to_thread(locks.holder, "raw", record)
                if holder and not holder.stale and holder.owner != lock_owner(round_id, record):
                    kinds[record] = ("waiting-lock", LOCK_HELD.format(holder=holder.owner), holder.owner)
                elif job["online"] and not quota.ok:
                    kinds[record] = ("blocked", OVER_QUOTA_BY.format(over_by=quota.over_by), "")
                else:
                    continue
                skip.append(key)
            look = await asyncio.to_thread(registry.turn, root, name, generation, caps, skip)
            _beat()
            if look["stale"]:
                return Turns(stale=True)
            turns = Turns()
            rests = (look.get("rests") or {}) if parks else {}
            for job in look["jobs"].values():
                record, state = job["dataset"], job["state"]
                if state == "open" and record not in held:
                    turns.open.append(record)
                elif state == "closed" and record not in held:  # one the round starts hears it from its start
                    turns.closed.append(record)
                elif state == "refused":
                    turns.refused[record] = _cut(job["reason"])
                elif state == "waiting" and job.get("due"):
                    if outside.get(record, "waiting-slot") != "waiting-retry":
                        turns.waits[record] = ["waiting-retry", ""]
                elif state == "waiting" and record not in kinds:
                    host = job["host"]
                    if host and host in rests:
                        since = clock(float(rests[host].get("since") or 0.0))
                        kinds[record] = ("waiting-host", HOST_RESTS.format(host=host, since=since), host)
                        continue
                    reason = NO_HOST_SLOT.format(host=host) if host else job["reason"] or NO_JOB_SLOT
                    kinds[record] = ("waiting-slot", reason, host)
            for record, (status, reason, what) in kinds.items():
                if said.get(record, (on_board.get(record), what)) != (status, what):
                    host = what if status in ("waiting-host", "waiting-slot") else ""
                    await self._board(buffer_id, record, status, reason, host=host)
                    _beat()
                said[record] = (status, what)
                if outside.get(record, "waiting-slot") != status:
                    turns.waits[record] = [status, reason]
            news = turns.waits and (asks == 0 or time.monotonic() - began >= TURN_NEWS_S)
            if turns.open or turns.closed or turns.refused or news or not look["jobs"]:
                return turns
            asks += 1
            await asyncio.sleep(TURN_POLL_S)

    @activity.defn(name="write_turns")
    @mia_permanent_errors
    async def write_turns(
        self,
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
        """`open_turns` for a round that names its datasets by position: each of `joined` and `left` is a
        dataset's position, its try and its rebuild, and for a dataset that is staged again its attempt and,
        where it joins, the time of that attempt (`Waiter.due`). The names, the weights and the reservations
        are made here from the round's plan, and the list is written in the one request `open_turns` makes: a
        list written in pieces would lose the mark of a reservation that was given."""
        pool = self._pool(round_id).pool
        waiters = [
            Waiter(pool[at].record, pool[at].weight, tries, rebuild, *more) for at, tries, rebuild, *more in joined
        ]
        gone = [
            turn_key(issue, round_id, pool[at].record, rebuild, tries, *more[:1])
            for at, tries, rebuild, *more in left or []
        ]
        return await self.open_turns(root, name, generation, issue, round_id, waiters, gone, whole, closed)

    @activity.defn(name="await_turns")
    @mia_permanent_errors
    async def await_turns(
        self,
        root: str,
        name: str,
        generation: int,
        round_id: str,
        buffer_id: str,
        outside: dict[str, list[int]] | None = None,
        known: list[int] | None = None,
        parks: bool = False,
    ) -> TurnsAt:
        """`await_turn` for a round that names its datasets by position: `outside` has the positions the round
        holds in each status that is not a wait for a slot, `known` those it holds as started, and the answer
        names positions (`TurnsAt`)."""
        stored = self._pool(round_id)
        named = {stored.pool[at].record: status for status, places in (outside or {}).items() for at in places}
        held = [stored.pool[at].record for at in known or []]
        turns = await self.await_turn(root, name, generation, round_id, buffer_id, named, held, parks)
        place = stored.places
        answer = TurnsAt([place[r] for r in turns.open], [place[r] for r in turns.closed], stale=turns.stale)
        for record, reason in turns.refused.items():
            if reason in answer.refused or len(answer.refused) < NAMED:  # the next wait answers the others
                answer.refused.setdefault(reason, []).append(place[record])
        for record, (status, _) in turns.waits.items():
            answer.waits.setdefault(status, []).append(place[record])
        return answer

    async def _started(self, stage: StageOf, root: str, job_id: str, workspace: str) -> Started:
        """The dataset's job runs: its reservation is the waiting list's no longer, and its row says `staging`."""
        key = turn_key(stage.issue, stage.round_id, stage.record, stage.rebuild, stage.tries, stage.attempt)
        await asyncio.to_thread(self.registry.turn_started, root, stage.turns, key)
        await self._board(stage.buffer_id, stage.record, "staging")
        return Started(job_id, workspace)

    @activity.defn(name="start_stage")
    @mia_permanent_errors
    @heartbeats
    async def start_stage(self, stage: StageOf) -> Started:
        """Start the stage job of a dataset that holds its reservation, at most once (`Started`).

        A job under the dataset's key is answered before anything is checked: a start that submitted and lost
        its answer never gives back the reservation of a job that runs. Then the reservation, which must be
        open; the operator's pause; the record's lock; the binding, read under the lock, whose pyramid another
        owner may have staged meanwhile; the raw cache's quota. Kept by one of them, the dataset holds nothing
        afterwards: the lock is released and the reservation given back as never used. Else the workspace is
        written and the job submitted, under the lock, which the wait for the job renews. A start that fails
        for good holds the lock and the reservation: `finish_stage` ends it."""
        if self.jobs is None:
            raise RuntimeError("no job runner: start_stage runs only inside the worker")
        issue, round_id, record, rebuild = stage.issue, stage.round_id, stage.record, stage.rebuild
        root, key = self._pins(round_id).root, job_key(issue, round_id, record, rebuild, stage.attempt)
        reservation = turn_key(issue, round_id, record, rebuild, stage.tries, stage.attempt)
        workspace = str(self._stage_workspace(issue, round_id, record, rebuild, stage.attempt))
        found = await asyncio.to_thread(self.jobs.find, key, workspace)
        if found and found[1]:
            return await self._started(stage, root, found[0], workspace)
        if found:  # it runs, and no id file says so: the submit below records it, and nothing may keep it
            binding = await self.read_binding(round_id, record)
        else:
            if await asyncio.to_thread(self.registry.reservation, root, reservation) != "open":
                return Started(kept="gone")
            kept = await self._may_start(stage)
            if isinstance(kept, Started):
                await asyncio.to_thread(self.registry.release, root, reservation)
                return kept
            binding = kept
            await self.prepare_stage(issue, round_id, record, rebuild, stage.attempt)
        online = not binding.manual  # files a person dropped are read from the cache alone, and add nothing to it
        hosts = list(binding.hosts) if online else []
        args = StageJobArgs(
            workspace,
            round_id,
            self._pins(round_id),
            record,
            hosts,
            [],
            0,
            cache_writable=online,
            rebuild=rebuild,
            blocks=await asyncio.to_thread(self._blocks, issue, round_id, record),
            attempt=stage.attempt,
        )
        # ponytail: between the take of the lock and the first poll of the wait for the job nothing renews it
        # (a submit that is retried for longer than the lease loses it); a renewal in submit is the upgrade
        job_id = await self.submit(key, args)
        return await self._started(stage, root, job_id, workspace)

    async def _may_start(self, stage: StageOf) -> Started | BindingInfo:
        """Whether the dataset's job may be submitted now: its binding, with the record's lock in hand, or
        what keeps it, with the lock released."""
        record, locks, owner = stage.record, lock_dir(self.cfg), lock_owner(stage.round_id, stage.record)
        if await self.paused():
            return Started(kept="paused", reason=PAUSED)
        taken, holder = await asyncio.to_thread(take_or_holder, locks, "raw", record, owner, LOCK_TTL_S)
        if not taken:
            return Started(kept="lock", reason=LOCK_HELD.format(holder=holder))
        try:
            found = await self._startable(stage)
        except BaseException:
            await asyncio.to_thread(release_or_log, locks, "raw", record, owner)
            raise
        if isinstance(found, Started):
            await asyncio.to_thread(release_or_log, locks, "raw", record, owner)
        return found

    async def _startable(self, stage: StageOf) -> Started | BindingInfo:
        """Under the record's lock: the dataset's binding as it is now, or what keeps its job from starting.
        An attempt after the first stages the binding its round read: a dataset that was bound again while it
        waited fails, and the round's copy of the binding stays the one its jobs ran with."""
        round_id, record = stage.round_id, stage.record
        # the hosts the reservation holds a slot on, as the ledger has them: the hosts the round last read are
        # written anew by the read below, and an attempt that runs again would compare the binding with itself
        reservation = turn_key(stage.issue, round_id, record, stage.rebuild, stage.tries, stage.attempt)
        held = set(await asyncio.to_thread(self.registry.held_hosts, self._pins(round_id).root, reservation))
        copy = self._binding_path(round_id, record)
        read = copy.read_bytes() if stage.attempt and copy.is_file() else None
        binding = await self.read_binding(round_id, record)
        if not binding.found:
            return Started(kept="failed", reason=await self._dataset_failed(stage, NOT_PREPARED))
        if read is not None and copy.read_bytes() != read:
            copy.write_bytes(read)
            return Started(kept="failed", reason=await self._dataset_failed(stage, REBOUND))
        if binding.refused:
            why = REFUSED_ARTIFACT.format(artifact=binding.artifact, why=binding.refused)
            return Started(kept="failed", reason=await self._dataset_failed(stage, why))
        if await self._on_disk(stage, binding):
            return Started(kept="reuse")
        online = not binding.manual
        if not online and stage.rebuild and not await self.raw_ready(round_id, record):
            # dropped files exist nowhere else: gone from the cache, they cannot be staged
            return Started(kept="failed", reason=await self._dataset_failed(stage, RAW_GONE), why="raw-gone")
        if online and set(self._slot_hosts(binding.hosts)) - held:
            return Started(kept="hosts")  # the reservation holds no slot on a host the job would be given
        if online and not (quota := await self.check_quota(round_id, record)).ok:
            return Started(kept="quota", reason=OVER_QUOTA_BY.format(over_by=quota.over_by))
        return binding

    @activity.defn(name="finish_stage")
    @mia_permanent_errors
    @heartbeats
    async def finish_stage(
        self,
        stage: StageOf,
        job_id: str = "",
        state: str = "",
        exit_code: int | None = None,
        error: str = "",
        silent: bool = False,
    ) -> Finished:
        """End a dataset's stage (`Finished`): read the report of the job that ended, close the reservation with
        what the job asked its hosts for (what it read from blocks an earlier attempt kept is not charged to
        the root again), register the volumes under the record's lock, release the lock, and write
        the board row and the entry. `error`: the start or the wait for the job failed with it, and the
        dataset fails; a job that still runs under the dataset's key is killed first, and a reservation no
        job used is given back. `silent`: the round has said why itself (it was cancelled, or the dataset
        abandoned), so no row and no entry is written. A job that ran and gave up on a host is followed by
        another attempt where the round's datasets retry (`_stage_failed`)."""
        issue, round_id, record, rebuild = stage.issue, stage.round_id, stage.record, stage.rebuild
        root, locks = self._pins(round_id).root, lock_dir(self.cfg)
        key, reservation = (
            job_key(issue, round_id, record, rebuild, stage.attempt),
            turn_key(issue, round_id, record, rebuild, stage.tries, stage.attempt),
        )
        workspace, lock = (
            str(self._stage_workspace(issue, round_id, record, rebuild, stage.attempt)),
            ["raw", record, lock_owner(round_id, record)],
        )
        if error and self.jobs is not None:  # no job of a dataset that failed runs on
            found = None if job_id else await asyncio.to_thread(self.jobs.find, key, workspace)
            job_id = job_id or (found[0] if found else "")
            if job_id:
                await asyncio.to_thread(self.jobs.client.kill, [job_id])
        if not job_id:
            await asyncio.to_thread(self.registry.release, root, reservation)
            await asyncio.to_thread(release_or_log, locks, *lock)
            why = error or "no job was started"
            return Finished("failed", why if silent else await self._dataset_failed(stage, why))
        read = state in ("DONE", "EXIT") and not error
        staged = await self.read_stage(round_id, record, rebuild, stage.attempt) if read else None
        await self.settle(root, reservation, None, staged.bytes_fetched - staged.bytes_kept if staged else 0)
        if error:
            done = Finished("failed", error if silent else await self._dataset_failed(stage, error, workspace))
        elif staged is None:
            why = f"stage job {job_id} ended in state {state}"
            done = Finished("failed", await self._dataset_failed(stage, why, workspace))
        elif state == "EXIT" and exit_code not in (0, None):  # the harness's reasons are in stage.json
            errors = "; ".join(staged.errors) or "no errors in stage.json"
            why = f"stage job {job_id} exited with code {exit_code}: {errors}"
            done = await self._stage_failed(stage, staged, why, workspace)
        else:
            done = await self._register_staged(stage, staged, "", workspace, lock)
        await asyncio.to_thread(release_or_log, locks, *lock)
        return done

    @activity.defn(name="missing_records")
    @mia_permanent_errors
    async def missing_records(self, buffer_id: str) -> list[str]:
        """The records of the buffer's volumes whose path is gone from disk now (buffer-api stats each one)."""
        missing = (await asyncio.to_thread(self.registry.status, buffer_id))["missing"]
        return sorted({str(volume).split("/", 1)[0] for volume in missing})

    @activity.defn(name="missing_places")
    @mia_permanent_errors
    async def missing_places(self, round_id: str, buffer_id: str) -> list[int]:
        """`missing_records` by position: where the datasets whose volumes are gone from disk now are in the
        round's pool."""
        places = self._pool(round_id).places
        return sorted(places[record] for record in await self.missing_records(buffer_id) if record in places)

    @activity.defn(name="staged_summary")
    @mia_permanent_errors
    async def staged_summary(self, buffer_id: str, reasons: bool = False) -> StagedSummary:
        """What the staged comment needs from buffer-api (spec §15): servable volumes per split from the buffer's
        row and the bytes of the staged assets it references; an unknown buffer gives the empty summary. With
        `reasons`, also what the board says of each dataset that is not servable: the round's rows hold no
        text."""
        registry = self.registry
        rows = [row for row in await asyncio.to_thread(registry.buffers) if row.get("id") == buffer_id]
        servable = {str(k): int(v) for k, v in ((rows[0].get("servable") or {}) if rows else {}).items()}
        assets = (await asyncio.to_thread(registry.assets, "staged")).get("assets") or []
        total = 0
        for asset in assets:
            size = (asset.get("data") or {}).get("bytes")
            if buffer_id in (asset.get("refs") or []) and isinstance(size, int) and not isinstance(size, bool):
                total += size
        summary = StagedSummary(servable=servable, bytes=total)
        room = COMMENT_LIMIT  # more than the gate's entry shows
        for row in await asyncio.to_thread(registry.buffer_datasets, buffer_id) if reasons else []:
            reason = (row.get("reason") or "")[:300]
            taken = len(reason) + len(row["record"])
            if reason and row["status"] != "servable" and (room := room - taken) >= 0:
                summary.reasons[row["record"]] = [row["status"], reason]
        return summary

    @activity.defn(name="buffer_event")
    @mia_permanent_errors
    async def buffer_event(self, buffer_id: str, kind: str, detail: str = "") -> None:
        """Append a lifecycle event to a buffer, best effort: to one that is not the round's own (a superseded
        one), and in a run without `serving-state` the `approved` of the round's own."""
        registry = self.registry
        await asyncio.to_thread(
            best_effort,
            lambda: registry.event(buffer_id, kind, issue=_issue_of(buffer_id), event_id=None, detail=detail[:200]),
            f"{kind} event of {buffer_id}",
            log,
        )

    @activity.defn(name="live_buffers")
    @mia_permanent_errors
    async def live_buffers(self, issue: int, states: list[str] | None = None) -> list[str]:
        """The versions of a buffer that are still registered: the ids of the registry's buffers that are rounds
        of `issue` and whose latest event is not `retired`. What a person's retire releases (spec retire-anywhere
        §3.3): read from the registry, so a run that began with the retire finds what earlier runs registered.
        With `states`, only the versions in one of them: what a round that holds no version finds left at
        `sourcing` or `staged` by a run that is gone."""
        buffers = await asyncio.to_thread(self.registry.buffers)
        return sorted(
            buffer["id"]
            for buffer in buffers
            if ROUND_RE.fullmatch(buffer["id"])
            and buffer["id"].startswith("i")
            and _issue_of(buffer["id"]) == issue
            and (state := (buffer.get("latest_event") or {}).get("kind")) != "retired"
            and (states is None or state in states)
        )

    @activity.defn(name="retire_buffer")
    @mia_permanent_errors
    async def retire_buffer(self, round_id: str, buffer_id: str) -> dict:
        """Release the buffer's references and archive its draws ({refs, draws, archive}), then write its `retired`
        event (best effort; buffer-api then refuses its consumers). A round that ended before sourcing was never
        registered (its events precede its config): nothing to release, the event alone. A failed retire raises,
        so the workflow retries. `round_id` is recorded in histories and not read."""
        registry = self.registry
        try:
            retired = await asyncio.to_thread(registry.retire, buffer_id)
            detail = f"archive {retired.get('archive') or 'none'}"
        except RegistryError as error:
            if error.status != 404:
                raise
            retired, detail = {"refs": 0, "draws": 0, "archive": None}, "never registered"
        await asyncio.to_thread(
            best_effort,
            lambda: registry.event(buffer_id, "retired", issue=_issue_of(buffer_id), event_id=None, detail=detail),
            f"retired event of {buffer_id}",
            log,
        )
        return retired

    # --- the cache keeper ----------------------------------------------------------------------

    @activity.defn(name="keep")
    async def keep(self, dry_run: bool = False) -> KeeperReport:
        """One pass of the cache keeper (rules in keeper.py), each step best effort, a failure an `errors` entry:
        sync datasets and assets; signal the workflows of serving and staged buffers (degraded, revoked, retire);
        the catalog when `keeper.catalog_sync_hours` have passed; rows building under an ended job reset;
        `.building-*` directories and empty raw directories older than `quota.hold_hours` removed; free assets
        evicted per kind until under quota, and the report says by how much a kind stays over; the copies jobs
        read that none was given for COPY_DAYS removed; the blocks stage jobs kept for a next attempt removed
        once their version is retired or no job was given them for BLOCK_DAYS. With `dry_run` the resets,
        removals and evictions are only reported. The catalog sync runs last, so a slow one never
        holds up an eviction; a background task heartbeats through any single long step."""
        report, registry, quota, now = KeeperReport(), self.registry, self.cfg.quota, time.time()
        roots = (self.cfg.paths.raw_root, self.cfg.paths.staged_root)
        hold_s = quota.hold_hours * 3600
        current = ["start"]  # the step under way, the heartbeat's detail

        async def keepalive() -> None:
            while True:
                await asyncio.sleep(KEEPER_HEARTBEAT_S)
                _keeper_beat(current[0])

        async def step(name: str, work: Awaitable[Any]) -> Any:
            current[0] = name
            _keeper_beat(name)
            try:
                return await work
            except Exception as error:  # every step is best effort; the next pass tries again
                log.warning("keeper: %s failed: %s", name, error)
                report.errors.append(text(f"{name}: {error}", 500))
                return None

        beating = asyncio.create_task(keepalive())
        try:
            await step("sync datasets", asyncio.to_thread(registry.sync_datasets))
            synced = await step("sync assets", asyncio.to_thread(registry.sync_assets)) or {}
            report.scanned, report.missing, report.new = (
                int(synced.get(name) or 0) for name in ("scanned", "missing", "new")
            )
            await step("buffers", self._keeper_buffers(report, now, dry_run))
            await step("stale builds", self._keeper_stale(report, dry_run))
            for path in synced.get("building") or []:
                await step("building", self._keeper_building(report, Path(path), roots, hold_s, now, dry_run))
            for path in synced.get("empty") or []:
                await step("empty", self._keeper_empty(report, Path(path), roots, hold_s, now, dry_run))
            for kind in ("staged", "raw"):
                await step(f"evict {kind}", self._keeper_evict(report, kind, roots, hold_s, now, dry_run))
            await step("copies", self._keeper_copies(report, now, dry_run))
            await step("blocks", self._keeper_blocks(report, now, dry_run))
            await step("catalog sync", self._keeper_catalog(report, now))
        finally:
            beating.cancel()
        report_body = {**dataclasses.asdict(report), "dry_run": dry_run}  # the page shows the last pass
        await asyncio.to_thread(best_effort, lambda: registry.put_keeper(report_body), "keeper report", log)
        return report

    @activity.defn(name="sweep")
    async def sweep(self) -> dict:
        """One pass of the repair agent (`mia_buffers.sweep`): its report, which the page shows."""
        from .sweep import run_sweep

        return await run_sweep(self)

    async def _keeper_copies(self, report: KeeperReport, now: float, dry_run: bool) -> None:
        """Remove the copies that jobs read (snippets, snippet catalogs, harness, catalog) which nothing was given
        for COPY_DAYS: whatever needs one again makes it (`mia_data.jobspec.kept`). A copy's time says when it was
        last given out only since uses are noted, so the first pass writes down when that was and no pass removes
        a copy until COPY_DAYS later. One copy at a time and none started after COPY_PASS_S, so the rest goes with
        the next passes; a copy that fails is an error entry, and the next is still tried."""
        started, mark = time.monotonic(), self.cfg.paths.state("keeper") / "copies-noted-since"
        try:
            noted_since = float(mark.read_text())
        except (OSError, ValueError):
            if not dry_run:
                write_atomic(mark, str(int(now)))
            return
        if now - noted_since < COPY_DAYS * 86400:
            return
        if not dry_run:
            for failed in await asyncio.to_thread(drop_left_copies, self.cfg):
                report.errors.append(text(f"copies: {failed}", 500))
        for kind, copy in await asyncio.to_thread(unused_copies, self.cfg, now):
            if not dry_run:
                if time.monotonic() - started >= COPY_PASS_S:
                    return
                try:
                    if not await asyncio.to_thread(drop_copy, self.cfg, copy, now):
                        continue  # given out since the look, or a copy of its commit is being made
                except Exception as error:  # one copy's failure must not keep the others
                    log.warning("keeper: copy %s not removed: %s", copy, error)
                    report.errors.append(text(f"copies: {copy.name}: {error}", 500))
                    continue
                log.info("keeper: removed the %s copy %s, given to nothing for %d days", kind, copy.name, COPY_DAYS)
            report.removed_copies.append(f"{kind} {copy.name}")

    async def _keeper_blocks(self, report: KeeperReport, now: float, dry_run: bool) -> None:
        """The blocks stage jobs kept for a dataset's next attempt (`Layout.blocks`): those of a retired version
        are removed, and a dataset's once no job was given them for BLOCK_DAYS. The report counts what stays.
        A directory that fails is an error entry, and the next is still tried."""
        stay_bytes = stay = 0
        for buffer in await asyncio.to_thread(self.registry.buffers):
            if not ROUND_RE.fullmatch(buffer["id"]):
                continue
            held = self.cfg.paths.blocks(_issue_of(buffer["id"]), buffer["id"])
            retired = (buffer.get("latest_event") or {}).get("kind") == "retired"
            for directory, size, given in await asyncio.to_thread(kept_blocks, held):
                if not retired and now - given < BLOCK_DAYS * 86400:
                    stay_bytes, stay = stay_bytes + size, stay + 1
                    continue
                if not dry_run:
                    try:
                        await asyncio.to_thread(shutil.rmtree, directory)
                    except OSError as error:
                        log.warning("keeper: blocks %s not removed: %s", directory, error)
                        report.errors.append(text(f"blocks: {buffer['id']} {directory.name}: {error}", 500))
                        continue
                report.removed_blocks.append(f"{buffer['id']} {directory.name}")
        report.kept_blocks = {"bytes": stay_bytes, "datasets": stay}

    async def _keeper_catalog(self, report: KeeperReport, now: float) -> None:
        """Sync the catalog's main head when the last sync is `keeper.catalog_sync_hours` old (or never ran)."""
        from .cli import catalog_sync  # the `catalog sync` command's body; imported here, not with the activities

        mark = self.cfg.paths.state("keeper") / "catalog-synced-at"
        try:
            last = float(mark.read_text())
        except (OSError, ValueError):
            last = 0.0
        if now - last < self.cfg.keeper.catalog_sync_hours * 3600:
            return
        ref, count = await catalog_sync(self.cfg, self.gh_catalog, self.registry)
        write_atomic(mark, str(int(now)))
        report.catalog = f"{ref} ({count} records)"

    async def _keeper_buffers(self, report: KeeperReport, now: float, dry_run: bool) -> None:
        """Watch the serving versions of a workflow (id `i<issue>-e<event>`): a pyramid gone from disk signals
        `degraded` with its records, and a version nobody drew from for `idle_hours` and then `retire_after_days`
        signals `retire` (spec buffer-states §3.3): it serves until then. A staged buffer (spec §15) nobody
        approved for `retire_after_days` signals `retire` too; nothing else about it is judged, nothing serves it
        yet. A buffer that fails (an odd config, buffer-api refusing its status) is an error entry; the next buffer
        is still watched. Dry run, or no Temporal client (the CLI): only reported."""
        for buffer in await asyncio.to_thread(self.registry.buffers):
            latest = buffer.get("latest_event") or {}
            if not (ROUND_RE.fullmatch(buffer["id"]) and latest.get("kind") in ("serving", "staged")):
                continue
            try:
                await self._keeper_buffer(report, buffer, latest, now, dry_run)
            except Exception as error:  # one buffer's failure must not stop the watch of the others
                log.warning("keeper: buffer %s failed: %s", buffer["id"], error)
                report.errors.append(text(f"buffers: {buffer['id']}: {error}", 500))

    async def _keeper_buffer(self, report: KeeperReport, buffer: dict, latest: dict, now: float, dry_run: bool) -> None:
        from temporalio.service import RPCError, RPCStatusCode

        buffer_id, kind = buffer["id"], latest["kind"]
        config = BufferConfig.model_validate(buffer["config"])  # a stored config without a newer field gets its default
        signals: list[tuple[str, list[Any], str]] = []
        if kind == "staged":  # unapproved past retire_after_days: retire; a missing pyramid is not yet its problem
            if now - float(latest["at"]) > config.retire_after_days * 86400:
                signals.append(("retire", [None, buffer_id], ""))
            status: dict = {}
        else:
            status = await asyncio.to_thread(self.registry.status, buffer_id)  # stats the pyramids
        missing, quarantined = status.get("missing") or [], status.get("quarantined") or []
        if quarantined:  # a revocation (spec autonomous-gates §6): the buffer unregisters these volumes
            records = sorted({str(volume).split("/", 1)[0] for volume in quarantined})
            reason = f"quarantined: {counted(len(quarantined), 'volume')} of {counted(len(records))}"
            for part in itertools.batched(records, SIGNAL_RECORDS):  # the workflow reads no volume id
                revoked = RevokedSignal(list(part), [], text(reason, 500), buffer_id)
                signals.append(("revoked", [revoked], listed(part, by=",")))
        if missing:
            records = sorted({volume.split("/", 1)[0] for volume in missing})
            reason = f"pyramid missing: {counted(len(missing), 'volume')} of {counted(len(records))}"
            for part in itertools.batched(records, SIGNAL_RECORDS):
                degraded = DegradedSignal(list(part), text(reason, 500), buffer_id)
                signals.append(("degraded", [degraded], listed(part, by=",")))
        # unused since the later of its newest event and the last consumer seen: nothing is training on it
        used = max(float(latest["at"]), float(buffer.get("consumers_seen") or 0))
        if kind == "serving" and now - used > config.idle_hours * 3600 + config.retire_after_days * 86400:
            signals.append(("retire", [None, buffer_id], ""))  # no label event; the buffer it is about
        workflow_id = self.cfg.workflow_id(_issue_of(buffer_id))
        for name, args, detail in signals:
            line = f"{name} {buffer_id} {detail}".rstrip()
            if not dry_run and self.client is not None:
                try:
                    await self.client.get_workflow_handle(workflow_id).signal(name, args=args)
                except RPCError as error:
                    if error.status != RPCStatusCode.NOT_FOUND:
                        raise
                    log.info("keeper: no workflow %s for %s, %s not signalled", workflow_id, buffer_id, name)
                    continue
                log.info("keeper: signalled %s", line)
            report.signalled.append(line)

    def _job_finished(self, job_id: str) -> bool:
        """Whether csub says the job ended (or no longer knows it); a csub error counts as still running."""
        if self.jobs is None:
            return False
        try:
            statuses = self.jobs.client.status([job_id])
        except Exception as error:  # csub unreachable: leave the row for the next pass
            log.warning("keeper: csub status of job %s failed: %s", job_id, error)
            return False
        return not statuses or bool(statuses[0].terminal)

    async def _keeper_stale(self, report: KeeperReport, dry_run: bool) -> None:
        registry = self.registry
        rows = [
            {"kind": kind, **row}
            for kind in ("raw", "staged")
            for row in (await asyncio.to_thread(registry.assets, kind))["assets"]
        ]
        for kind, key, state in await asyncio.to_thread(stale_builds, rows, self._job_finished):
            if not dry_run:
                await asyncio.to_thread(registry.put_asset, kind, key, {"state": state, "job": None})
                log.info("keeper: %s %s was building under an ended job, now %s", kind, key, state)
            report.stale.append(f"{kind} {key} {state}")

    async def _keeper_building(
        self, report: KeeperReport, path: Path, roots: tuple[Path, ...], hold_s: float, now: float, dry_run: bool
    ) -> None:
        try:
            modified = path.stat().st_mtime
        except FileNotFoundError:
            return  # the job finished and renamed it since the scan
        if modified + hold_s >= now:
            return
        # a stage job writes deep inside its build, which leaves the build directory's own mtime old: spare a build
        # whose artifact row says `staging` (the stale-builds step has already reset one whose job ended)
        if building := BUILDING_DIR_RE.fullmatch(path.name):
            row = await asyncio.to_thread(self.registry.asset, "staged", building[1])
            if isinstance(row, dict) and row.get("state") == "staging":
                log.info("keeper: %s is old but its artifact is staging: kept", path)
                return
        if not dry_run:
            if not await asyncio.to_thread(evict_path, path, roots):
                raise RuntimeError(f"could not remove {path}")
            log.info("keeper: removed %s, untouched for %.0f h", path, (now - modified) / 3600)
        report.removed_building.append(str(path))

    async def _keeper_empty(
        self, report: KeeperReport, path: Path, roots: tuple[Path, ...], hold_s: float, now: float, dry_run: bool
    ) -> None:
        """Remove an empty raw directory (a job's mount point that never received a file) once it is older than
        `hold_hours`; a young one may be a job about to start. rmdir refuses a directory that filled meanwhile."""
        try:
            modified = path.stat().st_mtime
        except FileNotFoundError:
            return
        if modified + hold_s >= now or not any(path.resolve().is_relative_to(root.resolve()) for root in roots):
            return
        if not dry_run:
            try:
                await asyncio.to_thread(os.rmdir, path)
            except OSError as error:  # filled since the scan, or gone
                log.info("keeper: %s not removed: %s", path, error)
                return
            log.info("keeper: removed empty %s, untouched for %.0f h", path, (now - modified) / 3600)
        report.removed_empty.append(str(path))

    async def _keeper_evict(
        self, report: KeeperReport, kind: str, roots: tuple[Path, ...], hold_s: float, now: float, dry_run: bool
    ) -> None:
        """Evict `kind`'s free assets until under quota; when still over, the report says by how much."""
        registry, limit = self.registry, getattr(self.cfg.quota, f"{kind}_bytes")
        if limit <= 0:
            return
        rows = (await asyncio.to_thread(registry.assets, kind))["assets"]
        in_round: set[str] = set()
        staged: set[str] = set()
        if (
            kind == "raw"
        ):  # a job of an open round may be reading the record's raw cache; a rejected set is made again from it
            datasets = await asyncio.to_thread(registry.datasets)
            in_round = {row["id"] for row in datasets if round_open(row.get("data_stage"))}
            # a record that has a pyramid needs its download no longer: the pyramid holds its crops
            pyramids = (await asyncio.to_thread(registry.assets, "staged"))["assets"]
            staged = {
                str(data["record"])
                for row in pyramids
                if (data := row.get("data") or {}).get("state") == "ready" and data.get("record")
            }
        quarantine_s = self.cfg.autonomy.quarantine_days * 86400  # a revoked artifact is evidence for this long
        rules: dict[str, Any] = {
            "hold_s": hold_s,
            "now": now,
            "in_round": in_round,
            "kind": kind,
            "quarantine_s": quarantine_s,
            "staged": staged,
        }
        locks = lock_dir(self.cfg)

        def lock_key(row: dict) -> str:  # a buffer holds raw/<record> across its stage of the record
            return row["key"] if kind == "raw" else str((row.get("data") or {}).get("record") or row["key"])

        def spare(row: dict, owner: str) -> dict:  # a lock holder counts as a reference: plan around the row
            report.locked.append(f"{kind} {row['key']} ({owner})")
            return {**row, "refs": [*(row.get("refs") or []), f"lock {owner}"]}

        free = {row["key"] for row in free_assets(rows, **rules)}
        planned = []
        for row in rows:
            holder = locks.holder("raw", lock_key(row)) if row["key"] in free else None
            planned.append(spare(row, holder.owner) if holder and not holder.stale else row)
        picked = plan_evictions(
            planned,
            quota_bytes=limit,
            headroom_bytes=self.cfg.quota.headroom_bytes,
            **rules,
        )
        evicted: list[dict] = []
        for row in picked:
            if not dry_run:
                _keeper_beat(f"evict {kind} {row['key']}")
                taken, owner = await asyncio.to_thread(
                    take_or_holder, locks, "raw", lock_key(row), KEEPER, KEEPER_LOCK_TTL_S
                )
                if not taken:  # a job took it since the plan
                    spare(row, owner)
                    continue
                try:
                    current = await asyncio.to_thread(self.registry.asset_row, kind, row["key"])
                    if current is None or not free_assets([current], **rules):  # referenced or used since the plan
                        report.locked.append(f"{kind} {row['key']} (referenced since the plan)")
                        continue
                    removed = await self._keeper_remove(report, kind, row, roots, now)
                finally:
                    await asyncio.to_thread(release_or_log, locks, "raw", lock_key(row), KEEPER)
                if not removed:
                    continue
            evicted.append(row)
            report.evicted.append(f"{kind} {row['key']}")
        over_by = int(live_bytes(rows) - live_bytes(evicted) - limit)
        if over_by > 0 and not dry_run:
            report.over_quota[kind] = over_by  # the Cache view shows it from the keeper's report
            log.warning("keeper: %s", OVER_QUOTA.format(kind=kind, over_by=over_by))

    async def _keeper_remove(
        self, report: KeeperReport, kind: str, row: dict, roots: tuple[Path, ...], now: float
    ) -> bool:
        """Remove one asset's directory and mark its row `evicted`. A refusal leaves the row; a removal that failed
        half way marks it `missing` (nothing is left at its path: a staged artifact is staged again, a raw cache
        is read from its source again)."""
        data, key, registry = row["data"], row["key"], self.registry
        path = data.get("path")
        try:
            removed = isinstance(path, str) and await asyncio.to_thread(evict_path, Path(path), roots)
        except OSError as error:
            report.errors.append(text(f"evict {kind}: removing {key} at {path} failed, now missing: {error}", 500))
            await asyncio.to_thread(registry.put_asset, kind, key, {"state": "missing", "job": None})
            return False
        if not removed:
            report.errors.append(text(f"evict {kind}: refused to remove {key} at {path}", 500))
            return False
        await asyncio.to_thread(registry.put_asset, kind, key, {"state": "evicted", "evicted_at": now, "bytes": 0})
        log.info("keeper: evicted %s %s (%s bytes, last used %s)", kind, key, data.get("bytes"), data.get("last_used"))
        return True


# the statuses that say who moves a dataset next
FOLLOWED_STATUSES = ("working", "in repair", "needs catalog", "needs human")


def _permanent(error: BaseException) -> bool:
    """Whether a step failed for good: an input a retry cannot fix. In an activity that works several datasets
    such a failure is one dataset's, and anything else is the activity's, which Temporal runs again."""
    return isinstance(error, PERMANENT) or (isinstance(error, ApplicationError) and error.non_retryable)


def _beat() -> None:
    """Tell Temporal that the activity is alive, where it runs as one."""
    if activity.in_activity():
        activity.heartbeat()


def _cut(reason: str) -> str:
    """A reason at no more than REASON_MAX characters."""
    return reason if len(reason) <= REASON_MAX else reason[: REASON_MAX - 1] + "…"


def _followed_state(row: dict | None) -> str:
    """One word for a dataset as a preparation request follows it (spec overview §3.4). What its row says of the
    data when that settles the question: `prepared`, `shelved` (a person set it aside, whatever its stage),
    `revoked`, `unprepared` without a row. Else who moves it next, the subject's status buffer-api gives with
    the row: `working`, `in repair` and `needs catalog` (its record's fix waits at the catalog, and it is run
    again once that is taken) are followed, `needs human` settles. A dataset whose status says none of them
    reads its row: `stopped` for a round a person ended. A row that says `in-progress` while its stage holds no
    open round was sent a go that its round has not answered yet (`prep_nudge`), so it reads `in-progress`."""
    row = row or {}
    state = row.get("state", "unprepared")
    if state not in ("in-progress", "stopped") or (state == "in-progress" and not round_open(row.get("data_stage"))):
        return state
    status = row.get("status")
    return status if status in FOLLOWED_STATUSES else state


def _issue_of(round_id: str) -> int:
    """The issue number of a round (buffer) id `i<issue>-e<event>`."""
    if not ROUND_RE.fullmatch(round_id):
        raise ValueError(f"bad round id {round_id!r}")
    return int(round_id[1:].split("-", 1)[0])


def _keeper_beat(detail: str) -> None:
    """Heartbeat when running as a Temporal activity (not under `mia-buffers assets sync`)."""
    if activity.in_activity():
        activity.heartbeat(detail)


def _stage_json(staged: Path) -> Any:
    """The stage job's stage.json (untrusted job output, read within STAGE_JSON_LIMIT), or None."""
    return loads(read_untrusted(staged, "stage.json", STAGE_JSON_LIMIT))
