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
from mia_data.activities import mia_permanent_errors
from mia_data.binding import hosts as job_hosts
from mia_data.binding import missing_hosts, usable_hosts
from mia_data.catalog import dataset_folder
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
from mia_data.seed import ID_RE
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
    levels_key,
    parts_round,
    plane_round,
    reads_scales,
    rule_levels_key,
    stage_job,
    stage_version,
    time_round,
)
from .keeper import evict_path, free_assets, live_bytes, plan_evictions, stale_builds
from .models import (
    MAX_POLL_MINUTES,
    BindingInfo,
    BoardAssessed,
    BufferPins,
    BufferState,
    DatasetIssue,
    DatasetPlan,
    DegradedSignal,
    DropResult,
    KeeperReport,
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
from .plan import (
    NO_TIME,
    UNREADABLE,
    Row,
    _group_key,
    bound_access,
    bound_labels,
    bound_scales,
    bound_shapes,
    build_plan,
    load_records,
    plan_hash,
)
from .register import buffer_config, recipe_for, scales_read, shortfall, volume_bodies
from .repair import standing
from .select import decide_all
from .spec import SpecError, load_prep_text, load_spec
from .specmap import facts
from .status import counted, render_drop_comment, render_plan_comment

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
OVER_QUOTA = (
    "The {kind} root is over quota by {over_by} bytes and nothing is evictable (every asset is referenced, held or "
    "building). Raise `quota.{kind}_bytes`, retire a buffer, or wait for `quota.hold_hours`."
)


def _voxel(row: Row) -> dict[str, float]:
    """The stage job's voxel size: the plan's per-axis nm, plus 1 nm for the plane axis a 2D stack keeps (its fields
    of view, not a physical z; the harness has no other source for it and refuses to write a pyramid without)."""
    known = {axis: float(value) for axis, value in row.voxel_size_nm.items() if value is not None}
    return {"z": 1.0, **known} if row.dims == "2D" else known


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
        if jobs is not None:  # a job's transfer rows go to the ledger at its end
            jobs.transfers_sink = self.registry.put_transfers
        self.probe = probe or (lambda: list(jobs.client.probe().allowed_hosts) if jobs else [])

    def all(self) -> list:
        """The main queue's activities; await_job runs on the -await queue."""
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
        a required write, and no GitHub call: the mirror copies it to the issue whenever GitHub answers (spec
        webapp-actions §6, §7)."""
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

    def _plan(self, round_id: str) -> dict:
        return json.loads((self._round_dir(round_id) / "plan.json").read_text())

    def _row(self, round_id: str, record: str) -> dict:
        if not ID_RE.fullmatch(record):
            raise ValueError(f"bad record id {record!r}")
        row = next((row for row in self._plan(round_id)["rows"] if row["id"] == record), None)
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

    def _building_dir(self, round_id: str, record: str, rebuild: int = 0) -> Path:
        """Where the round's stage job writes the pyramid, next to its final directory; read_stage renames it there
        once the job says ok (`.building-<artifact>-<stage job key>`, so two rounds, or a rebuild, never share one)."""
        staged = self._staged_dir(round_id, record)
        return staged.parent / f".building-{staged.name}-{job_key(_issue_of(round_id), round_id, record, rebuild)}"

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
        if not any(row["id"] == record for row in self._plan(round_id)["rows"]):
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
        )
        write_atomic(round_dir / "pins.json", json.dumps(dataclasses.asdict(pins)))  # last: marks the round admitted
        return pins

    @activity.defn(name="plan")
    @mia_permanent_errors
    async def plan(self, issue: int, round_id: str, pins: BufferPins) -> PlanResult:
        """Build the plan over buffer-api's records at the round's catalog ref (synced into it first when it has
        never seen the ref) and its prepared datasets; plan.json and plan.md go to the round dir and to the round's
        browsable workspace. Returns the summary the workflow needs. A registry outage raises: the activity retries."""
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
            self.cfg.limits.job_bytes,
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
        for directory in (self._round_dir(round_id), workspace):
            write_atomic(directory / "plan.json", plan_json)
            write_atomic(directory / "plan.md", plan_md)
        over = spec.sampling.weighting.over
        pool = [
            DatasetPlan(row.id, _group_key(row, over[0]), row.weight, False, _voxel(row))
            for row in plan.rows
            if row.in_pool
        ]
        patch = (spec.patch_for("2D") or {}).get("y") or 0
        if plan.valid and spec.plan.auto_approve:  # no stage write says `plan-review`: the version's events need it
            await asyncio.to_thread(
                best_effort,
                lambda: registry.event(round_id, "plan-review", issue=issue, event_id=None, detail="auto-approved"),
                f"plan-review event of {round_id}",
                log,
            )
        return PlanResult(
            plan.valid,
            plan.errors[:20],
            pool,
            plan.n_seen,
            spec.ready.min_fraction,
            spec.sourcing.dataset_timeout_days,
            list(spec.sampling.levels),
            int(patch),
            auto_approve=spec.plan.auto_approve,
            finished_weight=spec.ready.finished_weight,
            plan_hash=plan_hash(plan_json),
            idle_hours=spec.idle.hours,
            retire_after_days=spec.retire_after_days,
        )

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
        submitted."""
        return self._jobs_line(state.pass_jobs)

    def _jobs_line(self, workspaces: list[str]) -> str:
        """`**Jobs:**` with a link to the record of each job run in `workspaces` (a job that left none is not
        listed); empty when there is none."""
        links = {}
        for workspace in workspaces:
            where = self.cfg.paths.address(workspace)
            if where and self.cfg.paths.record_file(where).is_file():
                links[Path(workspace).name] = job_link(self.cfg.service.page_url, where)
        return render_jobs(links)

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
        # targets, raw GitHub); buffer-api not asked or not able to say: the read fails and is run again
        noted = await asyncio.to_thread(self.registry.dataset_hosts, record, url_hosts)
        usable, package_hosts = usable_hosts(noted), self.cfg.network.package_hosts
        not_usable = missing_hosts(url_hosts, [*noted["usable"], *package_hosts])
        manual = any(url.startswith("manual://") for url in urls) or bool(not_usable)
        staged, artifact, refused = await self._staged_before(round_id, record)
        if manual:
            drops = [list(pair) for pair in drop_names(urls)]
            return BindingInfo(True, str(dest), digest, [], drops, staged=staged, artifact=artifact, refused=refused)
        hosts = sorted({*job_hosts(urls, self.cfg), *usable})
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
    async def prepare_stage(self, issue: int, round_id: str, record: str, rebuild: int = 0) -> str:
        """The stage job's workspace with record.yaml, binding.yaml, plan-rule.json (the row's sample rule and the
        artifact id the job must write) and voxel_size.json; the raw cache and the round's building directory exist
        afterwards (a mount must). A rebuild gets its own (`stage-<record>-r<n>`). Returns the workspace path."""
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
        workspace = self._round_workspace(issue, round_id) / (f"stage-{record}" + (f"-r{rebuild}" if rebuild else ""))
        workspace.mkdir(parents=True, exist_ok=True)
        entry = await asyncio.to_thread(self._record, round_id, record)
        write_atomic(workspace / "record.yaml", yaml.safe_dump(entry, sort_keys=False))
        shutil.copyfile(self._binding_path(round_id, record), workspace / "binding.yaml")
        write_atomic(workspace / PLAN_FILE, json.dumps(plan_rule, indent=2))
        write_atomic(workspace / VOXEL_FILE, json.dumps(voxel_size_json(row), indent=2))
        self._cache_dir(record).mkdir(parents=True, exist_ok=True)
        self._building_dir(round_id, record, rebuild).mkdir(parents=True, exist_ok=True)
        return str(workspace)

    @activity.defn(name="submit")
    @mia_permanent_errors
    @heartbeats
    async def submit(self, key: str, args: StageJobArgs) -> str:
        """Build the stage job (snippets at the binding's commit, the round's building directory as `out`), refuse
        hosts a fresh `csub probe` doesn't allow, and submit at most once per key. Returns the job id; the staged
        asset row says `staging` under it (best effort), at the final path read_stage publishes to."""
        staged = self._staged_dir(args.round_id, args.record)
        args.out = str(self._building_dir(args.round_id, args.record, args.rebuild))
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
    async def read_stage(self, round_id: str, record: str, rebuild: int = 0) -> StageResult:
        """The stage job's stage.json, reduced; tolerant of any shape. An ok build naming the expected artifact id is
        published: the building directory renamed to the final one (when that exists already, an identical pyramid
        won: the build is removed and the final one reused). A failed or foreign build stays where it is, for the
        keeper's `.building-*` rule. A pyramid is ok only once `harness check-stage` passed it: `harness stage`
        writes `ok` with a `verification` whose `ok` is null, and the check sets it true, so a report with the one
        and not the other is a job that ended between the two; neither a build nor a published pyramid with such a
        report is served. Idempotent on retry."""
        final, building = self._staged_dir(round_id, record), self._building_dir(round_id, record, rebuild)
        report = _stage_json(building if building.exists() else final)
        if isinstance(report, dict) and report.get("ok") is True:
            verification = report.get("verification")
            if not (isinstance(verification, dict) and verification.get("ok") is True):
                report = {**report, "ok": False, "errors": [UNCHECKED_BUILD, *texts(report.get("errors"))]}
            elif building.exists():
                report = await asyncio.to_thread(self._publish, round_id, record, report, building, final, rebuild > 0)
        if not isinstance(report, dict):
            return StageResult(False, errors=["stage.json is missing, unreadable or not a JSON object"])
        fetched = report.get("bytes_fetched")
        blocked = report.get("host_not_allowed")
        volumes = report.get("volumes")
        result = StageResult(
            report.get("ok") is True,
            len(volumes) if isinstance(volumes, list) else 0,
            texts(report.get("errors")),
            fetched if type(fetched) is int and fetched >= 0 else 0,
            text(blocked.get("host"), 300) if isinstance(blocked, dict) and blocked.get("host") else None,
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
        self, buffer: str, record: str, status: str, reason: str, job: str | None, at: float | None
    ) -> None:
        """Put one row on the buffer's status board. `job`: the workspace of the dataset's last job; the row
        names its record's address, if it left one. A write buffer-api refuses is logged and dropped; one that
        does not reach it is raised, so Temporal runs the activity again, which keeps its scheduled time."""
        where = self.cfg.paths.address(job) if job else None
        if where and not self.cfg.paths.record_file(where).is_file():
            where = None
        try:
            self.registry.put_buffer_dataset(buffer, record, status, reason, where, at)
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
        each. The rows carry the instant before the time the workflow scheduled this write, so a row's own write
        scheduled at that time, which the workflow decided with or after the board, is the one kept."""
        at = math.nextafter(activity.info().scheduled_time.timestamp(), 0) if activity.in_activity() else None

        def put() -> None:
            for record, status, reason, job in rows:
                self._put_board_row(buffer, str(record), str(status), reason or "", job, at)

        await asyncio.to_thread(put)

    @activity.defn(name="missing_records")
    @mia_permanent_errors
    async def missing_records(self, buffer_id: str) -> list[str]:
        """The records of the buffer's volumes whose path is gone from disk now (buffer-api stats each one)."""
        missing = (await asyncio.to_thread(self.registry.status, buffer_id))["missing"]
        return sorted({str(volume).split("/", 1)[0] for volume in missing})

    @activity.defn(name="staged_summary")
    @mia_permanent_errors
    async def staged_summary(self, buffer_id: str) -> StagedSummary:
        """What the staged comment needs from buffer-api (spec §15): servable volumes per split from the buffer's
        row and the bytes of the staged assets it references; an unknown buffer gives the empty summary."""
        registry = self.registry
        rows = [row for row in await asyncio.to_thread(registry.buffers) if row.get("id") == buffer_id]
        servable = {str(k): int(v) for k, v in ((rows[0].get("servable") or {}) if rows else {}).items()}
        assets = (await asyncio.to_thread(registry.assets, "staged")).get("assets") or []
        total = 0
        for asset in assets:
            size = (asset.get("data") or {}).get("bytes")
            if buffer_id in (asset.get("refs") or []) and isinstance(size, int) and not isinstance(size, bool):
                total += size
        return StagedSummary(servable=servable, bytes=total)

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
    async def live_buffers(self, issue: int) -> list[str]:
        """The versions of a buffer that are still registered: the ids of the registry's buffers that are rounds
        of `issue` and whose latest event is not `retired`. What a person's retire releases (spec retire-anywhere
        §3.3): read from the registry, so a run that began with the retire finds what earlier runs registered."""
        buffers = await asyncio.to_thread(self.registry.buffers)
        return sorted(
            buffer["id"]
            for buffer in buffers
            if ROUND_RE.fullmatch(buffer["id"])
            and buffer["id"].startswith("i")
            and _issue_of(buffer["id"]) == issue
            and (buffer.get("latest_event") or {}).get("kind") != "retired"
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
        read that none was given for COPY_DAYS removed. With `dry_run` the resets, removals and evictions are
        only reported. The catalog sync runs last, so a slow one never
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
            signal = RevokedSignal(records, [str(volume) for volume in quarantined], text(reason, 500), buffer_id)
            signals.append(("revoked", [signal], ",".join(records)))
        if missing:
            records = sorted({volume.split("/", 1)[0] for volume in missing})
            reason = f"pyramid missing: {counted(len(missing), 'volume')} of {counted(len(records))}"
            signals.append(("degraded", [DegradedSignal(records, text(reason, 500), buffer_id)], ",".join(records)))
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
        if (
            kind == "raw"
        ):  # a job of an open round may be reading the record's raw cache; a rejected set is made again from it
            datasets = await asyncio.to_thread(registry.datasets)
            in_round = {row["id"] for row in datasets if round_open(row.get("data_stage"))}
        quarantine_s = self.cfg.autonomy.quarantine_days * 86400  # a revoked artifact is evidence for this long
        rules: dict[str, Any] = {
            "hold_s": hold_s,
            "now": now,
            "in_round": in_round,
            "kind": kind,
            "quarantine_s": quarantine_s,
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
