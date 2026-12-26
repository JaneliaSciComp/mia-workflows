"""mia_buffers.activities against fake GitHub clients, the fixture catalog as the catalog snapshot, and a live
buffer-api for registration."""

import asyncio
import dataclasses
import hashlib
import json
import os
import shutil
import sqlite3
import subprocess
import threading
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml
from layout_helpers import layout_of
from mia_helpers import FakeGH
from temporalio.exceptions import ApplicationError
from temporalio.testing import ActivityEnvironment
from test_buffers_config import make_cfg
from test_buffers_plan import BCSS, CATALOG, HEMIBRAIN, ONE_CH, U937, spec_with
from test_buffers_register import token_server, write_stage_json  # noqa: F401  (fixture)

from autodev.models import JobOutcome
from mia_buffers import activities as acts_module
from mia_buffers.activities import Activities, _followed_state, voxel_size_json
from mia_buffers.drop import cache_key, read_manifest
from mia_buffers.hosts import HostCheck
from mia_buffers.jobspec import artifact_id, plane_round
from mia_buffers.ledger import Ledger
from mia_buffers.models import (
    HOST_RESTS,
    LOCK_LAPSED,
    NO_HOST_SLOT,
    NOT_PREPARED,
    PAUSED,
    REBOUND,
    REUSED,
    BoardRows,
    Bound,
    BufferPins,
    BufferState,
    DatasetStatus,
    DegradedSignal,
    Finished,
    KeeperReport,
    PoolAssessed,
    PoolPage,
    PrepOutcome,
    PrepPins,
    PrepState,
    QuotaCheck,
    Reused,
    RevokedAt,
    RevokedSignal,
    StagedSummary,
    StageOf,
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
    turn_key,
)
from mia_buffers.plan import load_records, plan_hash
from mia_buffers.register import volume_bodies
from mia_buffers.spec import load_spec
from mia_buffers.status import listed, render_plan_comment, render_ready, render_staged
from mia_core.jobrecord import write_submitted
from mia_core.registry import Registry, RegistryError
from mia_core.untrusted import texts
from mia_data.catalog import dataset_folder
from mia_data.config import dataset_state
from mia_data.jobspec import lock_dir
from mia_data.models import LockTaken, Reservation
from mia_data.publish import reindex

FIXTURES = Path(__file__).parent / "fixtures" / "buffers"
REF = "c" * 40
ROUND = "i7-e11"


def spec_text() -> str:
    spec = spec_with(
        load_spec(FIXTURES / "spec.yaml"),
        **{
            "select.where.dims": {"in": ["2D"]},
            "select.where.annotations.source": "any",
            "select.exclude.ids": [ONE_CH],
            "select.exclude.reasons": {ONE_CH: "one channel"},
            "catalog.ref": REF,
        },
    )
    return yaml.safe_dump(spec.model_dump(by_alias=True, exclude={"warnings"}), sort_keys=False)


SPEC_NAME = load_spec(FIXTURES / "spec.yaml").name  # the key of the fixture's buffer spec


def put_action(acts, kind: str, number: int, action_id: int, payload: dict, action: str = "go") -> None:
    """An action with a chosen id in the fixture service's ledger: these tests name their rounds by event id."""
    row = (action_id, kind, number, action, "page", "2026-11-01T00:00:00+00:00", None, json.dumps(payload))
    with sqlite3.connect(acts.ledger_path) as db:
        db.execute("INSERT OR REPLACE INTO actions VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'sent', '')", row)


def set_spec(acts, spec: str) -> None:
    """The spec the fixture round's go (action 11 on buffer 7) carries."""
    put_action(acts, "buffer", 7, 11, {"spec": spec})


def record_of(record_id: str) -> dict:
    return yaml.safe_load(next(CATALOG.glob(f"datasets/**/{record_id}.yaml")).read_text())


@pytest.fixture
def acts(tmp_path, monkeypatch, token_server):  # noqa: F811
    """The activities over the fixture catalog, with a live buffer-api (worker token `t`) that knows every catalog
    record as prepared; the plan syncs the round's ref into it on first use."""
    from mia_buffers import cli

    cfg = make_cfg(tmp_path)
    for directory in (cfg.paths.state_dir, cfg.paths.work_root, cfg.paths.storage_root, cfg.paths.raw_root):
        directory.mkdir(parents=True, exist_ok=True)
    (cfg.harness.dir / "tensorizers" / "muvit-2d").mkdir(parents=True)
    (cfg.harness.dir / "tensorizers" / "muvit-2d" / "tensorizer.yaml").write_text("name: muvit-2d\n")

    def fake_catalog_snapshot(cfg_, ref, tokens=None):
        dest = cfg_.paths.work_root / "_catalog" / ref
        if not dest.exists():
            shutil.copytree(CATALOG, dest)
        return dest

    monkeypatch.setattr(acts_module, "catalog_snapshot", fake_catalog_snapshot)
    monkeypatch.setattr(cli, "catalog_snapshot", fake_catalog_snapshot)  # the plan's on-demand `catalog sync`
    monkeypatch.setattr(acts_module, "harness_pin", lambda cfg_: ("h" * 40, "d" * 64))
    monkeypatch.setattr(acts_module, "harness_snapshot", lambda cfg_, commit: tmp_path / "hsnap")
    gh = FakeGH("o/buffers", issues={7: {"number": 7, "body": "", "labels": [{"name": "buffer:planning"}]}})
    activities = Activities(
        cfg,
        gh,
        FakeGH("o/snippets"),
        FakeGH("o/catalog"),
        None,
        bot="bot",
        probe=lambda: ["zenodo.org", "*.zenodo.org"],
    )
    activities.gh = gh
    base_policy = tmp_path / "base.toml"  # the hosts every dataset may reach: as the probe's
    base_policy.write_text('[broker]\nallowed_hosts = ["zenodo.org", "*.zenodo.org"]\n')
    check = HostCheck(base_policy, tmp_path / "policy", cfg.network, cfg.paths.storage_root, tmp_path / "rounds")
    token_server.service.hosts = check
    registry = activities.registry = Registry(token_server, "t")
    activities.ledger_path = tmp_path / "l.sqlite"  # the fixture service's ledger (`token_server`)
    registry.adopt_subject("buffer", 7, SPEC_NAME, data={"spec": spec_text()})
    set_spec(activities, spec_text())
    for _, record in load_records(CATALOG):
        registry.put_dataset(record["id"], state="prepared")
    yield activities
    registry.close()


@pytest.fixture
def gateway(token_server):  # noqa: F811
    """What the fixture's buffer-api sent to Temporal: the actions the activities asked it for."""
    return token_server.gateway


@pytest.fixture
def server(acts, token_server):  # noqa: F811
    """The buffer-api the activities' registry client talks to (the `acts` fixture starts it)."""
    return token_server


def posted(acts, kind="buffer", number=7) -> list[str]:
    """The texts a round wrote to the subject's timeline, in order."""
    return [entry["body"] for entry in acts.registry.timeline(kind, number)["entries"]]


async def admitted(acts) -> BufferPins:
    return await acts.admit(7, "11")


def write_binding(acts, record_id: str, urls: list[str], snippet: str = "tiff-zip-member") -> Path:
    folder = acts.cfg.paths.storage_root / dataset_folder(record_of(record_id), record_id)
    folder.mkdir(parents=True, exist_ok=True)
    binding = {
        "record": record_id,
        "record_commit": "c" * 40,
        "snippets_commit": "a" * 40,
        "raw": [{"snippet": snippet, "urls": urls, "params": {"axes": "zcyx"}}],
        "labels": [],
        "reasons": ["test"],
    }
    (folder / "binding.yaml").write_text(yaml.safe_dump(binding))
    reindex(folder, {})  # as mia-data's publish does: manifest.json records the binding it was verified with
    return folder / "binding.yaml"


# -- admit and plan


async def test_admit_writes_spec_and_pins(acts):
    pins = await admitted(acts)
    assert pins.catalog_ref == REF and pins.harness_commit == "h" * 40 and len(pins.spec_hash) == 64
    round_dir = acts.cfg.paths.state_dir / "rounds" / ROUND
    assert (round_dir / "spec.yaml").read_text() == spec_text() and (round_dir / "pins.json").is_file()
    assert await acts.admit(7, "11") == pins


async def test_admit_and_prep_admit_pin_their_own_issue_as_root(acts):
    pins = await admitted(acts)
    assert pins.root == f"{acts.cfg.github.buffers_repo}#7"
    assert acts._pins(ROUND).root == pins.root  # written to pins.json
    prep_issue(acts, records=[U937])
    prep = await acts.prep_admit(8, "21")
    assert prep.root == f"{acts.cfg.github.buffers_repo}#8" and acts._pins(PREP_ROUND).root == prep.root


async def test_nudge_charges_the_dataset_round_to_the_buffers_root(acts, gateway):
    await acts.plan(7, ROUND, await admitted(acts))
    await acts.nudge_dataset(ROUND, U937)
    go = acts.registry.timeline("dataset", gateway.sent[0][1])["actions"][0]
    assert go["payload"] == {"root": f"{acts.cfg.github.buffers_repo}#7"} and go["actor"] == "buffer:7"


async def test_admit_refuses_an_event_that_is_no_action_or_carries_no_spec(acts):
    with pytest.raises(ApplicationError, match="event 12 is not an action") as error:
        await acts.admit(7, "12")
    assert error.value.non_retryable
    put_action(acts, "buffer", 7, 12, {})
    with pytest.raises(ApplicationError, match="action 12 carries no buffer spec"):
        await acts.admit(7, "12")


async def test_admit_refuses_invalid_spec(acts):
    set_spec(acts, spec_text().replace("schema_version: 1", "schema_version: 2"))
    with pytest.raises(ApplicationError, match="spec refused") as error:
        await admitted(acts)
    assert error.value.non_retryable


async def test_plan_writes_files_and_summarises(acts):
    pins = await admitted(acts)
    result = await acts.plan(7, ROUND, pins)
    assert result.valid and result.errors == [] and result.n_seen == 6
    assert sorted(d.record for d in result.pool) == sorted([BCSS, U937])
    by_record = {d.record: d for d in result.pool}
    assert by_record[U937].group == "confocal" and by_record[BCSS].group == "histology-WSI"
    assert not by_record[BCSS].manual and not by_record[U937].manual  # the binding decides, never the plan
    # the record's voxel size reaches the stage job; a 2D stack's plane axis (fields of view) gets 1 nm, which
    # the harness would otherwise report as "voxel size unknown" after downloading the whole dataset
    assert by_record[U937].voxel_size_nm == {"z": 1.0, "y": 45.0718, "x": 45.0718}
    assert (result.min_fraction, result.timeout_days, result.levels, result.patch) == (1.0, 14, [1, 2, 4], 256)
    assert result.finished_weight == 0.9  # the definition's default, which a round takes from here
    round_dir, workspace = acts.cfg.paths.state_dir / "rounds" / ROUND, acts.cfg.paths.work_root / "issue-7" / ROUND
    assert json.loads((round_dir / "plan.json").read_text())["spec_hash"] == pins.spec_hash
    assert (workspace / "plan.md").read_text() == (round_dir / "plan.md").read_text()


async def test_a_round_is_planned_once_and_its_pool_is_read_in_pages_under_the_plans_hash(acts):
    """A plan that runs again answers the plan that is there, also when more was prepared meanwhile; a round
    that works in steps gets a receipt and reads the pool by position; a plan that is not the round's is an
    error, never another pool."""
    acts.registry.put_dataset(U937, state="in-progress")
    pins = await admitted(acts)
    receipt = await acts.write_plan(7, ROUND, pins)
    plan_file = acts.cfg.paths.state_dir / "rounds" / ROUND / "plan.json"
    text = plan_file.read_text()
    assert (receipt.pool, receipt.pool_size, receipt.plan_hash) == ([], 1, plan_hash(text))
    acts.registry.put_dataset(U937, state="prepared")  # prepared after the plan: not in this round
    again = await acts.plan(7, ROUND, pins)
    assert plan_file.read_text() == text and [dataset.record for dataset in again.pool] == [BCSS]
    assert dataclasses.replace(again, pool=[], pool_size=1) == receipt
    assert await acts.read_pool(ROUND, receipt.plan_hash, 0, 5000) == PoolPage([BCSS], ["histology-WSI"], [1.0])
    assert await acts.read_pool(ROUND, receipt.plan_hash, 1, 10) == PoolPage()
    assert acts._pool(ROUND) is acts._pool(ROUND) and acts._pool(ROUND).places == {BCSS: 0}  # read once
    plan_file.write_text(text + "\n")
    with pytest.raises(ApplicationError, match="not the plan the round wrote") as error:
        await acts.read_pool(ROUND, receipt.plan_hash, 0, 10)
    assert error.value.non_retryable


async def test_plan_leaves_out_a_dataset_whose_bound_arrays_are_under_the_footprint(acts):
    """Buffer 28161271: four datasets were planned on the record's largest array, while their bindings read
    smaller ones, and each stage job ended `no samples planned`."""
    acts.registry.put_dataset(U937, raw_shapes=[{"z": 4941, "c": 3, "y": 224, "x": 224}])
    result = await acts.plan(7, ROUND, await admitted(acts))
    assert [d.record for d in result.pool] == [BCSS]


async def test_plan_leaves_out_a_dataset_the_labelled_filter_cannot_pass(acts):
    """Buffer 28161271: datasets whose bindings read no label array were planned under a `labelled` filter."""
    round_spec = acts.cfg.paths.state_dir / "rounds" / ROUND / "spec.yaml"
    pins = await admitted(acts)
    spec = yaml.safe_load(round_spec.read_text())
    spec["sampling"]["filters"] = [{"name": "labelled"}]
    round_spec.write_text(yaml.safe_dump(spec))
    acts.registry.put_dataset(U937, raw_labels=[0])
    acts.registry.put_dataset(BCSS, raw_labels=[1])
    result = await acts.plan(7, ROUND, pins)
    assert [d.record for d in result.pool] == [BCSS]


async def test_plan_without_tensorizer_is_invalid(acts):
    shutil.rmtree(acts.cfg.harness.dir / "tensorizers")
    result = await acts.plan(7, ROUND, await admitted(acts))
    assert not result.valid and result.errors == ["no tensorizer muvit-2d in the harness checkout"]


def pin_harness(acts, tmp_path, version: str, tensorizer: str = "muvit-nd") -> None:
    """The harness the round is about to pin names this staging version, and its checkout holds a tensorizer
    that takes the axes of its buffer."""
    named = tmp_path / "hsnap" / "src" / "mia_harness" / "STAGE_VERSION"  # the snapshot of the pinned commit
    named.parent.mkdir(parents=True, exist_ok=True)
    named.write_text(f"{version}\n")
    manifest = acts.cfg.harness.dir / "tensorizers" / tensorizer / "tensorizer.yaml"
    manifest.parent.mkdir(parents=True, exist_ok=True)
    manifest.write_text(f"name: {tensorizer}\nparams:\n  axes: {{type: str}}\n")


def planes_and_deep_text() -> str:
    """The fixture definition with its 2D and 3D records in the pool: plane crops and crops 32 planes deep."""
    edits = {"select.where.dims": {"in": ["2D", "3D"]}, "select.where.annotations.source": "any"}
    spec = spec_with(load_spec(FIXTURES / "spec.yaml"), **edits, **{"sampling.patch.c": 1, "catalog.ref": REF})
    return yaml.safe_dump(spec.model_dump(by_alias=True, exclude={"warnings"}), sort_keys=False)


def round_plan(acts) -> dict:
    return json.loads((acts.cfg.paths.state_dir / "rounds" / ROUND / "plan.json").read_text())


async def test_a_round_on_a_harness_that_cuts_ranges_plans_each_records_crop(acts, tmp_path):
    pin_harness(acts, tmp_path, "2")
    set_spec(acts, planes_and_deep_text())
    result = await acts.plan(7, ROUND, await admitted(acts))
    assert result.valid, result.errors
    plan = round_plan(acts)
    assert (plan["axes"], plan["size"], plan["tensorizer"]) == ("zyx", {"z": 32}, "muvit-nd")
    # a record's levels key is its own: the plane records share their pyramids with a buffer of planes
    assert acts._levels_key(ROUND, HEMIBRAIN) == "p256-z32-l1-2-4" and acts._levels_key(ROUND, U937) == "p256-l1-2-4"
    assert acts._levels_keys(ROUND) == {"p256-z32-l1-2-4", "p256-l1-2-4"}
    await acts.create_buffer(ROUND, ROUND)
    config = acts.registry.request("GET", f"/buffers/{ROUND}/status")["config"]
    assert (config["size"], config["tensorizer"]) == ({"z": 32}, "muvit-nd")
    assert config["tensorizer_params"]["axes"] == config["recipe"]["params"]["axes"] == "zyx"


async def test_a_round_admitted_on_a_harness_that_deals_planes_is_a_plane_round(acts, tmp_path):
    """A restart between a round's admission and its plan: the definition names a size and the configuration a
    tensorizer the pinned harness does not hold. The pin decides, so the harness is handed no rule it cannot read."""
    pin_harness(acts, tmp_path, "1")
    set_spec(acts, planes_and_deep_text())
    result = await acts.plan(7, ROUND, await admitted(acts))
    assert result.valid, result.errors
    plan = round_plan(acts)
    assert (plan["axes"], plan["size"], plan["tensorizer"]) == ("yx", {}, "muvit-2d")
    assert all("size" not in row["plan_rule"] for row in plan["rows"] if row["plan_rule"])
    assert acts._levels_key(ROUND, HEMIBRAIN) == "p256-l1-2-4"
    await acts.create_buffer(ROUND, ROUND)
    config = acts.registry.request("GET", f"/buffers/{ROUND}/status")["config"]
    assert (config["size"], config["tensorizer"]) == ({}, "muvit-2d") and "axes" not in config["tensorizer_params"]


async def test_a_round_planned_before_plans_named_a_shape_keeps_the_plane_buffer(acts, tmp_path):
    """A restart between a round's plan and its registration: the plan says nothing of axes or a tensorizer and
    the configuration names `muvit-nd`. The buffer is the plane buffer the round was planned as."""
    await acts.plan(7, ROUND, await admitted(acts))
    plan_file = acts.cfg.paths.state_dir / "rounds" / ROUND / "plan.json"
    plan = {key: value for key, value in round_plan(acts).items() if key not in ("axes", "size", "tensorizer")}
    plan_file.write_text(json.dumps(plan))
    assert acts.cfg.sourcing.tensorizer == "muvit-nd"
    await acts.create_buffer(ROUND, ROUND)
    config = acts.registry.request("GET", f"/buffers/{ROUND}/status")["config"]
    assert (config["size"], config["tensorizer"]) == ({}, "muvit-2d") and "axes" not in config["tensorizer_params"]


async def test_a_size_needs_a_tensorizer_that_takes_the_buffers_axes(acts, tmp_path):
    pin_harness(acts, tmp_path, "2")
    acts.cfg.sourcing.tensorizer = "muvit-2d"  # its manifest names no `axes`
    set_spec(acts, planes_and_deep_text())
    result = await acts.plan(7, ROUND, await admitted(acts))
    assert not result.valid and result.errors == [
        "tensorizer muvit-2d takes no axes beyond y, x and the definition's are z, y, x: "
        "set sourcing.tensorizer to one that takes `axes`"
    ]


async def test_plan_reads_the_registry_and_syncs_the_ref_on_demand(acts, server, monkeypatch):
    from mia_buffers import cli

    synced, real_sync = [], cli.catalog_sync

    async def counting_sync(cfg_, gh, registry, ref=None):
        synced.append(ref)
        return await real_sync(cfg_, gh, registry, ref)

    monkeypatch.setattr(cli, "catalog_sync", counting_sync)
    acts.registry.put_dataset(U937, state="in-progress")  # mia-data is still working on it: not prepared
    pins = await admitted(acts)
    spec_path = acts.cfg.paths.state_dir / "rounds" / ROUND / "spec.yaml"
    spec_path.write_text(spec_path.read_text().replace("auto_approve: false", "auto_approve: true"))
    assert acts.registry.catalogs() == []
    result = await acts.plan(7, ROUND, pins)
    assert synced == [REF] and [catalog["ref"] for catalog in acts.registry.catalogs()] == [REF]
    assert [dataset.record for dataset in result.pool] == [BCSS]
    plan_text = (acts.cfg.paths.state_dir / "rounds" / ROUND / "plan.json").read_text()
    row = next(row for row in json.loads(plan_text)["rows"] if row["id"] == U937)
    assert row["rule"] == "not prepared" and not row["admitted"]
    assert result.plan_hash == plan_hash(plan_text) and result.auto_approve is True
    [planned] = acts.registry.request("GET", f"/buffers/{ROUND}/events")["events"]  # no plan-review stage writes it
    assert (planned["kind"], planned["issue"], planned["detail"]) == ("plan-review", 7, "auto-approved")
    plan_file = acts.cfg.paths.state_dir / "rounds" / ROUND / "plan.json"
    plan_file.unlink()  # a round that has no plan yet
    await acts.plan(7, ROUND, pins)
    assert synced == [REF]  # synced once: the ref is in the registry now
    plan_file.unlink()
    acts.registry = Registry("http://127.0.0.1:9")
    with pytest.raises(RegistryError):  # buffer-api down: the activity retries, it never plans without it
        await acts.plan(7, ROUND, pins)


async def test_comment_plan_posts_once(acts):
    await acts.plan(7, ROUND, await admitted(acts))
    await acts.comment_plan(7, ROUND)
    await acts.comment_plan(7, ROUND)
    bodies = posted(acts)
    assert (
        len(bodies) == 1
        and "2 in the pool" in bodies[0]
        and U937 in bodies[0]
        and "<!-- mia-buffers: plan i7-e11 -->" in bodies[0]
    )


CALL_TO_ACTION = "approve to serve it as it is, or edit the spec and run it again"


def test_render_staged_lists_outcomes_groups_and_the_call_to_action():
    """The staged gate's comment (spec §15): every dataset's outcome with a failure's error, each weighting group
    against ready.min_fraction with the short ones marked, volumes per split, bytes, who is waiting, what to do."""
    datasets = [
        ("zenodo-1-confocal", "servable", ""),
        ("zenodo-2-ecoli", "failed", "stage job 1 exited with code 1: host 'zenodo.org' is not allowed <!-- x -->"),
        ("bcss", "waiting-drop", ""),
    ]
    groups = {"brightfield": (0, 1), "confocal": (1, 1), "histology-WSI": (0, 1)}
    summary = StagedSummary(servable={"train": 2, "val": 1, "test": 0}, bytes=2_000_000, waiting=["bcss"])
    text = render_staged(datasets, groups, 1.0, summary)
    assert "`zenodo-2-ecoli` | failed | stage job 1 exited with code 1: host 'zenodo.org' is not allowed" in text
    assert "<!--" not in text and "`zenodo-1-confocal` | servable" in text
    assert (
        "`brightfield` 0/1 **below**" in text and "`confocal` 1/1," in text and "`confocal` 1/1 **below**" not in text
    )
    assert "ready.min_fraction 1" in text and "train 2, val 1, test 0" in text and "2.0 MB" in text
    assert "Waiting: 1 dataset." in text and CALL_TO_ACTION in text and "Still running" not in text


def test_render_staged_at_a_gate_with_jobs_running_counts_them_and_the_shares():
    """Spec finished-weight §5.3: the datasets still running, the weight in play as servable, failed and
    unfinished against the setting, and a call to action that says the rest joins."""
    shares = {"servable": 0.882, "failed": 0.059, "unfinished": 0.059}
    summary = StagedSummary(servable={"train": 1}, running=["b", "c"], shares=shares, finished_weight=0.9)
    text = render_staged(
        [("a", "servable", ""), ("b", "staging", ""), ("c", "pending", "")], {"TEM": (1, 3)}, 1.0, summary
    )
    assert "Still running: 2 datasets." in text
    assert "Of the weight in play: 88% servable, 6% failed, 6% unfinished (ready.finished_weight 0.9)." in text
    assert "the datasets still running join the buffer as they land" in text and CALL_TO_ACTION not in text


def test_render_staged_is_cut_at_the_comment_limit():
    """Review fix: thousands of datasets with long errors must still fit a GitHub comment; a long reason is cut."""
    from mia_buffers.status import COMMENT_LIMIT

    datasets = [(f"rec-{i}", "failed", "e" * 2000) for i in range(3000)]
    groups = {"TEM": (0, 3000)}
    text = render_staged(datasets, groups, 1.0, StagedSummary())
    assert len(text) <= COMMENT_LIMIT and "truncated" in text and CALL_TO_ACTION in text
    assert "e" * 400 not in text  # the reason itself is cut


def test_render_ready_names_short_groups():
    plain = render_ready("i7-e11", "http://svc:8765", ["a"])
    assert "below ready.min_fraction" not in plain
    short = render_ready("i7-e11", "http://svc:8765", ["a"], short=["brightfield 0/1"], min_fraction=1.0)
    assert "below ready.min_fraction 1: brightfield 0/1, approved" in short and "BufferDataset(" in short


async def test_staged_summary_reads_servable_and_bytes(acts, server):
    """What the staged comment needs from buffer-api: servable volumes per split from the buffer's row, bytes of the
    staged assets the buffer references (another buffer's are not counted)."""
    from test_buffers_api import CFG, body

    registry = acts.registry
    registry.request("PUT", "/buffers/i7-e11", json=CFG)
    registry.request("PUT", "/buffers/i7-e11/volumes/a", json=body("a"))  # path /staged/a/v0.zarr
    registry.request("PUT", "/assets/staged/%2Fstaged%2Fa", json={"record": "rec", "bytes": 1234})
    registry.request("PUT", "/assets/staged/%2Fstaged%2Fz", json={"record": "other", "bytes": 999})
    assert await acts.staged_summary("i7-e11") == StagedSummary(servable={"train": 1, "val": 1}, bytes=1234)
    assert await acts.staged_summary("nobody") == StagedSummary()
    # a round whose rows hold no text also asks for what the board says of each dataset that is not servable
    await acts.mark_board(
        "i7-e11", [["rec", "failed", "stage failed: " + "x" * 400, None], ["a", "servable", "", None]]
    )
    await acts.mark_board("i7-e11", [["rec", "failed", None, None], ["late", "waiting-lock", None, None]])
    told = (await acts.staged_summary("i7-e11", True)).reasons
    assert list(told) == ["rec"] and told["rec"][0] == "failed" and len(told["rec"][1]) == 300
    board = {row["record"]: row for row in acts.registry.buffer_datasets("i7-e11")}
    assert len(board["rec"]["reason"]) == 414 and board["late"]["reason"] == ""  # the second write kept the words
    assert not (await acts.staged_summary("i7-e11")).reasons


async def test_board_rows_and_a_plans_dropped_datasets_are_named_by_position(acts):
    """A round that reads its pool from its plan says many datasets at once by position: a board write takes
    the positions of each status and reason, and the plan is posted again without the positions dropped from
    it, the first of them listed and the rest counted."""
    await acts.plan(7, ROUND, await admitted(acts))
    await acts.create_buffer(ROUND, ROUND)
    first, second = (row.record for row in acts._rows(ROUND))
    cancelled = "abandoned: the round was cancelled"
    job = acts._stage_workspace(7, ROUND, second, 2)  # the job of its second rebuild left a record
    write_submitted(layout_of(acts.cfg.paths.work_root), job, service="mia-buffers", key="k", job_id="5", request={})
    await acts.mark_positions(7, ROUND, ROUND, [BoardRows([0, 1], "staging", "")])
    await acts.mark_positions(7, ROUND, ROUND, [BoardRows([0], "staging"), BoardRows([1], "failed", cancelled, 2)])
    board = {row["record"]: row for row in acts.registry.buffer_datasets(ROUND)}
    assert (board[first]["status"], board[second]["status"], board[second]["reason"]) == (
        "staging",
        "failed",
        cancelled,
    )
    assert board[second]["job"] == acts.cfg.paths.address(str(job)) and not board[first]["job"]
    await acts.comment_plan_at(7, ROUND, {"waiting-slot": [1], "blocked": [0]})
    await acts.comment_plan_at(7, ROUND, {"blocked": [0], "waiting-slot": [1]})  # the same set: once
    (body,) = posted(acts)
    assert "0 in the pool" in body and f"- `{second}`: still waiting-slot after 14 days" in body
    many = {f"r{number}": "still blocked after 14 days" for number in range(30)}
    listed = render_plan_comment(acts._plan(ROUND), None, many, 20)
    assert listed.count("still blocked") == 20 and "- … and 10 datasets more" in listed


def test_render_plan_comment_truncates():
    rows = [
        {
            "id": f"rec-{i}",
            "in_pool": True,
            "modality_group": "TEM",
            "voxel_size_nm": {"y": 4, "x": 4},
            "assumed": [],
            "weight": 0.001,
            "splits": {"train": 1},
            "notes": [],
            "admitted": True,
            "fit": {"ok": True},
        }
        for i in range(3000)
    ]
    body = render_plan_comment(
        {"spec_name": "s", "spec_hash": "h" * 64, "catalog_ref": REF, "errors": [], "warnings": [], "rows": rows},
        "https://b/w",
    )
    assert len(body) <= 61_000 and "truncated" in body and "https://b/w" in body
    assert "of 3000 seen" in body  # an older plan.json, every record a row
    plan = {"spec_name": "s", "spec_hash": "h", "catalog_ref": REF, "errors": [], "rows": rows[:2], "n_seen": 1940}
    assert "2 in the pool of 1940 seen" in render_plan_comment(plan, None)


def test_plan_comment_lists_dropped_records():
    rows = [
        {
            "id": rid,
            "modality_group": "TEM",
            "weight": 0.5,
            "splits": {"train": 1},
            "notes": [],
            "admitted": True,
            "fit": {"ok": True},
        }
        for rid in ("u937", "bcss")
    ]
    plan = {"spec_name": "s", "spec_hash": "h" * 64, "catalog_ref": REF, "errors": [], "warnings": [], "rows": rows}
    body = render_plan_comment(plan, None, dropped={"bcss": "data:ineligible on o/data#5"})
    assert "| `bcss` |" not in body and "| `u937` |" in body  # the table keeps only the remaining pool
    assert "**Dropped**" in body and "- `bcss`: data:ineligible on o/data#5" in body
    assert "1 in the pool of 2 seen" in body
    assert "**Dropped**" not in render_plan_comment(plan, None)


def test_plan_comment_says_dims_weight_and_bytes():
    """A pool row names its dimensionality, its weight to five places and the estimate of what it stages; the
    lines above the table say what a crop of each dimensionality is and the estimate for the pool."""
    rule = {"patch": 256, "size": {"z": 32}}
    rows = [
        {"id": "deep", "dims": "3D", "weight": 0.00002, "planned_bytes": 6_600_000_000, "plan_rule": rule}
        | {"splits": {"train": 8, "val": 1, "test": 0}},
        {"id": "flat", "dims": "2D", "weight": 0.5, "planned_bytes": 80_200_000, "plan_rule": {"patch": 256}},
        {"id": "old", "weight": 0.5},  # a plan.json written before rows held a rule or an estimate
    ]
    rows = [{**row, "admitted": True, "fit": {"ok": True}} for row in rows]
    body = render_plan_comment({"spec_name": "s", "spec_hash": "h", "catalog_ref": REF, "rows": rows}, None)
    assert "| weight | splits: train / val / test | est. bytes | notes |" in body  # the names once, a row its counts
    assert "|---|---|---|---|---|---|---:|---|" in body  # the bytes are right-aligned
    assert "| `deep` | 3D |  |  | 0.00002 | 8 / 1 / 0 | 6.6 GB |  |" in body
    assert "| `flat` | 2D |  |  | 0.50000 |  | 80.2 MB |  |" in body
    assert "| `old` |  |  |  | 0.50000 |  |  |  |" in body
    assert "Crops 2D: 256 × 256 · 3D: 32 × 256 × 256. An estimated 6.7 GB to stage in all, uncompressed." in body
    assert "Crops" not in render_plan_comment({"spec_name": "s", "spec_hash": "h", "rows": rows[2:]}, None)


# -- the dataset hand-off


async def test_nudge_dataset_sends_a_go_through_the_registry_once(acts, gateway):
    await acts.plan(7, ROUND, await admitted(acts))
    info = await acts.nudge_dataset(ROUND, U937)
    assert (info.stage, info.nudged) == ("new", True) and info.folder == "lm-human-u937-edu-h2ax-dapi"
    subject = acts.registry.subject("dataset", U937)
    assert (subject["number"], subject["issue"]) == (info.number, None)  # no issue is opened or labelled
    ((kind, number, signal, event),) = gateway.sent
    assert (kind, number, signal, event.actor) == ("dataset", info.number, "restart", "buffer:7")
    again = await acts.nudge_dataset(ROUND, U937)  # a retried activity: the same key, the same action, no second go
    assert again.number == info.number and len(gateway.sent) == 1
    assert len(acts.registry.timeline("dataset", info.number)["actions"]) == 1


async def test_nudge_dataset_in_a_round_is_left_alone(acts, gateway):
    await acts.plan(7, ROUND, await admitted(acts))
    for stage in ("testing", "debugging"):
        acts.registry.adopt_subject("dataset", 5, U937, stage=stage)
        info = await acts.nudge_dataset(ROUND, U937)
        assert (info.number, info.stage, info.nudged) == (5, stage, False)
    assert gateway.sent == []


async def test_nudge_dataset_done_without_binding_reports_it(acts, gateway):
    await acts.plan(7, ROUND, await admitted(acts))
    acts.registry.adopt_subject("dataset", 5, U937, stage="done")
    info = await acts.nudge_dataset(ROUND, U937)
    assert (info.number, info.stage, info.nudged) == (5, "done", False)
    assert "binding.yaml" in info.note and "from its page" in info.note and gateway.sent == []


@pytest.mark.parametrize("stage", ["failed", "cancelled"])
async def test_nudge_dataset_that_stopped_is_resumed(acts, gateway, stage):
    await acts.plan(7, ROUND, await admitted(acts))
    acts.registry.adopt_subject("dataset", 5, U937, stage=stage)
    info = await acts.nudge_dataset(ROUND, U937)
    assert (info.number, info.stage, info.nudged) == (5, stage, True)
    assert [(sent[1], sent[2], sent[3].kind) for sent in gateway.sent] == [(5, "restart", "resume")]


async def test_nudge_for_a_record_buffer_api_has_not_seen_syncs_the_rounds_catalog_first(acts, gateway):
    prep_issue(acts, records=[U937])
    acts.registry.put_dataset(U937, state="in-progress")
    await acts.prep_admit(8, "21")  # nothing has synced this ref into the registry yet
    assert acts.registry.catalogs() == []
    assert (await acts.prep_nudge(PREP_ROUND, U937)).outcome == "opened"
    assert [catalog["ref"] for catalog in acts.registry.catalogs()] == [REF] and len(gateway.sent) == 1


async def test_a_round_started_by_an_action_runs_the_spec_the_action_carries(acts):
    text = spec_text()
    number = acts.registry.adopt_subject("buffer", 7, SPEC_NAME)["number"]
    go = acts.registry.request(
        "POST", f"/specs/{SPEC_NAME}/actions", json={"action": "go", "spec": text + "# as sent\n"}
    )

    async def no_issue(issue_number):
        raise AssertionError("an action's round must not read the issue")

    acts.gh.get_issue = no_issue
    await acts.admit(number, str(go["id"]))
    round_dir = acts.cfg.paths.state_dir / "rounds" / f"i7-e{go['id']}"
    assert (round_dir / "spec.yaml").read_text() == text + "# as sent\n"
    with pytest.raises(ApplicationError, match="is not an action on buffer #8"):
        await acts.admit(8, str(go["id"]))


async def test_a_request_filed_from_the_page_is_admitted_from_its_action(acts, gateway):
    text = yaml.safe_dump(
        {"schema_version": 1, "kind": "preparation", "catalog": {"repo": "o/catalog", "ref": REF}, "records": [U937]}
    )
    go = acts.registry.request("POST", "/prep", json={"spec": text})
    pins = await acts.prep_admit(go["number"], str(go["id"]))
    assert pins.records == [U937] and pins.root == f"{acts.cfg.github.buffers_repo}#{go['number']}"
    assert gateway.sent[0][:3] == ("prep", go["number"], "go")


async def test_a_revoke_from_the_page_names_its_records_in_the_action(acts):
    acts.registry.adopt_subject("buffer", 7, SPEC_NAME, stage="serving")
    revoke = acts.registry.request(
        "POST", f"/specs/{SPEC_NAME}/actions", json={"action": "revoke", "records": [U937, BCSS]}
    )
    assert await acts.revoke_targets(7, "page", revoke["at"]) == [U937, BCSS]
    assert await acts.revoke_targets(7, "page", "2026-10-27T10:12:00Z") == []  # no revoke action at that time


async def test_refusing_an_action_marks_it_and_removes_no_label(acts):
    acts.registry.adopt_subject("buffer", 7, SPEC_NAME, stage="serving")
    revoke = acts.registry.request("POST", f"/specs/{SPEC_NAME}/actions", json={"action": "revoke", "records": [U937]})
    await acts.refuse_label(7, "buffer:revoke", "no such record in the buffer", str(revoke["id"]))
    refused = acts.registry.action(revoke["id"])
    assert (refused["state"], refused["detail"]) == ("refused", "no such record in the buffer")
    assert acts.gh.removed == []
    await acts.refuse_label(7, "buffer:keep", "nothing to keep", "98")  # what a run from before may still refuse
    await acts.refuse_label(7, "buffer:cancel", "there is no round in progress to cancel", "99")  # an action's name
    assert "Ignoring `buffer:cancel`" in posted(acts)[-1]


async def test_kill_job_kills_by_id(acts):
    killed = []
    acts.jobs = SimpleNamespace(client=SimpleNamespace(kill=killed.extend))
    await acts.kill_job("4242")
    assert killed == ["4242"]


async def test_prep_cancel_counts_a_round_the_request_resumed_as_its_own(acts, gateway):
    """A request that resumes sends `resume`: the round runs for it, and is charged to it, from then on."""
    await acts.plan(7, ROUND, await admitted(acts))
    for record, starter in ((U937, "page"), (BCSS, "prep:8")):
        number = acts.registry.send_action(f"/datasets/{record}/actions", "go", actor=starter)["number"]
        acts.registry.append_entry("dataset", number, stage="failed")
    mine = acts.registry.send_action(f"/datasets/{U937}/actions", "resume", actor="prep:8", root="o/buffers#8")
    theirs = acts.registry.send_action(f"/datasets/{BCSS}/actions", "resume", actor="page")
    for action in (mine, theirs):
        acts.registry.append_entry("dataset", action["number"], stage="testing")
    assert await acts.prep_cancel(8, [U937, BCSS]) == [U937]  # the round a person resumed is theirs now


async def test_prep_cancel_cancels_only_the_dataset_rounds_this_request_started(acts, gateway):
    await acts.plan(7, ROUND, await admitted(acts))  # syncs the catalog
    mine = acts.registry.send_action(f"/datasets/{U937}/actions", "go", actor="prep:8", root="o/buffers#8")
    theirs = acts.registry.send_action(f"/datasets/{BCSS}/actions", "go", actor="prep:9", root="o/buffers#9")
    for action in (mine, theirs):
        acts.registry.append_entry("dataset", action["number"], stage="matching")
    assert await acts.prep_cancel(8, [U937, BCSS, "never-started"]) == [U937]
    cancels = [(sent[1], sent[3].actor) for sent in gateway.sent if sent[2] == "cancel"]
    assert cancels == [(mine["number"], "prep:8")]
    acts.registry.append_entry("dataset", mine["number"], stage="cancelled")
    assert await acts.prep_cancel(8, [U937]) == []  # settled: nothing to cancel


async def test_comment_plan_reposts_once_per_dropped_set(acts):
    await acts.plan(7, ROUND, await admitted(acts))
    await acts.comment_plan(7, ROUND)
    await acts.comment_plan(7, ROUND, {BCSS: "data:ineligible on o/data#5"})
    await acts.comment_plan(7, ROUND, {BCSS: "data:ineligible on o/data#5"})
    bodies = posted(acts)
    assert len(bodies) == 2 and "**Dropped**" in bodies[1] and f"- `{BCSS}`: data:ineligible" in bodies[1]
    assert "1 in the pool" in bodies[1] and f"| `{BCSS}` |" not in bodies[1]
    await acts.comment_plan(7, ROUND, {BCSS: "x", U937: "y"})
    assert len(posted(acts)) == 3 and acts.gh.comments == {}  # the timeline, never the issue


# -- bindings and the manual drop


async def test_read_binding_found_hosts_and_copy(acts):
    await acts.plan(7, ROUND, await admitted(acts))
    write_binding(acts, U937, ["https://zenodo.org/api/records/1/files/a.tif/content"])
    info = await acts.read_binding(ROUND, U937)
    assert info.found and info.errors == [] and info.manual == []
    assert info.hosts == ["conda.anaconda.org", "files.pythonhosted.org", "pypi.org", "repo.prefix.dev", "zenodo.org"]
    assert info.sources == ["zenodo.org"]  # where its files are: no package host
    copied = acts.cfg.paths.state_dir / "rounds" / ROUND / "bindings" / f"{U937}.yaml"
    assert Path(info.path) == copied and info.hash == hashlib.sha256(copied.read_bytes()).hexdigest()


async def test_read_binding_manual_when_host_not_allowed(acts):
    await acts.plan(7, ROUND, await admitted(acts))
    urls = ["https://drive.google.com/uc?export=download&id=1", "manual://x/b.zip::m.png"]
    write_binding(acts, BCSS, urls, snippet="png-pairs")
    info = await acts.read_binding(ROUND, BCSS)
    assert info.found and info.hosts == []
    assert info.sources == []  # dropped files are read from the cache: no source is asked
    assert info.manual == [
        ["https://drive.google.com/uc?export=download&id=1", "file-0"],
        ["manual://x/b.zip", "b.zip"],
    ]


async def test_a_binding_read_fails_when_buffer_api_cannot_be_asked(acts, server, monkeypatch):
    """Could not ask is neither approved nor not approved: the read fails and Temporal runs it again, and the
    dataset is not sent to the manual drop."""
    await acts.plan(7, ROUND, await admitted(acts))
    write_binding(acts, U937, ["https://zenodo.org/api/records/1/files/a.tif/content"])
    server.service.hosts.base_policy.write_text("not = = toml")  # buffer-api answers `usable: null`
    with pytest.raises(RegistryError):
        await acts.read_binding(ROUND, U937)

    def down(*args, **kwargs):
        raise RegistryError(None, "buffer-api not reached")

    monkeypatch.setattr(acts.registry, "dataset_hosts", down)
    with pytest.raises(RegistryError):
        await acts.read_binding(ROUND, U937)


async def test_a_stage_job_is_not_given_a_host_approved_for_another_dataset(acts, server):
    await acts.plan(7, ROUND, await admitted(acts))
    write_binding(acts, BCSS, ["https://data.example.org/b.zip::m.png"], snippet="png-pairs")
    row = {"host": "data.example.org", "record": "rec-other", "state": "approved", "at": "t", "by": "page",
           "kind": "dataset", "number": 1, "round": ""}  # fmt: skip
    server.service.ledger.put_host_approvals([row])  # the csub policy holds it: for another dataset
    info = await acts.read_binding(ROUND, BCSS)
    assert info.manual == [["https://data.example.org/b.zip", "b.zip"]] and info.hosts == []
    server.service.ledger.put_host_approvals([{**row, "record": BCSS}])
    info = await acts.read_binding(ROUND, BCSS)
    assert info.manual == [] and "data.example.org" in info.hosts


async def test_a_round_reads_a_record_from_a_catalog_copy_that_is_made_again(acts):
    await acts.plan(7, ROUND, await admitted(acts))
    record = acts._plan(ROUND)["rows"][0]["id"]
    before = acts._record(ROUND, record)
    shutil.rmtree(acts.cfg.paths.catalog(acts._pins(ROUND).catalog_ref))  # the keeper removed the round's copy
    assert acts._record(ROUND, record) == before


async def test_read_binding_missing_or_wrong_record(acts):
    await acts.plan(7, ROUND, await admitted(acts))
    info = await acts.read_binding(ROUND, U937)
    assert not info.found and info.errors and "no prepared dataset at" in info.errors[0]
    path = write_binding(acts, U937, ["https://zenodo.org/a.tif"])
    path.write_text(path.read_text().replace(f"record: {U937}", "record: other"))
    reindex(path.parent, {})
    info = await acts.read_binding(ROUND, U937)
    assert not info.found and "names record 'other'" in info.errors[0]


async def test_a_round_whose_harness_reads_no_time_is_handed_no_binding_of_a_series(acts):
    """A plan may wait for its approval while a dataset is prepared again: the round copies the binding that is
    saved when it stages, and one pinned to a harness that reads no time axis refuses a dataset bound as a series,
    so no stage job of it starts."""
    await acts.plan(7, ROUND, await admitted(acts))
    assert acts._pins(ROUND).axes == "czyx"  # the test's harness names no axes: what a reader could always present
    path = write_binding(acts, U937, ["https://zenodo.org/a.tif"])
    assert (await acts.read_binding(ROUND, U937)).found
    bound = {"binding": hashlib.sha256(path.read_bytes()).hexdigest(), "access": ["frame"]}
    (path.parent / "shapes.json").write_text(json.dumps({**bound, "raw": [{"t": 450, "c": 3, "y": 2048, "x": 2048}]}))
    info = await acts.read_binding(ROUND, U937)
    assert not info.found and info.errors == [f"{U937}: the round's harness reads no time axis"]
    pins_file = acts.cfg.paths.state_dir / "rounds" / ROUND / "pins.json"
    pins_file.write_text(json.dumps({**json.loads(pins_file.read_text()), "axes": "tczyx"}))
    assert (await acts.read_binding(ROUND, U937)).found  # a round whose harness reads time stages it


async def test_read_binding_needs_the_manifest_mia_data_published_for_it(acts):
    """Spec §4.2: a binding.yaml alone (placed by hand, or edited after the crops were verified) is not prepared."""
    await acts.plan(7, ROUND, await admitted(acts))
    path = write_binding(acts, U937, ["https://zenodo.org/a.tif"])
    (path.parent / "manifest.json").unlink()
    info = await acts.read_binding(ROUND, U937)
    assert not info.found and "matching manifest.json" in info.errors[0]
    reindex(path.parent, {})
    assert (await acts.read_binding(ROUND, U937)).found
    path.write_text(path.read_text() + "# edited after verification\n")
    assert not (await acts.read_binding(ROUND, U937)).found


async def test_verify_drop_moves_files_and_writes_manifest(acts, server):
    await acts.plan(7, ROUND, await admitted(acts))
    write_binding(acts, BCSS, ["manual://x/b.zip::m.png", "manual://x/b.zip::n.png"], snippet="png-pairs")
    await acts.read_binding(ROUND, BCSS)
    cache = acts.cfg.paths.raw_root / BCSS
    (cache / "incoming").mkdir(parents=True)
    (cache / "incoming" / "b.zip").write_bytes(b"zipbytes")
    acts.registry.put_asset("raw", BCSS, {"state": "waiting-drop", "last_used": 1.0})
    before = time.time()
    result = await acts.verify_drop(ROUND, BCSS)
    validators = {"size": 8, "sha256": hashlib.sha256(b"zipbytes").hexdigest()}
    assert result.ok and result.placed == ["b.zip"] and result.missing == []
    assert (cache / cache_key("manual://x/b.zip", validators)).read_bytes() == b"zipbytes"
    assert not (cache / "incoming" / "b.zip").exists()
    entry = read_manifest(cache)["manual://x/b.zip"]
    assert entry["validators"] == validators and entry["source"] == "manual"
    row = acts.registry.asset("raw", BCSS)  # no longer waiting-drop, and just used: these files exist nowhere
    assert row["state"] == "ready" and row["last_used"] >= before  # else, so the keeper's hold rule spares them
    assert (await acts.verify_drop(ROUND, BCSS)).ok  # idempotent: the manifest already has it


async def test_verify_drop_takes_a_file_whose_entry_holds_no_bytes(acts, server):
    """files.json lists the URL from a HEAD (validators, no file under its key): the dropped file is still taken."""
    from mia_buffers.drop import merge_manifest

    await acts.plan(7, ROUND, await admitted(acts))
    write_binding(acts, BCSS, ["manual://x/b.zip::m.png"], snippet="png-pairs")
    await acts.read_binding(ROUND, BCSS)
    cache = acts.cfg.paths.raw_root / BCSS
    merge_manifest(cache, {"manual://x/b.zip": {"validators": {"size": 8}, "source": "head"}})
    (cache / "incoming").mkdir(parents=True)
    (cache / "incoming" / "b.zip").write_bytes(b"zipbytes")
    result = await acts.verify_drop(ROUND, BCSS)
    assert result.ok and result.placed == ["b.zip"]
    entry = read_manifest(cache)["manual://x/b.zip"]
    assert entry["source"] == "manual" and (cache / cache_key("manual://x/b.zip", entry["validators"])).is_file()


async def test_verify_drop_rejects_symlink_and_empty_file(acts):
    await acts.plan(7, ROUND, await admitted(acts))
    write_binding(acts, BCSS, ["manual://x/a.zip", "manual://x/b.zip", "manual://x/c.zip"], snippet="png-pairs")
    await acts.read_binding(ROUND, BCSS)
    cache = acts.cfg.paths.raw_root / BCSS
    (cache / "incoming").mkdir(parents=True)
    (cache / "incoming" / "a.zip").write_bytes(b"")
    os.symlink("/etc/hostname", cache / "incoming" / "b.zip")
    result = await acts.verify_drop(ROUND, BCSS)
    assert not result.ok and result.placed == [] and result.missing == ["a.zip", "b.zip", "c.zip"]
    assert not (cache / "files.json").exists() and (cache / "incoming" / "a.zip").exists()


# -- the stage job's output and registration


def staged_dir(acts, record_id):
    """<staged_root>/<levels key>/<record>/<artifact>: the id from the binding read_binding copied into the round,
    the plan row's voxel size and plan digest, and the round's pins."""
    round_dir = acts.cfg.paths.state_dir / "rounds" / ROUND
    binding_hash = hashlib.sha256((round_dir / "bindings" / f"{record_id}.yaml").read_bytes()).hexdigest()
    row = next(row for row in json.loads((round_dir / "plan.json").read_text())["rows"] if row["id"] == record_id)
    voxel = {axis: size for axis, size in row["voxel_size_nm"].items() if size is not None}
    pins = json.loads((round_dir / "pins.json").read_text())
    artifact = artifact_id(
        binding_hash,
        "p256-l1-2-4",
        voxel,
        pins["harness_commit"],
        pins["env_digest"],
        row["plan_digest"],
        pins.get("stage_version", ""),
    )
    return acts.cfg.paths.staged_root / "p256-l1-2-4" / record_id / artifact


async def test_a_harness_commit_that_keeps_the_staging_version_keeps_the_volume(acts, tmp_path):
    """A round pins the staging version its harness names, and a record's volume is identified by it: a round
    pinned to another commit and environment of the same version looks for the same artifact, one pinned to
    another version or to a harness that names none does not."""
    named = tmp_path / "hsnap" / "src" / "mia_harness" / "STAGE_VERSION"  # the snapshot of the pinned commit
    named.parent.mkdir(parents=True)
    named.write_text("1\n")
    await planned_and_bound(acts)
    assert acts._pins(ROUND).stage_version == "1"
    first = acts._artifact(ROUND, U937)
    assert staged_dir(acts, U937).name == first
    pins_file = acts.cfg.paths.state_dir / "rounds" / ROUND / "pins.json"
    pins = json.loads(pins_file.read_text())

    def pinned(**changed) -> str:
        pins_file.write_text(json.dumps({**pins, **changed}))
        return acts._artifact(ROUND, U937)

    assert pinned(harness_commit="i" * 40, env_digest="f" * 64) == first
    assert pinned(stage_version="2") != first
    assert pinned(stage_version="") != first
    assert pinned(stage_version="", harness_commit="i" * 40) != pinned(stage_version="")  # as it was: by the commit


async def test_a_round_asks_for_scales_only_of_a_pinned_harness_that_reads_them(acts, tmp_path):
    """A round's harness is pinned at admission and a dataset may be bound to a reader of scales after it: under a
    definition that asks for the source's levels, a rule names a row's scales only under a pin that reads them."""
    acts.registry.put_dataset(BCSS, raw_scales=[[{"y": 2, "x": 2}, {"y": 4, "x": 4}]])
    set_spec(acts, spec_text().replace("use_source_multiscales: false", "use_source_multiscales: true"))
    pins = await admitted(acts)
    assert not pins.reads_scales
    await acts.plan(7, ROUND, pins)
    round_dir = acts.cfg.paths.state_dir / "rounds" / ROUND

    def planned() -> dict:
        rows = json.loads((round_dir / "plan.json").read_text())["rows"]
        return next(row for row in rows if row["id"] == BCSS)

    finest = planned()
    assert "use_source_multiscales" not in finest["plan_rule"]  # a harness that reads no scales is not asked for them
    (round_dir / "plan.json").unlink()  # the round as one admitted under a harness that reads scales plans it
    await acts.plan(7, ROUND, dataclasses.replace(pins, reads_scales=True))
    assert planned()["plan_rule"]["use_source_multiscales"] is True
    module = tmp_path / "hsnap" / "src" / "mia_harness" / "scales.py"  # the snapshot of the pinned commit
    module.parent.mkdir(parents=True, exist_ok=True)
    module.write_text("")
    (round_dir / "pins.json").unlink()
    assert (await admitted(acts)).reads_scales


async def planned_and_bound(acts, record_id: str = U937) -> None:
    """Admit and plan the round and copy the record's binding in: the staged directory's id is built from it."""
    await acts.plan(7, ROUND, await admitted(acts))
    write_binding(acts, record_id, ["https://zenodo.org/a.tif"])
    await acts.read_binding(ROUND, record_id)


async def test_prepare_stage_makes_workspace_and_dirs(acts):
    await planned_and_bound(acts)
    workspace = Path(await acts.prepare_stage(7, ROUND, U937))
    assert workspace == acts.cfg.paths.work_root / "issue-7" / ROUND / f"stage-{U937}"
    assert yaml.safe_load((workspace / "record.yaml").read_text())["id"] == U937
    assert yaml.safe_load((workspace / "binding.yaml").read_text())["record"] == U937
    assert (acts.cfg.paths.raw_root / U937).is_dir() and acts._building_dir(ROUND, U937).is_dir()
    assert not staged_dir(acts, U937).exists()  # the final directory appears only when read_stage publishes it
    rebuilt = Path(await acts.prepare_stage(7, ROUND, U937, 1))  # a degraded pyramid's rebuild: its own dirs
    assert rebuilt == workspace.with_name(f"stage-{U937}-r1") and acts._building_dir(ROUND, U937, 1).is_dir()
    assert acts._building_dir(ROUND, U937, 1) != acts._building_dir(ROUND, U937)


async def test_prepare_stage_writes_plan_rule_and_voxel_size(acts):
    await planned_and_bound(acts)
    workspace = Path(await acts.prepare_stage(7, ROUND, U937))
    rule = json.loads((workspace / "plan-rule.json").read_text())
    row = acts._row(ROUND, U937)
    assert rule == {
        "artifact_id": staged_dir(acts, U937).name,
        "levels_key": "p256-l1-2-4",
        "harness_commit": "h" * 40,
        "env_digest": "d" * 64,
        "rule": row["plan_rule"],
    }
    assert rule["rule"]["samples"] and rule["rule"]["patch"] == 256
    assert json.loads((workspace / "voxel_size.json").read_text()) == {
        "z": {"nm": 1.0, "source": "synthetic"},  # a 2D record: the plane axis its stack keeps
        "y": {"nm": 45.0718, "source": "record"},
        "x": {"nm": 45.0718, "source": "record"},
    }


async def test_prepare_stage_refuses_a_row_without_a_sample_rule(acts, monkeypatch):
    await planned_and_bound(acts)
    row = {key: value for key, value in acts._row(ROUND, U937).items() if key != "plan_rule"}
    monkeypatch.setattr(acts, "_row", lambda round_id, record: row)
    stale = r"plan row has no sample rule \(planned before sparse staging\): re-plan the buffer"
    with pytest.raises(ApplicationError, match=stale):  # a plan from before the deploy: permanent, re-plan
        await acts.prepare_stage(7, ROUND, U937)


def test_voxel_size_json_names_each_axis_source():
    two_d = {"dims": "2D", "family": "lm", "modality_group": "confocal", "voxel_size_nm": {"y": 200, "x": 180.5}}
    assert voxel_size_json({**two_d, "assumed": ["y"]}) == {
        "z": {"nm": 1.0, "source": "synthetic"},
        "y": {"nm": 200.0, "source": "assumed", "basis": "(lm, confocal) catalog median"},
        "x": {"nm": 180.5, "source": "record"},
    }
    three_d = {"dims": "3D", "family": "em", "modality_group": "FIB-SEM", "voxel_size_nm": {"z": 8, "y": 4, "x": None}}
    assert voxel_size_json(three_d) == {"z": {"nm": 8.0, "source": "record"}, "y": {"nm": 4.0, "source": "record"}}
    unknown = {"dims": "2D", "family": None, "modality_group": None, "voxel_size_nm": {"y": 300, "x": 300}}
    assert voxel_size_json({**unknown, "assumed": ["y", "x"]})["y"]["basis"] == "other family median"
    lm_other = {**unknown, "family": "lm", "modality_group": "holography"}  # a modality the table has no row for
    assert voxel_size_json({**lm_other, "assumed": ["y"]})["y"]["basis"] == "lm family median"


def build_dir(acts, job_key: str) -> Path:
    return staged_dir(acts, U937).parent / f".building-{staged_dir(acts, U937).name}-{job_key}"


async def test_failed_stage_gives_the_rounds_binding_hash_artifact_and_report(acts):
    await planned_and_bound(acts)
    building = build_dir(acts, "buf-7-stage")
    building.mkdir(parents=True)
    (building / "stage.json").write_text('{"ok": false, "errors": ["boom"]}')
    held = acts.failed_stage(ROUND, U937, "buf-7-stage")
    binding = acts._binding_path(ROUND, U937)
    assert held["binding_hash"] == hashlib.sha256(binding.read_bytes()).hexdigest()
    assert held["artifact"] == acts._artifact(ROUND, U937)
    assert held["binding"] == binding.read_text()
    assert held["row"] == acts._row(ROUND, U937)
    assert held["report"] == '{"ok": false, "errors": ["boom"]}'


async def test_failed_stage_without_its_build_has_no_report(acts):
    await planned_and_bound(acts)
    held = acts.failed_stage(ROUND, U937, "buf-7-stage")
    assert held["report"] is None and held["artifact"] == acts._artifact(ROUND, U937)
    assert acts.failed_stage(ROUND, U937, "../escape")["report"] is None


async def test_failed_stage_of_a_record_the_round_does_not_hold_is_none(acts):
    await planned_and_bound(acts)
    assert acts.failed_stage(ROUND, "12345678", "buf-7-stage") is None
    (acts._round_dir(ROUND) / "bindings" / f"{U937}.yaml").unlink()
    assert acts.failed_stage(ROUND, U937, "buf-7-stage") is None
    assert acts.failed_stage("i9-e99", U937, "buf-7-stage") is None


async def test_failed_stage_of_a_damaged_round_raises(acts):
    await planned_and_bound(acts)
    with pytest.raises(ValueError):
        acts.failed_stage("not a round", U937, "buf-7-stage")
    with pytest.raises(ValueError):
        acts.failed_stage(ROUND, "../x", "buf-7-stage")
    (acts._round_dir(ROUND) / "plan.json").write_text("not json")
    with pytest.raises(ValueError):
        acts.failed_stage(ROUND, U937, "buf-7-stage")


async def test_read_stage_reduces_report(acts, server):  # read_stage registers what it read
    await planned_and_bound(acts)
    assert (await acts.read_stage(ROUND, U937)).errors == ["stage.json is missing, unreadable or not a JSON object"]
    write_stage_json(staged_dir(acts, U937))
    result = await acts.read_stage(ROUND, U937)
    assert result.ok and result.volumes == 1 and result.errors == []
    (staged_dir(acts, U937) / "stage.json").write_text(
        json.dumps(
            {"ok": False, "volumes": [], "errors": ["boom"], "host_not_allowed": {"host": "h.example", "chain": []}}
        )
    )
    result = await acts.read_stage(ROUND, U937)
    assert not result.ok and result.errors == ["boom"] and result.host_not_allowed == "h.example"


async def test_register_dataset_against_live_service(acts, server):
    await planned_and_bound(acts)
    write_stage_json(staged_dir(acts, U937))
    await acts.create_buffer(ROUND, ROUND)
    result = await acts.register_dataset(ROUND, U937, ROUND)
    assert result.registered == [f"{U937}/v0.zarr"] and result.refused == {}
    import httpx

    status = httpx.get(f"{server}/buffers/{ROUND}/status").json()
    assert status["config"]["spec_name"] == "microscopy-foundation-pretrain" and status["volumes"] == 1
    artifact = staged_dir(acts, U937).name  # the volume references the artifact, not the directory
    assert httpx.get(f"{server}/assets/staged/{artifact}").json()["refs"] == [ROUND]


async def test_the_pin_says_whether_a_volume_is_cut_or_its_planes_dealt(acts, tmp_path):
    pin_harness(acts, tmp_path, "2")
    await planned_and_bound(acts)
    write_stage_json(staged_dir(acts, U937))
    await acts.create_buffer(ROUND, ROUND)
    assert (await acts.register_dataset(ROUND, U937, ROUND)).registered == [f"{U937}/v0.zarr"]
    [volume] = Ledger(acts.ledger_path).live_volumes(ROUND)
    assert volume.cut is not None and volume.cut["axis"] == "z" and volume.dims == "2D"  # 25 planes of 2048²
    assert not any(volume.split_planes.values())
    staged = staged_dir(acts, U937)  # the artifact of the round as pinned: another pin looks for another
    pins_file = acts.cfg.paths.state_dir / "rounds" / ROUND / "pins.json"
    pins_file.write_text(json.dumps({**json.loads(pins_file.read_text()), "stage_version": "1"}))
    dealt = plane_round(acts._pins(ROUND).stage_version)
    volumes = volume_bodies(acts._row(ROUND, U937), staged, acts._spec(ROUND), planes=dealt)
    assert "cut" not in volumes[0][1] and sum(len(planes) for planes in volumes[0][1]["split_planes"].values()) == 25


async def test_register_dataset_writes_a_reference_only_under_the_round_lock(acts, server):
    """Given the record's lock, the registration writes the volumes only while the round holds it, and renews
    it: the keeper takes that lock before it deletes a pyramid no buffer references."""
    import httpx

    await planned_and_bound(acts)
    write_stage_json(staged_dir(acts, U937))
    await acts.create_buffer(ROUND, ROUND)
    owner = f"mia-buffers {ROUND} {U937}"
    lock, locks = ["raw", U937, owner], lock_dir(acts.cfg)
    never_taken = await acts.register_dataset(ROUND, U937, ROUND, lock)
    assert never_taken.lost and never_taken.registered == []
    assert locks.take("raw", U937, "keeper", 900)
    assert (await acts.register_dataset(ROUND, U937, ROUND, lock)).lost  # the keeper has it
    assert httpx.get(f"{server}/buffers/{ROUND}/status").json()["volumes"] == 0
    locks.release("raw", U937, "keeper")

    assert (await acts.take_lock("raw", U937, owner, 900)).ok
    path = locks.path("raw", U937)
    aged = time.time() - 600  # most of the lease is gone when the registration starts
    path.write_text(json.dumps({**json.loads(path.read_text()), "heartbeat_at": aged}))
    held = await acts.register_dataset(ROUND, U937, ROUND, lock)
    assert held.registered == [f"{U937}/v0.zarr"] and not held.lost
    assert json.loads(path.read_text())["heartbeat_at"] > aged + 500  # renewed
    assert httpx.get(f"{server}/buffers/{ROUND}/status").json()["volumes"] == 1


async def test_register_dataset_raises_when_buffer_api_is_down(acts, server):
    """An outage is retried by Temporal, not turned into refused volumes (which would fail the dataset)."""
    await planned_and_bound(acts)
    write_stage_json(staged_dir(acts, U937))
    await acts.create_buffer(ROUND, ROUND)
    acts.registry = Registry("http://127.0.0.1:9")
    with pytest.raises(RegistryError) as error:
        await acts.register_dataset(ROUND, U937, ROUND)
    assert error.value.status is None


async def test_large_stage_json_with_many_sampled_volumes_is_read_and_registered(acts, server):
    """30 three-channel volumes with 4,096-value samples make stage.json ~5 MB, past the
    1 MiB cap the generic job-JSON reader uses; read_stage and register_dataset must still read it."""
    await planned_and_bound(acts)
    staged = write_stage_json(staged_dir(acts, U937))
    report = json.loads((staged / "stage.json").read_text())
    base = report["volumes"][0]
    sample = [[float(v) for v in range(4096)] for _ in range(3)]
    report["volumes"] = [{**base, "path": f"v{i}.zarr", "intensity_sample": sample} for i in range(30)]
    (staged / "stage.json").write_text(json.dumps(report, indent=2))
    assert (staged / "stage.json").stat().st_size > 1 << 20
    result = await acts.read_stage(ROUND, U937)
    assert result.ok and result.volumes == 30 and result.errors == []
    await acts.create_buffer(ROUND, ROUND)
    registered = await acts.register_dataset(ROUND, U937, ROUND)
    assert len(registered.registered) == 30 and registered.refused == {}


# -- labels and comments


async def test_set_stage_writes_the_subjects_stage_and_one_entry(acts):
    state = BufferState(7, round_id=ROUND, stage="plan-review")
    await acts.set_stage(7, "plan-review", state, "approve the plan")
    await acts.set_stage(7, "plan-review", state, "approve the plan")
    subject = acts.registry.timeline("buffer", 7)["subject"]
    assert (subject["key"], subject["stage"], subject["revision"]) == (SPEC_NAME, "plan-review", 2)
    assert f"name: {SPEC_NAME}" in subject["data"]["spec"] and subject["status"] == "needs human"
    bodies = posted(acts)
    assert len(bodies) == 1 and "`buffer:plan-review`" in bodies[0] and "approve the plan" in bodies[0]
    assert [x["name"] for x in acts.gh.issues[7]["labels"]] == ["buffer:planning"]  # a round writes no label
    await acts.set_stage(7, "serving")  # outside a round: the stage alone
    assert acts.registry.timeline("buffer", 7)["subject"]["stage"] == "serving" and len(posted(acts)) == 1


async def test_a_datasets_entry_links_the_records_of_its_jobs(acts):
    """`**Jobs:**` under a dataset's servable or failed entry: the record of each job it ran, none for a job that
    left no record."""
    root = acts.cfg.paths.work_root
    staged = root / "issue-7" / ROUND / "stage-u937"
    write_submitted(layout_of(root), staged, service="mia-buffers", key="k", job_id="5", request={})
    await acts.comment(7, "`u937` failed: stage job 5 exited with code 1", "dataset r u937 failed", [str(staged)])
    await acts.comment(7, "`bcss` is servable", "dataset r bcss servable")
    failed, servable = posted(acts)
    assert f"**Jobs:** [stage-u937]({acts.cfg.service.url.rstrip('/')}/#job/issue-7/{ROUND}/stage-u937)\n" in failed
    assert "**Jobs:**" not in servable


async def test_a_state_that_names_positions_links_the_jobs_its_pass_has_yet_to_link(acts, monkeypatch):
    """A round that reads its pool from its plan sends rows as numbers by position: the result's `Jobs` line
    is made from the positions marked `in_pass`, each job in the workspace of its record and its rebuild. It
    links as many jobs as fit an entry, the heaviest datasets' first, and counts the rest."""
    await acts.plan(7, ROUND, await admitted(acts))
    rows = acts._rows(ROUND)
    first, second = (row.record for row in rows)
    for record, rebuild in ((first, 0), (second, 2)):
        workspace = acts._stage_workspace(7, ROUND, record, rebuild)
        write_submitted(
            layout_of(acts.cfg.paths.work_root), workspace, service="mia-buffers", key="k", job_id="5", request={}
        )
    rows[0].status, rows[0].in_pass = "servable", True
    rows[1].status, rows[1].step, rows[1].rebuilds, rows[1].in_pass = "staging", "job", 2, True
    state = BufferState(7, round_id=ROUND, steps=True, pool_size=2, rows=pack(rows), pass_stage="sourcing")
    line = acts._shown(state)
    assert f"[stage-{first}](" in line and f"[stage-{second}-r2](" in line and "Not listed" not in line
    heavy, light = sorted(rows, key=lambda row: -row.weight)
    assert heavy.weight > light.weight
    monkeypatch.setattr(acts_module, "JOBS_ROOM", 250)  # room for one link
    line = acts._shown(state)
    assert f"[stage-{heavy.record}" in line and f"[stage-{light.record}" not in line
    assert line.endswith("Not listed: up to 1 more job, each linked from its dataset's row on the board.\n")
    monkeypatch.setattr(acts_module, "JOBS_ROOM", 55_000)
    rows[0].in_pass = False  # a result linked it
    line = acts._shown(dataclasses.replace(state, rows=pack(rows)))
    assert f"stage-{first}" not in line and f"[stage-{second}-r2](" in line


async def test_a_stage_pass_of_a_buffer_writes_its_start_and_its_result(acts):
    """spec job-records §3.6: a stage a round works or waits at starts a pass; the write of the next stage first
    writes the open pass's result, with a link to the record of each job it ran; a stage the buffer spec rests at
    is written by the result of the pass that ended there."""
    root = acts.cfg.paths.work_root
    staged = root / "issue-7" / ROUND / "stage-u937"
    write_submitted(
        layout_of(root), staged, service="mia-buffers", key="k", job_id="5", request={}
    )  # this job left a record
    state = BufferState(7, round_id=ROUND)
    await acts.set_stage(7, "sourcing", state)
    state.passes, state.pass_stage = {"sourcing": 1}, "sourcing"  # what the workflow keeps after the write
    state.pass_jobs = [str(staged), str(root / "issue-7" / ROUND / "fetch-u937-1")]
    state.result = "Of 2 datasets: 1 servable, 1 failed. <!-- forged -->"
    await acts.set_stage(7, "staged", state, "approve to serve it as it is", "the board")
    await acts.set_stage(7, "staged", state, "approve to serve it as it is", "the board")  # a retry adds nothing
    start, result, gate = posted(acts)
    assert start.startswith("**Stage:** `buffer:sourcing`") and "staged and registered" in start
    assert f"<!-- mia-buffers: stage {ROUND} sourcing -->" in start  # a first pass keeps the marker it always had
    assert result.startswith("**Result:** `buffer:sourcing`") and "1 servable" in result
    assert "<!-- forged" not in result and f"result {ROUND} sourcing 1 -->" in result
    assert f"**Jobs:** [stage-u937]({acts.cfg.service.url.rstrip('/')}/#job/issue-7/{ROUND}/stage-u937)\n" in result
    assert "fetch-u937-1" not in result  # a job that left no record is not listed
    assert gate.startswith("**Stage:** `buffer:staged`") and "approve to serve it" in gate and "the board" in gate
    assert acts.registry.timeline("buffer", 7)["subject"]["stage"] == "staged"
    # a round that works in steps keeps no list of the pass's jobs: the rows the pass has yet to link name them
    rows = [DatasetStatus("u937", "g", False, jobs=[str(staged)], in_pass=True), DatasetStatus("b", "g", False)]
    rows.append(DatasetStatus("old", "g", False, jobs=[str(staged.with_name("stage-old"))]))  # linked before
    stepped = dataclasses.replace(state, steps=True, pass_jobs=[], datasets=rows)
    assert acts._shown(stepped) == acts._shown(state) and "stage-u937" in acts._shown(stepped)

    # the pass that ends the round says so itself; the same entry moves the spec to where it rests
    state.passes, state.pass_stage, state.pass_jobs = {"sourcing": 1, "staged": 1}, "staged", []
    state.result = "Approved by human:alice: the buffer serves what is staged."
    await acts.set_stage(7, "serving", state, "approved below ready.min_fraction", "how to draw from it")
    bodies = posted(acts)
    serving = bodies[-1]
    assert len(bodies) == 4 and serving.startswith("**Result:** `buffer:staged`")
    assert "Approved by human:alice" in serving and "**Stage:**" not in serving
    assert "**serving**: approved below ready.min_fraction" in serving and "how to draw from it" in serving
    assert "The buffer spec rests at `buffer:serving`." in serving
    assert acts.registry.timeline("buffer", 7)["subject"]["stage"] == "serving"

    # with no pass open a stage has its own entry; a second pass of a stage has a start of its own
    state.pass_stage, state.result = "", ""
    await acts.set_stage(7, "stopped", state, "its volumes went missing")
    await acts.set_stage(7, "staged", state, "approve to serve it again")
    bodies = posted(acts)
    assert len(bodies) == 6 and bodies[4].startswith("**Stage:** `buffer:stopped`")
    assert bodies[5].startswith("**Stage:** `buffer:staged`") and f"stage {ROUND} staged 2 -->" in bodies[5]

    # stage_result writes a result where no stage write follows, and moves no stage
    state.passes, state.pass_stage = {"sourcing": 1, "staged": 2}, "staged"
    state.result = "Ended: a new round was started."
    await acts.stage_result(7, state)
    await acts.stage_result(7, state)  # once
    bodies = posted(acts)
    assert len(bodies) == 7 and bodies[6].startswith("**Result:** `buffer:staged`") and "a new round" in bodies[6]
    assert f"result {ROUND} staged 2 -->" in bodies[6] and "rests at" not in bodies[6]
    assert acts.registry.timeline("buffer", 7)["subject"]["stage"] == "staged"
    await acts.stage_result(7, BufferState(7, round_id=ROUND))  # no pass open: nothing to write
    assert len(posted(acts)) == 7

    # a run that began while `idle` was a stage carries an open `idle` pass: its result is written as any other
    state.passes, state.pass_stage, state.result = {"sourcing": 1, "staged": 2, "idle": 1}, "idle", "Kept by alice."
    await acts.set_stage(7, "serving", state)
    assert posted(acts)[-1].startswith("**Result:** `buffer:idle`") and "Kept by alice." in posted(acts)[-1]


async def test_a_write_for_a_subject_the_registry_does_not_know_fails(acts):
    with pytest.raises(RegistryError) as error:
        await acts.set_stage(9, "planning")
    assert error.value.status == 404


async def test_refusing_an_event_that_is_no_action_explains_and_touches_no_label(acts):
    acts.gh.issues[7]["labels"].append({"name": "buffer:approve"})
    await acts.refuse_label(7, "buffer:approve", "it is older than the plan", "12")
    assert "Ignoring `buffer:approve`: it is older than the plan" in posted(acts)[0]
    prep_issue(acts)
    await acts.refuse_label(8, "prep:go", "busy", "13")  # MiaPrep refuses a go while its round runs
    assert "Ignoring `prep:go`: busy" in posted(acts, "prep", 8)[0]
    assert acts.gh.removed == [] and acts.gh.comments == {}  # nothing is written to the issue
    with pytest.raises(ApplicationError):
        await acts.refuse_label(7, "data:go", "x", "12")


async def test_limits_come_from_config(acts):
    limits = await acts.limits()
    assert (limits.parallel, limits.walltime_min, limits.service_url) == (20, 120, "http://127.0.0.1:8765")
    assert (limits.poll_minutes, limits.lock_ttl_s) == (2, 900)


async def test_register_dataset_refuses_malformed_volumes(acts, server):
    await planned_and_bound(acts)
    staged = write_stage_json(staged_dir(acts, U937))
    report = json.loads((staged / "stage.json").read_text())
    good = report["volumes"][0]
    escaped = {**good, "path": "../../elsewhere.zarr"}
    broken = {"path": "v2.zarr", "axes": "czyx"}  # no shape, no levels
    (staged / "stage.json").write_text(json.dumps({**report, "volumes": [escaped, broken, good]}))
    await acts.create_buffer(ROUND, ROUND)
    result = await acts.register_dataset(ROUND, U937, ROUND)
    assert result.registered == [f"{U937}/v0.zarr"]
    assert set(result.refused) == {f"{U937}/../../elsewhere.zarr", f"{U937}/v2.zarr"}
    assert "path" in result.refused[f"{U937}/../../elsewhere.zarr"]


async def test_read_stage_records_the_staged_and_raw_assets(acts, server):
    """What the stage job left on disk is registered with buffer-api: the staged artifact with every input its id
    hashes, and the record's raw cache from files.json, so later rounds and a retire can find them."""
    from mia_buffers.drop import merge_manifest

    await acts.plan(7, ROUND, await admitted(acts))
    write_binding(acts, U937, ["https://zenodo.org/api/records/1/files/a.tif/content"])
    info = await acts.read_binding(ROUND, U937)
    url = "https://zenodo.org/api/records/1/files/a.tif/content"
    merge_manifest(acts.cfg.paths.raw_root / U937, {url: {"validators": {"size": 12}, "source": "download"}})
    write_stage_json(staged_dir(acts, U937))
    assert (await acts.read_stage(ROUND, U937)).ok
    artifact = staged_dir(acts, U937).name
    staged = acts.registry.asset("staged", artifact)
    assert {key: staged[key] for key in ("record", "levels_key", "path", "artifact", "ok")} == {
        "record": U937,
        "levels_key": "p256-l1-2-4",
        "path": str(staged_dir(acts, U937)),
        "artifact": artifact,
        "ok": True,
    }
    assert (staged["binding_hash"], staged["harness_commit"], staged["env_digest"]) == (info.hash, "h" * 40, "d" * 64)
    assert staged["plan_digest"] == acts._row(ROUND, U937)["plan_digest"] != ""
    raw = acts.registry.asset("raw", U937)
    assert {key: raw[key] for key in ("path", "files")} == {
        "path": str(acts.cfg.paths.raw_root / U937),
        "files": {url: {"size": 12, "source": "download"}},
    }
    assert raw["state"] == "ready"  # at rest on disk: the keeper may take it when nothing holds it
    acts.cfg.service.url = server  # the service's worker routes refuse a client without the token
    with pytest.raises(RegistryError) as error:
        Registry.from_config(acts.cfg.service).put_asset("staged", artifact, {})
    assert error.value.status == 401


async def test_read_binding_reports_a_pyramid_staged_earlier_for_the_same_binding(acts, server):
    await acts.plan(7, ROUND, await admitted(acts))
    write_binding(acts, U937, ["https://zenodo.org/api/records/1/files/a.tif/content"])
    assert not (await acts.read_binding(ROUND, U937)).staged  # nothing registered yet
    artifact = staged_dir(acts, U937).name
    write_stage_json(staged_dir(acts, U937))
    await acts.read_stage(ROUND, U937)
    info = await acts.read_binding(ROUND, U937)
    assert info.staged and info.artifact == artifact
    (staged_dir(acts, U937) / "stage.json").unlink()  # registered but gone from disk: stage again
    assert not (await acts.read_binding(ROUND, U937)).staged
    write_stage_json(staged_dir(acts, U937).parent / "tmp")
    (staged_dir(acts, U937).parent / "tmp" / "stage.json").rename(staged_dir(acts, U937) / "stage.json")
    assert (await acts.read_binding(ROUND, U937)).staged
    write_binding(acts, U937, ["https://zenodo.org/api/records/1/files/b.tif/content"])  # a new binding
    info = await acts.read_binding(ROUND, U937)
    assert not info.staged and info.artifact not in ("", artifact)

    def down(*args, **kwargs):
        raise RegistryError(None, "buffer-api not reached")

    acts.registry.asset = down  # the pyramids buffer-api holds cannot be read: the binding is, nothing is reused
    info = await acts.read_binding(ROUND, U937)
    assert info.found and not info.staged


# -- locks, the quota, raw-cache state

A_TIF, B_ZIP = "https://zenodo.org/a.tif", "https://zenodo.org/b.zip"


async def bound_two_urls(acts) -> Path:
    """A planned round whose U937 binding lists a plain file and a zip member; returns the raw cache dir."""
    await acts.plan(7, ROUND, await admitted(acts))
    write_binding(acts, U937, [A_TIF, B_ZIP + "::m.tif"])
    await acts.read_binding(ROUND, U937)
    return acts.cfg.paths.raw_root / U937


async def test_check_quota(acts, server):
    await bound_two_urls(acts)
    real = acts.registry
    acts.registry = Registry("http://127.0.0.1:9")  # quota 0 is unlimited: the registry is not asked
    assert await acts.check_quota(ROUND, U937) == QuotaCheck(True)
    acts.cfg.quota.raw_bytes = 100
    with pytest.raises(RegistryError):  # an outage propagates: the workflow retries the activity
        await acts.check_quota(ROUND, U937)
    acts.registry = real
    real.put_asset("raw", "other-record", {"bytes": 90, "state": "ready"})
    assert await acts.check_quota(ROUND, U937) == QuotaCheck(True)  # within the quota, whatever the record's size
    assert real.asset("raw", U937) is None  # and nothing is written on the record's row
    real.put_asset("raw", "other-record", {"bytes": 110, "state": "ready"})
    assert await acts.check_quota(ROUND, U937) == QuotaCheck(False, over_by=10)  # over by what the cache holds
    assert real.asset("raw", U937) is None
    real.put_asset("raw", U937, {"bytes": 30, "state": "ready"})  # the record's own cache is part of the total
    assert await acts.check_quota(ROUND, U937) == QuotaCheck(False, over_by=40)


async def test_a_record_far_larger_upstream_than_the_quota_is_not_blocked(acts, server):
    """buffer-27716818: a 3.07 TB record against a 200 GB quota with 77 GB in the raw cache."""
    await bound_two_urls(acts)
    acts.cfg.quota.raw_bytes = 200e9
    acts.registry.put_asset("raw", "other-record", {"bytes": 76_974_997_628, "state": "ready"})
    plan_path = acts.cfg.paths.state_dir / "rounds" / ROUND / "plan.json"
    plan = json.loads(plan_path.read_text())
    for row in plan["rows"]:
        row["bytes"] = 3_065_477_030_677 if row["id"] == U937 else row["bytes"]
    plan_path.write_text(json.dumps(plan))
    assert await acts.check_quota(ROUND, U937) == QuotaCheck(True)
    assert acts.registry.asset("raw", U937) is None  # no `wanted` for the keeper to evict toward


async def test_raw_ready_reads_the_cache(acts):
    """A rebuild of a record whose files a person dropped: ready once the cache holds every url of the binding. A
    file counts when files.json lists it and its entry is on disk; a `<zip>::<member>` url counts when listed,
    only as itself (the zip's own entry says no more than that its validators are known)."""
    from mia_buffers.drop import merge_manifest

    cache, member = await bound_two_urls(acts), B_ZIP + "::m.tif"
    assert not await acts.raw_ready(ROUND, U937)
    merge_manifest(cache, {A_TIF: {"validators": {"size": 3}, "source": "download"}})
    merge_manifest(cache, {member: {"validators": {"size": 5}, "source": "members"}})
    assert not await acts.raw_ready(ROUND, U937)  # a HEAD's entry: no file kept
    (cache / cache_key(A_TIF, {"size": 3})).write_bytes(b"tif")
    assert await acts.raw_ready(ROUND, U937)
    (cache / cache_key(A_TIF, {"size": 3})).unlink()
    merge_manifest(cache, {B_ZIP: {"validators": {"size": 5}, "source": "download"}})
    assert not await acts.raw_ready(ROUND, U937)  # the zip's entry does not stand in for the file


async def test_raw_ready_and_a_staged_find_touch_last_used(acts, server):
    """What a (possibly waiting) buffer is about to use is touched, so the keeper's hold rule spares it: the raw
    row raw_ready asks about, and the staged row read_binding reports as reusable."""
    await planned_and_bound(acts)
    acts.registry.put_asset("raw", U937, {"state": "ready", "last_used": 1.0})
    before = time.time()
    await acts.raw_ready(ROUND, U937)
    assert acts.registry.asset("raw", U937)["last_used"] >= before
    write_stage_json(staged_dir(acts, U937))
    await acts.read_stage(ROUND, U937)
    artifact = staged_dir(acts, U937).name
    acts.registry.put_asset("staged", artifact, {"last_used": 1.0})
    before = time.time()
    assert (await acts.read_binding(ROUND, U937)).staged
    assert acts.registry.asset("staged", artifact)["last_used"] >= before


async def test_take_and_release_lock(acts):
    assert await acts.take_lock("raw", U937, "mia-buffers i7-e11 fetch", 900) == LockTaken(True)
    assert await acts.take_lock("raw", U937, "mia-buffers i7-e11 fetch", 900) == LockTaken(True)  # a retried take
    assert await acts.take_lock("raw", U937, "mia-data i1-e2 smoke", 900) == LockTaken(
        False, "mia-buffers i7-e11 fetch"
    )
    await acts.release_lock("raw", U937, "mia-data i1-e2 smoke")  # not the holder: the lock stays
    assert not (await acts.take_lock("raw", U937, "mia-data i1-e2 smoke", 900)).ok
    await acts.release_lock("raw", U937, "mia-buffers i7-e11 fetch")
    assert (await acts.take_lock("raw", U937, "mia-data i1-e2 smoke", 900)).ok
    assert (acts.cfg.paths.local_root / "locks" / "raw" / U937).is_file()


async def test_mark_asset_is_best_effort(acts, server):
    await acts.mark_asset("raw", U937, {"state": "waiting-drop"})
    await acts.mark_asset("raw", U937, {"job": "j9"})  # merged into the row
    assert acts.registry.asset("raw", U937) == {"state": "waiting-drop", "job": "j9"}
    acts.registry = Registry("http://127.0.0.1:9")
    await acts.mark_asset("raw", U937, {"state": "staging"})  # buffer-api down: logged, not raised


async def test_read_stage_sets_state_bytes_and_last_used(acts, server):
    await planned_and_bound(acts)
    staged = write_stage_json(staged_dir(acts, U937))
    assert (await acts.read_stage(ROUND, U937)).ok
    row = acts.registry.asset("staged", staged.name)
    assert row["state"] == "ready" and row["job"] is None and row["last_used"] > 0
    assert row["bytes"] == (staged / "stage.json").stat().st_size
    assert acts.registry.asset("raw", U937)["last_used"] > 0
    (staged / "stage.json").write_text(json.dumps({"ok": False, "volumes": [], "errors": ["boom"]}))
    assert not (await acts.read_stage(ROUND, U937)).ok
    assert acts.registry.asset("staged", staged.name)["state"] == "partial"


class SubmitOnce:
    """A job runner that builds the spec it is handed (so the hosts check runs) and answers job id j42."""

    def __init__(self):
        self.specs = []

    async def submit(self, key, build):
        self.specs.append(build())
        return "j42"


async def test_submit_checks_hosts_and_marks_the_staged_row(acts, server, monkeypatch, tmp_path):
    from autodev.jobs import JobSpec
    from mia_buffers.models import StageJobArgs

    def spec(cfg_, args, snap):  # the hosts are what the activity checks; the real spec is test_buffers_jobspec's
        return JobSpec("job", "true", args.workspace, 1, allow_hosts=args.hosts)

    await bound_two_urls(acts)
    acts.jobs = SubmitOnce()
    monkeypatch.setattr(acts_module, "snapshot", lambda cfg_, sha, tokens: tmp_path / "snap")
    monkeypatch.setattr(acts_module, "stage_job", spec)
    pins = await admitted(acts)
    stage_workspace = await acts.prepare_stage(7, ROUND, U937)
    with pytest.raises(ApplicationError, match="not allowed by the csub policy: evil.example"):
        await acts.submit("k1", StageJobArgs(stage_workspace, ROUND, pins, U937, ["evil.example"], [1, 2, 4], 256))
    acts._building_dir(ROUND, U937).rmdir()  # the keeper's sweep took it between prepare and submit
    args = StageJobArgs(stage_workspace, ROUND, pins, U937, ["zenodo.org"], [1, 2, 4], 256)
    assert await acts.submit("k2", args) == "j42" and args.out == str(acts._building_dir(ROUND, U937))
    assert acts._building_dir(ROUND, U937).is_dir()  # the job's `out` mount exists again
    row = acts.registry.asset("staged", staged_dir(acts, U937).name)
    assert row == {
        "state": "staging",
        "ok": False,
        "job": "j42",
        "record": U937,
        "levels_key": "p256-l1-2-4",
        "path": str(staged_dir(acts, U937)),  # where read_stage publishes it
    }
    assert acts.registry.asset("raw", U937) is None  # the raw row is written when the stage's report is read
    acts.registry = Registry("http://127.0.0.1:9")  # the rows are best effort: the job id still comes back
    assert await acts.submit("k2", args) == "j42"


async def test_a_job_writes_only_to_its_workspace_and_its_datasets_directories(acts, server, monkeypatch, tmp_path):
    """Automatic approval trusts the host a job reports because the job can write to nothing but its workspace,
    its own dataset's raw cache and the pyramid it builds (spec host-ledger §4); a stage of files a person dropped
    writes only the pyramid."""
    from mia_buffers.models import StageJobArgs
    from mia_data import jobspec as data_jobspec

    await bound_two_urls(acts)
    acts.jobs = SubmitOnce()
    monkeypatch.setattr(acts_module, "snapshot", lambda cfg_, sha, tokens: tmp_path / "snap")
    # the fixture's pins name no harness checkout: the real stage_job is built over a pin taken as admitted
    monkeypatch.setattr(data_jobspec, "assert_pin", lambda cfg_, pins_: None)
    monkeypatch.setattr(data_jobspec, "harness_snapshot", lambda cfg_, commit: tmp_path / "hsnap")
    pins = await admitted(acts)
    workspace = await acts.prepare_stage(7, ROUND, U937)
    for writable in (True, False):
        args = StageJobArgs(workspace, ROUND, pins, U937, ["zenodo.org"], [1, 2, 4], 256, cache_writable=writable)
        await acts.submit(f"k-{writable}", args)
    out, raw = str(acts._building_dir(ROUND, U937)), str(acts.cfg.paths.raw_root / U937)
    assert [spec.rw_mounts for spec in acts.jobs.specs] == [[raw, out], [out]]
    assert all(spec.workspace == workspace for spec in acts.jobs.specs)


# -- the cache keeper


@pytest.fixture
def keeper_server(acts, tmp_path):
    """A buffer-api scanning the activities' own roots, wanting the worker token `t`, and the registry client."""
    import threading

    from mia_buffers.api import BufferService, make_server
    from mia_buffers.ledger import Ledger

    paths = acts.cfg.paths
    paths.staged_root.mkdir(parents=True, exist_ok=True)
    (paths.storage_root / "unprepared").mkdir()  # an empty storage root reads as unmounted
    service = BufferService(
        Ledger(tmp_path / "keeper.sqlite"),
        token="t",
        storage_root=paths.storage_root,
        raw_root=paths.raw_root,
        staged_root=paths.staged_root,
    )
    srv = make_server(service, "127.0.0.1", 0)
    threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True).start()
    acts.registry = Registry(f"http://127.0.0.1:{srv.server_address[1]}", "t")
    yield acts.registry
    acts.registry.close()
    srv.shutdown()


def staged_artifact(acts, name: str, size: int) -> Path:
    artifact = acts.cfg.paths.staged_root / "p256-l1-2-4" / "rec" / name
    artifact.mkdir(parents=True)
    (artifact / "stage.json").write_text("{}")
    (artifact / "v0.bin").write_bytes(b"x" * size)
    return artifact


def referenced(registry, artifact: str) -> None:
    """Register a volume of buffer `b` staged as `artifact`, so the buffer references it."""
    from test_buffers_api import CFG, body

    registry.request("PUT", "/buffers/b", json=CFG)
    registry.request("PUT", "/buffers/b/volumes/v", json={**body(), "artifact": artifact})


def catalog_not_due(acts) -> None:
    mark = acts.cfg.paths.state_dir / "keeper" / "catalog-synced-at"
    mark.parent.mkdir(parents=True, exist_ok=True)
    mark.write_text(str(int(__import__("time").time())))


async def test_keep_evicts_a_free_staged_asset_under_quota(acts, keeper_server, monkeypatch):
    import time

    from mia_buffers import cli
    from mia_core.fs import dir_bytes

    registry = keeper_server
    monkeypatch.setattr(cli, "catalog_snapshot", lambda cfg_, ref, tokens: CATALOG)
    acts.gh_catalog.refs["main"] = REF
    free, held = staged_artifact(acts, "free", 1000), staged_artifact(acts, "held", 10)
    referenced(registry, "held")
    old = time.time() - 49 * 3600  # unused longer than quota.hold_hours (48)
    for key in ("free", "held"):
        registry.put_asset("staged", key, {"last_used": old})
    acts.cfg.quota.staged_bytes, acts.cfg.quota.headroom_bytes = dir_bytes(held) + 100, 0

    dry = await acts.keep(dry_run=True)
    assert dry.errors == [] and dry.scanned == 2 and dry.new == 0
    assert dry.evicted == ["staged free"] and free.is_dir() and registry.asset("staged", "free")["state"] == "ready"
    assert dry.catalog == f"{REF} (6 records)" and registry.catalogs()  # due: no mark file yet
    last = registry.request("GET", "/keeper")  # the pass, for the page
    assert last["dry_run"] is True and last["evicted"] == ["staged free"] and last["at"] > old

    report = await acts.keep()
    assert report.errors == [] and report.catalog == ""  # synced a pass ago
    assert report.evicted == ["staged free"] and not free.exists() and held.is_dir()
    row = registry.asset("staged", "free")
    assert row["state"] == "evicted" and row["bytes"] == 0 and row["evicted_at"] > old
    assert registry.asset("staged", "held")["state"] == "ready"
    assert report.over_quota == {} and acts.gh.comments == {}
    assert registry.request("GET", "/keeper")["dry_run"] is False
    assert (await acts.keep()).evicted == []  # under quota now


async def test_keep_spares_an_artifact_a_buffer_registered_since_the_plan(acts, keeper_server, monkeypatch):
    """A buffer reuses a pyramid (registers it, taking no lock) between the keeper's plan and its eviction: the
    keeper reads the row again under the lock and leaves the artifact."""
    import time

    from mia_buffers import cli
    from mia_core.fs import dir_bytes

    registry = keeper_server
    monkeypatch.setattr(cli, "catalog_snapshot", lambda cfg_, ref, tokens: CATALOG)
    acts.gh_catalog.refs["main"] = REF
    free, held = staged_artifact(acts, "free", 1000), staged_artifact(acts, "held", 10)
    referenced(registry, "held")
    for key in ("free", "held"):
        registry.put_asset("staged", key, {"last_used": time.time() - 49 * 3600})
    acts.cfg.quota.staged_bytes, acts.cfg.quota.headroom_bytes = dir_bytes(held) + 100, 0
    real_take = acts_module.take_or_holder

    def register_then_take(*args):
        referenced(registry, "free")  # the buffer's registration lands after the plan, before the lock
        return real_take(*args)

    monkeypatch.setattr(acts_module, "take_or_holder", register_then_take)
    report = await acts.keep()
    assert report.evicted == [] and free.is_dir() and registry.asset("staged", "free")["state"] == "ready"
    assert report.locked == ["staged free (referenced since the plan)"]


def evictable(acts, registry, monkeypatch) -> Path:
    """A staged pyramid of the record `rec` that no buffer references, unused past the hold, with the staged
    quota so low that the keeper plans to evict it."""
    from mia_buffers import cli
    from mia_core.fs import dir_bytes

    monkeypatch.setattr(cli, "catalog_snapshot", lambda cfg_, ref, tokens: CATALOG)
    acts.gh_catalog.refs["main"] = REF
    free, held = staged_artifact(acts, "free", 1000), staged_artifact(acts, "held", 10)
    referenced(registry, "held")
    for key in ("free", "held"):
        registry.put_asset("staged", key, {"last_used": time.time() - 49 * 3600})
    acts.cfg.quota.staged_bytes, acts.cfg.quota.headroom_bytes = dir_bytes(held) + 100, 0
    return free


async def test_keep_leaves_a_pyramid_a_round_reuses_under_the_record_lock(acts, keeper_server, monkeypatch):
    """Reuse wins: a round comes for a pyramid the keeper is about to evict and holds the record's lock from its
    look to its reference. The keeper leaves the pyramid while the lock is held, and afterwards because a buffer
    references it."""
    registry = keeper_server
    free = evictable(acts, registry, monkeypatch)
    assert (await acts.keep(dry_run=True)).evicted == ["staged free"]  # planned
    owner = "mia-buffers i7-e11 rec"
    assert (await acts.take_lock("raw", "rec", owner, 900)).ok
    report = await acts.keep()
    assert report.evicted == [] and free.is_dir() and report.locked == [f"staged free ({owner})"]
    referenced(registry, "free")  # the round's registration, under the lock (the buffer's volume is now this one)
    await acts.release_lock("raw", "rec", owner)
    report = await acts.keep()
    assert "staged free" not in report.evicted and free.is_dir()
    assert registry.asset("staged", "free")["state"] == "ready"


async def test_a_round_registers_nothing_while_the_keeper_evicts(acts, keeper_server, monkeypatch):
    """Eviction wins: the keeper holds the record's lock from its last look at the pyramid to the deletion. A
    round that comes for the pyramid meanwhile gets neither the lock nor a reference written, and finds the
    pyramid gone once the keeper is done."""
    import asyncio

    registry = keeper_server
    free = evictable(acts, registry, monkeypatch)
    owner, seen = "mia-buffers i7-e11 rec", {}
    real_evict = acts_module.evict_path

    def round_then_evict(path, roots):  # in the keeper's thread, after its look and before the removal
        seen["take"] = acts_module.take_or_holder(lock_dir(acts.cfg), "raw", "rec", owner, 900)
        seen["register"] = asyncio.run(acts.register_dataset(ROUND, "rec", "b", ["raw", "rec", owner]))
        return real_evict(path, roots)

    monkeypatch.setattr(acts_module, "evict_path", round_then_evict)
    report = await acts.keep()
    assert seen["take"] == (False, "keeper") and seen["register"].lost and seen["register"].registered == []
    assert report.evicted == ["staged free"] and not free.exists()
    row = registry.asset_row("staged", "free")
    assert row["data"]["state"] == "evicted" and not row.get("refs")
    assert (await acts.take_lock("raw", "rec", owner, 900)).ok  # the keeper is done: the round's look finds it gone


async def test_keep_reports_a_held_set_over_quota_and_writes_nothing_to_github(acts, keeper_server, caplog):
    from mia_core.fs import dir_bytes

    registry = keeper_server
    catalog_not_due(acts)
    held, fresh = staged_artifact(acts, "held", 10), staged_artifact(acts, "fresh", 10)  # fresh: scanned just now
    referenced(registry, "held")
    acts.gh.issues[9] = {"number": 9, "body": "", "labels": [{"name": "bug"}]}  # newer, but not a buffer issue
    acts.cfg.quota.staged_bytes, acts.cfg.quota.headroom_bytes = 1, 0
    over_by = dir_bytes(held) + dir_bytes(fresh) - 1
    for _ in range(2):
        report = await acts.keep()
        assert report.errors == [] and report.evicted == [] and report.over_quota == {"staged": over_by}
    assert held.is_dir() and fresh.is_dir()
    # the Cache view shows the keeper's report; no issue is commented on (spec webapp-actions §6)
    assert acts.gh.comments == {} and f"over quota by {over_by} bytes" in caplog.text
    assert acts.registry.request("GET", "/keeper")["over_quota"] == {"staged": over_by}
    dry = await acts.keep(dry_run=True)
    assert dry.over_quota == {}


OLD_COPY, YOUNG_COPY = "a" * 40, "b" * 40  # copies are named after their commit


def _copy(acts, kind: str, name: str, days: float) -> Path:
    """A read-only copy of the kind, named `name`, that was last given out `days` ago."""
    path = acts.cfg.paths.copies()[kind] / name
    (path / "sub").mkdir(parents=True)
    (path / "sub" / "file").write_text("x")
    subprocess.run(["chmod", "-R", "a-w", str(path)], check=True)
    stamp = time.time() - days * 86400
    os.utime(path, (stamp, stamp))
    return path


def copies_noted(acts, days: float = 31) -> Path:
    """The keeper has been running with the noting of uses for `days`: the mark it removes copies by."""
    mark = acts.cfg.paths.state_dir / "keeper" / "copies-noted-since"
    mark.parent.mkdir(parents=True, exist_ok=True)
    mark.write_text(str(int(time.time() - days * 86400)))
    return mark


async def test_keep_removes_the_copies_no_job_was_given_for_thirty_days(acts, keeper_server):
    catalog_not_due(acts)
    copies_noted(acts)
    old = {kind: _copy(acts, kind, OLD_COPY, 31) for kind in acts.cfg.paths.copies()}
    young = _copy(acts, "snippets", YOUNG_COPY, 29)
    making = _copy(acts, "snippets", f".{OLD_COPY}.tmp", 31)
    other = _copy(acts, "snippets", "notes", 31)  # no commit's copy: somebody's directory
    outside = acts.cfg.paths.work_root / "issue-1"
    outside.mkdir()
    os.utime(outside, (0, 0))
    named = sorted(f"{kind} {OLD_COPY}" for kind in old)

    dry = await acts.keep(dry_run=True)
    assert dry.removed_copies == named and all(path.is_dir() for path in old.values())
    report = await acts.keep()
    assert report.errors == [] and report.removed_copies == named
    assert not any(path.exists() for path in old.values())
    assert young.is_dir() and making.is_dir() and other.is_dir() and outside.is_dir()
    assert [entry.name for entry in young.parent.iterdir() if entry.name.endswith(".gone")] == []


async def test_keep_removes_no_copy_until_uses_were_noted_for_thirty_days(acts, keeper_server):
    """A copy made before uses were noted has the time it was made, whatever job reads it since."""
    catalog_not_due(acts)
    old = _copy(acts, "snippets", OLD_COPY, 31)
    mark = acts.cfg.paths.state_dir / "keeper" / "copies-noted-since"
    assert (await acts.keep(dry_run=True)).removed_copies == [] and not mark.exists()
    report = await acts.keep()  # the first pass only says since when
    assert report.removed_copies == [] and time.time() - float(mark.read_text()) < 60
    copies_noted(acts, 29)
    assert (await acts.keep()).removed_copies == [] and old.is_dir()
    copies_noted(acts, 31)
    assert (await acts.keep()).removed_copies == [f"snippets {OLD_COPY}"] and not old.exists()


async def test_keep_deletes_what_a_removal_that_was_cut_off_left_behind(acts, keeper_server):
    catalog_not_due(acts)
    copies_noted(acts)
    left = _copy(acts, "harness", f".{OLD_COPY}.gone", 0)
    assert (await acts.keep(dry_run=True)).removed_copies == [] and left.is_dir()
    report = await acts.keep()
    assert report.errors == [] and report.removed_copies == [] and not left.exists()


async def test_keep_out_of_time_removes_no_more_copies_and_reports_no_error(acts, keeper_server, monkeypatch):
    catalog_not_due(acts)
    copies_noted(acts)
    old = _copy(acts, "catalog", OLD_COPY, 31)
    monkeypatch.setattr(acts_module, "COPY_PASS_S", 0)
    report = await acts.keep()
    assert report.errors == [] and report.removed_copies == [] and old.is_dir()


async def test_keep_goes_on_after_a_copy_that_fails_and_names_only_what_it_removed(acts, keeper_server, monkeypatch):
    catalog_not_due(acts)
    copies_noted(acts)
    failing, used, unused = (_copy(acts, "snippets", letter * 40, 31) for letter in "cde")
    left = _copy(acts, "snippets", f".{'f' * 40}.gone", 0)
    from mia_data import jobspec as data_jobspec

    real_delete = data_jobspec._delete

    def delete(tree: Path) -> None:  # the share refuses two deletions
        if tree in (left, failing.with_name(f".{failing.name}.gone")):
            raise OSError(f"cannot delete {tree.name}")
        real_delete(tree)

    def drop(cfg, copy: Path, now: float) -> bool:
        if copy == used:
            return False  # given out since the look
        return real_drop(cfg, copy, now)

    real_drop = acts_module.drop_copy
    monkeypatch.setattr(data_jobspec, "_delete", delete)
    monkeypatch.setattr(acts_module, "drop_copy", drop)
    report = await acts.keep()
    assert report.removed_copies == [f"snippets {unused.name}"] and not unused.exists() and used.is_dir()
    assert [error.split(":")[0] for error in report.errors] == ["copies", "copies"]
    assert left.name in report.errors[0] and failing.name in report.errors[1]


async def test_a_round_reads_a_record_off_the_workers_loop(acts, monkeypatch):
    """Reading a record may make its catalog copy again: a fetch and an extract, which must not hold the loop."""
    await acts.plan(7, ROUND, await admitted(acts))
    real, loops = acts_module.catalog_snapshot, []

    def snapshot(*args):
        try:
            loops.append(asyncio.get_running_loop())
        except RuntimeError:
            pass  # a thread of its own
        return real(*args)

    monkeypatch.setattr(acts_module, "catalog_snapshot", snapshot)
    await acts.read_binding(ROUND, U937)
    assert loops == []


async def test_keep_resets_stale_builds_and_removes_old_building_dirs(acts, keeper_server):
    import time

    registry = keeper_server
    catalog_not_due(acts)

    class Csub:
        def status(self, job_ids):
            if job_ids == ["3"]:
                raise RuntimeError("csub down")
            return {"1": [], "2": [SimpleNamespace(terminal=True)], "4": [SimpleNamespace(terminal=False)]}[job_ids[0]]

    acts.jobs = SimpleNamespace(client=Csub())
    for key, job in (("s", "2"), ("down", "3"), ("running", "4")):
        registry.put_asset("staged", key, {"state": "staging", "job": job})
    record_dir = acts.cfg.paths.staged_root / "p256-l1-2-4" / "rec"
    old, young = record_dir / ".building-old", record_dir / ".building-young"
    old.mkdir(parents=True)
    young.mkdir()
    stamp = time.time() - 49 * 3600
    os.utime(old, (stamp, stamp))

    empty_old, empty_young = acts.cfg.paths.raw_root / "phantom", acts.cfg.paths.raw_root / "fresh"
    empty_old.mkdir(parents=True)
    empty_young.mkdir()
    os.utime(empty_old, (stamp, stamp))

    dry = await acts.keep(dry_run=True)
    assert dry.stale == ["staged s missing"] and dry.removed_building == [str(old)]
    assert dry.removed_empty == [str(empty_old)] and empty_old.is_dir()
    assert old.is_dir() and registry.asset("staged", "s")["state"] == "staging"
    report = await acts.keep()
    assert report.errors == [] and report.stale == dry.stale and report.removed_building == [str(old)]
    assert report.removed_empty == [str(empty_old)] and not empty_old.exists() and empty_young.is_dir()
    assert registry.asset("raw", "phantom") is None  # never registered
    assert not old.exists() and young.is_dir()
    assert registry.asset("staged", "s") == {"state": "missing", "job": None}
    assert registry.asset("staged", "down")["state"] == registry.asset("staged", "running")["state"] == "staging"


async def test_keep_reports_failed_steps_without_raising(acts):
    from temporalio.testing import ActivityEnvironment

    acts.registry = Registry("http://127.0.0.1:9")
    acts.cfg.quota.staged_bytes = 1
    env, beats = ActivityEnvironment(), []
    env.on_heartbeat = lambda *details: beats.append(details[0])
    report = await env.run(acts.keep)
    assert beats == [
        "sync datasets",
        "sync assets",
        "buffers",
        "stale builds",
        "evict staged",
        "evict raw",
        "copies",
        "blocks",
        "catalog sync",
    ]
    steps = [error.split(":")[0] for error in report.errors]
    assert steps == [
        "sync datasets",
        "sync assets",
        "buffers",
        "stale builds",
        "evict staged",
        "blocks",
        "catalog sync",
    ]
    assert report.scanned == 0 and report.evicted == []


async def test_keep_heartbeats_through_a_long_step(acts, monkeypatch):
    """Review fix: a background task heartbeats while one step (here a slow datasets sync) runs."""
    from temporalio.testing import ActivityEnvironment

    monkeypatch.setattr(acts_module, "KEEPER_HEARTBEAT_S", 0.02)
    acts.registry = Registry("http://127.0.0.1:9")
    env, beats, enough = ActivityEnvironment(), [], threading.Event()

    def beat(*details) -> None:
        beats.append(details[0])
        if beats.count("sync datasets") >= 4:
            enough.set()

    def slow_sync() -> dict:  # the step ends once the task behind it has beaten four times
        assert enough.wait(10)
        return {}

    monkeypatch.setattr(acts.registry, "sync_datasets", slow_sync)
    env.on_heartbeat = beat
    await env.run(acts.keep)
    assert beats[0] == "sync datasets" and beats.count("sync datasets") >= 4


async def test_keep_spares_a_raw_cache_whose_lock_a_job_holds(acts, keeper_server):
    import time

    from mia_core.fs import dir_bytes
    from mia_data.jobspec import lock_dir

    registry = keeper_server
    catalog_not_due(acts)
    cache = acts.cfg.paths.raw_root / "rec"
    cache.mkdir()
    (cache / "a.tif").write_bytes(b"x" * 100)
    registry.put_asset("raw", "rec", {"last_used": time.time() - 49 * 3600})
    acts.cfg.quota.raw_bytes, acts.cfg.quota.headroom_bytes = 1, 0
    locks = lock_dir(acts.cfg)
    assert locks.take("raw", "rec", "buffer-7-stage", 900)  # a buffer staging from this cache

    for dry_run in (True, False):
        report = await acts.keep(dry_run=dry_run)
        assert report.evicted == [] and report.locked == ["raw rec (buffer-7-stage)"] and cache.is_dir()
    assert report.errors == [] and report.over_quota == {"raw": dir_bytes(cache) - 1}
    locks.release("raw", "rec", "buffer-7-stage")
    report = await acts.keep()
    assert report.evicted == ["raw rec"] and report.locked == [] and not cache.exists()
    assert registry.asset("raw", "rec")["state"] == "evicted" and locks.holder("raw", "rec") is None


async def test_keep_evicts_a_download_used_a_minute_ago_once_its_record_has_a_pyramid(acts, keeper_server):
    """Dev, 2026-12-26: a round of 710 datasets filled the raw cache, the buffer's versions held every download
    and each had been used within two days, so the keeper evicted nothing and 94 datasets waited on the quota."""
    import time

    registry = keeper_server
    catalog_not_due(acts)
    cache = acts.cfg.paths.raw_root / "rec"
    cache.mkdir()
    (cache / "a.tif").write_bytes(b"x" * 100)
    registry.put_asset("raw", "rec", {"last_used": time.time() - 60})
    acts.cfg.quota.raw_bytes, acts.cfg.quota.headroom_bytes = 1, 0
    report = await acts.keep()
    assert report.evicted == [] and report.over_quota["raw"] > 0 and cache.is_dir()  # no pyramid yet: held

    staged_artifact(acts, "art", 10)
    referenced(registry, "art")  # a buffer serves the record's crops, and holds the pyramid alone
    assert registry.asset("raw", "rec")["state"] == "ready"
    report = await acts.keep()
    assert report.errors == [] and report.evicted == ["raw rec"] and not cache.exists()
    assert registry.asset("raw", "rec")["state"] == "evicted" and report.over_quota == {}


async def test_keep_marks_a_half_removed_artifact_missing(acts, keeper_server, monkeypatch):
    import time

    from mia_buffers import keeper

    registry = keeper_server
    catalog_not_due(acts)
    artifact = staged_artifact(acts, "art", 100)
    registry.put_asset("staged", "art", {"last_used": time.time() - 49 * 3600, "ok": True})
    acts.cfg.quota.staged_bytes, acts.cfg.quota.headroom_bytes = 1, 0

    def broken(path):
        raise OSError("device busy")

    monkeypatch.setattr(keeper.shutil, "rmtree", broken)
    report = await acts.keep()
    assert report.evicted == [] and len(report.errors) == 1 and "removing art" in report.errors[0]
    assert not artifact.exists() and registry.asset("staged", "art")["state"] == "missing"
    monkeypatch.undo()
    assert (await acts.keep()).errors == [] and registry.asset("staged", "art")["state"] == "missing"  # not reused


# -- publish by rename, the status board, events, retire, the keeper's lifecycle signals


def staged_into(directory: Path, artifact_id: str | None = None, **report) -> Path:
    """write_stage_json into a directory that may exist already (prepare_stage made it)."""
    if directory.exists():
        directory.rmdir()
    staged = write_stage_json(directory, artifact_id=artifact_id)
    if report:
        (staged / "stage.json").write_text(json.dumps({**json.loads((staged / "stage.json").read_text()), **report}))
    return staged


async def test_read_stage_publishes_by_rename_and_reuses_an_existing_artifact(acts, server):
    await planned_and_bound(acts)
    await acts.prepare_stage(7, ROUND, U937)
    final, building = staged_dir(acts, U937), acts._building_dir(ROUND, U937)
    assert building == final.parent / f".building-{final.name}-{job_key(7, ROUND, U937)}"
    staged_into(building, final.name)
    assert (await acts.read_stage(ROUND, U937)).ok
    assert not building.exists() and (final / "stage.json").is_file()
    assert acts.registry.asset("staged", final.name)["path"] == str(final)
    assert (await acts.read_stage(ROUND, U937)).ok  # a retry after the rename reads the published directory
    await acts.prepare_stage(7, ROUND, U937)  # staged again (a race, a lost registry row): the first copy wins
    staged_into(building, final.name, volumes=[])
    result = await acts.read_stage(ROUND, U937)
    assert result.ok and result.volumes == 1 and not building.exists()
    assert json.loads((final / "stage.json").read_text())["artifact"]["id"] == final.name
    await acts.prepare_stage(7, ROUND, U937, 1)  # a rebuild of a degraded pyramid: the fresh build replaces it
    staged_into(acts._building_dir(ROUND, U937, 1), final.name, volumes=[])
    result = await acts.read_stage(ROUND, U937, 1)
    assert result.ok and result.volumes == 0 and not acts._building_dir(ROUND, U937, 1).exists()
    assert len(list(final.parent.glob(f".building-stale-{final.name}-*"))) == 1  # the broken one, for the sweep


async def test_read_stage_leaves_a_failed_build_for_the_keeper(acts, server):
    await planned_and_bound(acts)
    await acts.prepare_stage(7, ROUND, U937)
    building = acts._building_dir(ROUND, U937)
    staged_into(building, ok=False, errors=["boom"])
    result = await acts.read_stage(ROUND, U937)
    assert not result.ok and result.errors == ["boom"]
    assert (building / "stage.json").is_file() and not staged_dir(acts, U937).exists()
    assert acts.registry.asset("staged", staged_dir(acts, U937).name)["state"] == "partial"
    staged_into(staged_dir(acts, U937), ok=False)  # a failed build left in the final directory
    (building / "stage.json").unlink()
    staged_into(building, staged_dir(acts, U937).name)
    assert (await acts.read_stage(ROUND, U937)).ok  # the good build replaces it; the failed one is set aside
    assert json.loads((staged_dir(acts, U937) / "stage.json").read_text())["ok"] is True
    [aside] = staged_dir(acts, U937).parent.glob(".building-stale-*")
    assert json.loads((aside / "stage.json").read_text())["ok"] is False


async def test_read_stage_leaves_an_unchecked_build_unpublished(acts, server):
    """`harness stage` wrote `ok: true` with its geometry check and a null verification `ok`; the job ended before
    `harness check-stage` set it true: no pyramid is published for later rounds to reuse, the build stays for the
    `.building-*` sweep, and a pyramid published with such a report before is not reused either."""
    await planned_and_bound(acts)
    await acts.prepare_stage(7, ROUND, U937)
    building, final = acts._building_dir(ROUND, U937), staged_dir(acts, U937)
    unchecked = {"checks": {"geometry": {"mismatches": []}}, "ok": None, "harness_commit": None}
    staged_into(building, final.name, verification=unchecked)
    result = await acts.read_stage(ROUND, U937)
    assert not result.ok and result.errors[0].startswith("stage.json says ok but records no check")
    assert (building / "stage.json").is_file() and not final.exists()
    building.rename(final)  # published before the check was required: a reuse reads it
    result = await acts.read_stage(ROUND, U937)
    assert not result.ok and result.errors[0].startswith("stage.json says ok but records no check")


async def test_read_stage_of_a_failed_stage_leaves_the_raw_row_ready_with_its_bytes(acts, server):
    """A stage that failed after its reader took a file whole: the raw cache is recorded as it is on disk, at rest,
    so its bytes count toward the quota and the keeper can evict it."""
    from mia_buffers.drop import merge_manifest

    await planned_and_bound(acts)
    await acts.prepare_stage(7, ROUND, U937)
    cache = acts.cfg.paths.raw_root / U937
    merge_manifest(cache, {"https://zenodo.org/a.tif": {"validators": {"size": 3}, "source": "download"}})
    (cache / ("0" * 64)).write_bytes(b"abc")
    staged_into(acts._building_dir(ROUND, U937), ok=False, errors=["boom"])
    assert not (await acts.read_stage(ROUND, U937)).ok
    raw = acts.registry.asset("raw", U937)
    assert raw["state"] == "ready" and raw["bytes"] >= 3
    assert raw["files"] == {"https://zenodo.org/a.tif": {"size": 3, "source": "download"}}


async def test_read_stage_refuses_a_foreign_artifact_id(acts, server):
    """A build whose stage.json names another artifact is not published: it stays for the `.building-*` sweep."""
    await planned_and_bound(acts)
    await acts.prepare_stage(7, ROUND, U937)
    building, final = acts._building_dir(ROUND, U937), staged_dir(acts, U937)
    staged_into(building, "f" * 16)
    result = await acts.read_stage(ROUND, U937)
    assert not result.ok and result.errors == [
        f"stage.json artifact id {'f' * 16!r} is not the expected {final.name!r}"
    ]
    assert (building / "stage.json").is_file() and not final.exists()
    assert acts.registry.asset("staged", final.name)["state"] == "partial"


async def test_publish_refusal_survives_the_error_caps(acts, server):
    """The refusal leads the errors and its id is cut short, so `texts()`' 20-item and 500-char caps keep it."""
    await planned_and_bound(acts)
    building, final = acts._building_dir(ROUND, U937), staged_dir(acts, U937)
    report = {"ok": True, "errors": [f"e{i}" for i in range(30)], "artifact": {"id": "f" * 1000}}
    out = acts._publish(ROUND, U937, report, building, final)
    assert (
        out["ok"] is False
        and out["errors"][0] == f"stage.json artifact id {'f' * 63 + '…'!r} is not the expected {final.name!r}"
    )
    assert texts(out["errors"])[0] == out["errors"][0]
    missing = acts._publish(ROUND, U937, {"ok": True}, building, final)  # no artifact block at all
    assert missing["errors"] == [f"stage.json artifact id None is not the expected {final.name!r}"]


async def test_publish_does_not_rewrite_stage_json(acts, server):
    """The harness writes the whole artifact block; the worker only renames the build."""
    await planned_and_bound(acts)
    await acts.prepare_stage(7, ROUND, U937)
    building = staged_into(acts._building_dir(ROUND, U937), staged_dir(acts, U937).name)
    before = (building / "stage.json").read_bytes()
    assert (await acts.read_stage(ROUND, U937)).ok
    assert (staged_dir(acts, U937) / "stage.json").read_bytes() == before


async def test_set_stage_writes_the_event(acts, server):
    import httpx

    state = BufferState(7, round_id=ROUND)
    for stage in ("planning", "plan-review", "sourcing", "new", "staged", "serving"):  # `new` has no event
        await acts.set_stage(7, stage, state, "x" * 300)
    events = httpx.get(f"{server}/buffers/{ROUND}/events").json()["events"]
    assert [event["kind"] for event in events] == ["planning", "plan-review", "sourcing", "staged", "serving"]
    assert {(event["issue"], event["detail"]) for event in events} == {(7, "x" * 200)}
    # a write scheduled before a stage was renamed says the old word: the stage and its event are the new one
    for old, now in (("idle", "serving"), ("ready", "serving"), ("needs-human", "stopped")):
        await acts.set_stage(7, old, state, "below the floor")
        assert httpx.get(f"{server}/buffers/{ROUND}/events").json()["events"][-1]["kind"] == now
        assert acts.registry.timeline("buffer", 7)["subject"]["stage"] == now
    live, acts.registry = acts.registry, Registry("http://127.0.0.1:9")
    with pytest.raises(RegistryError):  # buffer-api down: the stage is not written, so the activity is retried
        await acts.set_stage(7, "serving", state)
    assert live.timeline("buffer", 7)["subject"]["stage"] == "stopped" and acts.gh.comments == {}


async def test_mark_dataset_and_retire(acts, server):
    await planned_and_bound(acts)
    pins = await admitted(acts)
    await acts.create_buffer(ROUND, ROUND)
    [buffer] = acts.registry.buffers()
    plan_text = (acts.cfg.paths.state_dir / "rounds" / ROUND / "plan.json").read_text()
    assert buffer["config"]["plan_hash"] == plan_hash(plan_text)
    assert buffer["config"]["recipe"]["harness_commit"] == pins.harness_commit
    assert acts.registry.request("GET", f"/buffers/{ROUND}/events")["events"] == []  # create_buffer writes none
    assert await acts.live_buffers(7) == [ROUND] and await acts.live_buffers(70) == []  # this subject's alone
    unfinished = ["sourcing", "staged"]  # what a round that holds no version asks for: versions a lost run left
    assert await acts.live_buffers(7, unfinished) == []  # no event says where this one stands
    await acts.buffer_event(ROUND, "sourcing", "")
    assert await acts.live_buffers(7, unfinished) == [ROUND] and await acts.live_buffers(70, unfinished) == []
    await acts.buffer_event(ROUND, "serving", "")
    assert await acts.live_buffers(7, unfinished) == [] and await acts.live_buffers(7) == [ROUND]
    work_root = acts.cfg.paths.work_root
    await acts.mark_dataset(ROUND, U937, "failed", job=str(work_root / "issue-7" / "stage-gone"))
    assert acts.registry.buffer_datasets(ROUND)[0]["job"] is None  # that job left no record: nothing to link
    layout_of(work_root).record_file("issue-7/stage-u937").parent.mkdir(parents=True)
    layout_of(work_root).record_file("issue-7/stage-u937").touch()
    await acts.mark_dataset(ROUND, U937, "servable", job=str(work_root / "issue-7" / "stage-u937"))
    await acts.mark_dataset(ROUND, U937, "exploded")  # refused by the service: logged, not raised
    assert [(row["record"], row["status"], row["job"]) for row in acts.registry.buffer_datasets(ROUND)] == [
        (U937, "servable", "issue-7/stage-u937")  # the address of the job's record, as the page links it
    ]
    # a write the workflow scheduled before the one on the board (the environment's activity: at the epoch) and
    # that starts after it changes nothing
    await ActivityEnvironment().run(acts.mark_dataset, ROUND, U937, "staging")
    assert acts.registry.buffer_datasets(ROUND)[0]["status"] == "servable"
    assert await acts.raw_ready(ROUND, U937) is False  # nothing fetched
    await acts.buffer_event(ROUND, "idle", "superseded")  # as a run that began while `idle` was a state writes it
    assert set(await acts.retire_buffer(ROUND, ROUND)) >= {"refs", "draws"}
    *_, idle, retired = acts.registry.request("GET", f"/buffers/{ROUND}/events")["events"]
    assert (idle["kind"], idle["issue"], idle["detail"]) == ("serving", 7, "superseded")
    assert (retired["kind"], retired["issue"], retired["detail"]) == ("retired", 7, "archive none")
    assert await acts.live_buffers(7) == []  # a retired version is not one a retire still has to release
    acts.registry = Registry("http://127.0.0.1:9")
    with pytest.raises(RegistryError):  # buffer-api away: the write is run again, and keeps its time
        await acts.mark_dataset(ROUND, U937, "staging")
    with pytest.raises(RegistryError):
        await acts.mark_board(ROUND, [[U937, "staging", "", None]])
    await acts.buffer_event(ROUND, "serving")  # best effort: logged, not raised
    with pytest.raises(RegistryError):  # the workflow retries a retire
        await acts.retire_buffer(ROUND, ROUND)


async def test_mark_board_writes_every_row_and_loses_a_tie_with_a_rows_own_write(acts, server):
    """`mark_board` puts the whole board as the workflow holds it. Its rows carry the instant before the time
    the workflow scheduled it, so a row's own write scheduled at the same time, which is never the older of the
    two, stays whichever of them starts first."""
    await planned_and_bound(acts)
    await admitted(acts)
    await acts.create_buffer(ROUND, ROUND)
    work_root = acts.cfg.paths.work_root
    layout_of(work_root).record_file("issue-7/stage-u937").parent.mkdir(parents=True)
    layout_of(work_root).record_file("issue-7/stage-u937").touch()
    await acts.mark_dataset(ROUND, U937, "staging")  # the row the board holds wrongly
    later = datetime.now(UTC) + timedelta(seconds=10)
    env = ActivityEnvironment()
    env.info = dataclasses.replace(env.info, scheduled_time=later)
    rows = [[U937, "servable", "", str(work_root / "issue-7" / "stage-u937")], ["bcss", "waiting-drop", "why", None]]
    await env.run(acts.mark_board, ROUND, rows)
    board = {row["record"]: row for row in acts.registry.buffer_datasets(ROUND)}
    assert (board[U937]["status"], board[U937]["job"]) == ("servable", "issue-7/stage-u937")
    assert (board["bcss"]["status"], board["bcss"]["reason"]) == ("waiting-drop", "why")
    assert board[U937]["updated_at"] < later.timestamp()
    await env.run(acts.mark_dataset, ROUND, U937, "failed", "lock lost")  # scheduled with the board, decided after
    await env.run(acts.mark_board, ROUND, rows)  # the board's write starts last: the row's own stays
    assert {row["record"]: row["status"] for row in acts.registry.buffer_datasets(ROUND)}[U937] == "failed"
    await env.run(acts.mark_board, ROUND, [[U937, "exploded", "", None]])  # refused by the service: logged, not raised


async def test_retire_of_a_round_never_registered_writes_its_retired_event(acts, server):
    """A round that ended before sourcing has `planning`/`plan-review` events but no config (create_buffer runs
    at sourcing): there are no refs to drop, and its `retired` event is still written so the page shows it over."""
    await acts.buffer_event(ROUND, "plan-review")
    assert await acts.retire_buffer(ROUND, ROUND) == {"refs": 0, "draws": 0, "archive": None}
    [planned, retired] = acts.registry.request("GET", f"/buffers/{ROUND}/events")["events"]
    assert (planned["kind"], retired["kind"], retired["detail"]) == ("plan-review", "retired", "never registered")


class FakeTemporal:
    """get_workflow_handle(id).signal(name, args=[...]) recorded as (id, name, args); `gone` ids raise not found."""

    def __init__(self, gone=()):
        self.sent, self.gone = [], set(gone)

    def get_workflow_handle(self, workflow_id):
        from temporalio.service import RPCError, RPCStatusCode

        temporal = self

        class Handle:
            async def signal(self, name, *, args):
                if workflow_id in temporal.gone:
                    raise RPCError("workflow not found", RPCStatusCode.NOT_FOUND, b"")
                temporal.sent.append((workflow_id, name, args))

        return Handle()


async def test_keeper_signals_degraded_revoked_and_retire(acts, keeper_server, monkeypatch):
    """spec buffer-states §3.3: a version nobody draws from stays `serving` and gets no signal until `idle_hours`
    and then `retire_after_days` have passed, when the keeper retires it."""
    from test_buffers_api import CFG, body

    registry, staged_root = keeper_server, acts.cfg.paths.staged_root

    def buffer(buffer_id, kinds, volumes=(), **config):
        registry.request("PUT", f"/buffers/{buffer_id}", json={**CFG, **config})
        for volume_id, present, *artifact in volumes:
            path = staged_root / buffer_id / volume_id
            if present:
                path.mkdir(parents=True)
            volume = {**body(), "path": str(path), "record": volume_id.split("/")[0]}
            if artifact:
                volume["artifact"] = artifact[0]
            registry.request("PUT", f"/buffers/{buffer_id}/volumes/{volume_id.replace('/', '%2F')}", json=volume)
        for kind in kinds:
            registry.event(buffer_id, kind)

    unused = {"idle_hours": 1, "retire_after_days": 0.01}  # retired once nobody drew for an hour and 864 s more
    buffer("i2-e3", ["planning", "serving"], [("rec-a/v0.zarr", False), ("rec-b/v0.zarr", False), ("rec-c/v0", True)])
    buffer("i4-e5", ["serving"], [("rec-d/v0", True)], idle_hours=1)  # no consumer for over an hour: it serves
    buffer("i16-e17", ["serving"], [("rec-h/v0", True, "art-h"), ("rec-i/v0", True, "art-i")])  # art-h is revoked
    registry.put_asset("staged", "art-h", {"quarantined": True, "quarantined_at": 1.0})
    buffer("i6-e7", ["serving"], **unused)
    buffer("i8-e9", ["serving"], **unused)  # its workflow is gone
    buffer("i10-e11", ["sourcing"], [("rec-e/v0", False)])  # still sourcing: not the keeper's to judge
    buffer("hand", ["serving"], **unused)  # registered by hand: no workflow
    # the staged gate (spec §15): a staged buffer nobody approves is retired after retire_after_days; a fresh one
    # and its missing pyramid are not the keeper's business (nothing serves yet)
    buffer("i12-e13", ["planning", "sourcing", "staged"], [("rec-f/v0", False)], retire_after_days=0.01)
    buffer("i14-e15", ["planning", "sourcing", "staged"], [("rec-g/v0", False)])
    report = KeeperReport()
    now = time.time() + 2 * 3600
    acts.client = FakeTemporal(gone={acts.cfg.workflow_id(8)})

    await acts._keeper_buffers(report, now, dry_run=True)
    expected = [
        "retire i12-e13",
        "revoked i16-e17 rec-h",
        "degraded i2-e3 rec-a,rec-b",
        "retire i6-e7",
        "retire i8-e9",
    ]  # id order
    assert report.signalled == expected and acts.client.sent == [] and report.errors == []

    report = KeeperReport()
    await acts._keeper_buffers(report, now, dry_run=False)
    assert report.signalled == expected[:4] and report.errors == []  # the gone workflow is logged, not reported
    assert acts.client.sent == [
        (acts.cfg.workflow_id(12), "retire", [None, "i12-e13"]),
        (
            acts.cfg.workflow_id(16),
            "revoked",
            [RevokedSignal(["rec-h"], [], "quarantined: 1 volume of 1 dataset", "i16-e17")],  # no volume ids
        ),
        (
            acts.cfg.workflow_id(2),
            "degraded",
            [DegradedSignal(["rec-a", "rec-b"], "pyramid missing: 2 volumes of 2 datasets", "i2-e3")],
        ),
        (acts.cfg.workflow_id(6), "retire", [None, "i6-e7"]),
    ]
    assert await acts.missing_records("i2-e3") == ["rec-a", "rec-b"] and await acts.missing_records("i4-e5") == []
    acts.client = None  # the CLI's `assets sync` builds no Temporal client: it reports what it would signal
    report = KeeperReport()
    await acts._keeper_buffers(report, now, dry_run=False)
    assert report.signalled == expected
    # a signal names at most so many records, and what is missing beyond them is a signal of its own
    monkeypatch.setattr(acts_module, "SIGNAL_RECORDS", 1)
    report = KeeperReport()
    await acts._keeper_buffers(report, now, dry_run=True)
    assert report.signalled[2:4] == ["degraded i2-e3 rec-a", "degraded i2-e3 rec-b"]
    assert listed([f"r{n}" for n in range(25)], by=",").endswith("r19 and 5 more")  # a report line names twenty


async def test_publish_reraises_a_failed_rename_when_nothing_was_published(acts, server, monkeypatch):
    await planned_and_bound(acts)
    await acts.prepare_stage(7, ROUND, U937)
    staged_into(acts._building_dir(ROUND, U937), staged_dir(acts, U937).name)

    def refuse(src, dst):
        raise PermissionError(13, "read-only file system")

    monkeypatch.setattr(acts_module.os, "rename", refuse)
    with pytest.raises(PermissionError):
        await acts.read_stage(ROUND, U937)
    assert acts._building_dir(ROUND, U937).is_dir() and not staged_dir(acts, U937).exists()


async def test_a_failed_build_beside_a_published_artifact_leaves_its_row(acts, server):
    """Another round published the artifact (this one staged again while the registry was away): this build's
    failure must not mark the published pyramid partial; submit's `staging` mark is undone."""
    await planned_and_bound(acts)
    await acts.prepare_stage(7, ROUND, U937)
    staged_into(acts._building_dir(ROUND, U937), staged_dir(acts, U937).name)
    assert (await acts.read_stage(ROUND, U937)).ok
    artifact = staged_dir(acts, U937).name
    acts.registry.put_asset("staged", artifact, {"state": "staging", "ok": False, "job": "j9"})  # as submit marks it
    await acts.prepare_stage(7, ROUND, U937)
    staged_into(acts._building_dir(ROUND, U937), ok=False, errors=["boom"])
    assert not (await acts.read_stage(ROUND, U937)).ok
    row = acts.registry.asset("staged", artifact)
    assert (row["state"], row["ok"], row["job"], row["volumes"]) == ("ready", True, None, 1)
    await acts.prepare_stage(7, ROUND, U937, 1)  # a rebuild of a degraded pyramid that fails: partial, as before
    staged_into(acts._building_dir(ROUND, U937, 1), ok=False)
    assert not (await acts.read_stage(ROUND, U937, 1)).ok
    assert acts.registry.asset("staged", artifact)["state"] == "partial"


async def test_keeper_spares_an_old_build_whose_artifact_is_staging(acts, keeper_server):
    registry, record_dir = keeper_server, acts.cfg.paths.staged_root / "p256-l1-2-4" / "rec"
    catalog_not_due(acts)
    stamp = time.time() - 49 * 3600
    builds = {name: record_dir / f".building-{name * 16}-buf-7-i7-e11-stage-rec-0a1b2c3d" for name in "ab"}
    for path in builds.values():
        path.mkdir(parents=True)
        os.utime(path, (stamp, stamp))
    registry.put_asset("staged", "a" * 16, {"state": "staging"})  # its job still runs: no job id, never stale
    registry.put_asset("staged", "b" * 16, {"state": "partial"})
    report = await acts.keep()
    assert report.errors == [] and report.removed_building == [str(builds["b"])]
    assert builds["a"].is_dir() and not builds["b"].exists()


async def test_keeper_watch_survives_a_pre_d_config_and_a_failing_buffer(acts, keeper_server, monkeypatch):
    """A config stored before D has no idle_hours; a buffer whose status fails is an error entry; the buffers
    after both are still watched. A version a consumer drew from since is not retired: its clock starts again."""
    from test_buffers_api import CFG, CONSUMER

    registry = keeper_server
    for buffer_id in ("i2-e3", "i4-e5", "i6-e7", "i8-e9"):
        registry.request("PUT", f"/buffers/{buffer_id}", json={**CFG, "idle_hours": 1, "retire_after_days": 0.01})
        registry.event(buffer_id, "serving")
    registry.request("POST", "/buffers/i6-e7/consumers", json=CONSUMER)
    listed, status = registry.buffers, registry.status
    now = time.time() + 400 * 86400

    def pre_d(self=None):
        rows = listed()
        for key in ("idle_hours", "retire_after_days", "recipe", "plan_hash", "auto_approve"):
            rows[0]["config"].pop(key)
        assert rows[2]["id"] == "i6-e7" and rows[2]["consumers_seen"]
        rows[2]["consumers_seen"] = now - 60  # a training run drew from it a minute ago
        return rows

    def failing(buffer_id):
        if buffer_id == "i4-e5":
            raise RegistryError(500, "boom")
        return status(buffer_id)

    monkeypatch.setattr(registry, "buffers", pre_d)
    monkeypatch.setattr(registry, "status", failing)
    acts.client = FakeTemporal()
    report = KeeperReport()
    await acts._keeper_buffers(report, now, dry_run=False)
    # 72 h and then 365 days by default: i2-e3 is past both. i6-e7 is in use, i8-e9 unused for over its hour and 864 s
    assert report.signalled == ["retire i2-e3", "retire i8-e9"]
    assert report.errors == ["buffers: i4-e5: boom"]


# -- the preparation request

PREP_ROUND = "p8-e21"


def prep_spec(**fields) -> str:
    spec = {"schema_version": 1, "kind": "preparation", "catalog": {"repo": "o/catalog", "ref": REF}, **fields}
    return yaml.safe_dump(spec, sort_keys=False)


def prep_issue(acts, number: int = 8, **fields) -> None:
    """A preparation request as subject `number`, whose go (action 21 for request 8, 22 for 9) carries its spec."""
    acts.gh.issues[number] = {"number": number, "body": "", "labels": [{"name": "prep:requested"}]}
    spec = prep_spec(**fields)
    acts.registry.adopt_subject("prep", number, f"prep-{number}", data={"spec": spec})
    put_action(acts, "prep", number, number + 13, {"spec": spec})


async def test_prep_admit_and_nudge_report_prepared_records(acts):
    prep_issue(acts, records=[U937, BCSS, U937])
    pins = await acts.prep_admit(8, "21")
    assert pins == PrepPins(PREP_ROUND, REF, [U937, BCSS], 14, issue=8, root=f"{acts.cfg.github.buffers_repo}#8")
    assert await acts.prep_admit(8, "21") == pins  # a retry: the same pins
    round_dir = acts.cfg.paths.state_dir / "rounds" / PREP_ROUND
    assert {row["id"] for row in json.loads((round_dir / "plan.json").read_text())["rows"]} == {U937, BCSS}
    assert acts._record(PREP_ROUND, U937)["id"] == U937  # nudge_dataset reads the record through the round dir
    outcome = await acts.prep_nudge(PREP_ROUND, U937)  # the fixture's registry knows every record as prepared
    assert outcome == PrepOutcome(U937, "prepared")
    await acts.comment_prep(8, PREP_ROUND, [outcome, PrepOutcome(BCSS, "opened", 100)])
    await acts.comment_prep(8, PREP_ROUND, [outcome])  # once per round
    (comment,) = posted(acts, "prep", 8)
    assert "| record | outcome | page |" in comment and f"| `{U937}` | prepared |  |" in comment
    assert f"| `{BCSS}` | opened | [open](http://127.0.0.1:8765/#datasets/{BCSS}) |" in comment  # never `repo#n`


async def test_prep_admit_refuses_unknown_records(acts):
    prep_issue(acts, records=[U937, "no-such-record"])
    with pytest.raises(ApplicationError, match="records not in the catalog at .*no-such-record") as error:
        await acts.prep_admit(8, "21")
    assert error.value.non_retryable and U937 not in str(error.value)


async def test_prep_admit_refuses_more_than_max_records(acts):
    prep_issue(acts, records=[U937, BCSS], max_records=1)
    with pytest.raises(ApplicationError, match="names 2 records, more than max_records 1: set max_records: 2") as error:
        await acts.prep_admit(8, "21")
    assert error.value.non_retryable
    prep_issue(acts, records=[U937, BCSS], max_records=2)
    assert (await acts.prep_admit(8, "21")).records == [U937, BCSS]


async def test_prep_admit_selects_records_with_a_select_block(acts):
    select = yaml.safe_load(spec_text())["select"]
    prep_issue(acts, select=select, timeout_days=3)
    pins = await acts.prep_admit(8, "21")
    assert sorted(pins.records) == sorted([BCSS, U937]) and pins.timeout_days == 3


async def test_prep_nudge_starts_a_dataset_once_for_two_requests(acts, gateway):
    acts.registry.put_dataset(U937, state="in-progress")  # not prepared: mia-data has work to do
    prep_issue(acts, 8, records=[U937])
    prep_issue(acts, 9, records=[U937])
    first, second = await acts.prep_admit(8, "21"), await acts.prep_admit(9, "22")
    opened = await acts.prep_nudge(first.round_id, U937)
    assert (opened.outcome, opened.issue) == ("opened", acts.registry.subject("dataset", U937)["number"])
    go = acts.registry.timeline("dataset", opened.issue)["actions"][0]
    assert (go["actor"], go["payload"]) == ("prep:8", {"root": "o/buffers#8"})  # charged to the request that asked
    acts.registry.append_entry("dataset", opened.issue, stage="matching")  # its round is running
    assert await acts.prep_nudge(second.round_id, U937) == PrepOutcome(U937, "in-progress", opened.issue)
    assert len(gateway.sent) == 1


async def test_prep_nudge_maps_where_the_dataset_stands(acts, gateway):
    for record in (U937, BCSS):
        acts.registry.put_dataset(record, state="in-progress")
    prep_issue(acts, records=[U937, BCSS])
    await acts.prep_admit(8, "21")
    acts.registry.adopt_subject("dataset", 5, U937, stage="done")
    acts.registry.adopt_subject("dataset", 6, BCSS, stage="new")
    done = await acts.prep_nudge(PREP_ROUND, U937)
    assert (done.outcome, done.issue) == ("done-unpublished", 5) and "binding.yaml" in done.note
    assert await acts.prep_nudge(PREP_ROUND, BCSS) == PrepOutcome(BCSS, "nudged", 6)


async def test_a_request_starts_a_stopped_dataset_without_saying_again(acts, gateway):
    """A dataset that stopped gets a go from any request that names it (2026-11-17: 145 datasets blocked on a
    budget, and the request filed to run them settled each as needing a human in seconds). Its row says in-progress
    so that the request follows the new round; a prepared dataset settles at once."""
    prep_issue(acts, records=[U937, BCSS])
    await acts.prep_admit(8, "21")
    acts.registry.put_dataset(BCSS, state="stopped", data_stage="failed", issue=6)
    acts.registry.adopt_subject("dataset", 6, BCSS, stage="failed")
    assert await acts.prep_nudge(PREP_ROUND, U937) == PrepOutcome(U937, "prepared")
    assert await acts.prep_nudge(PREP_ROUND, BCSS) == PrepOutcome(BCSS, "nudged", 6)
    assert [(*sent[:3], sent[3].kind) for sent in gateway.sent] == [("dataset", 6, "restart", "resume")]
    assert acts.registry.dataset(BCSS)["state"] == "in-progress"
    (asked,) = acts.registry.timeline("dataset", 6)["actions"]
    assert (asked["action"], asked["actor"], asked["key"]) == ("resume", "prep:8", f"{PREP_ROUND}/{BCSS}")
    assert asked["payload"]["root"] == f"{acts.cfg.github.buffers_repo}#8"  # the resumed round is charged to it


async def test_a_request_resumes_a_dataset_at_review_and_leaves_its_row_as_it_is(acts, gateway):
    """spec resume-restart §5: a set at review is kept, and judged if the judge never looked. Its row stays as
    it is, a round open at review: the request settles it as needing a human while it waits for a person's
    verdict, and looks again when the dataset is prepared."""
    prep_issue(acts, records=[U937])
    await acts.prep_admit(8, "21")
    acts.registry.put_dataset(U937, state="in-progress", data_stage="review", issue=5)
    acts.registry.adopt_subject("dataset", 5, U937, stage="review")
    assert await acts.prep_nudge(PREP_ROUND, U937) == PrepOutcome(U937, "nudged", 5)
    assert [(sent[1], sent[3].kind) for sent in gateway.sent] == [(5, "resume")]
    assert acts.registry.dataset(U937)["state"] == "in-progress"
    assert await acts.prep_status([U937]) == {U937: "needs human"}


async def test_a_request_starts_a_dataset_that_never_ran_with_a_go(acts, gateway):
    acts.registry.put_dataset(U937, state="in-progress")  # not prepared: mia-data has work to do
    prep_issue(acts, records=[U937])
    await acts.prep_admit(8, "21")
    assert (await acts.prep_nudge(PREP_ROUND, U937)).outcome == "opened"
    assert [sent[3].kind for sent in gateway.sent] == ["go"]


async def test_a_requests_later_actions_say_how_it_runs_whatever_its_text_said(acts, gateway):
    """spec resume-restart §5: the text decides the round of the action that filed the request; after that a
    `resume` resumes and a `go` restarts."""
    prep_issue(acts, records=[U937])  # filed by action 21, its text says nothing
    assert (await acts.prep_admit(8, "21")).again is False
    put_action(acts, "prep", 8, 31, {"spec": prep_spec(records=[U937])})
    assert (await acts.prep_admit(8, "31")).again is True  # a later go: a restart
    put_action(acts, "prep", 8, 32, {"spec": prep_spec(records=[U937], restart=True)}, action="resume")
    assert (await acts.prep_admit(8, "32")).again is False  # a resume, whatever the text says


async def test_a_request_starts_no_stopped_dataset_whose_host_waits_for_approval(acts, gateway):
    """Incident 2026-11-17: a dataset stopped because its jobs were refused a host, and the next request that
    named it ran the same round into the same refusal, two hours of an agent. Only a person's click approves a
    host, so the request says which hosts wait and sends no go."""
    prep_issue(acts, records=[BCSS])
    await acts.prep_admit(8, "21")
    acts.registry.put_dataset(BCSS, state="stopped", data_stage="blocked", issue=6)
    acts.registry.adopt_subject("dataset", 6, BCSS, stage="blocked")
    acts.registry.add_refused_hosts(BCSS, ["s3.example.org"])
    with pytest.raises(ApplicationError, match="hosts no one approved yet: s3.example.org") as refused:
        await acts.prep_nudge(PREP_ROUND, BCSS)
    assert refused.value.non_retryable and not gateway.sent


async def test_prep_nudge_sends_no_go_for_a_record_that_cannot_be_run(acts, gateway, monkeypatch):
    """buffer-api would refuse the go: the request hears why at once and settles the dataset as needing a human."""
    acts.registry.put_dataset(U937, state="in-progress")
    prep_issue(acts, records=[U937])
    await acts.prep_admit(8, "21")
    monkeypatch.setattr(
        acts, "_record", lambda round_id, record: {"id": record, "landing_url": "https://x.example.org"}
    )
    with pytest.raises(ApplicationError, match="the record cannot be run: it names no data URL") as refused:
        await acts.prep_nudge(PREP_ROUND, U937)
    assert refused.value.non_retryable and not gateway.sent


async def test_a_request_that_says_again_starts_prepared_and_stopped_datasets_too(acts, gateway):
    """Without `again` a prepared dataset settles at once (the fixture's registry knows every record as prepared).
    With it the dataset gets a new round, and its row says in-progress so that the request follows that round."""
    prep_issue(acts, records=[U937, BCSS], again=True)
    pins = await acts.prep_admit(8, "21")
    assert pins.again is True
    acts.registry.adopt_subject("dataset", 5, U937, stage="done")
    acts.registry.put_dataset(BCSS, state="stopped", data_stage="failed", issue=6)
    acts.registry.adopt_subject("dataset", 6, BCSS, stage="failed")
    assert await acts.prep_nudge(PREP_ROUND, U937) == PrepOutcome(U937, "nudged", 5)
    assert await acts.prep_nudge(PREP_ROUND, BCSS) == PrepOutcome(BCSS, "nudged", 6)
    assert [sent[:3] for sent in gateway.sent] == [("dataset", 5, "restart"), ("dataset", 6, "restart")]
    assert [sent[3].kind for sent in gateway.sent] == ["go", "go"]  # from scratch, the stopped one too
    assert [acts.registry.dataset(record)["state"] for record in (U937, BCSS)] == ["in-progress", "in-progress"]
    acts.registry.adopt_subject("dataset", 5, U937, stage="testing")  # a round is running: it is left to it
    assert (await acts.prep_nudge(PREP_ROUND, U937)).outcome == "in-progress" and len(gateway.sent) == 2


async def test_a_request_that_says_again_starts_a_dataset_at_review_over(acts, gateway):
    """A set that waits at review is dropped for a new round when the request says `again`; without it the
    dataset is left to its review (test_nudge_dataset_in_a_round_is_left_alone)."""
    prep_issue(acts, records=[U937], again=True)
    await acts.prep_admit(8, "21")
    acts.registry.put_dataset(U937, state="in-progress", data_stage="review", issue=5)
    acts.registry.adopt_subject("dataset", 5, U937, stage="review")
    assert await acts.prep_nudge(PREP_ROUND, U937) == PrepOutcome(U937, "nudged", 5)
    assert [(*sent[:2], sent[3].kind) for sent in gateway.sent] == [("dataset", 5, "go")]
    assert acts.registry.dataset(U937)["state"] == "in-progress"


async def test_a_request_leaves_a_shelved_dataset_alone_and_settles_it(acts, gateway):
    """A shelved dataset is followed as `shelved` and gets no go, also from a request that says `again`."""
    prep_issue(acts, records=[U937], again=True)
    await acts.prep_admit(8, "21")
    acts.registry.adopt_subject("dataset", 5, U937, stage="done")
    acts.registry.send_action(f"/datasets/{U937}/actions", "shelve", note="the labels are wrong")
    assert await acts.prep_nudge(PREP_ROUND, U937) == PrepOutcome(U937, "shelved", None)
    assert await acts.prep_status([U937]) == {U937: "shelved"}
    assert not gateway.sent
    assert U937 not in {row["id"] for row in acts.registry.datasets("prepared")}  # what a buffer's plan reads


async def test_prep_status_reads_the_registry(acts):
    assert await acts.prep_status([U937, BCSS, "never-seen"]) == {
        U937: "prepared",
        BCSS: "prepared",
        "never-seen": "unprepared",
    }
    acts.registry = Registry("http://127.0.0.1:9", "t")  # nothing listens: the outage raises
    with pytest.raises(RegistryError):
        await acts.prep_status([U937])


async def test_a_request_follows_a_dataset_by_who_moves_it_next(acts):
    """spec overview §3.4: the row says what holds of the data, and a dataset that is neither prepared nor set
    aside is followed by its subject's status: a round at work, a set the judge looks at and a round in repair
    are followed, one that needs a human settles. A round a person ended asks for nobody and reads its row's
    `stopped`."""
    acts.registry.adopt_subject("dataset", 5, U937, stage="testing")

    async def at(stage: str, data: dict | None = None) -> str:
        """What the request reads once the dataset's round wrote `stage` with its row, as `set_stage` does."""
        acts.registry.append_entry("dataset", 5, stage=stage, data=data)
        acts.registry.put_dataset(U937, state=dataset_state(stage, saved=False), data_stage=stage)
        return (await acts.prep_status([U937]))[U937]

    assert await at("testing") == "working"
    looked_at = {"sets": {"review": "i5-e1:t1", "judging": "i5-e1:t1"}}
    assert await at("review", looked_at) == "working"  # the judge owes its verdict: nobody is asked
    assert await at("review", {"sets": {"review": "i5-e1:t1", "judging": None}}) == "needs human"
    assert await at("failed") == "needs human"
    acts.registry.open_case(kind="dataset", number=5, key=U937, rule="diagnosis", data={"seen": "it failed"})
    acts.registry.put_repair_report({"mode": "act"})
    assert await at("failed") == "in repair"
    assert await at("cancelled") == "stopped"
    # a go that its round has not answered: the row says in-progress before any stage of the new round is written
    acts.registry.put_dataset(U937, state="in-progress")
    assert (await acts.prep_status([U937]))[U937] == "in-progress"
    assert _followed_state({"state": "stopped"}) == "stopped"  # a dataset with no subject has its row alone
    assert _followed_state({"state": "revoked", "status": "needs human"}) == "revoked"
    # a dataset whose record's fix waits at the catalog is followed: it runs again by itself once that is taken
    waits = {"state": "stopped", "data_stage": "blocked", "status": "needs catalog"}
    assert _followed_state(waits) == "needs catalog"


async def test_set_prep_stage_writes_the_requests_stage_and_one_entry(acts):
    prep_issue(acts)
    state = PrepState(8, round_id=PREP_ROUND, stage="requested")
    await acts.set_prep_stage(8, "done", state, "every record is prepared")
    await acts.set_prep_stage(8, "done", state, "every record is prepared")
    subject = acts.registry.timeline("prep", 8)["subject"]
    assert (subject["key"], subject["stage"]) == ("prep-8", "done") and "kind: preparation" in subject["data"]["spec"]
    (comment,) = posted(acts, "prep", 8)
    assert "`prep:done`" in comment and "every record is prepared" in comment
    assert [x["name"] for x in acts.gh.issues[8]["labels"]] == ["prep:requested"]  # a round writes no label
    with pytest.raises(ApplicationError):
        await acts.set_prep_stage(8, "new", state, "")


async def test_a_stage_pass_of_a_request_writes_its_start_and_its_result(acts):
    """As for a buffer spec: `requested` is the request's one pass, and the stage the request rests at is written by
    that pass's result."""
    prep_issue(acts)
    state = PrepState(8, round_id=PREP_ROUND)
    await acts.set_prep_stage(8, "requested", state)
    state.passes, state.pass_stage = {"requested": 1}, "requested"  # what the workflow keeps after the write
    state.result = "1 of 2 requested datasets are prepared. <!-- forged -->"
    await acts.set_prep_stage(8, "stopped", state, "needs a human: `b`")
    # a retry adds nothing; one of a write scheduled before the stage was renamed says `needs-human`
    await acts.set_prep_stage(8, "needs-human", state, "needs a human: `b`")
    start, ended = posted(acts, "prep", 8)
    assert start.startswith("**Stage:** `prep:requested`") and "handed to mia-data" in start
    assert f"<!-- mia-buffers: prep stage {PREP_ROUND} requested -->" in start  # the marker it always had
    assert ended.startswith("**Result:** `prep:requested`") and "1 of 2 requested" in ended
    assert "<!-- forged" not in ended and f"prep result {PREP_ROUND} requested 1 -->" in ended
    assert "**stopped**: needs a human: `b`" in ended and "The request rests at `prep:stopped`." in ended
    assert acts.registry.timeline("prep", 8)["subject"]["stage"] == "stopped"

    # a result alone, where no stage write follows: once, and the stage stays
    state.result = "Ended: a new round was started."
    other = PrepState(8, round_id="p8-e22", passes={"requested": 1}, pass_stage="requested", result=state.result)
    await acts.prep_stage_result(8, other)
    await acts.prep_stage_result(8, other)
    await acts.prep_stage_result(8, PrepState(8, round_id="p8-e22"))  # no pass open: nothing to write
    bodies = posted(acts, "prep", 8)
    assert len(bodies) == 3 and bodies[2].startswith("**Result:** `prep:requested`") and "a new round" in bodies[2]
    assert acts.registry.timeline("prep", 8)["subject"]["stage"] == "stopped"


async def test_await_job_lock_loss_is_permanent(acts, tmp_path):
    """A heartbeat that finds the raw lock gone fails the wait for good (spec autonomous-gates §3); the runner has
    killed the job by then."""
    locks = lock_dir(acts.cfg)
    assert locks.take("raw", "rec-1", "me", 900)

    async def wait(job_id, workspace, heartbeat):
        heartbeat("RUN")
        return JobOutcome(job_id, "DONE", 0)

    acts.jobs = SimpleNamespace(wait=wait)
    env = ActivityEnvironment()
    assert (await env.run(acts.await_job, "j1", "/w", ["raw", "rec-1", "me"])).state == "DONE"
    locks.release("raw", "rec-1", "me")
    with pytest.raises(ApplicationError) as info:
        await env.run(acts.await_job, "j2", "/w", ["raw", "rec-1", "me"])
    assert info.value.non_retryable and info.value.type == "LockLost" and "lost the lock raw/rec-1" in str(info.value)


async def test_reserve_and_settle_charge_the_root(acts):
    acts.cfg.autonomy.root.max_usd = 7
    assert await acts.reserve("o/buffers#7", "mia-7-i7-e11-u937-0", "stage", 5.0) == Reservation(True, "")
    refused = await acts.reserve("o/buffers#7", "mia-7-i7-e11-u937-1", "stage", 5.0)
    assert not refused.ok and "would exceed max_usd 7" in refused.reason
    await acts.settle("o/buffers#7", "mia-7-i7-e11-u937-0", fetched_bytes=4096)
    assert acts.registry.budget("o/buffers#7")["fetched_bytes"] == 4096
    assert (await acts.reserve("", "k", "stage", 0.0)) == Reservation(True, "no budget")


async def test_a_refused_stage_job_and_a_look_say_which_round_to_wake(acts):
    """Spec host-slots §5.3: buffer-api wakes a waiting round when a slot is freed, so the note of a wait names
    the workflow whose activity wrote it, whether a refused reservation or a look did."""
    root, env = "o/buffers#7", ActivityEnvironment()
    for key in ("stage-a", "stage-b", "stage-c"):
        assert await acts.reserve(root, key, "stage", 0.0, ["zenodo.org"]) == Reservation(True)
    assert (await env.run(acts.reserve, root, "stage-d", "stage", 0.0, ["zenodo.org"])).wait
    first = (env.info.workflow_namespace, env.info.workflow_id)
    assert Ledger(acts.ledger_path).next_waiters("zenodo.org", 4) == [first]
    env.info = dataclasses.replace(env.info, workflow_id="another-round")
    await env.run(acts.slot_room, root, ["zenodo.org"], {"stage-e": ["zenodo.org"]})
    assert Ledger(acts.ledger_path).next_waiters("zenodo.org", 4) == [first, (first[0], "another-round")]


async def test_a_stage_job_asks_for_the_hosts_it_is_given(acts):
    """Spec host-slots §5.1, §5.2: the reservation names the hosts the job is given, the package hosts aside, and
    the address its record will have. A full host answers `wait` and is named."""
    root, work = "o/buffers#7", acts.cfg.paths.work_root

    async def ask(key: str) -> Reservation:
        return await acts.reserve(root, key, "stage", 0.0, ["Zenodo.org", "pypi.org"], str(work / "issue-7" / key))

    for key in ("stage-a", "stage-b", "stage-c"):
        assert await ask(key) == Reservation(True)
    assert acts.registry.budget(root)["open"]["stage-a"]["record"] == "issue-7/stage-a"
    listed = acts.registry.request("GET", "/hosts")["hosts"]
    held = {entry["host"]: entry["slots"]["held"] for entry in listed if entry["slots"]["held"]}
    assert held == {"zenodo.org": 3}  # nothing on the package host
    refused = await ask("stage-d")
    assert refused == Reservation(False, "zenodo.org: 3 jobs hold a slot, its limit is 3", wait=True, host="zenodo.org")
    assert await acts.slot_room(root, ["", "zenodo.org", "figshare.com"]) == {
        "": 17,
        "zenodo.org": 0,
        "figshare.com": 3,
    }
    acts.cfg.autonomy.root.max_concurrent_jobs = 5
    assert (await acts.slot_room(root, [""])) == {"": 2}
    await acts.settle(root, "stage-a")
    assert await ask("stage-d") == Reservation(True)


async def test_paused_reads_the_manifest_fresh(acts, tmp_path, monkeypatch):
    from mia_core.autonomy import set_pause

    manifest = tmp_path / "mia.yaml"
    manifest.write_text("services: {}\n")
    monkeypatch.setenv("MIA_CONFIG", str(manifest))
    assert await acts.paused() is False
    set_pause(manifest, True)
    assert await acts.paused() is True


async def two_registered(acts) -> tuple[str, str]:
    """U937 and BCSS staged and registered with buffer i7-e11; returns their artifact ids."""
    await planned_and_bound(acts)
    write_binding(acts, BCSS, ["https://zenodo.org/b.tif"])
    await acts.read_binding(ROUND, BCSS)
    write_stage_json(staged_dir(acts, U937))
    write_stage_json(staged_dir(acts, BCSS))
    await acts.create_buffer(ROUND, ROUND)
    assert (await acts.register_dataset(ROUND, U937, ROUND)).refused == {}
    assert (await acts.register_dataset(ROUND, BCSS, ROUND)).refused == {}
    return staged_dir(acts, U937).name, staged_dir(acts, BCSS).name


async def test_assess_board_writes_one_assessment_per_artifact_and_names_the_refused(acts, server):
    import time

    from mia_core.judge.policy import new_assessment

    art_u, art_b = await two_registered(acts)
    reject = new_assessment(
        gate="staged",
        subject_kind="artifact",
        subject_ref=art_b,
        verdict="reject",
        by="human:bob",
        at=time.time() - 60,
        summary="revoked",
    )
    acts.registry.put_assessment(reject)
    out = await acts.assess_board(7, ROUND, ROUND, "approve", "human:alice")
    assert len(out.assessments) == 1 and list(out.refused) == [BCSS]  # no approve is written over a standing reject
    assert [r["verdict"] for r in acts.registry.assessments(subject_kind="artifact", subject_ref=art_b)] == ["reject"]
    assert out.refused[BCSS].startswith("rejected by human:bob at ") and out.refused[BCSS].endswith(": revoked")
    rows = acts.registry.assessments(subject_kind="artifact", subject_ref=art_u)
    assert (
        [r["verdict"] for r in rows] == ["approve"] and rows[0]["gate"] == "staged" and rows[0]["by"] == "human:alice"
    )


async def test_an_approve_a_revoke_and_missing_volumes_are_said_by_position(acts, server, monkeypatch):
    """A round that reads its pool from its plan asks by position. The gate's approve answers how many
    assessments it wrote and where the refused datasets are, each with its row and its entry, and leaves their
    volumes, so that an attempt that runs again finds the same; a revoke takes and answers positions; the
    datasets leave the registration in one call."""
    import time

    from mia_core.judge.policy import new_assessment

    art_u, art_b = await two_registered(acts)
    u937, bcss = (acts._pool(ROUND).places[record] for record in (U937, BCSS))
    reject = new_assessment(
        gate="staged",
        subject_kind="artifact",
        subject_ref=art_b,
        verdict="reject",
        by="human:bob",
        at=time.time() - 60,
        summary="revoked",
    )
    acts.registry.put_assessment(reject)
    for _ in range(2):  # an attempt that ran again
        assert await acts.assess_pool(7, ROUND, ROUND, "approve", "human:alice") == PoolAssessed(1, [bcss])
    board = {row["record"]: row for row in acts.registry.buffer_datasets(ROUND)}
    assert board[BCSS]["status"] == "failed" and board[BCSS]["reason"].startswith("refused: rejected by human:bob")
    assert sum(body.startswith(f"`{BCSS}` failed: refused: rejected by human:bob") for body in posted(acts)) == 1
    assert len(acts.registry.volumes(ROUND)) == 2
    await acts.fail_positions(7, ROUND, ROUND, [bcss], "")  # only its volumes: the row and the entry are written
    assert [row["id"] for row in acts.registry.volumes(ROUND)] == [f"{U937}/v0.zarr"]
    assert len(posted(acts)) == 1

    acts.registry.adopt_subject("buffer", 7, SPEC_NAME, stage="serving")
    asked = {"action": "revoke", "records": [U937, "not-in-the-pool", U937]}
    revoke = acts.registry.request("POST", f"/specs/{SPEC_NAME}/actions", json=asked)
    assert await acts.revoke_places(7, ROUND, "page", revoke["at"]) == [u937]
    why = "buffer:revoke by alice"
    assert await acts.revoke_positions(ROUND, ROUND, [u937, bcss], "human:alice", why) == RevokedAt(1, 1, [u937])
    assert acts.registry.asset("staged", art_u)["quarantined"] is True
    assert await acts.missing_places(ROUND, ROUND) == []  # this service has no view of the disk

    async def missing(buffer_id: str) -> list[str]:
        return ["not-in-the-pool", U937]

    monkeypatch.setattr(acts, "missing_records", missing)
    assert await acts.missing_places(ROUND, ROUND) == [u937]
    await acts.fail_positions(7, ROUND, ROUND, [u937], f"revoked: {why}")
    board = {row["record"]: row for row in acts.registry.buffer_datasets(ROUND)}
    assert acts.registry.volumes(ROUND) == [] and board[U937]["reason"] == f"revoked: {why}"
    assert posted(acts)[-1].startswith(f"`{U937}` failed: revoked: {why}")


async def test_a_revocation_about_a_buffer_left_serving_is_one_call(acts, server):
    """The keeper's `revoked` about a buffer an earlier round left serving: the named records leave its
    registration and its board says why, in one call for the signal's records."""
    await two_registered(acts)
    await acts.fail_superseded(ROUND, [U937, "not-registered"], "revoked: quarantined: 1 volume of 1 dataset")
    assert [row["id"] for row in acts.registry.volumes(ROUND)] == [f"{BCSS}/v0.zarr"]
    board = {row["record"]: row for row in acts.registry.buffer_datasets(ROUND)}
    assert (board[U937]["status"], board[U937]["reason"]) == ("failed", "revoked: quarantined: 1 volume of 1 dataset")
    assert posted(acts) == []  # the round that left it serving wrote its entries


async def test_unregister_volumes_deletes_a_records_volumes_only(acts, server):
    await two_registered(acts)
    assert await acts.unregister_volumes(ROUND, U937) == [f"{U937}/v0.zarr"]
    assert [row["id"] for row in acts.registry.volumes(ROUND)] == [f"{BCSS}/v0.zarr"]
    assert await acts.unregister_volumes(ROUND, U937) == []


async def test_read_binding_reports_a_refused_artifact(acts, server):
    import time

    from mia_core.judge.policy import new_assessment

    await acts.plan(7, ROUND, await admitted(acts))
    write_binding(acts, U937, ["https://zenodo.org/api/records/1/files/a.tif/content"])
    await acts.read_binding(ROUND, U937)
    artifact = staged_dir(acts, U937).name
    write_stage_json(staged_dir(acts, U937))
    await acts.read_stage(ROUND, U937)
    assert (await acts.read_binding(ROUND, U937)).refused == ""
    acts.registry.put_assessment(
        new_assessment(
            gate="staged",
            subject_kind="artifact",
            subject_ref=artifact,
            verdict="reject",
            by="human:bob",
            at=time.time(),
            summary="revoked",
        )
    )
    binding = await acts.read_binding(ROUND, U937)
    assert binding.staged and binding.refused.startswith("human:bob at ") and binding.refused.endswith(": revoked")


async def test_keep_holds_a_quarantined_asset_for_the_quarantine(acts, keeper_server, monkeypatch):
    import time

    from mia_buffers import cli
    from mia_core.fs import dir_bytes

    registry = keeper_server
    monkeypatch.setattr(cli, "catalog_snapshot", lambda cfg_, ref, tokens: CATALOG)
    acts.gh_catalog.refs["main"] = REF
    young, old_one = staged_artifact(acts, "young", 1000), staged_artifact(acts, "old", 1000)
    now = time.time()
    registry.put_asset("staged", "young", {"last_used": now - 49 * 3600, "quarantined": True, "quarantined_at": now})
    old_at = now - acts.cfg.autonomy.quarantine_days * 86400 - 60
    registry.put_asset("staged", "old", {"last_used": now - 49 * 3600, "quarantined": True, "quarantined_at": old_at})
    acts.cfg.quota.staged_bytes, acts.cfg.quota.headroom_bytes = dir_bytes(young) // 2, 0
    report = await acts.keep(dry_run=True)
    assert report.evicted == ["staged old"] and report.errors == []  # the young one is held, over quota or not
    assert young.is_dir() and old_one.is_dir()


async def test_revoke_artifacts_rejects_and_quarantines_this_buffers_artifacts_only(acts, server):
    from test_buffers_api import CFG, body

    art_u, art_b = await two_registered(acts)
    acts.registry.request("PUT", "/buffers/other", json=CFG)
    other = {**body(f"{U937}/v0.zarr"), "record": U937, "artifact": "art-x"}
    acts.registry.request("PUT", f"/buffers/other/volumes/{U937}%2Fv0.zarr", json=other)
    acts.registry.put_asset("staged", "art-x", {"state": "ready", "record": U937})
    out = await acts.revoke_artifacts(ROUND, ROUND, [U937, "not-here"], "human:alice", "buffer:revoke by alice")
    assert out.records == [U937] and out.volumes == [f"{U937}/v0.zarr"] and len(out.assessments) == 1
    assert acts.registry.asset("staged", art_u)["quarantined"] is True
    assert "quarantined" not in acts.registry.asset("staged", "art-x")
    assert "quarantined" not in (acts.registry.asset("staged", art_b) or {})  # the other record: untouched
    assert acts.registry.assessments(subject_kind="artifact", subject_ref=art_u)[0]["verdict"] == "reject"


def test_the_job_runner_is_given_the_registry_as_the_transfers_sink(tmp_path):
    runner = SimpleNamespace(transfers_sink=None)
    a = Activities(make_cfg(tmp_path), None, None, None, runner, bot="bot")
    assert runner.transfers_sink == a.registry.put_transfers


async def test_register_dataset_says_what_came_up_short(acts, server):
    await planned_and_bound(acts)
    staged = write_stage_json(staged_dir(acts, U937))
    report = json.loads((staged / "stage.json").read_text())
    report["volumes"][0]["selection"] = {
        "train": {"wanted": 8, "staged": 2, "draws": 2002, "rejected": {"labelled": 2000}}
    }
    (staged / "stage.json").write_text(json.dumps(report))
    await acts.create_buffer(ROUND, ROUND)
    result = await acts.register_dataset(ROUND, U937, ROUND)
    assert result.registered == [f"{U937}/v0.zarr"]
    assert result.short == " Short of its plan: v0.zarr train 2 of 8 (labelled 2000)."


# -- a round's steps: one activity per step of a dataset (spec buffer-round-history §5.2)

TURNS = ROUND  # the fixture round's waiting list


def step_of(record: str = U937, **how) -> StageOf:
    return StageOf(7, ROUND, ROUND, TURNS, record, **how)


async def stepping(acts, monkeypatch, tmp_path, urls=("https://zenodo.org/a.tif",)):
    """The fixture round with its buffer, U937 bound and read, and a job runner over a fake csub; returns the
    fake and the round's root."""
    from test_autodev_agent import FakeCsub

    from autodev.jobs import CsubJobs, JobSpec

    await acts.plan(7, ROUND, await admitted(acts))
    write_binding(acts, U937, list(urls))
    await acts.create_buffer(ROUND, ROUND)
    fake = FakeCsub()
    acts.jobs = CsubJobs("dep", tmp_path / "ids", client_factory=lambda: fake, poll_s=0, paths=acts.cfg.paths)
    monkeypatch.setattr(acts_module, "snapshot", lambda cfg_, sha, tokens: tmp_path / "snap")
    monkeypatch.setattr(
        acts_module,
        "stage_job",
        lambda cfg_, args, snap: JobSpec("job", "true", args.workspace, 1, allow_hosts=args.hosts),
    )
    monkeypatch.setattr(acts_module, "TURN_POLL_S", 0.01)
    acts.probe = lambda: ["zenodo.org", *acts.cfg.network.package_hosts]  # what the brokers allow a job
    return fake, acts._pins(ROUND).root


async def given(acts, root: str, record: str = U937, tries: int = 0, generation: int = 1) -> Turns:
    """The dataset joins the round's waiting list and is given its reservation."""
    await acts.open_turns(root, TURNS, generation, 7, ROUND, [Waiter(record, 1.0, tries)])
    return await acts.await_turn(root, TURNS, generation, ROUND, ROUND)


def board(acts) -> dict[str, tuple[str, str]]:
    return {row["record"]: (row["status"], row["reason"]) for row in acts.registry.buffer_datasets(ROUND)}


async def test_read_bindings_says_what_each_dataset_needs_next(acts, server, monkeypatch, tmp_path):
    await stepping(acts, monkeypatch, tmp_path)
    found = await acts.read_bindings(7, ROUND, ROUND, [U937, BCSS])
    assert found == [Bound(U937, "stage", acts._artifact(ROUND, U937)), Bound(BCSS, "failed", reason=NOT_PREPARED)]
    assert board(acts) == {BCSS: ("failed", NOT_PREPARED)}  # the failure is on the board and the timeline
    assert f"`{BCSS}` failed: {NOT_PREPARED}" in posted(acts)[-1]
    write_binding(acts, BCSS, ["https://drive.google.com/uc?export=download&id=1"], snippet="png-pairs")
    write_stage_json(staged_dir(acts, U937))
    assert (await acts.read_stage(ROUND, U937)).ok  # the registry holds the binding's pyramid
    found = await acts.read_bindings(7, ROUND, ROUND, [U937, BCSS])
    assert [(bound.record, bound.kind) for bound in found] == [(U937, "reuse"), (BCSS, "drop")]
    assert board(acts)[BCSS] == ("waiting-drop", "") and "incoming" in posted(acts)[-1]  # asked for, once
    assert acts.registry.asset("raw", BCSS)["state"] == "waiting-drop"
    # a pyramid that went missing is staged again whatever the registry holds
    assert [bound.kind for bound in await acts.read_bindings(7, ROUND, ROUND, [U937], True)] == ["stage"]


async def test_reuse_stages_registers_the_pyramid_on_disk_under_the_records_lock(acts, server, monkeypatch, tmp_path):
    await stepping(acts, monkeypatch, tmp_path)
    await acts.read_bindings(7, ROUND, ROUND, [U937])
    write_stage_json(staged_dir(acts, U937))
    assert (await acts.read_stage(ROUND, U937)).ok
    locks = lock_dir(acts.cfg)
    assert locks.take("raw", U937, "the keeper", 900)
    held = await acts.reuse_stages(7, ROUND, ROUND, [U937])
    assert held == [Reused(U937, "held", "raw cache held by the keeper")]
    assert board(acts)[U937] == ("waiting-lock", "raw cache held by the keeper")
    locks.release("raw", U937, "the keeper")
    assert await acts.reuse_stages(7, ROUND, ROUND, [U937]) == [Reused(U937, "servable", volumes=1)]
    assert board(acts)[U937] == ("servable", "") and locks.holder("raw", U937) is None
    assert f"`{U937}` is servable: 1 volume(s) registered with buffer `{ROUND}`.{REUSED}" in posted(acts)[-1]
    shutil.rmtree(staged_dir(acts, U937))  # the keeper evicted it since the round read the binding
    assert await acts.reuse_stages(7, ROUND, ROUND, [U937]) == [Reused(U937, "gone")]
    assert locks.holder("raw", U937) is None


async def test_open_turns_lists_each_dataset_with_its_hosts_and_its_records_address(
    acts, server, monkeypatch, tmp_path
):
    _, root = await stepping(acts, monkeypatch, tmp_path)
    with pytest.raises(ApplicationError, match="its binding was not read"):
        await acts.open_turns(root, TURNS, 1, 7, ROUND, [Waiter(U937, 2.0)])
    await acts.read_bindings(7, ROUND, ROUND, [U937])
    assert await acts.open_turns(root, TURNS, 1, 7, ROUND, [Waiter(U937, 2.0, tries=1)]) == TurnList()
    key = turn_key(7, ROUND, U937, 0, 1)
    assert (
        key != job_key(7, ROUND, U937)
        and key.startswith(f"buf-7-{ROUND}-")
        and key.endswith(job_key(7, ROUND, U937)[-9:])
    )
    look = acts.registry.turn(root, TURNS, 1, {}, give=False)
    assert look["jobs"] == {key: {"state": "waiting", "reason": "", "host": "", "dataset": U937, "online": True}}
    assert Ledger(acts.ledger_path).turn_hosts(root, TURNS) == ["zenodo.org"]  # the package hosts count for none
    assert (await acts.open_turns(root, TURNS, 0, 7, ROUND, [])).stale  # a run that was taken over writes nothing


async def test_a_waiting_list_by_position_is_one_write_and_is_answered_by_position(acts, server, monkeypatch, tmp_path):
    """A round that names its datasets by position sends each one's position, try and rebuild: the worker
    makes the names and the reservations from the round's plan, writes the list in one request, and answers
    whose turn it is by position."""
    _, root = await stepping(acts, monkeypatch, tmp_path)
    await acts.read_bindings(7, ROUND, ROUND, [U937])
    at, written, write = acts._pool(ROUND).places[U937], [], acts.registry.open_turns
    monkeypatch.setattr(acts.registry, "open_turns", lambda *args: written.append(args) or write(*args))
    assert await acts.write_turns(root, TURNS, 1, 7, ROUND, [[at, 1, 0]], [], True, False) == TurnList()
    key = turn_key(7, ROUND, U937, 0, 1)
    assert len(written) == 1 and list(acts.registry.turn(root, TURNS, 1, {}, give=False)["jobs"]) == [key]
    assert await acts.await_turns(root, TURNS, 1, ROUND, ROUND) == TurnsAt(open=[at])
    assert acts.registry.reservation(root, key) == "open"
    assert await acts.write_turns(root, TURNS, 2, 7, ROUND, [], [[at, 1, 0]]) == TurnList(False, 1)  # given back
    locks = lock_dir(acts.cfg)
    assert locks.take("raw", U937, "the keeper", 900)
    await acts.write_turns(root, TURNS, 3, 7, ROUND, [[at, 2, 0]])
    assert await acts.await_turns(root, TURNS, 3, ROUND, ROUND) == TurnsAt(waits={"waiting-lock": [at]})


async def test_await_turn_gives_a_dataset_its_reservation_and_ends_on_a_stale_list(acts, server, monkeypatch, tmp_path):
    _, root = await stepping(acts, monkeypatch, tmp_path)
    await acts.read_bindings(7, ROUND, ROUND, [U937])
    assert await given(acts, root) == Turns(open=[U937])
    assert acts.registry.reservation(root, job_key(7, ROUND, U937)) == "open"
    # the round knows of it now: with nothing else in the list the ask goes on, and a newer generation ends it
    asking = asyncio.create_task(acts.await_turn(root, TURNS, 1, ROUND, ROUND, {}, [U937]))
    await asyncio.sleep(0.1)
    assert not asking.done()
    await acts.open_turns(root, TURNS, 2, 7, ROUND, [])
    assert await asyncio.wait_for(asking, 5) == Turns(stale=True)
    acts.registry.settle(root, job_key(7, ROUND, U937))  # the repair agent closed it: no record, no job
    assert await acts.await_turn(root, TURNS, 2, ROUND, ROUND) == Turns(closed=[U937])


async def test_await_turn_asks_for_no_dataset_whose_lock_is_held_or_whose_stage_the_quota_keeps(
    acts, server, monkeypatch, tmp_path
):
    _, root = await stepping(acts, monkeypatch, tmp_path)
    await acts.read_bindings(7, ROUND, ROUND, [U937])
    locks = lock_dir(acts.cfg)
    assert locks.take("raw", U937, "another round", 900)
    held = "raw cache held by another round"
    assert await given(acts, root) == Turns(waits={U937: ["waiting-lock", held]})  # told at the first ask
    assert (
        board(acts)[U937] == ("waiting-lock", held)
        and acts.registry.reservation(root, job_key(7, ROUND, U937)) == "unknown"
    )
    asking = asyncio.create_task(acts.await_turn(root, TURNS, 1, ROUND, ROUND, {U937: "waiting-lock"}))
    await asyncio.sleep(0.1)
    assert not asking.done()  # what the round holds it to be: the ask goes on, and gives nothing
    locks.release("raw", U937, "another round")
    assert await asyncio.wait_for(asking, 5) == Turns(open=[U937])
    acts.registry.release(root, job_key(7, ROUND, U937))
    acts.cfg.quota.raw_bytes = 100
    acts.registry.put_asset("raw", "other-record", {"bytes": 110, "state": "ready"})
    blocked = "raw cache over its quota by 10 bytes"
    assert await given(acts, root, tries=1, generation=2) == Turns(waits={U937: ["blocked", blocked]})
    assert board(acts)[U937] == ("blocked", blocked)


async def test_await_turn_says_which_host_a_dataset_waits_for(acts, server, monkeypatch, tmp_path):
    _, root = await stepping(acts, monkeypatch, tmp_path)
    await acts.read_bindings(7, ROUND, ROUND, [U937])
    server.service.ledger.reserve("other#1", "job-x", "stage", 0.0, {}, hosts=["zenodo.org"], limits={"zenodo.org": 1})
    monkeypatch.setattr(type(server.service), "_slot_limit", lambda self, host: 1)
    waits = NO_HOST_SLOT.format(host="zenodo.org")
    await acts.open_turns(root, TURNS, 1, 7, ROUND, [Waiter(U937, 1.0)])
    asking = asyncio.create_task(acts.await_turn(root, TURNS, 1, ROUND, ROUND))
    await asyncio.sleep(0.1)
    assert not asking.done() and board(acts)[U937] == ("waiting-slot", waits)  # a wait for a slot is no news
    assert server.service.ledger.host_waits("zenodo.org") != []  # and the repair agent reads it
    server.service.ledger.settle("other#1", "job-x")
    assert await asyncio.wait_for(asking, 5) == Turns(open=[U937])


async def test_start_stage_submits_once_under_the_lock_and_answers_its_job_again(acts, server, monkeypatch, tmp_path):
    fake, root = await stepping(acts, monkeypatch, tmp_path)
    await acts.read_bindings(7, ROUND, ROUND, [U937])
    await given(acts, root)
    workspace = str(acts.cfg.paths.work_root / "issue-7" / ROUND / f"stage-{U937}")
    assert await acts.start_stage(step_of()) == Started("777", workspace)
    assert len(fake.submitted) == 1 and "zenodo.org" in fake.submitted[0]["allow_hosts"]
    assert lock_dir(acts.cfg).holder("raw", U937).owner == lock_owner(ROUND, U937)
    assert board(acts)[U937] == ("staging", "")
    assert acts.registry.turn(root, TURNS, 1, {}, give=False)["jobs"] == {}  # the list holds it no longer
    # 2026-12-24, the review of the spec: a start that submitted and lost its answer runs again, with the quota
    # full and the pause switch on by then. It answers the job and keeps the reservation.
    acts.cfg.quota.raw_bytes = 1
    acts.registry.put_asset("raw", "other-record", {"bytes": 110, "state": "ready"})
    monkeypatch.setattr(acts_module.autonomy, "paused", lambda path: True)
    assert await acts.start_stage(step_of()) == Started("777", workspace)
    assert len(fake.submitted) == 1 and acts.registry.reservation(root, job_key(7, ROUND, U937)) == "open"


async def test_start_stage_submits_nothing_for_a_reservation_that_is_not_open(acts, server, monkeypatch, tmp_path):
    fake, root = await stepping(acts, monkeypatch, tmp_path)
    await acts.read_bindings(7, ROUND, ROUND, [U937])
    assert await acts.start_stage(step_of()) == Started(kept="gone")  # never given
    await given(acts, root)
    acts.registry.settle(root, job_key(7, ROUND, U937))  # the repair agent closed it: no record after 30 minutes
    assert await acts.start_stage(step_of()) == Started(kept="gone")
    assert fake.submitted == [] and lock_dir(acts.cfg).holder("raw", U937) is None


async def test_a_dataset_kept_by_a_lock_ten_times_has_launched_no_job(acts, server, monkeypatch, tmp_path):
    fake, root = await stepping(acts, monkeypatch, tmp_path)
    await acts.read_bindings(7, ROUND, ROUND, [U937])
    for tries in range(10):
        await given(acts, root, tries=tries, generation=tries + 1)
        assert lock_dir(acts.cfg).take("raw", U937, "another round", 900)  # taken between the turn and the start
        kept = await acts.start_stage(step_of(tries=tries))
        assert kept == Started(kept="lock", reason="raw cache held by another round")
        assert acts.registry.reservation(root, turn_key(7, ROUND, U937, 0, tries)) == "unknown"
        lock_dir(acts.cfg).release("raw", U937, "another round")
    budget = acts.registry.budget(root)
    assert (budget["jobs"], budget["running"], budget["open"]) == (0, 0, {}) and fake.submitted == []
    assert server.service.ledger.slots_held() == {}


async def test_start_stage_is_kept_by_the_pause_the_quota_and_a_pyramid_on_disk(acts, server, monkeypatch, tmp_path):
    fake, root = await stepping(acts, monkeypatch, tmp_path)
    await acts.read_bindings(7, ROUND, ROUND, [U937])
    locks, paused = lock_dir(acts.cfg), [True]
    monkeypatch.setattr(acts_module.autonomy, "paused", lambda path: paused[0])
    await given(acts, root)
    assert await acts.start_stage(step_of()) == Started(kept="paused", reason=PAUSED)
    paused[0] = False
    acts.cfg.quota.raw_bytes = 100
    acts.registry.put_asset("raw", "other-record", {"bytes": 110, "state": "ready"})
    again = {"reservation": turn_key(7, ROUND, U937, 0, 1), "dataset": U937, "hosts": ["zenodo.org"]}
    acts.registry.open_turns(root, TURNS, 2, [again])
    assert acts.registry.turn(root, TURNS, 2, {})["jobs"] == {  # the try that was given back is in no list
        turn_key(7, ROUND, U937, 0, 1): {"state": "open", "reason": "", "host": "", "dataset": U937, "online": True}
    }
    kept = await acts.start_stage(step_of(tries=1))
    assert kept == Started(kept="quota", reason="raw cache over its quota by 10 bytes")
    acts.cfg.quota.raw_bytes = 0
    write_stage_json(staged_dir(acts, U937))
    assert (await acts.read_stage(ROUND, U937)).ok  # another owner staged the binding meanwhile
    acts.registry.open_turns(root, TURNS, 3, [{"reservation": turn_key(7, ROUND, U937, 0, 2), "dataset": U937}])
    acts.registry.turn(root, TURNS, 3, {})
    assert await acts.start_stage(step_of(tries=2)) == Started(kept="reuse")
    assert fake.submitted == [] and locks.holder("raw", U937) is None  # kept, it holds nothing
    assert acts.registry.budget(root)["open"] == {} and acts.registry.budget(root)["jobs"] == 0


async def test_a_start_that_runs_again_gives_its_job_no_host_its_reservation_holds_no_slot_on(
    acts, server, monkeypatch, tmp_path
):
    """The binding names another host since the dataset was given its turn. A start that found so and was
    stopped before it gave the reservation back runs again: it reads what the reservation holds from the
    ledger, never from the hosts file its first run wrote anew, and submits nothing."""
    fake, root = await stepping(acts, monkeypatch, tmp_path)
    await acts.read_bindings(7, ROUND, ROUND, [U937])
    await given(acts, root)
    write_binding(acts, U937, ["https://mirror.zenodo.org/a.tif"])
    acts.probe = lambda: ["zenodo.org", "*.zenodo.org", *acts.cfg.network.package_hosts]
    release = acts.registry.release

    def stopped(*args, **kwargs):
        raise TimeoutError("the worker was stopped")

    monkeypatch.setattr(acts.registry, "release", stopped)
    with pytest.raises(TimeoutError):
        await acts.start_stage(step_of())
    monkeypatch.setattr(acts.registry, "release", release)
    assert acts.registry.held_hosts(root, turn_key(7, ROUND, U937)) == ["zenodo.org"]
    assert await acts.start_stage(step_of()) == Started(kept="hosts")
    assert fake.submitted == [] and lock_dir(acts.cfg).holder("raw", U937) is None
    assert acts.registry.budget(root)["open"] == {}  # given back: the next try asks for the host of now


async def test_a_stop_is_written_when_the_rounds_plan_cannot_be_read(acts, server, monkeypatch, tmp_path):
    """A round stops because its plan is gone. The stage write that says so links no job, which it would read
    the plan for, and is written."""
    await stepping(acts, monkeypatch, tmp_path)
    state = BufferState(
        7, steps=True, pool_size=1, round_id=ROUND, buffer_id=ROUND, stage="stopped", pass_stage="sourcing", rows=[[]]
    )
    state.result = "the round's plan could not be read"
    plan = acts._round_dir(ROUND) / "plan.json"
    plan.rename(plan.with_suffix(".away"))
    await acts.set_stage(7, "stopped", state, "no plan")
    assert "The pass's jobs are not listed: the round's plan could not be read." in posted(acts)[-1]
    assert acts.registry.timeline("buffer", 7)["subject"]["stage"] == "stopped"


async def test_finish_stage_registers_settles_and_releases(acts, server, monkeypatch, tmp_path):
    _, root = await stepping(acts, monkeypatch, tmp_path)
    await acts.read_bindings(7, ROUND, ROUND, [U937])
    await given(acts, root)
    started = await acts.start_stage(step_of())
    building = acts._building_dir(ROUND, U937)
    building.rmdir()
    write_stage_json(building, artifact_id=acts._artifact(ROUND, U937))
    report = json.loads((building / "stage.json").read_text())
    (building / "stage.json").write_text(json.dumps({**report, "bytes_fetched": 4096}))
    done = await acts.finish_stage(step_of(), started.job_id, "DONE", 0)
    assert done == Finished("servable", volumes=1) and board(acts)[U937] == ("servable", "")
    assert lock_dir(acts.cfg).holder("raw", U937) is None
    budget = acts.registry.budget(root)
    assert budget["open"] == {} and budget["jobs"] == 1 and budget["fetched_bytes"] == 4096
    assert f"`{U937}` is servable: 1 volume(s) registered with buffer `{ROUND}`." in posted(acts)[-1]


async def test_finish_stage_that_runs_again_settles_and_registers_nothing_twice(acts, server, monkeypatch, tmp_path):
    """A worker stopped after `finish_stage` did its work and before Temporal had its answer: the activity runs
    again, without the record's lock, which the first run released. It settles and registers nothing and says
    that the lock is not the round's; the round then registers the pyramid as one that is on disk, under the
    lock. The job is settled once and the volume registered once."""
    _, root = await stepping(acts, monkeypatch, tmp_path)
    await acts.read_bindings(7, ROUND, ROUND, [U937])
    await given(acts, root)
    started = await acts.start_stage(step_of())
    building = acts._building_dir(ROUND, U937)
    building.rmdir()
    write_stage_json(building, artifact_id=acts._artifact(ROUND, U937))
    assert await acts.finish_stage(step_of(), started.job_id, "DONE", 0) == Finished("servable", volumes=1)
    entries, volumes = len(posted(acts)), acts.registry.volumes(ROUND)
    assert await acts.finish_stage(step_of(), started.job_id, "DONE", 0) == Finished("lost", LOCK_LAPSED)
    budget = acts.registry.budget(root)
    assert budget["open"] == {} and budget["jobs"] == 1 and len(posted(acts)) == entries
    assert acts.registry.volumes(ROUND) == volumes and board(acts)[U937] == ("servable", "")
    assert await acts.reuse_stages(7, ROUND, ROUND, [U937]) == [Reused(U937, "servable", volumes=1)]
    assert await acts.reuse_stages(7, ROUND, ROUND, [U937]) == [Reused(U937, "servable", volumes=1)]  # and again
    assert acts.registry.volumes(ROUND) == volumes and lock_dir(acts.cfg).holder("raw", U937) is None
    assert acts.registry.budget(root)["jobs"] == 1


async def test_finish_stage_fails_a_dataset_whose_job_or_start_failed(acts, server, monkeypatch, tmp_path):
    fake, root = await stepping(acts, monkeypatch, tmp_path)
    await acts.read_bindings(7, ROUND, ROUND, [U937])
    await given(acts, root)
    started = await acts.start_stage(step_of())
    why = f"stage job {started.job_id} ended in state UNKNOWN"
    assert await acts.finish_stage(step_of(), started.job_id, "UNKNOWN") == Finished("failed", why)
    assert board(acts)[U937] == ("failed", why) and lock_dir(acts.cfg).holder("raw", U937) is None
    assert acts.registry.budget(root)["open"] == {} and acts.registry.budget(root)["jobs"] == 1
    # a start that failed for good before it submitted: the reservation was never a job
    write_binding(acts, BCSS, ["https://zenodo.org/b.tif"], snippet="png-pairs")
    await acts.read_bindings(7, ROUND, ROUND, [BCSS])
    await given(acts, root, BCSS, generation=2)
    assert lock_dir(acts.cfg).take("raw", BCSS, lock_owner(ROUND, BCSS), 900)  # as the start that failed left it
    done = await acts.finish_stage(step_of(BCSS), error="no snippets commit")
    assert done == Finished("failed", "no snippets commit") and board(acts)[BCSS] == ("failed", "no snippets commit")
    assert acts.registry.budget(root)["jobs"] == 1 and lock_dir(acts.cfg).holder("raw", BCSS) is None
    assert fake.killed == []


def harness_keeps_blocks(tmp_path) -> None:
    """The harness the round is about to pin keeps a failed stage's blocks and says what ended it."""
    named = tmp_path / "hsnap" / "src" / "mia_harness" / "STAGE_ATTEMPTS"  # the snapshot of the pinned commit
    named.parent.mkdir(parents=True, exist_ok=True)
    named.write_text("1\n")


async def test_a_stage_job_is_given_the_datasets_blocks_only_under_a_pinned_harness_that_keeps_them(
    acts, server, monkeypatch, tmp_path
):
    from autodev.jobs import JobSpec

    _, root = await stepping(acts, monkeypatch, tmp_path)
    assert not acts._pins(ROUND).retries
    given_blocks = []

    def job(cfg_, args, snap):
        given_blocks.append(args.blocks)
        return JobSpec("job", "true", args.workspace, 1, allow_hosts=args.hosts)

    monkeypatch.setattr(acts_module, "stage_job", job)
    await acts.read_bindings(7, ROUND, ROUND, [U937])
    await given(acts, root)
    assert (await acts.start_stage(step_of())).job_id and given_blocks == [""]
    assert not acts.cfg.paths.blocks(7, ROUND).exists()
    harness_keeps_blocks(tmp_path)
    (acts._round_dir(ROUND) / "pins.json").unlink()
    assert (await admitted(acts)).retries  # the round as one admitted under such a harness
    write_binding(acts, BCSS, ["https://zenodo.org/b.tif"], snippet="png-pairs")
    await acts.read_bindings(7, ROUND, ROUND, [BCSS])
    await given(acts, root, BCSS, generation=2)
    held = acts.cfg.paths.blocks(7, ROUND, BCSS)
    os.utime(held.parent.parent, (0, 0))
    assert (await acts.start_stage(step_of(BCSS))).job_id and given_blocks == ["", str(held)]
    assert held.is_dir() and time.time() - held.stat().st_mtime < 60  # given to a job now: the keeper leaves it


async def test_a_stage_that_gave_up_on_a_host_says_which_and_the_root_is_charged_what_its_hosts_were_asked_for(
    acts, server, monkeypatch, tmp_path
):
    """A job that read 34 GB and gave up fetches only what it lacks on its next attempt (2026-12-23): the root
    is charged for the rest alone."""
    _, root = await stepping(acts, monkeypatch, tmp_path)
    await acts.read_bindings(7, ROUND, ROUND, [U937])
    await given(acts, root)
    started = await acts.start_stage(step_of())
    gave_up = {"host": "ftp.ebi.ac.uk", "outcome": "503", "more": "x" * 999}
    report = {"ok": False, "errors": ["HTTPStatusError: 503"], "bytes_fetched": 4096, "bytes_kept": 1024}
    staged_into(acts._building_dir(ROUND, U937), **report, unserved=gave_up)
    staged = await acts.read_stage(ROUND, U937)
    assert not staged.ok and staged.unserved == ["ftp.ebi.ac.uk", "503"] and staged.bytes_kept == 1024
    done = await acts.finish_stage(step_of(), started.job_id, "EXIT", 1)
    assert done.status == "failed" and acts.registry.budget(root)["fetched_bytes"] == 4096 - 1024
    # what a job's file says is not taken on trust: more kept than fetched is none kept, and a host is a name
    shutil.rmtree(acts._building_dir(ROUND, U937))
    staged_into(acts._building_dir(ROUND, U937), **{**report, "bytes_kept": 9999}, unserved="ftp.ebi.ac.uk")
    staged = await acts.read_stage(ROUND, U937)
    assert staged.unserved == [] and staged.bytes_kept == 0 and staged.bytes_fetched == 4096


async def test_keep_removes_the_blocks_of_a_retired_version_and_those_no_job_was_given_for_thirty_days(
    acts, keeper_server
):
    from test_buffers_api import CFG

    catalog_not_due(acts)
    registry, paths = keeper_server, acts.cfg.paths

    def blocks(buffer_id: str, record: str, days: float) -> Path:
        held = paths.blocks(int(buffer_id[1:].split("-")[0]), buffer_id, record) / "key"
        held.mkdir(parents=True)
        (held / "0").write_bytes(b"x" * 100)
        stamp = time.time() - days * 86400
        os.utime(held.parent, (stamp, stamp))
        return held.parent

    for buffer_id, kinds in (("i2-e3", ["serving"]), ("i4-e5", ["serving", "retired"])):
        registry.request("PUT", f"/buffers/{buffer_id}", json=CFG)
        for kind in kinds:
            registry.event(buffer_id, kind)
    young, old = blocks("i2-e3", "rec-a", 29), blocks("i2-e3", "rec-b", 31)
    retired = blocks("i4-e5", "rec-c", 1)
    named = ["i2-e3 rec-b", "i4-e5 rec-c"]
    dry = await acts.keep(dry_run=True)
    assert dry.removed_blocks == named and old.is_dir() and retired.is_dir()
    report = await acts.keep()
    assert report.errors == [] and report.removed_blocks == named
    assert report.kept_blocks == {"bytes": 100, "datasets": 1}
    assert young.is_dir() and not old.exists() and not retired.exists()


# --- datasets that are staged again (spec stage-retries §5.4, §5.5) ---------------------------------------------

GAVE_UP = {"ok": False, "errors": ["HTTPStatusError: 503"], "unserved": {"host": "zenodo.org", "outcome": "503"}}


def test_an_attempt_names_its_job_its_reservation_its_workspace_and_its_failure(acts):
    """Five places name a stage job, and the ledger keeps one body for a marker: an attempt after the first
    is in each name, and a first attempt is named as a job always was."""
    plain, again = acts._stage_workspace(7, ROUND, U937), acts._stage_workspace(7, ROUND, U937, 1, 2)
    assert (plain.name, again.name) == (f"stage-{U937}", f"stage-{U937}-r1-a2")
    jobs = [job_key(7, ROUND, U937, rebuild, attempt) for rebuild in (0, 1) for attempt in (0, 2)]
    turns = [turn_key(7, ROUND, U937, 0, tries, attempt) for tries in (0, 1) for attempt in (0, 1)]
    assert len(set(jobs)) == 4 and len(set(turns)) == 4 and jobs[0] == job_key(7, ROUND, U937)
    assert turns[0] == turn_key(7, ROUND, U937) == jobs[0]
    assert failed_marker(ROUND, U937) == f"dataset {ROUND} {U937} failed"
    assert failed_marker(ROUND, U937, 2) == f"dataset {ROUND} {U937} failed a2"


async def test_a_job_that_gave_up_on_a_host_leaves_its_dataset_waiting_and_its_next_attempt_is_a_job_of_its_own(
    acts, server, monkeypatch, tmp_path
):
    """Incident 2026-12-23: a dataset whose job ended on a request its host never served was `failed`. In a
    round whose datasets retry it is `waiting-retry` with nothing in hand; the attempt has an entry of its
    own, and its row says how often it was tried and links the job. Until the time of its next attempt the
    waiting list asks for nothing and notes no wait on its host; then it is given its turn, and the attempt
    runs under its own key in its own workspace."""
    fake, root = await stepping(acts, monkeypatch, tmp_path)
    await acts.read_bindings(7, ROUND, ROUND, [U937])
    await given(acts, root)
    first = await acts.start_stage(step_of(retries=True))
    staged_into(acts._building_dir(ROUND, U937), **GAVE_UP)
    done = await acts.finish_stage(step_of(retries=True), first.job_id, "EXIT", 1)
    assert done.status == "waiting-retry"
    assert done.reason.startswith("attempt 1 gave up on zenodo.org (503); attempt 2 is due ")
    row = next(row for row in acts.registry.buffer_datasets(ROUND) if row["record"] == U937)
    assert (row["status"], row["reason"]) == ("waiting-retry", done.reason) and row["job"].endswith(f"stage-{U937}")
    assert row["host"] == "zenodo.org"  # the page links the host from the row, never from the words of the reason
    assert lock_dir(acts.cfg).holder("raw", U937) is None and acts.registry.budget(root)["open"] == {}
    assert f"`{U937}`: attempt 1 failed" in posted(acts)[-1] and "attempt 2 is due" in posted(acts)[-1]

    later = int(time.time()) + 3600
    await acts.open_turns(root, TURNS, 2, 7, ROUND, [Waiter(U937, 1.0, 0, 0, 1, later)])
    told = await acts.await_turn(root, TURNS, 2, ROUND, ROUND, {}, [], True)
    assert told == Turns(waits={U937: ["waiting-retry", ""]})  # what the round holds it to be, said once
    asking = asyncio.create_task(acts.await_turn(root, TURNS, 2, ROUND, ROUND, {U937: "waiting-retry"}, [], True))
    await asyncio.sleep(0.1)
    assert not asking.done() and board(acts)[U937] == ("waiting-retry", done.reason)  # its row stays
    assert server.service.ledger.host_waits("zenodo.org") == [] and acts.registry.budget(root)["open"] == {}
    due = [Waiter(U937, 1.0, 0, 0, 1, int(time.time()) - 1)]
    await acts.open_turns(root, TURNS, 3, 7, ROUND, due, [], True)
    assert await asyncio.wait_for(asking, 5) == Turns(stale=True)
    assert await acts.await_turn(root, TURNS, 3, ROUND, ROUND, {U937: "waiting-retry"}, [], True) == Turns(open=[U937])

    second = await acts.start_stage(step_of(attempt=1, retries=True))
    assert second.workspace == first.workspace + "-a1" and len(fake.submitted) == 2
    assert acts.registry.reservation(root, turn_key(7, ROUND, U937, 0, 0, 1)) == "open"
    staged_into(acts._building_dir(ROUND, U937, 0, 1), artifact_id=acts._artifact(ROUND, U937))
    served = await acts.finish_stage(step_of(attempt=1, retries=True), second.job_id, "DONE", 0)
    assert served == Finished("servable", volumes=1) and board(acts)[U937] == ("servable", "")
    assert acts.registry.budget(root)["jobs"] == 2 and acts.registry.budget(root)["open"] == {}
    assert acts._building_dir(ROUND, U937).exists()  # the build that failed stays for the keeper
    said = [text for text in posted(acts) if f"`{U937}`" in text]
    assert ["attempt 1 failed" in text for text in said[-2:]] == [True, False] and "is servable" in said[-1]


async def test_two_attempts_that_fail_leave_two_entries_and_the_last_fails_the_dataset(
    acts, server, monkeypatch, tmp_path
):
    """Each attempt that fails writes one entry under a marker of its own. One that fails for another
    reason than its host fails the dataset, as in any round."""
    _, root = await stepping(acts, monkeypatch, tmp_path)
    await acts.read_bindings(7, ROUND, ROUND, [U937])
    before = len(posted(acts))
    for attempt, report in enumerate([GAVE_UP, GAVE_UP, {"ok": False, "errors": ["raw 0: voxel size unknown"]}]):
        await acts.open_turns(root, TURNS, attempt + 1, 7, ROUND, [Waiter(U937, 1.0, 0, 0, attempt)])
        assert await acts.await_turn(root, TURNS, attempt + 1, ROUND, ROUND, {}, [], True) == Turns(open=[U937])
        stage = step_of(attempt=attempt, retries=True)
        started = await acts.start_stage(stage)
        staged_into(acts._building_dir(ROUND, U937, 0, attempt), **report)
        done = await acts.finish_stage(stage, started.job_id, "EXIT", 1)
        assert done.status == ("waiting-retry" if attempt < 2 else "failed")
    said = posted(acts)[before:]
    assert len(said) == 3 and "attempt 1 failed" in said[0] and "attempt 2 failed" in said[1]
    assert "voxel size unknown" in said[2] and board(acts)[U937][0] == "failed"
    assert acts.registry.budget(root)["jobs"] == 3


async def test_an_attempt_after_the_first_stages_the_binding_its_round_read(acts, server, monkeypatch, tmp_path):
    """A dataset that was reworked while it waited would be staged into a version that never planned it. A
    later attempt that finds another binding than its round read fails the dataset with nothing in hand,
    and the round's copy stays the binding its jobs ran with. A first attempt takes the binding as it is."""
    fake, root = await stepping(acts, monkeypatch, tmp_path)
    await acts.read_bindings(7, ROUND, ROUND, [U937])
    read = acts._binding_path(ROUND, U937).read_bytes()
    write_binding(acts, U937, ["https://zenodo.org/reworked.tif"])
    await acts.open_turns(root, TURNS, 1, 7, ROUND, [Waiter(U937, 1.0, 0, 0, 1)])
    assert await acts.await_turn(root, TURNS, 1, ROUND, ROUND) == Turns(open=[U937])
    kept = await acts.start_stage(step_of(attempt=1, retries=True))
    assert kept == Started(kept="failed", reason=REBOUND) and board(acts)[U937] == ("failed", REBOUND)
    assert acts._binding_path(ROUND, U937).read_bytes() == read
    assert fake.submitted == [] and lock_dir(acts.cfg).holder("raw", U937) is None
    assert acts.registry.budget(root)["open"] == {} and acts.registry.budget(root)["jobs"] == 0
    await acts.open_turns(root, TURNS, 2, 7, ROUND, [Waiter(U937, 1.0, 1)])
    assert await acts.await_turn(root, TURNS, 2, ROUND, ROUND) == Turns(open=[U937])
    assert (await acts.start_stage(step_of(tries=1))).job_id and len(fake.submitted) == 1
    assert acts._binding_path(ROUND, U937).read_bytes() != read


async def test_await_turn_says_that_a_dataset_waits_for_a_host_that_rests(acts, server, monkeypatch, tmp_path):
    """A host whose jobs give up takes one job at a time. A round whose datasets retry is told so as a
    word, `waiting-host`, so that its gate can open over the dataset; the row says the host and since when
    it fails, never the time of its next job. Any other round is told a wait for a slot."""
    _, root = await stepping(acts, monkeypatch, tmp_path)
    await acts.read_bindings(7, ROUND, ROUND, [U937])
    rest = {"since": 1766000000.0, "until": time.time() + 900, "jobs": 3}
    monkeypatch.setattr(type(server.service), "_rests", lambda self, hosts: {"zenodo.org": rest})
    await acts.open_turns(root, TURNS, 1, 7, ROUND, [Waiter(U937, 1.0)])
    rests = HOST_RESTS.format(host="zenodo.org", since=clock(rest["since"]))
    told = await acts.await_turn(root, TURNS, 1, ROUND, ROUND, {}, [], True)
    assert told == Turns(waits={U937: ["waiting-host", rests]}) and board(acts)[U937] == ("waiting-host", rests)
    assert "2025-12-17" in rests and acts.registry.reservation(root, job_key(7, ROUND, U937)) == "unknown"
    assert [row["host"] for row in acts.registry.buffer_datasets(ROUND) if row["record"] == U937] == ["zenodo.org"]
    asking = asyncio.create_task(acts.await_turn(root, TURNS, 1, ROUND, ROUND))
    await asyncio.sleep(0.1)
    assert not asking.done() and board(acts)[U937][0] == "waiting-slot"
    asking.cancel()


async def test_a_waiting_list_by_position_carries_an_attempt_and_its_time(acts, server, monkeypatch, tmp_path):
    _, root = await stepping(acts, monkeypatch, tmp_path)
    await acts.read_bindings(7, ROUND, ROUND, [U937])
    at, later = acts._pool(ROUND).places[U937], int(time.time()) + 3600
    await acts.write_turns(root, TURNS, 1, 7, ROUND, [[at, 0, 0, 2, later]], [], True, False)
    key = turn_key(7, ROUND, U937, 0, 0, 2)
    look = acts.registry.turn(root, TURNS, 1, {}, give=False)
    assert list(look["jobs"]) == [key] and look["jobs"][key]["due"] == later
    waits = await acts.await_turns(root, TURNS, 1, ROUND, ROUND, {}, [], True)
    assert waits == TurnsAt(waits={"waiting-retry": [at]})
    await acts.write_turns(root, TURNS, 2, 7, ROUND, [], [[at, 0, 0, 2]])
    assert acts.registry.turn(root, TURNS, 2, {}, give=False)["jobs"] == {}


async def test_a_pyramid_on_disk_is_registered_whatever_a_failed_attempt_of_the_round_left(
    acts, server, monkeypatch, tmp_path
):
    """Another owner staged the binding while the dataset waited for its next attempt. The pyramid on disk
    is read and registered, and the build that failed stays beside it for the keeper."""
    await stepping(acts, monkeypatch, tmp_path)
    await acts.read_bindings(7, ROUND, ROUND, [U937])
    await acts.prepare_stage(7, ROUND, U937)
    staged_into(acts._building_dir(ROUND, U937), **GAVE_UP)
    write_stage_json(staged_dir(acts, U937))
    assert not (await acts.read_stage(ROUND, U937)).ok
    assert (await acts.read_stage(ROUND, U937, 0, 0, True)).ok and acts._building_dir(ROUND, U937).exists()
    reused = await acts.reuse_stages(7, ROUND, ROUND, [U937], None, {U937: 1})
    assert reused == [Reused(U937, "servable", volumes=1)] and board(acts)[U937] == ("servable", "")
