"""mia_buffers.jobspec: the staged layout key, the catalog snapshot and the one job kind (stage)."""

import stat

import pytest
import yaml
from autodev_helpers import GIT_ID, run_git
from test_buffers_config import make_cfg

from autodev.jobs import JOB_KEY_RE
from mia_buffers.jobspec import artifact_id, catalog_snapshot, levels_key, reads_scales, stage_job, stage_version
from mia_buffers.models import BufferPins, StageJobArgs, job_key
from mia_data.jobspec import harness_pin


def _cfg(tmp_path, **overrides):
    limits = {"job_bytes": 1e6, **overrides.pop("limits", {})}
    cfg = make_cfg(tmp_path, limits=limits, **overrides)
    harness = cfg.harness.dir
    (harness / "harness").mkdir()
    (harness / "harness" / "pixi.lock").write_text("lock v1\n")
    (harness / "harness" / "src" / "mia_harness").mkdir(parents=True)
    (harness / "harness" / "src" / "mia_harness" / "cli.py").write_text("def main(): return 0\n")
    run_git("init", "-q", "-b", "main", cwd=harness)
    run_git("add", "-A", cwd=harness)
    run_git(*GIT_ID, "commit", "-qm", "harness", cwd=harness)
    return cfg


def _pins(cfg):
    return BufferPins("s" * 64, "c" * 40, *harness_pin(cfg))


def _args(cfg, workspace, hosts, out=""):
    workspace.mkdir(parents=True)
    (workspace / "binding.yaml").write_text(yaml.safe_dump({"record": "rec", "snippets_commit": "a" * 40}))
    (workspace / "record.yaml").write_text("id: rec\n")
    return StageJobArgs(str(workspace), "i1-e2", _pins(cfg), "rec", hosts, [1, 2, 4], 256, out, {"y": 45.0, "x": 45.0})


def test_levels_key():
    assert levels_key(256, [1, 2, 4]) == "p256-l1-2-4" and levels_key(64, [1]) == "p64-l1"


def test_stage_job_mounts_cache_and_out_rw_and_allows_hosts(tmp_path):
    cfg = _cfg(tmp_path)
    out = cfg.paths.staged_root / "p256-l1-2-4" / "rec"
    spec = stage_job(
        cfg,
        _args(cfg, cfg.paths.work_root / "issue-1" / "i1-e2" / "stage-rec", ["zenodo.org"], str(out)),
        tmp_path / "snap",
    )
    assert "harness stage binding.yaml" in spec.command
    assert f"--out {out} && harness check-stage {out}\n" in spec.command  # the check runs only after an ok stage
    assert spec.allow_hosts == ["zenodo.org"] and spec.name == "mia-buffers-stage"
    assert str(cfg.paths.raw_root / "rec") in spec.rw_mounts and str(out) in spec.rw_mounts
    assert str(tmp_path / "snap") in spec.ro_mounts
    assert spec.env["MIA_HARNESS_CACHE_DIR"] == str(cfg.paths.raw_root / "rec")
    assert spec.env["MIA_HARNESS_CACHE_WRITABLE"] == "1" and spec.env["MIA_HARNESS_ALLOWED_HOSTS"] == "zenodo.org"


def test_artifact_id_names_the_harness_by_its_staging_version():
    base = ("b" * 64, "p256-l1-2-4", {"y": 10.0, "x": 10.0}, "c" * 40, "e" * 64, "d" * 64)
    staged = artifact_id(*base, "1")
    # another commit and another environment that write the same thing: the same volume
    assert staged == artifact_id("b" * 64, "p256-l1-2-4", {"y": 10.0, "x": 10.0}, "f" * 40, "0" * 64, "d" * 64, "1")
    assert staged != artifact_id(*base, "2")  # the harness says its output changed
    assert staged != artifact_id(*base)  # a harness that names no version: by its commit and environment
    assert artifact_id(*base[:5], "", "1") != artifact_id(*base[:5], "", "2") != staged


def test_the_axes_a_round_reads_are_read_from_the_harness_snapshot(tmp_path):
    from mia_buffers.jobspec import harness_axes, time_round

    assert harness_axes(tmp_path) == "czyx" and not time_round("czyx")  # a harness from before it named its axes
    assert not time_round("")  # a pin written before a round kept them
    named = tmp_path / "src" / "mia_harness" / "AXES"
    named.parent.mkdir(parents=True)
    named.write_text("tczyx\n")
    assert harness_axes(tmp_path) == "tczyx" and time_round("tczyx")
    named.write_text("t, c, z\n")
    with pytest.raises(ValueError, match="not a list of axes"):
        harness_axes(tmp_path)


def test_a_harness_snapshot_says_whether_it_reads_the_sources_scales(tmp_path):
    assert not reads_scales(tmp_path)  # a harness that reads every level from the array its binding names
    module = tmp_path / "src" / "mia_harness" / "scales.py"
    module.parent.mkdir(parents=True)
    module.write_text("")
    assert reads_scales(tmp_path)


def test_stage_version_is_read_from_the_harness_snapshot(tmp_path):
    assert stage_version(tmp_path) == ""  # a harness from before it named one
    named = tmp_path / "src" / "mia_harness" / "STAGE_VERSION"
    named.parent.mkdir(parents=True)
    named.write_text("3\n")
    assert stage_version(tmp_path) == "3"
    named.write_text("not a version\n")
    with pytest.raises(ValueError, match="not a staging version"):
        stage_version(tmp_path)


def test_artifact_id_takes_the_plan_digest():
    base = ("b" * 64, "p256-l1-2-4", {"y": 10.0, "x": 10.0}, "c" * 40, "e" * 64)
    assert artifact_id(*base) == artifact_id(*base, "")
    assert artifact_id(*base, "d" * 64) != artifact_id(*base) and len(artifact_id(*base, "d" * 64)) == 16


def test_stage_job_names_the_plan_and_voxel_files(tmp_path):
    cfg = _cfg(tmp_path)
    spec = stage_job(
        cfg, _args(cfg, cfg.paths.work_root / "w" / "stage-rec", [], str(tmp_path / "out")), tmp_path / "snap"
    )
    assert "--plan plan-rule.json --voxel-size voxel_size.json" in spec.command and "--levels" not in spec.command
    assert "--patch" not in spec.command and "--voxel-size-nm" not in spec.command


def test_a_stage_job_carries_a_granted_pattern_into_the_harness_list(tmp_path):
    cfg = _cfg(tmp_path)
    out = cfg.paths.staged_root / "p256-l1-2-4" / "rec"
    hosts = ["*.dl.example.org", "zenodo.org"]
    spec = stage_job(
        cfg, _args(cfg, cfg.paths.work_root / "issue-1" / "i1-e2" / "stage-rec", hosts, str(out)), tmp_path / "snap"
    )
    assert spec.allow_hosts == hosts and spec.env["MIA_HARNESS_ALLOWED_HOSTS"] == "*.dl.example.org,zenodo.org"


def test_stage_job_without_hosts_is_offline(tmp_path):
    cfg = _cfg(tmp_path)
    spec = stage_job(cfg, _args(cfg, tmp_path / "ws", [], str(tmp_path / "out")), tmp_path / "snap")
    assert spec.allow_hosts == [] and spec.env["MIA_HARNESS_ALLOWED_HOSTS"] == ""


def test_stage_job_with_a_read_only_cache(tmp_path):
    """An offline stage (files a person dropped): the cache is read-only, the staged directory stays writable."""
    cfg = _cfg(tmp_path)
    args = _args(cfg, tmp_path / "ws", [], str(tmp_path / "out"))
    args.cache_writable = False
    spec = stage_job(cfg, args, tmp_path / "snap")
    cache = str(cfg.paths.raw_root / "rec")
    assert cache in spec.ro_mounts and cache not in spec.rw_mounts and spec.rw_mounts == [str(tmp_path / "out")]
    assert spec.env["MIA_HARNESS_CACHE_WRITABLE"] == "0" and spec.env["MIA_HARNESS_CACHE_DIR"] == cache


def test_stage_job_needs_an_out_dir(tmp_path):
    cfg = _cfg(tmp_path)
    import pytest

    with pytest.raises(ValueError, match="out"):
        stage_job(cfg, _args(cfg, tmp_path / "ws", [], ""), tmp_path / "snap")


def test_catalog_snapshot_archives_datasets_at_ref(tmp_path):
    src = tmp_path / "catalog-src"
    (src / "datasets" / "em").mkdir(parents=True)
    (src / "datasets" / "em" / "a.yaml").write_text("id: a\n")
    (src / "README.md").write_text("not archived\n")
    run_git("init", "-q", "-b", "main", cwd=src)
    run_git("add", "-A", cwd=src)
    run_git(*GIT_ID, "commit", "-qm", "one", cwd=src)
    first = run_git("rev-parse", "HEAD", cwd=src)
    (src / "datasets" / "em" / "b.yaml").write_text("id: b\n")
    run_git("add", "-A", cwd=src)
    run_git(*GIT_ID, "commit", "-qm", "two", cwd=src)
    origin = tmp_path / "catalog.git"
    run_git("clone", "-q", "--bare", str(src), str(origin), cwd=tmp_path)
    cfg = make_cfg(tmp_path, github={"catalog_git_url": str(origin)})
    snap = catalog_snapshot(cfg, first)
    assert snap == cfg.paths.work_root / "_catalog" / first
    assert (
        sorted(p.name for p in (snap / "datasets" / "em").iterdir()) == ["a.yaml"] and not (snap / "README.md").exists()
    )
    assert not (snap / "datasets" / "em" / "a.yaml").stat().st_mode & stat.S_IWUSR
    assert (catalog_snapshot(cfg, run_git("rev-parse", "HEAD", cwd=src)) / "datasets" / "em" / "b.yaml").is_file()


def test_job_key_is_valid_and_distinct():
    long_record = "a" * 121
    assert JOB_KEY_RE.fullmatch(job_key(7, "i7-e1", long_record))
    assert job_key(7, "i7-e1", "x") != job_key(7, "i7-e1", "y")
    assert job_key(7, "i7-e1", "a" * 121) != job_key(7, "i7-e1", "a" * 120 + "b")


def test_artifact_id_depends_on_every_input():
    base = ("b" * 64, "p256-l1-2-4", {"y": 10.0, "x": 10.0}, "c" * 40, "e" * 64)
    assert len(artifact_id(*base)) == 16 and artifact_id(*base) == artifact_id(*base)
    assert artifact_id(*base) == artifact_id("b" * 64, "p256-l1-2-4", {"x": 10, "y": 10}, "c" * 40, "e" * 64)
    for i, other in enumerate(("x" * 64, "p512-l1", {"y": 11.0, "x": 10.0}, "d" * 40, "f" * 64)):
        changed = list(base)
        changed[i] = other
        assert artifact_id(*changed) != artifact_id(*base)
    assert artifact_id("b" * 64, "k", None, "c" * 40, "e" * 64) != artifact_id(*base)


def test_a_levels_key_names_the_sizes_above_one():
    from mia_buffers.jobspec import levels_key, plane_round, rule_levels_key

    assert levels_key(256, [1, 2, 4]) == levels_key(256, [1, 2, 4], {}) == "p256-l1-2-4"
    assert levels_key(256, [1, 2, 4], {"z": 32}) == "p256-z32-l1-2-4"
    assert levels_key(256, [1], {"z": 32, "t": 8}) == "p256-t8-z32-l1"
    assert rule_levels_key({"patch": 256, "levels": [1, 2], "size": {"z": 32}}) == "p256-z32-l1-2"
    assert rule_levels_key({"patch": 256, "levels": [1, 2]}) == "p256-l1-2"
    # a round pinned to a harness that names no staging version, or the first, is a plane round
    assert plane_round("") and plane_round("1") and not plane_round("2")


def test_a_stage_job_keeps_its_blocks_in_the_directory_it_is_given(tmp_path):
    from mia_buffers.jobspec import keeps_blocks

    cfg = _cfg(tmp_path)
    out = cfg.paths.staged_root / "p256-l1-2-4" / "rec"
    args = _args(cfg, cfg.paths.work_root / "issue-1" / "i1-e2" / "stage-rec", ["zenodo.org"], str(out))
    assert "--blocks" not in stage_job(cfg, args, tmp_path / "snap").command
    args.blocks = str(cfg.paths.blocks(1, "i1-e2", "rec"))
    assert args.blocks == str(cfg.paths.work_root / "issue-1" / "i1-e2" / "blocks" / "rec")
    spec = stage_job(cfg, args, tmp_path / "snap")
    assert f"--out {out} --blocks {args.blocks} && harness check-stage {out}\n" in spec.command
    assert args.blocks in spec.rw_mounts
    assert not keeps_blocks(tmp_path / "snap")  # a harness from before it kept blocks: its round is given none
    named = tmp_path / "snap" / "src" / "mia_harness" / "STAGE_ATTEMPTS"
    named.parent.mkdir(parents=True)
    named.write_text("1\n")
    assert keeps_blocks(tmp_path / "snap")
