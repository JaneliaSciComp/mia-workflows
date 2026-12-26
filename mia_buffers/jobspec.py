"""The buffer worker's stage job spec, plus the catalog snapshot a plan is built from.

A stage job runs the mia-snippets harness's `stage` on a dataset's binding with the dataset's staged directory as
its output. It has the binding's hosts and the record's raw cache read-write (the reader snippets are reviewed
code, as in mia-data's trusted crop job): its readers take from the source what the planned crops touch, and a
file one of them takes whole lands in the cache. A record whose files a person dropped is staged with no hosts
and the cache read-only.
"""

from __future__ import annotations

import hashlib
import json
import re
from pathlib import Path
from typing import TYPE_CHECKING

from autodev.jobs import JobSpec
from mia_data.jobspec import BINDING_FILE, RECORD_FILE, _spec, archive_snapshot, quote

if TYPE_CHECKING:
    from collections.abc import Callable

    from .config import Config
    from .models import StageJobArgs

PLAN_FILE = "plan-rule.json"  # the sample rule, written beside binding.yaml in the job workspace
VOXEL_FILE = "voxel_size.json"  # the record's voxel size in nm, likewise
STAGE_VERSION_RE = re.compile(r"[A-Za-z0-9._-]{1,40}")
PLANE_VERSIONS = ("", "1")  # the staging versions of a harness that stages plane crops only and deals planes
PLANE_TENSORIZER = "muvit-2d"  # the tensorizer of a plane round, and of a plan that names none


def plane_round(stage_version: str) -> bool:
    """Whether a round pinned to this staging version is a plane round at every step: its harness reads no rule
    with a size and holds no tensorizer for one, and deals a volume's planes to the splits where a later one cuts
    ranges. The planner, registration and `create_buffer` ask this, so what a round is follows its pin."""
    return stage_version in PLANE_VERSIONS


WHOLE_CHUNK_VERSIONS = (*PLANE_VERSIONS, "2", "3")  # the staging versions of a harness that reads whole chunks


def parts_round(stage_version: str) -> bool:
    """Whether a round pinned to this staging version stages what its crops cover: its harness reads from the
    source the box of each crop and no more, and takes the crops of the raws its rule names (`gather`) from as
    few planes as hold them. An earlier one reads whole chunks around a crop and knows no such rule. The planner
    asks this for its estimate of what a stage reads and for the rule, so both follow the round's pin."""
    return stage_version not in WHOLE_CHUNK_VERSIONS


AXES_RE = re.compile(r"[a-z]{2,8}")
AXES_WITHOUT_TIME = "czyx"  # what a reader may present to a harness that names no axes


def harness_axes(snapshot: Path) -> str:
    """The letters a reader of the harness at `snapshot` (`harness_snapshot`) may present as axes, from the file
    its `api.py` reads them from; c, z, y and x for a harness that has no such file."""
    named = snapshot / "src" / "mia_harness" / "AXES"
    if not named.is_file():
        return AXES_WITHOUT_TIME
    axes = named.read_text().strip()
    if not AXES_RE.fullmatch(axes):
        raise ValueError(f"{named}: not a list of axes: {axes[:60]!r}")
    return axes


def time_round(axes: str) -> bool:
    """Whether a round pinned to a harness whose readers may present these axes reads a time series: its harness
    takes an array with a t axis, stages crops from any frame and crops of several frames. A round whose pin
    names no time treats every record as one without: a dataset bound as a series is out of its plan and no rule
    of it has a size along t. The planner and `read_binding` ask this, so what a round is follows its pin."""
    return "t" in axes


def reads_scales(snapshot: Path) -> bool:
    """Whether the harness at `snapshot` (`harness_snapshot`) takes a coarse level from a scale its reader offers
    under a rule with `use_source_multiscales`: it holds the module that does. The planner asks this through the round's
    pin before it writes that key into a rule, and for its estimate of what a stage reads."""
    return (snapshot / "src" / "mia_harness" / "scales.py").is_file()


def keeps_blocks(snapshot: Path) -> bool:
    """Whether `harness stage` at `snapshot` (`harness_snapshot`) takes a directory for the blocks it reads by
    range (`--blocks`) and reports the request that ended it (`unserved`): it holds the file that says so. A
    round asks this through its pin before it gives a stage job that directory and before it runs a failed
    one again."""
    return (snapshot / "src" / "mia_harness" / "STAGE_ATTEMPTS").is_file()


def levels_key(patch: int, levels: list[int], size: dict[str, int] | None = None) -> str:
    """The staged layout's directory key of a record: a pyramid depends on its crop's edge, its size along the
    axes beyond y and x (`p256-z32-l1-2-4`; none for a plane crop) and the levels."""
    deep = "".join(f"-{axis}{int((size or {})[axis])}" for axis in "tz" if axis in (size or {}))
    return f"p{int(patch)}{deep}-l{'-'.join(str(int(level)) for level in levels)}"


def rule_levels_key(rule: dict) -> str:
    """The levels key of a plan row's rule."""
    return levels_key(rule["patch"], rule["levels"], rule.get("size"))


def artifact_id(
    binding_hash: str,
    levels_key: str,
    voxel_size_nm: dict[str, float] | None,
    harness_commit: str,
    env_digest: str,
    plan_digest: str = "",
    stage_version: str = "",
) -> str:
    """A staged pyramid's id: 16 hex of the sha256 over every input that changes what it holds, so a pyramid on
    disk is an immutable artifact a later round can reuse only when all of them match. The harness is in it by
    its staging version, which the harness changes when its stage job would write something else: a commit that
    leaves it alone restages nothing. A harness that names none is in it by its commit and environment digest.
    The plan digest joins the hashed list only when non-empty, so an artifact staged without a plan is
    identified by the others."""
    voxel = {axis: float(size) for axis, size in sorted((voxel_size_nm or {}).items())}
    wrote = [f"stage {stage_version}"] if stage_version else [harness_commit, env_digest]
    parts = [binding_hash, levels_key, voxel, *wrote] + ([plan_digest] if plan_digest else [])
    payload = json.dumps(parts, separators=(",", ":"))
    return hashlib.sha256(payload.encode()).hexdigest()[:16]


def stage_version(snapshot: Path) -> str:
    """The staging version the harness at `snapshot` (`harness_snapshot`) names, in the file its stage job reads
    too; "" when it names none."""
    named = snapshot / "src" / "mia_harness" / "STAGE_VERSION"
    if not named.is_file():
        return ""
    version = named.read_text().strip()
    if not STAGE_VERSION_RE.fullmatch(version):
        raise ValueError(f"{named}: not a staging version: {version[:60]!r}")
    return version


def catalog_snapshot(cfg: Config, ref: str, tokens: Callable[[], str | None] = lambda: None) -> Path:
    """`datasets/` of the catalog repo at commit `ref`, read-only, at the layout's `catalog(ref)`."""
    github = cfg.github
    return archive_snapshot(
        cfg,
        mirror="catalog.git",
        git_url=github.catalog_git_url or f"https://github.com/{github.catalog_repo}.git",
        sha=ref,
        paths=["datasets"],
        dest=cfg.paths.catalog(ref),
        tokens=tokens,
    )


def stage_job(cfg: Config, args: StageJobArgs, snapshot: Path) -> JobSpec:
    """`harness stage` on the workspace's binding, then `harness check-stage` on its output (spec §6: one job, one
    lock, one read_stage; a failed check leaves stage.json `ok: false` and fails the job): hosts exactly as given
    (none for a dropped dataset or an offline stage), the raw cache read-write unless `args.cache_writable` is
    False, the staged directory read-write. With `args.blocks` the blocks the job reads by range are kept in
    that directory, read-write, for the dataset's next attempt."""
    if not args.out:
        raise ValueError("StageJobArgs.out is empty: the submit activity sets it to the staged directory")
    # args.levels/patch/voxel_size_nm stay on StageJobArgs for recorded histories; the plan and voxel files carry them.
    body = (
        f"harness stage {BINDING_FILE} --snippets {quote(str(snapshot))} --record {RECORD_FILE} "
        f"--plan {PLAN_FILE} --voxel-size {VOXEL_FILE} --out {quote(args.out)}"
        + (f" --blocks {quote(args.blocks)}" if args.blocks else "")
        + f" && harness check-stage {quote(args.out)}"
    )
    spec = _spec(cfg, "stage", Path(args.workspace), args.pins, body, list(args.hosts), [snapshot])
    cache = str(cfg.paths.raw_root / args.record)
    (spec.rw_mounts if args.cache_writable else spec.ro_mounts).append(cache)
    spec.rw_mounts.append(args.out)
    if args.blocks:
        spec.rw_mounts.append(args.blocks)
    spec.env.update(
        MIA_HARNESS_CACHE_DIR=cache,
        MIA_HARNESS_CACHE_WRITABLE="1" if args.cache_writable else "0",
    )
    return spec
