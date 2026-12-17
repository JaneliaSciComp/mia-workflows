"""Copying verified crops into the dataset folder under storage_root, and keeping its manifest.json current.

Publication is idempotent and safe against a second attempt running at the same time: each crop is staged
in a private temp directory, re-hashed, and renamed into place; a crop that already exists with the same
hashes counts as published, one with different hashes is a Conflict for a human.
"""

from __future__ import annotations

import errno
import hashlib
import json
import os
import re
import shutil
import time
import uuid
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path, PurePosixPath
from typing import Any

import yaml

from mia_core.untrusted import loads, read_untrusted

CROP_ID_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]*")
MAX_FILE = 64 << 20  # a crop file is a 256x256 PNG or a small JSON
MAX_INDEX_FILE = 1 << 20  # binding.yaml or manifest.json, read by the service's scan of storage_root


class Conflict(RuntimeError):
    """A crop exists with different checksums (or its source changed since verify), or the dataset folder is
    another record's: needs a human."""


def check_crop_id(crop_id: Any) -> str:
    if not (isinstance(crop_id, str) and CROP_ID_RE.fullmatch(crop_id)):
        raise ValueError(f"bad crop_id {crop_id!r}")
    return crop_id


PREVIEW_FILE = "overlay.png"  # beside a crop's verified files, outside its checksums: a picture for the web UI
MAX_PREVIEWS = 8  # crop ids a prepared row lists for the page's thumbnail


SHAPES_FILE = "shapes.json"  # beside manifest.json: the shape of each array the binding reads, for the planner's fit
MAX_AXIS = 1 << 48  # an extent a crop job reports along one axis


def _shapes(value: Any) -> list[dict[str, int]] | None:
    """`value` when it is one shape per array, each a non-empty axis -> extent of whole numbers above 0."""
    if not (isinstance(value, list) and value):
        return None
    for shape in value:
        if not (isinstance(shape, dict) and shape):
            return None
        if not all(
            isinstance(axis, str) and type(extent) is int and 0 < extent < MAX_AXIS for axis, extent in shape.items()
        ):
            return None
    return value


def raw_shapes(report: Any) -> list[dict[str, int]] | None:
    """The shape of every array the binding reads as axis -> extent, in the binding's order, from a crop job's
    report.json (`source_shapes`: raw index -> {"axes", "shape"}); None unless it gives one for each index."""
    measured = report.get("source_shapes") if isinstance(report, dict) else None
    if not isinstance(measured, dict):
        return None
    shapes = []
    for index in range(len(measured)):
        entry = measured.get(str(index))
        axes, shape = (entry.get("axes"), entry.get("shape")) if isinstance(entry, dict) else (None, None)
        if not (isinstance(axes, str) and isinstance(shape, list) and len(set(axes)) == len(axes) == len(shape)):
            return None
        shapes.append(dict(zip(axes, shape, strict=True)))
    return _shapes(shapes)


ACCESS = ("chunk", "plane", "frame", "file")  # what a read of an array costs, as a harness reader says it


def _access(value: Any) -> list[str] | None:
    """`value` when it is one access word per array."""
    if isinstance(value, list) and value and all(isinstance(word, str) and word in ACCESS for word in value):
        return value
    return None


def raw_access(report: Any) -> list[str] | None:
    """What a read of each array the binding reads costs (`chunk`, `plane`, `frame` or `file`), in the binding's
    order, from a crop job's report.json (`source_access`: raw index -> the access its opened array reported); None
    unless it gives one for each index."""
    measured = report.get("source_access") if isinstance(report, dict) else None
    if not isinstance(measured, dict):
        return None
    return _access([measured.get(str(index)) for index in range(len(measured))])


MAX_SCALES = 32  # coarser scales of one array a crop job reports


def _scales(value: Any) -> list[list[dict[str, int]]] | None:
    """`value` when it is, per array, a list of scales, each the whole factor along some of z, y and x."""
    if not (isinstance(value, list) and value):
        return None
    for scales in value:
        if not (isinstance(scales, list) and len(scales) <= MAX_SCALES):
            return None
        for factors in scales:
            if not (isinstance(factors, dict) and factors and set(factors) <= set("zyx")):
                return None
            if not all(type(factor) is int and 0 < factor < MAX_AXIS for factor in factors.values()):
                return None
    return value


def raw_scales(report: Any) -> list[list[dict[str, int]]] | None:
    """The coarser scales of each array the binding reads that a stage may read a level from, in the binding's
    order, from a crop job's report.json (`source_scales`: raw index -> the factors per axis of each scale that the
    job checked against the array and its labels); None unless it gives a list for each index. A report of a
    reader that offers none has no such entry."""
    measured = report.get("source_scales") if isinstance(report, dict) else None
    if not isinstance(measured, dict):
        return None
    return _scales([measured.get(str(index)) for index in range(len(measured))])


def _hashes(directory: Path) -> dict[str, str]:
    """relative path -> sha256 of every verified file under `directory` (not the preview, not a temp file)."""
    return {
        path.relative_to(directory).as_posix(): hashlib.sha256(path.read_bytes()).hexdigest()
        for path in directory.rglob("*")
        if path.is_file() and path.name != PREVIEW_FILE and not path.name.startswith(".")
    }


def _place_preview(crop_dir: Path, crop_id: str, previews: Sequence[Path]) -> None:
    """Copy the crop's overlay.png from the first preview dir that has one; nothing when none does or it is there."""
    if (crop_dir / PREVIEW_FILE).exists():
        return
    for preview_dir in previews:
        if (data := read_untrusted(preview_dir, f"{crop_id}/{PREVIEW_FILE}", MAX_FILE, binary=True)) is not None:
            tmp = crop_dir / f".tmp-{PREVIEW_FILE}-{uuid.uuid4().hex}"
            tmp.write_bytes(data)
            os.replace(tmp, crop_dir / PREVIEW_FILE)
            return


def _assert_same(dest: Path, files: dict, crop_id: str) -> None:
    if _hashes(dest) != files:
        raise Conflict(f"{crop_id} is already saved with different checksums")


def check_owner(dataset_dir: Path, record: str) -> None:
    """Raise Conflict when the folder's binding.yaml names another record. Two catalog records can share a folder
    name (the same dataset under two accessions); the one published first owns the folder."""
    try:
        binding = yaml.safe_load(read_untrusted(dataset_dir, "binding.yaml", MAX_INDEX_FILE) or "")
    except yaml.YAMLError:
        return
    owner = binding.get("record") if isinstance(binding, dict) else None
    if isinstance(owner, str) and owner != record:
        raise Conflict(f"{record}: its dataset folder {dataset_dir.name} belongs to record {owner}")


def publish(
    dataset_dir: Path,
    src_dir: Path,
    verified: list[dict],
    withdrawn: dict[str, str],
    *,
    tmp_max_age_s: float,
    binding: Path | None = None,
    previews: Sequence[Path] = (),
    shapes: list[dict[str, int]] | None = None,
    access: list[str] | None = None,
    scales: list[list[dict[str, int]]] | None = None,
) -> dict:
    """Copy the verified files of each crop from `src_dir` (a crop job's crops/) into `dataset_dir`, and
    `binding` (the approved binding YAML), when given, to `dataset_dir/binding.yaml`. `previews` are verify jobs'
    preview/ dirs: a crop's overlay.png found there goes beside its files (also for crops published earlier).
    `shapes` (`raw_shapes` of the crop job's report) are what the job measured of each array the binding reads:
    they go to shapes.json with the sha256 of the binding.yaml they were read with, and with them `access`
    (`raw_access` of the report), what a read of each cost that job, and `scales` (`raw_scales` of it), the coarser
    scales of each that the job checked.

    `verified` is [{"crop_id", "files": {rel: sha256}}] from read_verify; only those files are copied, and
    they must still hash the same. The binding lands last (shapes.json after it), so a Conflict leaves the folder as
    the earlier publication left it (a manifest naming the earlier binding, or none) and `prepared_row` says it is
    not prepared for the new one. Temp directories older than `tmp_max_age_s` are left by dead attempts and are
    cleaned up. Returns {"published": [ids], "already": [ids], "total": count in the dataset}."""
    for crop in verified:
        check_crop_id(crop["crop_id"])
        if bad := [
            rel
            for rel in crop["files"]
            if not rel or PurePosixPath(rel).is_absolute() or ".." in PurePosixPath(rel).parts
        ]:
            raise ValueError(f"{crop['crop_id']}: bad file paths {bad}")
        if not {"crop.json", "raw.png"} <= set(crop["files"]):
            raise ValueError(f"{crop['crop_id']}: crop.json and raw.png must be verified")
    dataset_dir.mkdir(parents=True, exist_ok=True)
    now = time.time()
    for stale in dataset_dir.glob(".tmp-*"):  # younger ones may belong to a live attempt
        try:
            if now - stale.lstat().st_mtime > tmp_max_age_s:
                shutil.rmtree(stale) if stale.is_dir() else stale.unlink()
        except FileNotFoundError:  # another attempt got there first
            pass
    published, already = [], []
    try:
        for crop in verified:
            crop_id, files, dest = crop["crop_id"], crop["files"], dataset_dir / crop["crop_id"]
            if dest.exists():
                _assert_same(dest, files, crop_id)
                already.append(crop_id)
                continue
            tmp = dataset_dir / f".tmp-{crop_id}-{uuid.uuid4().hex}"
            for rel in files:
                data = read_untrusted(src_dir, f"{crop_id}/{rel}", MAX_FILE, binary=True)  # job output: no symlinks
                if data is None:
                    shutil.rmtree(tmp, ignore_errors=True)
                    raise Conflict(f"{crop_id}/{rel} is missing or unreadable in the crop job's output")
                (tmp / rel).parent.mkdir(parents=True, exist_ok=True)
                (tmp / rel).write_bytes(data)
            if _hashes(tmp) != files:
                shutil.rmtree(tmp)
                raise Conflict(f"{crop_id}: source files differ from the verified checksums")
            _place_preview(tmp, crop_id, previews)
            try:
                os.rename(tmp, dest)
                published.append(crop_id)
            except OSError as error:  # another attempt renamed first
                if error.errno not in (errno.EEXIST, errno.ENOTEMPTY):
                    raise
                shutil.rmtree(tmp)
                _assert_same(dest, files, crop_id)
                already.append(crop_id)
        for crop_dir in dataset_dir.iterdir():  # crops of earlier rounds too, when a preview dir has theirs
            if crop_dir.is_dir() and not crop_dir.name.startswith("."):
                _place_preview(crop_dir, crop_dir.name, previews)
        if binding is not None:  # after the set: the manifest below names this binding only once every crop is in
            tmp = dataset_dir / f".tmp-binding-{uuid.uuid4().hex}"
            shutil.copyfile(binding, tmp)
            os.replace(tmp, dataset_dir / "binding.yaml")
        if shapes and (dataset_dir / "binding.yaml").is_file():  # named after the binding they were read with
            read_with = hashlib.sha256((dataset_dir / "binding.yaml").read_bytes()).hexdigest()
            tmp = dataset_dir / f".tmp-shapes-{uuid.uuid4().hex}"
            measured = {"access": access, "scales": scales}
            said = {name: value for name, value in measured.items() if value}
            tmp.write_text(json.dumps({"binding": read_with, "raw": shapes, **said}))
            os.replace(tmp, dataset_dir / SHAPES_FILE)
    finally:  # a Conflict leaves the manifest matching what is published, under the binding published before
        total = reindex(dataset_dir, withdrawn)
    return {"published": published, "already": already, "total": total}


def reindex(dataset_dir: Path, withdrawn: dict[str, str]) -> int:
    """Rebuild manifest.json from every <crop>/crop.json (dot-dirs ignored) and record the published binding's
    sha256 (`"binding": {"sha256": ...}`, null when none is published). Returns the crop count.

    `withdrawn` maps snippet name -> reason; crops made with a withdrawn snippet are marked, not removed.
    Each manifest entry carries "files" (rel -> sha256), which `harness verify --existing` reads for its
    duplicate-checksum check."""
    crops = []
    for crop_dir in sorted(path for path in dataset_dir.iterdir() if path.is_dir() and not path.name.startswith(".")):
        if not (crop_dir / "crop.json").is_file():
            continue
        crop_json = json.loads((crop_dir / "crop.json").read_text())
        withdrawn_snippet = next(
            (snippet["name"] for snippet in crop_json.get("snippets") or [] if snippet.get("name") in withdrawn), None
        )
        crops.append(
            {
                **crop_json,
                "crop_id": crop_dir.name,
                "files": _hashes(crop_dir),
                "withdrawn": withdrawn_snippet is not None,
                "withdrawn_reason": withdrawn.get(withdrawn_snippet) if withdrawn_snippet is not None else None,
            }
        )
    tmp = dataset_dir / f".tmp-manifest-{uuid.uuid4().hex}.json"  # per writer: a zombie attempt can't interleave
    binding_file = dataset_dir / "binding.yaml"
    binding = {"sha256": hashlib.sha256(binding_file.read_bytes()).hexdigest()} if binding_file.is_file() else None
    tmp.write_text(json.dumps({"crops": crops, "count": len(crops), "binding": binding}, indent=1))
    os.replace(tmp, dataset_dir / "manifest.json")
    return len(crops)


REVOKED_FILE = "revoked.json"  # written by data:revoke beside manifest.json; the folder is not prepared while it exists


def _bound_shapes(dataset_dir: Path, binding_hash: str, binding: dict) -> list[dict[str, int]] | None:
    """What shapes.json says of the arrays this binding reads: None when it is of another binding, unreadable, or
    not one shape per raw the binding lists."""
    saved = loads(read_untrusted(dataset_dir, SHAPES_FILE, MAX_INDEX_FILE))
    if not isinstance(saved, dict) or saved.get("binding") != binding_hash:
        return None
    shapes, bound = _shapes(saved.get("raw")), binding.get("raw")
    return shapes if shapes and isinstance(bound, list) and len(shapes) == len(bound) else None


def _bound_access(dataset_dir: Path, binding_hash: str, binding: dict) -> list[str] | None:
    """What shapes.json says a read of each array this binding reads costs: None when it is of another binding,
    unreadable, says none (a folder saved by a crop job that reported none) or not one per raw the binding lists."""
    saved = loads(read_untrusted(dataset_dir, SHAPES_FILE, MAX_INDEX_FILE))
    if not isinstance(saved, dict) or saved.get("binding") != binding_hash:
        return None
    access, bound = _access(saved.get("access")), binding.get("raw")
    return access if access and isinstance(bound, list) and len(access) == len(bound) else None


def _bound_scales(dataset_dir: Path, binding_hash: str, binding: dict) -> list[list[dict[str, int]]] | None:
    """What shapes.json says of the coarser scales of each array this binding reads: None when it is of another
    binding, unreadable, says none (a reader that offers none) or not one list per raw the binding lists."""
    saved = loads(read_untrusted(dataset_dir, SHAPES_FILE, MAX_INDEX_FILE))
    if not isinstance(saved, dict) or saved.get("binding") != binding_hash:
        return None
    scales, bound = _scales(saved.get("scales")), binding.get("raw")
    return scales if scales and isinstance(bound, list) and len(scales) == len(bound) else None


def _raw_labels(binding: dict) -> list[int] | None:
    """How many label arrays the binding pairs with each raw array it reads, in the binding's order; None when it
    does not list its arrays the way mia-data writes them."""
    raw, labels = binding.get("raw"), binding.get("labels") or []
    if not (isinstance(raw, list) and raw and isinstance(labels, list)):
        return None
    counts = [0] * len(raw)
    for label in labels:
        index = label.get("pairs_with") if isinstance(label, dict) else None
        if type(index) is not int or not 0 <= index < len(raw):
            return None
        counts[index] += 1
    return counts


def prepared_row(dataset_dir: Path) -> dict | None:
    """The registry row of a prepared dataset folder, or None: prepared means a binding.yaml naming its record and
    a manifest.json whose binding sha256 is that file's (a newer binding with crops not yet re-verified is not).
    `raw_shapes` is always in the row, None when the folder does not say them for this binding, so a row never
    keeps the shapes of an earlier one; `raw_access` (what a read of each of those arrays cost the crop job),
    `raw_scales` (the coarser scales of each that the crop job checked) and `raw_labels` (`_raw_labels` of the
    binding) likewise."""
    if (
        dataset_dir / REVOKED_FILE
    ).is_file():  # revoked (spec autonomous-gates §6): never prepared, whatever is on disk
        return None
    binding_bytes = read_untrusted(dataset_dir, "binding.yaml", MAX_INDEX_FILE, binary=True)
    manifest = loads(read_untrusted(dataset_dir, "manifest.json", MAX_INDEX_FILE))
    if binding_bytes is None or not isinstance(manifest, dict):
        return None
    binding_hash = hashlib.sha256(binding_bytes).hexdigest()
    manifest_binding = manifest.get("binding")
    if not isinstance(manifest_binding, dict) or manifest_binding.get("sha256") != binding_hash:
        return None
    try:
        binding = yaml.safe_load(binding_bytes)
    except yaml.YAMLError:
        return None
    if not isinstance(binding, dict) or not isinstance(binding.get("record"), str):
        return None
    published = datetime.fromtimestamp((dataset_dir / "manifest.json").stat().st_mtime, UTC)
    previews: list[str] = []  # the first crops that have a preview; the page shows the first and counts the rest
    for crop in manifest.get("crops") or []:
        if len(previews) == MAX_PREVIEWS:
            break
        if isinstance(crop, dict) and isinstance(crop_id := crop.get("crop_id"), str) and CROP_ID_RE.fullmatch(crop_id):
            if (dataset_dir / crop_id / PREVIEW_FILE).is_file():
                previews.append(crop_id)
    return {
        "state": "prepared",
        "record": binding["record"],
        "folder": dataset_dir.name,
        "binding_hash": binding_hash,
        "binding_commit": binding.get("snippets_commit"),
        "crops": count if isinstance(count := manifest.get("count"), int) else 0,  # one odd folder must not stop a scan
        "previews": previews,
        "published_at": published.isoformat(),
        "raw_shapes": _bound_shapes(dataset_dir, binding_hash, binding),
        "raw_access": _bound_access(dataset_dir, binding_hash, binding),
        "raw_scales": _bound_scales(dataset_dir, binding_hash, binding),
        "raw_labels": _raw_labels(binding),
    }
