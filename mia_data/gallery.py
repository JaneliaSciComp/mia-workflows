"""A round's crop pictures: the files a crops table shows, read from the workspaces of the jobs that wrote them,
and what each crop says of itself for the crop judge."""

from __future__ import annotations

import hashlib
import math
import re
from collections.abc import Sequence
from pathlib import Path

import yaml

from mia_core.untrusted import loads, read_untrusted

from .publish import MAX_FILE, check_crop_id
from .status import PLACED


def _read(workspace: Path, rel: str) -> bytes:
    if (data := read_untrusted(workspace, rel, MAX_FILE, binary=True)) is None:
        raise ValueError(f"{rel} is missing or unreadable in {workspace}")
    return data


def gallery_files(crop_workspace: Path, verify_workspace: Path, verified: list[dict]) -> dict[str, bytes]:
    """The files of a round's gallery, as relative path -> bytes: each verified crop's raw.png (from the crop job) and
    overlay.png (from the verify job's preview), plus the verify job's binding.yaml and verify.json.

    `verified` is read_verify's crop list; a raw.png that no longer matches the verified checksum is an error."""
    out = {}
    for crop in verified:
        crop_id = check_crop_id(crop["crop_id"])
        raw = _read(crop_workspace, f"crops/{crop_id}/raw.png")
        if hashlib.sha256(raw).hexdigest() != crop["files"]["raw.png"]:
            raise ValueError(f"{crop_id}/raw.png differs from the verified checksum")
        out[f"{crop_id}/raw.png"] = raw
        out[f"{crop_id}/overlay.png"] = _read(verify_workspace, f"preview/{crop_id}/overlay.png")
    out["binding.yaml"], out["verify.json"] = (
        _read(verify_workspace, "binding.yaml"),
        _read(verify_workspace, "verify.json"),
    )
    return out


DTYPE_RE = re.compile(r"[a-z]+[0-9]{0,3}")


def crop_record(crop_workspace: Path, crop: dict) -> bytes:
    """The verified crop's crop.json, the bytes the crop job wrote: everything the harness recorded about it."""
    raw = read_untrusted(crop_workspace, f"crops/{crop['crop_id']}/crop.json", 1 << 20, binary=True)
    if raw is None or hashlib.sha256(raw).hexdigest() != crop["files"]["crop.json"]:
        raise ValueError(f"{crop['crop_id']}/crop.json is missing or differs from the verified checksum")
    return raw


def crop_json(crop_workspace: Path, crop: dict) -> dict:
    """The verified crop's crop.json as the crop job wrote it: a job's words, for the caller to reduce."""
    return parsed if isinstance(parsed := loads(crop_record(crop_workspace, crop)), dict) else {}


def _count(value: object) -> int | None:
    """A whole number of zero or more as a job may state one; None for anything else, a bool included."""
    return value if isinstance(value, int) and not isinstance(value, bool) and value >= 0 else None


def crop_facts(crop_workspace: Path, verified: list[dict]) -> str:
    """One line per verified crop for the crop judge: its id, which entry of the binding's `raw` list it was cut
    from and how many labels pair with that entry, its plane and box, how the crop job placed it and the raw
    values its stretch to 8 bit spread over black to white. Each is said where crop.json says so in the harness's
    own terms (whole numbers, a placement of its two, finite numbers, a dtype name): nothing is a job's free text.
    Without the source a judge cannot tell a crop of a channel nobody labelled from a label that was lost, and a
    raw.png of blank background looks like noise once stretched: only its numbers tell it from a plane read
    wrong."""
    lines = []
    for crop in verified:
        said = crop_json(crop_workspace, crop)
        mapping, placement, dtype = said.get("mapping"), said.get("placement"), said.get("source_dtype")
        source, plane, box, labels = (said.get(key) for key in ("source", "plane", "box", "labels"))
        ends = [mapping.get(end) for end in ("lo", "hi")] if isinstance(mapping, dict) else []
        facts = []
        entry = _count(source.get("raw_index")) if isinstance(source, dict) else None
        if entry is not None and isinstance(labels, list):
            drawn = f"with {len(labels)} label{'s'[: len(labels) != 1]} drawn on its overlay"
            facts.append(f"cut from raw entry {entry}, {drawn if labels else 'which no label pairs with'}")
        elif entry is not None:
            facts.append(f"cut from raw entry {entry}")
        if isinstance(plane, dict) and (
            where := [f"{axis}={plane[axis]}" for axis in ("z", "c") if _count(plane.get(axis)) is not None]
        ):
            facts.append("plane " + " ".join(where))
        if isinstance(box, dict) and all(_count(box.get(side)) is not None for side in ("y", "x", "h", "w")):
            facts.append(f"box y={box['y']} x={box['x']}, {box['h']} by {box['w']}")
        if isinstance(placement, str) and placement in PLACED:
            facts.append(f"placed {PLACED[placement]}")
        if ends and all(
            isinstance(end, (int, float)) and not isinstance(end, bool) and math.isfinite(end) for end in ends
        ):
            kind = f" ({dtype})" if isinstance(dtype, str) and DTYPE_RE.fullmatch(dtype) else ""
            facts.append(f"raw values {ends[0]:g} to {ends[1]:g}{kind} stretched to black and white")
        lines.append(f"- `{crop['crop_id']}`" + (": " + "; ".join(facts) if facts else ""))
    return "\n".join(lines) or "(no verified crop)"


# What stands in the evidence where a text named a directory or a host of this installation. No bracket: the
# binding and the record are YAML, where one at the start of a value begins a list.
HIDDEN = b"(installation)"


def crop_evidence(
    crop_workspace: Path, verify_workspace: Path, verified: list[dict], record_file: Path, private: Sequence[str]
) -> tuple[str, dict[str, bytes]]:
    """What a judge of a crop set is given, built the same way for a round and for an evaluation set: the text that
    follows the gate's prompt in the question (`crop_facts`) and the evidence's items: each verified crop's raw.png,
    overlay.png and crop.json, verify.json, the binding without the author's `reasons`, and the record.

    In every item that is no picture, each word of `private` longer than three characters is replaced by
    `(installation)`, the longest first, so that no model reads where this installation keeps its files. The
    question's lines are made of checked ids and numbers and need none replaced."""
    files = gallery_files(crop_workspace, verify_workspace, verified)
    binding = yaml.safe_load(files.pop("binding.yaml")) or {}
    if isinstance(binding, dict):
        binding.pop("reasons", None)  # the author arguing its case is not evidence
    if not record_file.is_file():
        raise ValueError(f"the round's record {record_file} is not a file")
    items: dict[str, bytes] = {
        **files,
        "binding.yaml": yaml.safe_dump(binding, sort_keys=False).encode(),
        "record.yaml": record_file.read_bytes(),
    }
    for crop in verified:  # everything the crop job recorded about the crop, beside its pictures (ids: checked)
        items[f"{crop['crop_id']}/crop.json"] = crop_record(crop_workspace, crop)
    words = sorted({word.encode() for word in private if len(word) > 3}, key=len, reverse=True)
    for rel in [rel for rel in items if not rel.endswith(".png")]:
        for word in words:
            items[rel] = items[rel].replace(word, HIDDEN)
    return f"# The crops in this set\n\n{crop_facts(crop_workspace, verified)}\n", items
