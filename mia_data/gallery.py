"""A round's crop pictures: the files a crops table shows, read from the workspaces of the jobs that wrote them,
and what each crop says of itself for the crop judge."""

from __future__ import annotations

import hashlib
import math
import re
from pathlib import Path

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


def crop_json(crop_workspace: Path, crop: dict) -> dict:
    """The verified crop's crop.json as the crop job wrote it: a job's words, for the caller to reduce."""
    raw = read_untrusted(crop_workspace, f"crops/{crop['crop_id']}/crop.json", 1 << 20, binary=True)
    if raw is None or hashlib.sha256(raw).hexdigest() != crop["files"]["crop.json"]:
        raise ValueError(f"{crop['crop_id']}/crop.json is missing or differs from the verified checksum")
    return parsed if isinstance(parsed := loads(raw), dict) else {}


def crop_facts(crop_workspace: Path, verified: list[dict]) -> str:
    """One line per verified crop for the crop judge: its id, how the crop job placed it and the raw values its
    stretch to 8 bit spread over black to white, each where crop.json says so in the harness's own terms (a
    placement of its two, finite numbers, a dtype name). A raw.png of blank background looks like noise once
    stretched, and only these numbers tell it from a plane that was read wrong."""
    lines = []
    for crop in verified:
        said = crop_json(crop_workspace, crop)
        mapping, placement, dtype = said.get("mapping"), said.get("placement"), said.get("source_dtype")
        ends = [mapping.get(end) for end in ("lo", "hi")] if isinstance(mapping, dict) else []
        facts = []
        if isinstance(placement, str) and placement in PLACED:
            facts.append(f"placed {PLACED[placement]}")
        if ends and all(
            isinstance(end, (int, float)) and not isinstance(end, bool) and math.isfinite(end) for end in ends
        ):
            kind = f" ({dtype})" if isinstance(dtype, str) and DTYPE_RE.fullmatch(dtype) else ""
            facts.append(f"raw values {ends[0]:g} to {ends[1]:g}{kind} stretched to black and white")
        lines.append(f"- `{crop['crop_id']}`" + (": " + "; ".join(facts) if facts else ""))
    return "\n".join(lines) or "(no verified crop)"
