"""The catalog of a snippets commit: the description of every snippet a match is offered and the names a binding
may use, read once from the commit's snapshot and kept beside it at `work_root/_snippet_catalogs/<sha>/`:
`catalog/<name>.yaml`, which an agent's job copies into its workspace, and `names.json`, which the worker reads.

A catalog is complete or absent. A file of the snapshot that cannot be read fails the build, so no catalog ever
lacks a snippet or a withdrawal for the life of its commit."""

from __future__ import annotations

import dataclasses
import functools
import json
import os
import shutil
import stat
import subprocess
from collections.abc import Callable
from pathlib import Path
from typing import TYPE_CHECKING

import yaml

from mia_core.untrusted import read_untrusted
from mia_core.untrusted import text as _text

from .jobspec import OFFERED_DIR, _snapshot_lock, snapshot, snippet_catalog_dir

if TYPE_CHECKING:
    from .config import Config

NAMES_FILE = "names.json"


class CatalogIncomplete(RuntimeError):
    """A file of a snapshot could not be read: the catalog is not built, and the caller tries again."""


@dataclasses.dataclass(frozen=True)
class Names:
    """The snippet names of one commit. `offered`: what a new match may bind, neither withdrawn nor superseded.
    `usable`: what a tested binding may name, every snippet that is not withdrawn. `withdrawn`: name -> reason.
    `successors`: superseded name -> the snippets that supersede it, withdrawn ones left out."""

    offered: frozenset[str]
    usable: frozenset[str]
    withdrawn: dict[str, str]
    successors: dict[str, list[str]]

    def newest(self, name: str) -> list[str]:
        """The offered snippets that descend from `name`; none when nothing supersedes it."""
        found, seen, queue = set(), {name}, list(self.successors.get(name, ()))
        while queue:
            successor = queue.pop()
            if successor not in seen:
                seen.add(successor)
                found |= {successor} & self.offered
                queue += self.successors.get(successor, ())
        return sorted(found)


def withdrawn_of(text: str) -> dict[str, str]:
    """snippet name -> reason, from the text of a WITHDRAWN.yaml."""
    entries = yaml.safe_load(text) or []
    return {
        entry["name"]: _text(entry.get("reason"))
        for entry in entries
        if isinstance(entry, dict) and isinstance(entry.get("name"), str)
    }


def _held(snapshot_dir: Path, rel: str) -> str | None:
    """The text of a file of the snapshot; None where the commit holds no regular file there, which is the same
    in every build. A file that is there and cannot be read raises."""
    try:
        if not stat.S_ISREG(os.lstat(snapshot_dir / rel).st_mode):
            return None
    except FileNotFoundError:
        return None
    if (text := read_untrusted(snapshot_dir, rel, 1 << 20)) is None:
        raise CatalogIncomplete(f"{rel} of {snapshot_dir.name} could not be read")
    return text


def _superseded(text: str) -> list[str]:
    """The names a snippet.yaml says its snippet supersedes; none for a file that does not parse."""
    try:
        parsed = yaml.safe_load(text)
    except yaml.YAMLError:
        return []
    named = parsed.get("supersedes") if isinstance(parsed, dict) else None
    return [name for name in ([named] if isinstance(named, str) else named or []) if isinstance(name, str)]


def read_snapshot(snapshot_dir: Path) -> tuple[dict[str, str], Names]:
    """(offered snippet name -> its snippet.yaml text, the names) of a snapshot, every file read or an error."""
    withdrawn = withdrawn_of(_held(snapshot_dir, "WITHDRAWN.yaml") or "")
    root = snapshot_dir / "snippets"
    texts = {
        entry.name: text
        for entry in sorted(root.iterdir() if root.is_dir() else [])
        if entry.name not in withdrawn
        and not entry.is_symlink()
        and (text := _held(snapshot_dir, f"snippets/{entry.name}/snippet.yaml")) is not None
    }
    successors: dict[str, list[str]] = {}
    for name, text in texts.items():
        for superseded in _superseded(text):
            successors.setdefault(superseded, []).append(name)
    offered = {name: text for name, text in texts.items() if name not in successors}
    return offered, Names(frozenset(offered), frozenset(texts), withdrawn, successors)


def catalog(cfg: Config, sha: str, tokens: Callable[[], str | None] = lambda: None) -> Path:
    """The catalog directory of commit `sha`, built from its snapshot where there is none: one build per commit
    at a time, into a temporary directory that is renamed into place, read-only like the snapshot."""
    dest = snippet_catalog_dir(cfg, sha)
    if dest.exists():
        return dest
    snapshot_dir = snapshot(cfg, sha, tokens)  # before the lock, which the snapshot takes for itself
    dest.parent.mkdir(parents=True, exist_ok=True)
    with _snapshot_lock(cfg, sha):
        if dest.exists():
            return dest
        tmp = dest.with_name(f".{sha}.tmp")
        if tmp.exists():  # left by a build that stopped or failed
            subprocess.run(["chmod", "-R", "u+w", str(tmp)], check=True)
            shutil.rmtree(tmp)
        offered, names = read_snapshot(snapshot_dir)
        (tmp / OFFERED_DIR).mkdir(parents=True)
        for name, text in offered.items():
            (tmp / OFFERED_DIR / f"{name}.yaml").write_text(text)
        listed = {**dataclasses.asdict(names), "offered": sorted(names.offered), "usable": sorted(names.usable)}
        (tmp / NAMES_FILE).write_text(json.dumps(listed))
        subprocess.run(["chmod", "-R", "a-w", str(tmp)], check=True)
        os.rename(tmp, dest)
        return dest


@functools.lru_cache(maxsize=64)
def _names(catalog_dir: Path) -> Names:
    listed = json.loads((catalog_dir / NAMES_FILE).read_text())
    return Names(frozenset(listed["offered"]), frozenset(listed["usable"]), listed["withdrawn"], listed["successors"])


def names(cfg: Config, sha: str, tokens: Callable[[], str | None] = lambda: None) -> Names:
    """The names of commit `sha`, from its catalog, which is built where there is none. Kept in the process: a
    catalog never changes."""
    return _names(catalog(cfg, sha, tokens))
