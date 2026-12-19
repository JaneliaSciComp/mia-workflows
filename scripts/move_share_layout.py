"""Move an installation's directories from the layout of one mia.yaml to that of another.

Run by the operator, with the installation's python, while the installation is down:

    python scripts/move_share_layout.py OLD.yaml NEW.yaml --live-jobs FILE [--apply | --undo]
    python scripts/move_share_layout.py OLD.yaml NEW.yaml --check        # after the installation is up again

Every move is a rename of a whole directory on one filesystem: no file is copied and none is read. Without
`--apply` it prints what it would do. `--apply` writes the plan to a journal on the host-local root before the
first rename and marks each move there as it is made, so a run that was cut off is finished by the next, and
`--undo` reads the same journal backwards. `--check` asks the running installation to scan its caches and
compares the ledger, the records and the rounds' pins with the disk. No service imports this file and none runs it; it writes no ledger
row and no workflow state."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import sys
from collections import Counter
from collections.abc import Callable, Sequence
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

REPO = Path(__file__).resolve().parent.parent
if str(REPO) not in sys.path:  # the script lies beside the packages, not in one
    sys.path.insert(0, str(REPO))

from autodev.config import PathsCfg as AutodevPaths  # noqa: E402
from mia_buffers.config import PathsCfg as BuffersPaths  # noqa: E402
from mia_core.config import layouts_disagree, read_manifest, service_config  # noqa: E402
from mia_core.jobrecord import read_record  # noqa: E402
from mia_core.layout import ACCESS, INPUTS, Layout  # noqa: E402
from mia_core.locks import LockDir  # noqa: E402
from mia_core.registry import Registry, RegistryError, read_token  # noqa: E402
from mia_core.untrusted import write_atomic  # noqa: E402
from mia_data.config import PathsCfg as DataPaths  # noqa: E402

PATHS: dict[str, type[Layout]] = {"autodev": AutodevPaths, "mia-data": DataPaths, "mia-buffers": BuffersPaths}
MAIN = "mia-data"  # the application whose work root holds the subjects, and whose host-local root the journal
RETIRED = ("_buffers", "_judge-eval", "cleaner")  # what no setting names, in the main work root
SUBJECTS = re.compile(r"issue-\d+|repair|test-pr")  # the trees of job workspaces a work root holds
FIXED = ("work_root", "staged_root", "storage_root", "state_dir", "local_root")  # what no setting can move
MOVED = ("records_root", "raw_root", "evidence_root")  # the roots a setting and a rename move
APART = ("missing", "evicted", "waiting-drop")  # raw rows that keep the path they were written with, or have none
JOURNAL = "share-move.json"  # under the main service's host-local root: the plan of a run and how far it got


@dataclass
class Move:
    """One rename: `source` becomes `destination`. `device` and `inode` are the source directory's when the
    plan was written to the journal: the inode says which directory a run finds, the device is kept as a note (a
    network filesystem is numbered anew at each mount). `made` says the rename happened."""

    name: str
    source: Path
    destination: Path
    device: int = 0
    inode: int = 0
    made: bool = False


def layouts(config: Path) -> dict[str, Layout]:
    """Each service's layout as the manifest at `config` gives it, its paths absolute and no link followed.
    A manifest whose services disagree, or one with a service that has a config file of its own, ends the run."""
    manifest = read_manifest(config)
    if lines := layouts_disagree(manifest):
        raise SystemExit("\n".join(f"{config.name}: {line}" for line in lines))
    found = {}
    for name, block in manifest["services"].items():
        if "config" in block:
            raise SystemExit(f"{config.name}: service {name} has a config file of its own; this reads mia.yaml alone")
        layout = PATHS[block["app"]](**service_config(manifest, name)["paths"])
        for field, value in vars(layout).items():
            if isinstance(value, Path):
                setattr(layout, field, Path(os.path.abspath(value.expanduser())))
        found[name] = layout
    return found


def _apps(config: Path) -> dict[str, str]:
    """The application of each service of the manifest at `config`."""
    return {name: block["app"] for name, block in read_manifest(config)["services"].items()}


def _app(layout: Layout) -> str:
    return next(app for app, kind in PATHS.items() if type(layout) is kind)


def places(layout: Layout) -> dict[str, Path]:
    """The directories of a service that a setting can move, by name: the movable roots its application uses
    and, where it uses the copies jobs read, the directory of each kind."""
    uses = ACCESS[_app(layout).replace("-", "_")]
    found = {name: getattr(layout, name) for name in MOVED if name in uses}
    if "inputs_root" in uses:
        found |= {f"inputs_root/{kind}": layout._input(kind, "x").parent for kind in INPUTS}
    return found


def _main(found: dict[str, Layout]) -> Layout | None:
    """The layout of the service that runs the main application; None for an installation without one."""
    return next((layout for layout in found.values() if _app(layout) == MAIN), None)


def _named(old: dict[str, Layout], new: dict[str, Layout]) -> set[Path]:
    """Every directory that a service's old or new config names."""
    return {
        path
        for found in (old, new)
        for layout in found.values()
        for path in (*layout.directories().values(), *places(layout).values())
    }


def plan(old: dict[str, Layout], new: dict[str, Layout]) -> list[Move]:
    """The moves from the layout `old` to the layout `new`: one per distinct pair of an old and a new place over
    all services, so a directory two services share is moved once; and each name of RETIRED that exists in the
    main work root and that no config names, to `retired/` beside the new raw cache."""
    moves: dict[tuple[Path, Path], Move] = {}
    for service in sorted(old.keys() & new.keys(), key=lambda name: (_app(old[name]) != MAIN, name)):
        was, now = places(old[service]), places(new[service])
        label = "" if _app(old[service]) in (MAIN, "mia-buffers") else f"{service} "
        for name in was.keys() & now.keys():
            if was[name] != now[name]:
                moves.setdefault((was[name], now[name]), Move(f"{label}{name}", was[name], now[name]))
    ordered = sorted(moves.values(), key=lambda move: move.name)
    main_old, main_new = _main(old), _main(new)
    if main_old and main_new:
        named = _named(old, new)
        for name in RETIRED:
            source = main_old.work_root / name
            if source.exists() and source not in named:
                ordered.append(Move(f"retired/{name}", source, main_new.raw_root.parent / "retired" / name))
    return ordered


def unknown(old: dict[str, Layout], new: dict[str, Layout]) -> list[Path]:
    """What lies in the main work root and is nothing this knows: not a tree of workspaces, not a retired name
    and not a directory a config names. It is printed for a look and never moved."""
    main = _main(old)
    if main is None or not main.work_root.is_dir():
        return []
    named = _named(old, new)
    return sorted(
        entry
        for entry in main.work_root.iterdir()
        if not SUBJECTS.fullmatch(entry.name) and entry.name not in RETIRED and entry not in named
    )


def delivered(moves: Sequence[Move]) -> list[Path]:
    """The `incoming` directories of the raw cache as they will be named: where a person delivers a dataset's
    files. The entry that asked for them links the old place, and the operator passes the new one on."""
    found = []
    for move in moves:
        cache = move.destination if move.made else move.source
        if move.name == "raw_root" and cache.is_dir():
            waits = (record for record in sorted(cache.iterdir()) if (record / "incoming").is_dir())
            found += [move.destination / record.name / "incoming" for record in waits]
    return found


def _device(path: Path) -> int:
    """The filesystem of `path`, or of the closest directory above it that exists."""
    while not path.exists():
        path = path.parent
    return path.stat().st_dev


def refusals(
    old: dict[str, Layout],
    new: dict[str, Layout],
    moves: Sequence[Move],
    *,
    alive: Sequence[str],
    locks: Sequence[str],
    live_jobs: Sequence[str] | None,
    fresh: bool = True,
) -> list[str]:
    """Why the moves may not be made, a line each; none when they may. `alive` names the services and Temporal
    that run, `locks` the locks that are held, `live_jobs` the installation's jobs on the cluster (None: the
    operator did not say). `fresh` is a run with no journal: every source is there and no destination is."""
    lines = []
    if old.keys() != new.keys():
        lines.append(f"the two configs name other services: {sorted(old)} and {sorted(new)}")
    for service in sorted(old.keys() & new.keys()):
        for name in FIXED:
            was, now = getattr(old[service], name, None), getattr(new[service], name, None)
            if was != now:
                lines.append(f"{service}: {name} differs ({was} and {now}); no setting can move it")
    lines += [f"{name} is running: stop the installation, Temporal included" for name in alive]
    lines += [f"the lock {lock}: no move while a lock is held" for lock in locks]
    if live_jobs is None:
        lines.append("pass --live-jobs FILE: the installation's jobs on the cluster, one a line; empty when none")
    elif live_jobs:
        count = len(live_jobs)
        lines.append(
            f"{count} job{' is' if count == 1 else 's are'} alive on the cluster: its mounts name the old places"
        )
    places_of: dict[Path, list[str]] = {}
    for move in moves:
        for place in (move.source, move.destination):
            places_of.setdefault(place, []).append(move.name)
    for place, names in places_of.items():
        if len(names) > 1:
            lines.append(f"{place} is named by {' and '.join(names)}: each move needs a place of its own")
        lines += [
            f"{place} lies inside {other}, which another move names" for other in places_of if other in place.parents
        ]
    for move in moves:
        for place in (move.source, move.destination):
            if place.is_symlink():
                lines.append(f"{move.name}: {place} is a link; a rename would move the link, not the directory")
        if move.source.exists() and _device(move.destination) != _device(move.source):
            lines.append(f"{move.name}: {move.destination} is on another filesystem than {move.source}")
        if fresh and not move.source.is_symlink() and not move.source.is_dir():
            lines.append(f"{move.name}: {move.source} does not exist")
        if fresh and not move.destination.is_symlink() and move.destination.exists():
            lines.append(f"{move.name}: {move.destination} exists")
    return lines


def running(config: Path) -> list[str]:
    """The services of the installation at `config` that run, and `temporal` when it does."""
    from mia_ops.manifest import load_manifest
    from mia_ops.services import Stack, Temporal, is_running

    stack = Stack(load_manifest(config))
    alive = [name for name in stack.services if is_running(name)]
    return alive + (["temporal"] if Temporal(stack).healthy(download=False) else [])


def held(found: dict[str, Layout]) -> list[str]:
    """The locks under the host-local roots whose holder still renews them, each with its holder."""
    roots = {layout.locks for layout in found.values() if layout.locks}
    return [
        f"{holder.kind}/{holder.key} is held by {holder.owner}"
        for root in sorted(roots)
        for holder in LockDir(root).holders()
        if not holder.stale
    ]


def _rename(source: Path, destination: Path) -> None:
    os.rename(source, destination)


def _identity(path: Path) -> tuple[int, int] | None:
    """The device and inode of what is at `path`, a link not followed; None when nothing is."""
    try:
        found = os.lstat(path)
    except FileNotFoundError:
        return None
    return found.st_dev, found.st_ino


def _inode(path: Path) -> int | None:
    found = _identity(path)
    return found[1] if found else None


def state_of(move: Move) -> str:
    """`not made` (the source is the journal's directory and there is no destination), `made` (the reverse), or
    a sentence that says what else is there: a state no run goes on from."""
    source, destination = _inode(move.source), _inode(move.destination)
    if source == move.inode and destination is None:
        return "not made"
    if source is None and destination == move.inode:
        return "made"
    if source is not None and destination is not None:
        return f"{move.name}: both {move.source} and {move.destination} exist"
    if source is None and destination is None:
        return f"{move.name}: neither {move.source} nor {move.destination} exists"
    place = move.source if source is not None else move.destination
    return f"{move.name}: {place} is not the directory the journal names"


def _write(journal: Path, head: dict, moves: Sequence[Move]) -> None:
    rows = [{**asdict(move), "source": str(move.source), "destination": str(move.destination)} for move in moves]
    write_atomic(journal, json.dumps({**head, "moves": rows}, indent=1))


def _read(journal: Path) -> tuple[dict, list[Move]]:
    """The journal's head (`deployment`, `old_sha256`, `new_sha256`) and its moves."""
    kept = json.loads(journal.read_text())
    moves = [
        Move(**{**row, "source": Path(row["source"]), "destination": Path(row["destination"])}) for row in kept["moves"]
    ]
    return {name: value for name, value in kept.items() if name != "moves"}, moves


def apply(journal: Path, head: dict, moves: Sequence[Move]) -> int:
    """Make every move of `moves` that is not made, the journal written whole before the first rename and after
    each; how many it made. A fresh run (no journal yet) first notes each source directory's device and inode."""
    if not journal.exists():
        for move in moves:
            move.device, move.inode = _identity(move.source) or (0, 0)
    _write(journal, head, moves)
    made = 0
    for move in moves:
        if not move.made:
            move.destination.parent.mkdir(parents=True, exist_ok=True)
            _rename(move.source, move.destination)
            move.made, made = True, made + 1
            _write(journal, head, moves)
    return made


def undo(journal: Path, head: dict, moves: Sequence[Move]) -> int:
    """Take back every move of `moves` that is made, the last first; how many it took back. A directory that
    held only destinations (`inputs/`, `retired/`) is removed once it is empty, and the journal once no move is
    made: the next run is a fresh one."""
    undone = 0
    for move in reversed(moves):
        if move.made:
            _rename(move.destination, move.source)
            move.made, undone = False, undone + 1
            _write(journal, head, moves)
    for parent in {move.destination.parent for move in moves}:
        if parent.is_dir() and not any(parent.iterdir()):
            parent.rmdir()
    journal.unlink()
    return undone


def _a_record(layout: Layout, under: str) -> str | None:
    """The address of one job record of `layout` whose address begins with `under`; None when it holds none."""
    root = layout.record_dir()
    tops = sorted(root.glob(f"{under}*")) if root.is_dir() else []
    files = (file for top in tops for file in ([top] if top.is_file() else top.rglob("*.json.gz")))
    found = next((file for file in files if file.name.endswith(".json.gz")), None)
    return found.relative_to(root).as_posix().removesuffix(".json.gz") if found else None


def check(registry: Any, found: dict[str, Layout]) -> list[str]:
    """What does not hold of the installation `found` after a move, a line each; none when all does. It runs
    the asset sync and waits for its answer, then compares the ledger's `ready` raw rows with the directories of
    the raw cache, both ways; opens a job record of each kind by its address; looks for the copy of the
    snippets commit and of the catalog ref that each round pins; and names what lies in the main work root
    that is neither a tree of workspaces nor a directory the config names. Rows that keep an old path by design
    are printed, not counted, and a raw directory with such a row is explained by it."""
    main = _main(found)
    if main is None:
        return [f"no {MAIN} service: nothing to check"]
    problems = []
    try:
        synced = registry.sync_assets()
    except RegistryError as refused:
        return [f"buffer-api did not scan the caches ({refused}): run the check again"]
    rows = registry.assets("raw")["assets"]
    states = {row["key"]: (row["data"] or {}).get("state") for row in rows}
    # the ledger holds a path with its links followed, the config may name it through one
    raw_root = Path(os.path.realpath(main.raw_root))
    ready = {
        row["key"]: Path(os.path.realpath((row["data"] or {}).get("path") or ""))
        for row in rows
        if states[row["key"]] == "ready"
    }
    for key, path in sorted(ready.items()):
        if path.parent != raw_root:
            problems.append(f"the raw cache of {key} is ready at {path}, which is not under {raw_root}")
        elif not path.is_dir():
            problems.append(f"the raw cache of {key} is ready at {path}, which is no directory")
    unlisted = {os.path.realpath(path) for name in ("empty", "building") for path in synced.get(name) or []}
    for directory in sorted(raw_root.iterdir()) if raw_root.is_dir() else []:
        explained = str(directory) in unlisted or states.get(directory.name) in APART
        held = directory.is_dir() and not directory.name.startswith(".") and not explained
        if held and ready.get(directory.name) != directory:
            problems.append(f"{directory} has no ready row in the ledger")
    for row in rows:
        if states[row["key"]] in APART:
            kept = (row["data"] or {}).get("path")
            print(f"apart, not counted: the raw cache of {row['key']} is {states[row['key']]} at {kept}")
    kinds = [("the rounds", main, "issue-"), ("the repair agent", main, "repair")]
    kinds += [(name, layout, "") for name, layout in sorted(found.items()) if _app(layout) == "autodev"]
    for whose, layout, under in kinds:
        address = _a_record(layout, under)
        if address is None:
            print(f"no job record of {whose} to open")
        elif not read_record(layout, address):
            problems.append(f"the job record {address} of {whose} cannot be read")
    pinned: Counter[Path] = Counter()
    for layout in found.values():
        rounds = layout.state("rounds")
        for pins_file in sorted(rounds.glob("*/pins.json")) if rounds.is_dir() else []:
            pins = json.loads(pins_file.read_text())
            if sha := pins.get("snippets_commit"):
                pinned[layout.snippets_snapshot(sha)] += 1
            if ref := pins.get("catalog_ref"):
                pinned[layout.catalog(ref)] += 1
    for copy, rounds_count in sorted(pinned.items()):
        if not copy.is_dir():
            problems.append(f"{copy} is missing: {rounds_count} round{'s pin' if rounds_count > 1 else ' pins'} it")
    named = _named(found, found) | {main.raw_root.parent / "retired"}
    for entry in sorted(main.work_root.iterdir()) if main.work_root.is_dir() else []:
        if not SUBJECTS.fullmatch(entry.name) and entry not in named:
            problems.append(f"{entry} is in the work root and is no tree of workspaces")
    return problems


def _registry(config: Path) -> Registry:
    """The registry client of the installation at `config`, with its worker token: the sync is a worker route."""
    service = read_manifest(config).get("service") or {}
    token_file = service.get("token_file")
    return Registry(service["url"], read_token(Path(token_file).expanduser()) if token_file else None)


def main(argv: Sequence[str] | None = None, running: Callable[[Path], list[str]] = running) -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n")[0])
    parser.add_argument("old", type=Path, help="the mia.yaml the installation ran with")
    parser.add_argument("new", type=Path, help="the mia.yaml it will run with")
    parser.add_argument("--live-jobs", type=Path, help="a file with the installation's live cluster jobs, one a line")
    action = parser.add_mutually_exclusive_group()
    action.add_argument("--apply", action="store_true", help="make the moves")
    action.add_argument("--undo", action="store_true", help="take back the moves the journal says were made")
    action.add_argument("--check", action="store_true", help="after the move, with the installation up: compare")
    args = parser.parse_args(argv)
    try:
        old, new = layouts(args.old), layouts(args.new)
    except SystemExit as disagreement:
        print(disagreement)
        return 1
    if args.check:
        problems = check(_registry(args.new), new)
        for line in problems:
            print(f"wrong: {line}")
        print(f"{len(problems)} problems" if problems else "the ledger, the records and the rounds agree with the disk")
        return 1 if problems else 0
    main_new = _main(new)
    journal = main_new.local_root / JOURNAL if main_new and main_new.local_root else None
    head = {
        "deployment": next((name for name, layout in new.items() if layout is main_new), ""),
        "old_sha256": hashlib.sha256(args.old.read_bytes()).hexdigest(),
        "new_sha256": hashlib.sha256(args.new.read_bytes()).hexdigest(),
    }
    lines = [] if journal else [f"no {MAIN} service with a paths.local_root: there is no place for the journal"]
    if journal and not journal.parent.is_dir():  # the services and their locks are seen on their own host alone
        lines.append(f"{journal.parent} is no directory on this host: run this on the installation's host")
    fresh = journal is None or not journal.exists()
    if journal is None or fresh:
        moves = plan(old, new)
    else:  # a recovery: the moves are the journal's, each made or not made
        kept, moves = _read(journal)
        if kept != head:
            lines.append(f"the journal {journal} was written under another pair of configs, or for another service")
        states = [state_of(move) for move in moves]
        lines += [state for state in states if state not in ("made", "not made")]
        for move, state in zip(moves, states, strict=True):
            move.made = state == "made" if state in ("made", "not made") else move.made
    if args.undo and fresh:
        lines.append("no journal: nothing to undo")
    jobs = (
        None if args.live_jobs is None else [line for line in args.live_jobs.read_text().splitlines() if line.strip()]
    )
    lines += refusals(old, new, moves, alive=running(args.new), locks=held(new), live_jobs=jobs, fresh=fresh)
    print(f"{len(moves)} moves:" if fresh else f"{sum(move.made for move in moves)} of {len(moves)} moves are made:")
    for move in moves:
        print(f"  {move.name}: {move.source} -> {move.destination}" + ("" if fresh else f" ({state_of(move)})"))
    for stray in unknown(old, new):
        print(f"not known, left where it is: {stray}")
    for place in delivered(moves):
        print(f"waits for delivered files, to be passed on: {place}")
    if lines:
        print("refused:")
        for line in lines:
            print(f"  {line}")
        return 1
    assert journal is not None
    if args.apply:
        made = apply(journal, head, moves)
        print(f"made {made} moves; the journal is {journal}" if made else "nothing left to move")
    elif args.undo:
        print(f"took back {undo(journal, head, moves)} moves")
    else:
        print("nothing was moved; run again with --apply to make these moves")
    return 0


if __name__ == "__main__":
    sys.exit(main())
