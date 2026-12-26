"""Where an installation keeps everything: the `paths` block of a service, and every directory under its roots.

A service's `PathsCfg` is a `Layout`, so `cfg.paths` answers for each directory by name or by the id that names
it. No other module joins a name onto a root. A setting left out has its default, a place in the work root,
so one `mia.yaml` describes one layout whichever settings it names."""

import os
import re
from pathlib import Path
from typing import ClassVar
from urllib.parse import quote

from pydantic import BaseModel, model_validator

# a root left out of the `paths` block is this name under the work root
DEFAULTS = {"records_root": "_jobs", "raw_root": "_cache", "evidence_root": "_evidence"}
# the copies jobs read, by kind: (the name under `inputs_root`, the name under the work root when that is unset)
INPUTS = {
    "snippets": ("snippets", "_snapshots"),
    "snippet_catalog": ("snippet-catalogs", "_snippet_catalogs"),
    "harness": ("harness", "_harness"),
    "catalog": ("catalog", "_catalog"),
}
STATE_DIRS = ("jobs", "rounds", "mirror", "backups", "logs", "keeper", "archive")  # what lies under `state_dir`


def _one_name(name: str) -> str:
    """`name` as one directory's name: letters, digits, `.`, `_` and `-`, beginning with a letter or a digit."""
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]*", name):
        raise ValueError(f"{name!r} is not one name of a directory")
    return name


class Layout(BaseModel):
    """The directories of one service. A root of `ROOTS` takes a path, or `{path, url}` where `url` is where a
    browser (Fileglancer) shows that folder; a page then links the folders it mentions."""

    ROOTS: ClassVar[tuple[str, ...]] = ("work_root", "records_root", "raw_root", "inputs_root", "evidence_root")
    # how the address of a job says whose it is: a subject's round's by the subject's number, one of autodev's by
    # its issue. buffer-api serves both to the page, which parses an address by them
    ADDRESS_RE: ClassVar[str] = r"^issue-(\d+)/"
    SNIPPET_ADDRESS_RE: ClassVar[str] = r"^[^/]+__[^/]+/issue-(\d+)/"

    state_dir: Path  # trusted and never mounted into a job: mirrors, job ids, logs
    work_root: Path  # job workspaces, and nothing else once every other root has a place of its own
    work_root_url: str | None = None
    records_root: Path  # job records, `<address>.json.gz`
    records_root_url: str | None = None
    raw_root: Path  # the raw cache, `<record>/`
    raw_root_url: str | None = None
    inputs_root: Path | None = None  # the copies jobs read; unset: each kind under its name in the work root
    inputs_root_url: str | None = None
    evidence_root: Path  # what a judge saw, per snippets issue
    evidence_root_url: str | None = None
    local_root: Path | None = None  # a host-local directory; no `url`, so it is not one of ROOTS

    @model_validator(mode="before")
    @classmethod
    def _roots(cls, data):
        """Split `{path, url}` into `<root>` and `<root>_url`, and give a root left out its place under the work
        root, browsable wherever the work root is."""
        if not isinstance(data, dict):
            return data
        data = dict(data)
        for key in cls.ROOTS:
            if isinstance(value := data.get(key), dict):
                data[key], data[f"{key}_url"] = value.get("path"), value.get("url")
        work, url = data.get("work_root"), data.get("work_root_url")
        for key, name in DEFAULTS.items():
            if not data.get(key) and isinstance(work, (str, Path)):
                data[key] = str(Path(work) / name)
                if url and not data.get(f"{key}_url"):
                    data[f"{key}_url"] = str(url).rstrip("/") + "/" + name
        return data

    # ---- job workspaces, all under the work root

    def subject(self, number: int) -> Path:
        """Where the rounds of dataset, buffer or request `number` keep their jobs' workspaces."""
        return self.work_root / f"issue-{int(number)}"

    def round(self, number: int, round_id: str) -> Path:
        return self.subject(number) / round_id

    def blocks(self, number: int, round_id: str, record: str = "") -> Path:
        """Where the stage jobs of a buffer round keep the blocks they read by range from the record's files,
        for the record's next attempt; with no record, the directory that holds every dataset's."""
        held = self.round(number, round_id) / "blocks"
        return held / record if record else held

    def subject_address(self, number: int, round_id: str) -> str:
        """The address of a round's directory: what the addresses of its jobs' records start with."""
        return f"issue-{int(number)}/{round_id}"

    def repair_case(self, case_id: int, name: str = "repair") -> Path:
        return self.work_root / name / f"case-{int(case_id)}"

    def test_pr(self, pr: str, commit: str) -> Path:
        """Where `mia-data test-pr` runs the test crops of snippets pull request `pr` at `commit`."""
        return self.work_root / "test-pr" / pr / commit

    def snippet_round(self, repo_slug: str, issue: int, key: str, round_number: int) -> Path:
        """Where autodev's agent works on round `round_number` of an issue's run `key`."""
        return self.work_root / repo_slug / f"issue-{issue}" / key / f"round-{round_number}"

    def judge_set(self, name: str) -> Path:
        """An evaluation set of the crop judge: an item per crop set, with its evidence and what is known of it."""
        return self.work_root / "judge-sets" / _one_name(name)

    def judge_run(self, name: str, item: str, judge: str) -> Path:
        """Where `judge` is run on `item` of the set `name`: a job's workspace, apart from the set, which holds
        the person's verdict and the other judges' answers."""
        return self.work_root / "judge-runs" / _one_name(name) / _one_name(item) / _one_name(judge)

    # ---- what has a root of its own

    def raw(self, record: str) -> Path:
        return self.raw_root / record

    def _input(self, kind: str, name: str) -> Path:
        under, default = INPUTS[kind]
        return (self.inputs_root / under if self.inputs_root else self.work_root / default) / name

    def copies(self) -> dict[str, Path]:
        """The directory of each kind of copy that jobs read, by kind: one entry per commit in each."""
        return {kind: self._input(kind, "x").parent for kind in INPUTS}

    def snippets_snapshot(self, sha: str) -> Path:
        return self._input("snippets", sha)

    def snippet_catalog(self, sha: str) -> Path:
        return self._input("snippet_catalog", sha)

    def harness_snapshot(self, commit: str) -> Path:
        return self._input("harness", commit)

    def catalog(self, ref: str) -> Path:
        return self._input("catalog", ref)

    def evidence(self, issue: int) -> Path:
        return self.evidence_root / f"issue-{int(issue)}"

    # ---- job records

    def address(self, workspace: str | Path) -> str | None:
        """A job record's address: its job's workspace relative to the work root. None for a workspace that is
        not under the work root, is the work root itself or lies among the records: such a job leaves none."""
        real = Path(os.path.realpath(workspace))
        try:
            relative = real.relative_to(os.path.realpath(self.work_root))
        except ValueError:
            return None
        if not relative.parts or real.is_relative_to(os.path.realpath(self.records_root)):
            return None
        return relative.as_posix()

    def record_dir(self, under: str = "") -> Path:
        """Where the records at the addresses under `under` lie; all of them with none. An address that would
        leave the records root is refused."""
        if Path(under).is_absolute() or ".." in Path(under).parts:
            raise ValueError(f"not a job address: {under!r}")
        return self.records_root / under

    def record_file(self, address: str) -> Path:
        """The file of the record at `address`."""
        if not Path(address).parts:
            raise ValueError(f"not a job address: {address!r}")
        directory = self.record_dir(address)
        return directory.with_name(f"{directory.name}.json.gz")

    # ---- what lies under the state directory and the host-local root

    def state(self, name: str) -> Path:
        if name not in STATE_DIRS:
            raise ValueError(f"{name!r} is no directory of the state directory ({', '.join(STATE_DIRS)})")
        return self.state_dir / name

    @property
    def locks(self) -> Path | None:
        return self.local_root / "locks" if self.local_root else None

    @property
    def ledger_file(self) -> Path | None:
        return self.local_root / "service" / "buffers.sqlite" if self.local_root else None

    # ---- the roots themselves

    def shared(self) -> dict[str, Path]:
        """The roots jobs fill, by setting: the ones an installation's free space is asked of."""
        return {name: path for name in self.ROOTS if (path := getattr(self, name)) is not None}

    def directories(self) -> dict[str, Path]:
        """Every root by setting, the state directory and the host-local root among them."""
        named = {name: getattr(self, name) for name in ("state_dir", "local_root")}
        return {**self.shared(), **{name: path for name, path in named.items() if path is not None}}

    def link(self, path: Path) -> str | None:
        """The browse URL of `path`, from the url of the root it is under; None when that root has none. The root
        that holds it most closely decides: a root may lie inside another."""
        held = [(root, name) for name, root in self.shared().items() if path.is_relative_to(root)]
        for root, name in sorted(held, key=lambda found: len(found[0].parts), reverse=True):
            if url := getattr(self, f"{name}_url"):
                rel = path.relative_to(root)
                return url.rstrip("/") + ("" if rel == Path() else "/" + quote(rel.as_posix()))
        return None


# What the worker of each application does with each root: "rw" for one it writes, "ro" for one it only reads.
# `mia up` binds a worker's sandbox from this table and a service's check probes the same directories, so a root
# that leaves the work root is still reached. A root left out is one that worker never opens.
ACCESS: dict[str, dict[str, str]] = {
    "mia_data": {
        "work_root": "rw",
        "raw_root": "rw",
        "records_root": "rw",
        "inputs_root": "rw",
        "evidence_root": "rw",
        "storage_root": "rw",
    },
    "mia_buffers": {
        "work_root": "rw",
        "raw_root": "rw",
        "records_root": "rw",
        "inputs_root": "rw",
        "storage_root": "ro",
        "staged_root": "rw",
    },
    "autodev": {"work_root": "rw", "records_root": "rw"},
}


def used(app: str, paths: Layout) -> list[tuple[str, Path]]:
    """(`rw` or `ro`, directory) for each root the worker of application `app` uses, as `paths` has them."""
    named = ((access, getattr(paths, name, None)) for name, access in ACCESS[app].items())
    return [(access, path) for access, path in named if path is not None]


def mounts(app: str, paths: Layout) -> list[tuple[str, Path]]:
    """What a worker's sandbox binds beside its work root: (`--rw` or `--ro`, directory) for each root the worker
    uses, but one it writes that lies in the work root, which is bound read-write whole."""
    return [
        (f"--{access}", path)
        for access, path in used(app, paths)
        if access == "ro" or not path.is_relative_to(paths.work_root)
    ]
