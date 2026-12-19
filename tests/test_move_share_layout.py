"""The offline script that moves an installation's directories to another layout (`scripts/move_share_layout.py`)."""

import copy
import gzip
import hashlib
import importlib.util
import json
import shutil
import sys
from pathlib import Path

import pytest
import yaml

from mia_core.locks import LockDir
from mia_core.registry import RegistryError

SCRIPT = Path(__file__).parent.parent / "scripts" / "move_share_layout.py"
_spec = importlib.util.spec_from_file_location("move_share_layout", SCRIPT)
assert _spec and _spec.loader
move = importlib.util.module_from_spec(_spec)
sys.modules["move_share_layout"] = move
_spec.loader.exec_module(move)

TODAY = (
    "work/issue-1/r1/match-1",
    "work/repair/case-1",
    "work/_cache/rec-a/incoming",
    "work/_cache/rec-b",
    "work/_jobs/issue-1/r1",
    "work/_snapshots/abc",
    "work/_snippet_catalogs/abc",
    "work/_harness/c1",
    "work/_catalog/ref",
    "work/_evidence/issue-5",
    "work/_buffers",
    "work/_judge-eval",
    "work/cleaner",
    "work/notes",
    "snippets/work/o__s/issue-5/k/round-1",
    "snippets/work/_jobs/o__s",
    "state/mia-data",
    "crops",
    "staged",
)
# what the move of `share` makes: the name of each move, its source and its destination under the share
MOVES = {
    "records_root": ("work/_jobs", "records"),
    "raw_root": ("work/_cache", "raw"),
    "evidence_root": ("work/_evidence", "evidence"),
    "inputs_root/snippets": ("work/_snapshots", "inputs/snippets"),
    "inputs_root/snippet_catalog": ("work/_snippet_catalogs", "inputs/snippet-catalogs"),
    "inputs_root/harness": ("work/_harness", "inputs/harness"),
    "inputs_root/catalog": ("work/_catalog", "inputs/catalog"),
    "snippets records_root": ("snippets/work/_jobs", "snippets/records"),
    "retired/_buffers": ("work/_buffers", "retired/_buffers"),
    "retired/_judge-eval": ("work/_judge-eval", "retired/_judge-eval"),
    "retired/cleaner": ("work/cleaner", "retired/cleaner"),
}


def share(tmp_path, change=None):
    """An installation laid out as today under `tmp_path/share`, and two manifests: the one it ran with and the
    one it shall run with (`change(old, new)` may alter either before it is written). Returns their paths."""
    root, local = tmp_path / "share", tmp_path / "local"
    for made in TODAY:
        (root / made).mkdir(parents=True)
    (local / "locks").mkdir(parents=True)
    paths = {"state_root": "state", "local_root": str(local), "work_root": "work", "storage_root": "crops"}
    paths = {name: str(root / place) if name != "local_root" else place for name, place in paths.items()}
    services = {
        "mia-data": {"app": "mia-data"},
        "mia-buffers": {"app": "mia-buffers"},
        "snippets": {"app": "autodev", "github": {"repo": "o/s"}, "paths": {"work_root": str(root / "snippets/work")}},
    }
    old = {
        "github": {"snippets_repo": "o/s"},
        "paths": {**paths, "staged_root": str(root / "staged")},
        "services": services,
    }
    new = copy.deepcopy(old)
    new["paths"] |= {f"{name}_root": str(root / name) for name in ("raw", "records", "inputs", "evidence")}
    new["services"]["snippets"]["paths"]["records_root"] = str(root / "snippets/records")
    if change:
        change(old, new)
    (tmp_path / "old.yaml").write_text(yaml.safe_dump(old))
    (tmp_path / "new.yaml").write_text(yaml.safe_dump(new))
    (tmp_path / "jobs.txt").write_text("")
    return tmp_path / "old.yaml", tmp_path / "new.yaml"


def tree(tmp_path) -> set[str]:
    """Every path under the share and the host-local root: what a run that touches nothing leaves equal."""
    return {
        str(path.relative_to(tmp_path)) + ("@" if path.is_symlink() else "")
        for top in (tmp_path / "share", tmp_path / "local")
        for path in top.rglob("*")
    }


def run(tmp_path, *more, jobs=True, running=()):
    """The script's exit code over the two manifests of `tmp_path`, with the empty job list unless `jobs` is off."""
    argv = [str(tmp_path / "old.yaml"), str(tmp_path / "new.yaml"), *more]
    argv += ["--live-jobs", str(tmp_path / "jobs.txt")] if jobs else []
    return move.main(argv, running=lambda config: list(running))


def planned(tmp_path) -> dict[str, tuple[str, str]]:
    old, new = move.layouts(tmp_path / "old.yaml"), move.layouts(tmp_path / "new.yaml")
    root = tmp_path / "share"
    return {
        found.name: (str(found.source.relative_to(root)), str(found.destination.relative_to(root)))
        for found in move.plan(old, new)
    }


def test_it_prints_the_moves_and_touches_nothing(tmp_path, capsys):
    share(tmp_path)
    before = tree(tmp_path)
    assert run(tmp_path) == 0
    said = capsys.readouterr().out
    for source, destination in MOVES.values():
        assert f"{tmp_path / 'share' / source} -> {tmp_path / 'share' / destination}" in said
    assert "--apply" in said and tree(tmp_path) == before


def test_a_directory_two_services_share_is_moved_once(tmp_path):
    share(tmp_path)
    assert planned(tmp_path) == MOVES  # mia-data and mia-buffers name the same raw cache, records and copies


def test_the_three_retired_names_go_to_retired_and_nothing_else_does(tmp_path, capsys):
    def keep_the_raw_cache(old, new):
        del new["paths"]["raw_root"]

    share(tmp_path, keep_the_raw_cache)
    (tmp_path / "share/snippets/work/cleaner").mkdir()  # another service's work root: nothing there is retired
    found = planned(tmp_path)
    assert {name: found[name] for name in found if name.startswith("retired/")} == {
        name: (source, f"work/{destination}")  # the share is the parent of the raw cache, which stays in `work`
        for name, (source, destination) in MOVES.items()
        if name.startswith("retired/")
    }
    assert "raw_root" not in found and not any("o__s" in source or "notes" in source for source, _ in found.values())
    old, new = move.layouts(tmp_path / "old.yaml"), move.layouts(tmp_path / "new.yaml")
    assert move.unknown(old, new) == [tmp_path / "share/work/notes"]
    assert run(tmp_path) == 0 and f"{tmp_path / 'share/work/notes'}" in capsys.readouterr().out


def test_it_lists_datasets_that_wait_for_delivered_files(tmp_path, capsys):
    share(tmp_path)
    assert run(tmp_path) == 0
    said = capsys.readouterr().out
    assert f"{tmp_path / 'share/raw/rec-a/incoming'}" in said and "rec-b" not in said


def refused(tmp_path, capsys, line, *more, **how):
    """The script refuses with `line` and leaves the tree as it was, with and without `--apply`."""
    before = tree(tmp_path)
    for flags in ((), ("--apply",)):
        assert run(tmp_path, *flags, *more, **how) != 0
        assert line in capsys.readouterr().out
    assert tree(tmp_path) == before


def test_services_that_disagree_are_refused(tmp_path, capsys):
    def apart(old, new):
        new["services"]["mia-data"]["paths"] = {"raw_root": str(tmp_path / "share/elsewhere")}

    share(tmp_path, apart)
    refused(tmp_path, capsys, "paths.raw_root: mia-data has")


@pytest.mark.parametrize("root", ["work_root", "staged_root", "storage_root", "state_root", "local_root"])
def test_a_root_that_no_setting_can_move_is_refused(tmp_path, capsys, root):
    def moved(old, new):
        new["paths"][root] = str(tmp_path / "share/other")

    share(tmp_path, moved)
    refused(tmp_path, capsys, f"{'state_dir' if root == 'state_root' else root} differs")


def test_a_service_that_is_alive_is_refused(tmp_path, capsys):
    share(tmp_path)
    refused(tmp_path, capsys, "mia-data is running", running=["mia-data", "temporal"])


def test_a_held_lock_is_refused(tmp_path, capsys):
    share(tmp_path)
    assert LockDir(tmp_path / "local/locks").take("raw", "rec-a", "a-worker", 900)
    refused(tmp_path, capsys, "the lock raw/rec-a is held by a-worker")


def test_the_list_of_live_jobs_must_be_given_and_empty(tmp_path, capsys):
    share(tmp_path)
    refused(tmp_path, capsys, "--live-jobs", jobs=False)
    (tmp_path / "jobs.txt").write_text("156899820 RUN csub-mia-buffers-stage\n")
    refused(tmp_path, capsys, "1 job is alive on the cluster")


@pytest.mark.parametrize("which", ["source", "destination"])
def test_a_link_is_never_renamed_through(tmp_path, capsys, which):
    share(tmp_path)
    root = tmp_path / "share"
    if which == "source":
        (root / "work/_cache").rename(root / "kept")
        (root / "work/_cache").symlink_to(root / "kept")
    else:
        (root / "raw").symlink_to(root / "crops")
    place = root / ("work/_cache" if which == "source" else "raw")
    refused(tmp_path, capsys, f"{place} is a link")


def test_a_destination_on_another_filesystem_is_refused(tmp_path, capsys):
    def away(old, new):
        new["paths"]["raw_root"] = "/proc/raw"  # a filesystem of its own on every Linux host

    share(tmp_path, away)
    refused(tmp_path, capsys, "/proc/raw is on another filesystem than")


def test_a_fresh_run_needs_every_source_and_no_destination(tmp_path, capsys):
    share(tmp_path)
    (tmp_path / "share/raw").mkdir()
    refused(tmp_path, capsys, f"{tmp_path / 'share/raw'} exists")
    (tmp_path / "share/raw").rmdir()
    (tmp_path / "share/work/_evidence/issue-5").rmdir()
    (tmp_path / "share/work/_evidence").rmdir()
    refused(tmp_path, capsys, f"{tmp_path / 'share/work/_evidence'} does not exist")


def test_two_moves_that_name_one_place_are_refused(tmp_path, capsys):
    def inherited(old, new):  # the snippets service names no records root of its own and takes the shared one
        del new["services"]["snippets"]["paths"]["records_root"]

    share(tmp_path, inherited)
    refused(tmp_path, capsys, f"{tmp_path / 'share/records'} is named by records_root and snippets records_root")


def test_a_place_inside_another_move_is_refused(tmp_path, capsys):
    def nested(old, new):
        new["paths"]["raw_root"] = str(tmp_path / "share/records/raw")

    share(tmp_path, nested)
    refused(tmp_path, capsys, f"{tmp_path / 'share/records/raw'} lies inside {tmp_path / 'share/records'}")


def test_a_host_without_the_host_local_root_is_refused(tmp_path, capsys):
    share(tmp_path)
    shutil.rmtree(tmp_path / "local")  # another host than the installation's: its services cannot be seen from here
    refused(tmp_path, capsys, f"{tmp_path / 'local'} is no directory on this host")


def journal(tmp_path) -> dict:
    return json.loads((tmp_path / "local/share-move.json").read_text())


def cut_off(tmp_path, monkeypatch, after=2):
    """An `--apply` over a fresh share whose rename fails once `after` moves are made; the journal it left."""
    share(tmp_path)
    real, made = move._rename, []

    def failing(source, destination):
        if len(made) == after:
            raise OSError("cut off")
        made.append(source)
        real(source, destination)

    monkeypatch.setattr(move, "_rename", failing)
    with pytest.raises(OSError, match="cut off"):
        run(tmp_path, "--apply")
    monkeypatch.setattr(move, "_rename", real)
    return journal(tmp_path)


def moved(tmp_path) -> list[bool]:
    """Whether each move of MOVES is made on disk; a move half made fails."""
    root, found = tmp_path / "share", []
    for source, destination in MOVES.values():
        assert (root / source).exists() != (root / destination).exists()
        found.append((root / destination).is_dir())
    return found


def test_a_fresh_run_moves_everything_and_marks_it(tmp_path, capsys):
    old, new = share(tmp_path)
    assert run(tmp_path, "--apply") == 0
    root = tmp_path / "share"
    assert moved(tmp_path) == [True] * len(MOVES)
    for kept in ("raw/rec-a/incoming", "work/notes", "work/issue-1/r1/match-1", "snippets/work/o__s/issue-5"):
        assert (root / kept).is_dir()
    assert sorted(path.name for path in (root / "work").iterdir()) == ["issue-1", "notes", "repair"]
    written = journal(tmp_path)
    assert written["deployment"] == "mia-data" and [made["made"] for made in written["moves"]] == [True] * len(MOVES)
    assert written["old_sha256"] == hashlib.sha256(old.read_bytes()).hexdigest()
    assert written["new_sha256"] == hashlib.sha256(new.read_bytes()).hexdigest()
    capsys.readouterr()
    assert run(tmp_path, "--apply") == 0 and "nothing left to move" in capsys.readouterr().out  # a run after it


def test_a_run_cut_off_is_finished_by_the_next(tmp_path, monkeypatch, capsys):
    written = cut_off(tmp_path, monkeypatch)
    assert [made["made"] for made in written["moves"]] == [True, True] + [False] * (len(MOVES) - 2)
    assert sum(moved(tmp_path)) == 2
    assert run(tmp_path) == 0 and "2 of 11 moves are made" in capsys.readouterr().out  # a look changes nothing
    assert sum(moved(tmp_path)) == 2
    assert run(tmp_path, "--apply") == 0
    assert moved(tmp_path) == [True] * len(MOVES) and all(made["made"] for made in journal(tmp_path)["moves"])


def test_a_recovery_goes_on_after_the_filesystem_got_another_device_number(tmp_path, monkeypatch):
    written = cut_off(tmp_path, monkeypatch)
    for row in written["moves"]:  # a network filesystem is numbered anew when it is mounted again
        row["device"] += 1
    (tmp_path / "local/share-move.json").write_text(json.dumps(written))
    assert run(tmp_path, "--apply") == 0 and moved(tmp_path) == [True] * len(MOVES)


def test_a_recovery_under_another_config_is_refused(tmp_path, monkeypatch, capsys):
    cut_off(tmp_path, monkeypatch)
    (tmp_path / "new.yaml").write_text((tmp_path / "new.yaml").read_text() + "\n# edited since\n")
    refused(tmp_path, capsys, "was written under another pair of configs")


def test_a_destination_that_is_not_the_journals_directory_stops_the_run(tmp_path, monkeypatch, capsys):
    third = cut_off(tmp_path, monkeypatch)["moves"][2]
    Path(third["source"]).rename(tmp_path / "share/taken-away")
    Path(third["destination"]).mkdir(parents=True)
    refused(tmp_path, capsys, f"{third['destination']} is not the directory the journal names")


def test_both_source_and_destination_present_stops_the_run(tmp_path, monkeypatch, capsys):
    third = cut_off(tmp_path, monkeypatch)["moves"][2]
    Path(third["destination"]).mkdir(parents=True)
    refused(tmp_path, capsys, f"both {third['source']} and {third['destination']} exist")
    assert not journal(tmp_path)["moves"][3]["made"]  # and nothing after it was made


def test_undo_puts_everything_back(tmp_path, capsys):
    share(tmp_path)
    before = tree(tmp_path)
    assert run(tmp_path, "--undo") != 0 and "nothing to undo" in capsys.readouterr().out
    assert run(tmp_path, "--apply") == 0 and run(tmp_path, "--undo") == 0
    assert moved(tmp_path) == [False] * len(MOVES)
    assert tree(tmp_path) == before  # the directories the moves were made into are gone too
    assert all((tmp_path / "share" / made).is_dir() for made in TODAY)
    assert not (tmp_path / "local/share-move.json").exists()  # so the next run is a fresh one
    assert run(tmp_path, "--apply") == 0 and moved(tmp_path) == [True] * len(MOVES)


def test_an_undo_cut_off_is_finished_by_the_next(tmp_path, monkeypatch):
    share(tmp_path)
    assert run(tmp_path, "--apply") == 0
    real, undone = move._rename, []

    def failing(source, destination):
        if len(undone) == 4:
            raise OSError("cut off")
        undone.append(source)
        real(source, destination)

    monkeypatch.setattr(move, "_rename", failing)
    with pytest.raises(OSError, match="cut off"):
        run(tmp_path, "--undo")
    monkeypatch.setattr(move, "_rename", real)
    assert sum(moved(tmp_path)) == len(MOVES) - 4
    assert run(tmp_path, "--undo") == 0 and moved(tmp_path) == [False] * len(MOVES)


class FakeRegistry:
    """The registry's two calls the check makes: the asset sync, and the raw rows by state."""

    def __init__(self, rows):
        self.rows, self.synced, self.empty, self.busy = rows, 0, [], False

    def sync_assets(self):
        if self.busy:
            raise RegistryError(409, "a sync is running")
        self.synced += 1
        return {"empty": self.empty, "building": [], "skipped": []}

    def assets(self, kind, state=None, record=None):
        assert kind == "raw" and self.synced  # the rows are read after the sync answered
        return {"kind": kind, "assets": [row for row in self.rows if state in (None, row["data"]["state"])]}


def moved_share(tmp_path):
    """A share after its move, as an installation that ran since holds it: a record of each kind, two rounds
    with their pins, and the ledger's raw rows. Returns the new layouts and the registry."""
    share(tmp_path)
    assert run(tmp_path, "--apply") == 0
    root = tmp_path / "share"
    (root / "work/notes").rmdir()
    for record in ("records/issue-1/r1/match-1", "records/repair/case-1/diagnose-1", "snippets/records/o__s/issue-5/k"):
        (root / record).parent.mkdir(parents=True, exist_ok=True)
        (root / f"{record}.json.gz").write_bytes(gzip.compress(json.dumps({"job": record}).encode()))
    for service, round_id, pins in (
        ("mia-data", "r1", {"snippets_commit": "abc"}),
        ("mia-buffers", "b1", {"catalog_ref": "ref"}),
    ):
        (root / "state" / service / "rounds" / round_id).mkdir(parents=True)
        (root / "state" / service / "rounds" / round_id / "pins.json").write_text(json.dumps(pins))
    (root / "raw/rec-b/file.bin").write_bytes(b"x")
    rows = [
        {"key": "rec-a", "data": {"state": "ready", "path": str(root / "raw/rec-a")}},
        {"key": "rec-b", "data": {"state": "ready", "path": str(root / "raw/rec-b")}},
        {"key": "rec-c", "data": {"state": "evicted", "path": str(root / "work/_cache/rec-c")}},
    ]
    return move.layouts(tmp_path / "new.yaml"), FakeRegistry(rows)


def test_the_check_holds_on_a_moved_share_and_lists_the_rows_that_keep_an_old_path(tmp_path, capsys):
    layouts, registry = moved_share(tmp_path)
    assert move.check(registry, layouts) == [] and registry.synced == 1
    said = capsys.readouterr().out
    assert "rec-c" in said and "evicted" in said  # listed apart, not counted as wrong


def test_a_ready_raw_row_outside_the_raw_root_is_a_problem(tmp_path):
    layouts, registry = moved_share(tmp_path)
    registry.rows[0]["data"]["path"] = str(tmp_path / "share/work/_cache/rec-a")
    problems = move.check(registry, layouts)
    assert (
        len(problems) == 2 and "rec-a" in problems[0] and "work/_cache/rec-a" in problems[0]
    )  # and no row for the directory


def test_a_raw_directory_with_no_row_and_a_row_with_no_directory_are_problems(tmp_path):
    layouts, registry = moved_share(tmp_path)
    (tmp_path / "share/raw/rec-z").mkdir()
    (tmp_path / "share/raw/rec-b/file.bin").unlink()
    (tmp_path / "share/raw/rec-b").rmdir()
    problems = move.check(registry, layouts)
    assert (
        len(problems) == 2 and any("rec-z" in line for line in problems) and any("rec-b" in line for line in problems)
    )


def test_a_stray_name_in_the_work_root_is_a_problem(tmp_path):
    layouts, registry = moved_share(tmp_path)
    (tmp_path / "share/work/_cache").mkdir()  # a job that still wrote under the old name
    assert move.check(registry, layouts) == [
        f"{tmp_path / 'share/work/_cache'} is in the work root and is no tree of workspaces"
    ]


def test_a_round_whose_pinned_copy_is_missing_is_a_problem(tmp_path):
    layouts, registry = moved_share(tmp_path)
    (tmp_path / "share/inputs/catalog/ref").rmdir()
    (tmp_path / "share/inputs/snippets/abc").rmdir()
    problems = move.check(registry, layouts)
    assert problems == [
        f"{tmp_path / 'share/inputs/catalog/ref'} is missing: 1 round pins it",
        f"{tmp_path / 'share/inputs/snippets/abc'} is missing: 1 round pins it",
    ]


def test_a_job_record_that_cannot_be_opened_is_a_problem(tmp_path):
    layouts, registry = moved_share(tmp_path)
    (tmp_path / "share/snippets/records/o__s/issue-5/k.json.gz").write_bytes(b"not gzip")
    assert move.check(registry, layouts) == ["the job record o__s/issue-5/k of snippets cannot be read"]


def test_the_check_holds_where_only_the_raw_cache_moved(tmp_path):
    def only_raw(old, new):
        for name in ("records_root", "inputs_root", "evidence_root"):
            del new["paths"][name]
        del new["services"]["snippets"]["paths"]["records_root"]

    share(tmp_path, only_raw)
    assert run(tmp_path, "--apply") == 0
    root = tmp_path / "share"
    (root / "work/notes").rmdir()
    rows = [{"key": key, "data": {"state": "ready", "path": str(root / "raw" / key)}} for key in ("rec-a", "rec-b")]
    assert move.check(FakeRegistry(rows), move.layouts(tmp_path / "new.yaml")) == []  # `_jobs` and the rest are named


def test_a_raw_directory_the_ledger_explains_is_no_problem(tmp_path):
    layouts, registry = moved_share(tmp_path)
    root = tmp_path / "share"
    (root / "raw/rec-d/incoming").mkdir(parents=True)  # files a person delivers, not all there yet
    registry.rows.append({"key": "rec-d", "data": {"state": "waiting-drop", "path": None}})
    (root / "raw/rec-e").mkdir()  # the scan found it empty and says so
    registry.empty = [str(root / "raw/rec-e")]
    assert move.check(registry, layouts) == []


def test_the_check_compares_places_with_their_links_followed(tmp_path):
    layouts, registry = moved_share(tmp_path)
    (tmp_path / "alias").symlink_to(tmp_path / "share")
    for row in registry.rows[:2]:  # the config names the share through a link, the ledger holds where it leads
        row["data"]["path"] = row["data"]["path"].replace(str(tmp_path / "share"), str(tmp_path / "alias"))
    assert move.check(registry, layouts) == []


def test_a_scan_that_buffer_api_refuses_is_a_problem_and_ends_the_check(tmp_path):
    layouts, registry = moved_share(tmp_path)
    registry.busy = True
    problems = move.check(registry, layouts)
    assert len(problems) == 1 and "a sync is running" in problems[0] and "again" in problems[0]
