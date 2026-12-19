"""The catalog of a snippets commit: built once, complete or absent."""

from __future__ import annotations

import json
import os
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor

import pytest
from mia_helpers import make_cfg
from test_mia_jobspec import _readonly, refused_takes

from mia_data import snippets
from mia_data.snippets import CatalogIncomplete, catalog, names

SHA = "a" * 40
SNIPPETS = {
    "tiff": "name: tiff\n",
    "tiff-2": "name: tiff-2\nsupersedes: tiff\n",
    "tiff-3": "name: tiff-3\nsupersedes: [tiff-2]\n",
    "tiff-box": "name: tiff-box\nsupersedes: tiff\n",  # a fork: tiff has two successors
    "old": "name: old\n",
    "npy": "name: npy\n",
    "npy-2": "name: npy-2\nsupersedes: npy\n",  # withdrawn: npy stays on offer
    "broken": "name: [broken\n",
}
WITHDRAWN = "- {name: old, reason: transposes yx}\n- {name: npy-2, reason: wrong dtype}\n"


def _snapshot(tmp_path):
    """A snapshot of commit SHA as `snapshot()` leaves it, and its config."""
    cfg = make_cfg(tmp_path)
    snap = cfg.paths.work_root / "_snapshots" / SHA
    for name, text in SNIPPETS.items():
        (snap / "snippets" / name).mkdir(parents=True)
        (snap / "snippets" / name / "snippet.yaml").write_text(text)
    (snap / "snippets" / "no-description").mkdir()
    (snap / "snippets" / "linked").symlink_to(snap / "snippets" / "tiff")
    (snap / "WITHDRAWN.yaml").write_text(WITHDRAWN)
    return cfg, snap


def test_a_catalog_holds_the_offered_descriptions_and_the_names(tmp_path):
    cfg, snap = _snapshot(tmp_path)
    built = catalog(cfg, SHA)
    assert built == cfg.paths.work_root / "_snippet_catalogs" / SHA and _readonly(built)
    offered = ["broken", "npy", "tiff-3", "tiff-box"]
    assert sorted(path.name for path in (built / "catalog").iterdir()) == [f"{name}.yaml" for name in offered]
    assert (built / "catalog" / "tiff-3.yaml").read_text() == SNIPPETS["tiff-3"]
    found = names(cfg, SHA)
    assert sorted(found.offered) == offered
    assert sorted(found.usable) == ["broken", "npy", "tiff", "tiff-2", "tiff-3", "tiff-box"]
    assert found.withdrawn == {"old": "transposes yx", "npy-2": "wrong dtype"}
    assert found.successors == {"tiff": ["tiff-2", "tiff-box"], "tiff-2": ["tiff-3"]}
    assert found.newest("tiff") == ["tiff-3", "tiff-box"] and found.newest("tiff-2") == ["tiff-3"]
    assert found.newest("tiff-3") == found.newest("npy") == found.newest("unknown") == []


def test_a_catalog_is_built_once(tmp_path, monkeypatch):
    cfg, snap = _snapshot(tmp_path)
    reads, read = [], snippets.read_snapshot
    monkeypatch.setattr(snippets, "read_snapshot", lambda path: (reads.append(path), read(path))[1])
    assert catalog(cfg, SHA) == catalog(cfg, SHA) and reads == [snap]


def test_a_catalog_that_is_given_out_has_the_time_of_the_call(tmp_path):
    cfg, snap = _snapshot(tmp_path)
    built = catalog(cfg, SHA)
    os.utime(built, (0, 0))  # built long ago, used never since
    assert catalog(cfg, SHA) == built and time.time() - built.stat().st_mtime < 60


def test_two_callers_that_find_no_catalog_share_one_build(tmp_path, monkeypatch):
    cfg, snap = _snapshot(tmp_path)
    reads, read, refused = [], snippets.read_snapshot, refused_takes(monkeypatch)

    def reading(path):
        reads.append(path)
        assert refused.wait(10)  # the other call waits for the lock this one builds under
        return read(path)

    monkeypatch.setattr(snippets, "read_snapshot", reading)
    with ThreadPoolExecutor(2) as pool:
        first, second = pool.map(lambda _: catalog(cfg, SHA), range(2))
    assert first == second and reads == [snap] and (first / "names.json").is_file()


@pytest.mark.parametrize("unread", ["snippets/tiff-2/snippet.yaml", "WITHDRAWN.yaml"])
def test_a_read_that_fails_leaves_no_catalog_and_the_next_call_builds_it_whole(tmp_path, monkeypatch, unread):
    cfg, snap = _snapshot(tmp_path)
    read = snippets.read_untrusted
    monkeypatch.setattr(
        snippets, "read_untrusted", lambda root, rel, limit: None if rel == unread else read(root, rel, limit)
    )
    with pytest.raises(CatalogIncomplete, match=unread):
        names(cfg, SHA)
    assert not (cfg.paths.work_root / "_snippet_catalogs" / SHA).exists()
    monkeypatch.setattr(snippets, "read_untrusted", read)
    found = names(cfg, SHA)  # nothing was kept of the failed build: tiff is superseded, old is withdrawn
    assert "tiff" not in found.offered and "old" in found.withdrawn


def test_a_directory_a_stopped_build_left_is_replaced(tmp_path):
    cfg, snap = _snapshot(tmp_path)
    left = cfg.paths.work_root / "_snippet_catalogs" / f".{SHA}.tmp"
    (left / "catalog").mkdir(parents=True)
    (left / "catalog" / "stale.yaml").write_text("name: stale\n")
    subprocess.run(["chmod", "-R", "a-w", str(left)], check=True)
    built = catalog(cfg, SHA)
    assert not left.exists() and not (built / "catalog" / "stale.yaml").exists()
    assert json.loads((built / "names.json").read_text())["withdrawn"] == {
        "old": "transposes yx",
        "npy-2": "wrong dtype",
    }


def test_a_withdrawal_list_that_is_a_link_reads_as_empty_in_every_build(tmp_path):
    cfg, snap = _snapshot(tmp_path)
    (snap / "WITHDRAWN.yaml").unlink()
    (snap / "WITHDRAWN.yaml").symlink_to(tmp_path / "elsewhere.yaml")
    (tmp_path / "elsewhere.yaml").write_text(WITHDRAWN)
    assert names(cfg, SHA).withdrawn == {}
