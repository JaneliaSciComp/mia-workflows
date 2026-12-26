"""mia_buffers.keeper: which assets the cache keeper may evict, and the one place it deletes."""

import pytest

from mia_buffers import keeper
from mia_buffers.keeper import evict_path, free_assets, plan_evictions, stale_builds


def test_plan_evictions_skips_referenced_and_held_assets():
    now = 10_000.0
    rows = [
        {"key": "a", "data": {"state": "ready", "bytes": 40, "last_used": 1.0}, "refs": []},
        {"key": "b", "data": {"state": "ready", "bytes": 40, "last_used": 2.0}, "refs": ["buf"]},
        {"key": "c", "data": {"state": "ready", "bytes": 40, "last_used": now - 10}, "refs": []},
        {"key": "d", "data": {"state": "staging", "bytes": 40, "job": "9"}, "refs": []},
    ]
    picked = plan_evictions(
        rows, quota_bytes=100, headroom_bytes=0, hold_s=3600, now=now, in_round=set(), kind="staged"
    )
    # 160 live → evict a (120) … b referenced, c held, d building; still over, nothing else free
    assert [r["key"] for r in picked] == ["a"]


def test_a_row_marked_wanted_asks_the_keeper_for_nothing():
    """buffer-27716818 left `wanted: 3.07 TB` on a raw row: the keeper evicts to the quota minus the headroom."""
    now = 10_000.0
    rows = [
        {"key": "old", "data": {"state": "ready", "bytes": 30, "last_used": 1.0}, "refs": []},
        {"key": "older", "data": {"state": "ready", "bytes": 30, "last_used": 0.5}, "refs": []},
        {"key": "oldest", "data": {"state": "ready", "bytes": 45, "last_used": 0.1}, "refs": []},
        {"key": "want", "data": {"state": "missing", "wanted": 3e12, "blocked_at": now - 60}, "refs": []},
    ]
    rules = {"hold_s": 3600, "now": now, "in_round": set(), "kind": "raw"}
    picked = plan_evictions(rows, quota_bytes=100, headroom_bytes=10, **rules)
    assert [row["key"] for row in picked] == ["oldest"]  # 105 live → 60, under 90; the other free rows stay
    assert len(free_assets(rows, **rules)) == 3


def test_zero_quota_never_evicts():
    rows = [{"key": "a", "data": {"state": "ready", "bytes": 1e12, "last_used": 0}, "refs": []}]
    assert (
        plan_evictions(rows, quota_bytes=0, headroom_bytes=200e9, hold_s=0, now=1e9, in_round=set(), kind="raw") == []
    )


def test_raw_eviction_spares_a_record_with_a_round_open():
    rows = [{"key": "rec", "data": {"state": "ready", "bytes": 10, "last_used": 0}, "refs": []}]
    assert plan_evictions(rows, quota_bytes=5, headroom_bytes=0, hold_s=0, now=100, in_round={"rec"}, kind="raw") == []


def test_raw_data_is_free_as_soon_as_its_record_has_a_pyramid():
    """A round filled the raw cache within a day: every download was used lately, and staging waited on the quota."""
    now = 10_000.0
    rows = [
        {"key": "staged", "data": {"state": "ready", "bytes": 40, "last_used": now - 10}, "refs": []},
        {"key": "older", "data": {"state": "ready", "bytes": 40, "last_used": now - 20}, "refs": []},
        {"key": "not-staged", "data": {"state": "ready", "bytes": 40, "last_used": now - 30}, "refs": []},
    ]
    rules = {"hold_s": 3600, "now": now, "in_round": set(), "kind": "raw"}
    assert free_assets(rows, **rules) == []
    assert [row["key"] for row in free_assets(rows, staged={"staged", "older"}, **rules)] == ["older", "staged"]
    picked = plan_evictions(rows, quota_bytes=100, headroom_bytes=0, staged={"staged", "older"}, **rules)
    assert [row["key"] for row in picked] == ["older"]  # 120 live → 80: the one used last stays
    assert free_assets(rows, staged={"staged"}, **{**rules, "in_round": {"staged"}}) == []  # its round is open
    assert free_assets(rows, staged={"staged"}, **{**rules, "kind": "staged"}) == []  # a pyramid is held as before


def test_raw_data_a_person_placed_is_never_evicted():
    placed = {"manual://rec/a.tif": {"size": 10, "source": "manual"}, "https://h/b.tif": {"source": "download"}}
    rows = [
        {"key": "rec", "data": {"state": "ready", "bytes": 10, "last_used": 0, "files": placed}, "refs": []},
        {"key": "other", "data": {"state": "ready", "bytes": 10, "last_used": 0, "files": {"u": {"source": "x"}}}},
    ]
    rules = {"hold_s": 0, "now": 1e9, "in_round": set(), "kind": "raw", "staged": {"rec", "other"}}
    assert [row["key"] for row in plan_evictions(rows, quota_bytes=5, headroom_bytes=0, **rules)] == ["other"]


def test_evict_refuses_paths_outside_the_roots(tmp_path):
    inside, outside = tmp_path / "raw" / "rec", tmp_path / "elsewhere"
    inside.mkdir(parents=True)
    outside.mkdir()
    assert evict_path(inside, (tmp_path / "raw",)) and not inside.exists()
    assert not evict_path(outside, (tmp_path / "raw",)) and outside.exists()
    assert not evict_path(tmp_path / "raw" / ".." / "elsewhere", (tmp_path / "raw",)) and outside.exists()
    assert not evict_path(tmp_path / "raw", (tmp_path / "raw",)) and (tmp_path / "raw").exists()  # never a root


def test_evict_refuses_a_symlink_into_another_asset(tmp_path):
    other = tmp_path / "raw" / "other"
    other.mkdir(parents=True)
    (other / "f").write_text("x")
    (tmp_path / "raw" / "link").symlink_to(other)
    assert not evict_path(tmp_path / "raw" / "link", (tmp_path / "raw",)) and (other / "f").exists()


def test_a_failed_removal_raises_and_leaves_nothing_at_the_path(tmp_path, monkeypatch):
    artifact = tmp_path / "staged" / "lv" / "rec" / "art"
    artifact.mkdir(parents=True)
    (artifact / "stage.json").write_text("{}")

    def broken(path):
        raise OSError("device busy")

    monkeypatch.setattr(keeper.shutil, "rmtree", broken)
    with pytest.raises(OSError, match="device busy"):
        evict_path(artifact, (tmp_path / "staged",))
    assert not artifact.exists()  # moved aside: no scan finds a half-removed artifact to reuse
    [aside] = (tmp_path / "staged" / "lv" / "rec").glob(".building-evicted-art-*")
    assert (aside / "stage.json").is_file()


def test_a_row_without_last_used_counts_as_never_used():
    rows = [
        {"key": "a", "data": {"state": "ready", "bytes": 1, "scanned_at": 99.0}, "refs": []},
        {"key": "b", "data": {"state": "ready", "bytes": 1, "last_used": 99.0}, "refs": []},
    ]
    assert [row["key"] for row in free_assets(rows, hold_s=10, now=100, in_round=set(), kind="staged")] == ["a"]


def test_stale_builds():
    rows = [
        {"kind": "raw", "key": "r", "data": {"state": "ready", "job": "1"}},
        {"kind": "staged", "key": "s", "data": {"state": "staging", "job": "2"}},
        {"kind": "staged", "key": "t", "data": {"state": "staging", "job": "3"}},
    ]
    assert stale_builds(rows, finished=lambda job: job != "3") == [("staged", "s", "missing")]


def test_a_quarantined_asset_is_held_for_the_quarantine_then_free():
    now = 10_000.0
    held = {"state": "ready", "bytes": 40, "last_used": 1.0, "quarantined": True, "quarantined_at": now - 100}
    done = {"state": "ready", "bytes": 40, "last_used": 1.0, "quarantined": True, "quarantined_at": now - 5000}
    rows = [{"key": "q", "data": held, "refs": []}, {"key": "old", "data": done, "refs": []}]
    rules = {"hold_s": 3600, "now": now, "in_round": set(), "kind": "staged"}
    assert [r["key"] for r in free_assets(rows, **rules)] == ["q", "old"]  # no quarantine window
    assert [r["key"] for r in free_assets(rows, quarantine_s=1000, **rules)] == ["old"]
    picked = plan_evictions(rows, quota_bytes=10, headroom_bytes=0, quarantine_s=1000, **rules)
    assert [r["key"] for r in picked] == ["old"]
