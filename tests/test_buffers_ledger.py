"""The SQLite ledger: buffers, volumes, consumers, draws and frozen lists."""

import dataclasses
import gzip
import json
import sqlite3
import threading
import time

import pytest

from mia_buffers.ledger import WAIT_FRESH_S, Ledger
from mia_core.temporal import SLOT_WAIT_MAX
from tests.test_buffers_sampler import vol

INFO = {"name": "n", "host": "h", "pid": 1, "rank": 0, "split": "train", "mode": "local"}


def test_buffer_volume_roundtrip_and_upsert(tmp_path):
    led = Ledger(tmp_path / "l.sqlite")
    assert led.buffer("b") is None
    led.put_buffer("b", {"levels": [1, 2, 4]})
    led.put_volume("b", vol("a"))
    led.put_volume("b", vol("a", weight=0.5))
    assert led.buffer("b") == {"levels": [1, 2, 4]} and [v.weight for v in led.volumes("b")] == [0.5]
    assert led.volumes("b")[0] == vol("a", weight=0.5)
    assert led.volumes("other") == []


def test_volumes_are_parsed_once_per_write(tmp_path):
    led = Ledger(tmp_path / "l.sqlite")
    led.put_volume("b", vol("a"))
    statements: list[str] = []
    led._db.set_trace_callback(statements.append)
    first = led.volumes("b")
    second = led.volumes("b")
    assert first == second == [vol("a")] and first is not second  # a copy: a caller may replace entries

    def reads() -> int:  # the reads of `volumes` (a put reads the one row it replaces, not the list)
        return sum("SELECT data FROM volumes" in s and "ORDER BY id" in s for s in statements)

    assert reads() == 1  # the second read never hit SQLite
    led.put_volume("b", vol("c"))
    assert [v.id for v in led.volumes("b")] == ["a", "c"]
    led.set_volume_missing("b", "c", True, vol("c").path)
    assert [v.missing for v in led.volumes("b")] == [False, True]
    assert reads() == 3


def test_consumers_and_staleness(tmp_path):
    led = Ledger(tmp_path / "l.sqlite")
    led.put_buffer("b", {})
    cid = led.add_consumer("b", INFO)
    assert led.touch("b", cid) and not led.touch("b", "nope")
    seen = led.consumers("b", stale_s=300)
    assert seen[0]["stale"] is False and seen[0]["name"] == "n" and seen[0]["consumer_id"] == cid
    assert led.consumers("b", stale_s=-1)[0]["stale"] is True


def test_draws_are_sequential_under_threads(tmp_path):
    led = Ledger(tmp_path / "l.sqlite")
    led.put_buffer("b", {})
    cid = led.add_consumer("b", INFO)
    out: list[int] = []

    def work():
        for _ in range(20):
            out.extend(d["seq"] for d in led.record_draws("b", cid, [{"volume": "a"}, {"volume": "a"}]))

    threads = [threading.Thread(target=work) for _ in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert sorted(out) == list(range(1, 161)) and led.draws_per_volume("b") == {"a": 160}


def test_frozen_lists(tmp_path):
    led = Ledger(tmp_path / "l.sqlite")
    led.put_buffer("b", {})
    assert led.frozen("b", "val") == []
    led.extend_frozen("b", "val", [{"volume": "a", "seq": 0}, {"volume": "a", "seq": 1}])
    assert [d["seq"] for d in led.frozen("b", "val")] == [0, 1]


def test_assets_and_refs(tmp_path):
    """The registry: what exists on disk (by kind and key) and which buffers reference it."""
    led = Ledger(tmp_path / "l.sqlite")
    assert led.asset("staged", "/s/p256/u937") is None and led.assets("staged") == []
    led.put_asset("staged", "/s/p256/u937", {"record": "u937", "binding_hash": "b1"})
    led.put_asset("staged", "/s/p256/u937", {"record": "u937", "binding_hash": "b2"})  # upsert
    assert led.asset("staged", "/s/p256/u937") == {"record": "u937", "binding_hash": "b2"}
    for buffer in ("buf-1", "buf-1", "buf-2"):
        led.add_ref(buffer, "staged", "/s/p256/u937")
    led.add_ref("buf-2", "raw", "u937")  # a reference may precede the asset's own row
    assert led.refs("staged", "/s/p256/u937") == ["buf-1", "buf-2"] and led.refs("raw", "u937") == ["buf-2"]
    assert led.assets("staged") == [
        {"key": "/s/p256/u937", "data": {"record": "u937", "binding_hash": "b2"}, "refs": ["buf-1", "buf-2"]}
    ]
    assert led.assets("raw") == [{"key": "u937", "data": None, "refs": ["buf-2"]}]


def test_records_replace_per_ref_and_catalogs_list(tmp_path):
    led = Ledger(tmp_path / "l.sqlite")
    assert led.put_records("a" * 40, [("datasets/x.yaml", {"id": "x"}), ("datasets/y.yaml", {"id": "y"})]) == 2
    assert led.put_records("a" * 40, [("datasets/z.yaml", {"id": "z", "k": 1})]) == 1
    assert led.records("a" * 40) == [("datasets/z.yaml", {"id": "z", "k": 1})] and led.records("b" * 40) == []
    led.put_records("b" * 40, [])
    assert [c["ref"] for c in led.catalogs()] == ["b" * 40, "a" * 40] and led.latest_catalog() == "b" * 40
    assert led.catalogs()[1]["count"] == 1
    assert _count(tmp_path / "l.sqlite", "record_bodies") == 1  # x and y went with the rows that named them


def _count(path, table: str) -> int:
    with sqlite3.connect(path) as db:
        return db.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]


def test_a_record_body_is_stored_once_however_many_refs_hold_it(tmp_path):
    led = Ledger(tmp_path / "l.sqlite")
    same, was, now = {"id": "x", "k": 1}, {"id": "y", "k": 1}, {"id": "y", "k": 2}
    led.put_records("a" * 40, [("datasets/x.yaml", same), ("datasets/y.yaml", was)])
    led.put_records("b" * 40, [("datasets/x.yaml", same), ("datasets/y.yaml", now)])
    assert led.records("a" * 40) == [("datasets/x.yaml", same), ("datasets/y.yaml", was)]
    assert led.records("b" * 40) == [("datasets/x.yaml", same), ("datasets/y.yaml", now)]
    assert led.record("a" * 40, "y") == ("datasets/y.yaml", was) and led.record("b" * 40, "nope") is None
    assert _count(tmp_path / "l.sqlite", "records") == 4 and _count(tmp_path / "l.sqlite", "record_bodies") == 3


def test_dataset_rows_merge(tmp_path):
    led = Ledger(tmp_path / "l.sqlite")
    assert led.dataset("r") is None
    led.put_dataset("r", {"state": "in-progress", "data_stage": "matching", "issue": 7})
    row = led.put_dataset("r", {"data_stage": "review"})
    assert row["state"] == "in-progress" and row["data_stage"] == "review" and row["issue"] == 7 and row["id"] == "r"
    assert [d["id"] for d in led.datasets("in-progress")] == ["r"] and led.datasets("prepared") == []


def test_sync_datasets_keeps_in_progress_rows(tmp_path):
    led = Ledger(tmp_path / "l.sqlite")
    led.put_dataset("busy", {"state": "in-progress", "issue": 1})
    led.put_dataset("stuck", {"state": "stopped", "issue": 2})
    led.put_dataset("old", {"state": "prepared", "folder": "f-old"})
    out = led.sync_datasets({"new": {"folder": "f-new", "crops": 3}})
    assert out == {"prepared": 1, "demoted": 1, "revoked_kept": 0}
    assert led.dataset("old") is None and led.dataset("busy")["state"] == "in-progress"
    assert led.dataset("stuck")["state"] == "stopped" and led.dataset("new")["crops"] == 3


def test_sync_datasets_marks_prepared_only_what_no_later_round_left_open(tmp_path):
    """A folder with saved crops makes its record prepared unless a round after that save is open or stopped."""
    led = Ledger(tmp_path / "l.sqlite")
    for record, state, stage in (
        ("rerun", "in-progress", "matching"),
        ("review", "in-progress", "review"),
        ("stopped", "stopped", "failed"),
        ("unsaved", "stopped", "done"),  # its round ended done before the folder held a matching manifest
    ):
        led.put_dataset(record, {"state": state, "data_stage": stage, "reason": "why" if record == "unsaved" else None})
    folders = {record: {"state": "prepared", "folder": f"f-{record}", "crops": 4} for record in ("rerun", "review")}
    led.sync_datasets({**folders, "stopped": {"crops": 4}, "unsaved": {"crops": 4}, "found": {"crops": 4}})
    states = {row["id"]: (row["state"], row.get("crops")) for row in led.datasets()}
    assert states == {
        "rerun": ("in-progress", 4),
        "review": ("in-progress", 4),
        "stopped": ("stopped", 4),
        "unsaved": ("prepared", 4),
        "found": ("prepared", 4),
    }
    assert led.dataset("unsaved")["reason"] is None


def test_put_volume_with_refs_is_atomic(tmp_path):
    led = Ledger(tmp_path / "l.sqlite")
    led.put_buffer("b", {})
    led.put_volume("b", vol("a"), refs=[("staged", "art1"), ("raw", "rec")])
    assert led.refs("staged", "art1") == ["b"] and led.refs("raw", "rec") == ["b"]
    with pytest.raises((sqlite3.InterfaceError, sqlite3.ProgrammingError)):
        led.put_volume("b", vol("c"), refs=[("staged", object())])  # unbindable on purpose
    assert [v.id for v in led.volumes("b")] == ["a"]


def test_a_volume_moved_to_another_artifact_takes_the_stale_staged_ref_with_it(tmp_path):
    led = Ledger(tmp_path / "l.sqlite")
    led.put_buffer("b", {})
    led.put_volume("b", dataclasses.replace(vol("rec/a"), artifact="art1"), refs=[("staged", "art1"), ("raw", "rec")])
    led.put_volume("b", dataclasses.replace(vol("rec/b"), artifact="art1"), refs=[("staged", "art1")])
    led.put_volume("b", dataclasses.replace(vol("rec/a"), artifact="art2"), refs=[("staged", "art2"), ("raw", "rec")])
    assert led.refs("staged", "art1") == ["b"]  # rec/b still lives in art1
    led.put_volume("b", dataclasses.replace(vol("rec/b"), artifact="art2"), refs=[("staged", "art2")])
    assert led.refs("staged", "art1") == [] and led.refs("staged", "art2") == ["b"] and led.refs("raw", "rec") == ["b"]
    led.put_volume("b", dataclasses.replace(vol("rec/b"), artifact="art2", weight=0.5), refs=[("staged", "art2")])
    assert led.refs("staged", "art2") == ["b"]  # the same artifact again: nothing dropped


def test_a_volume_re_registered_with_other_candidates_clears_the_frozen_lists_in_the_same_write(tmp_path):
    """The frozen rows index the candidates of the volume they were drawn from: a re-put that changes them (a
    rebuild under another artifact, another sample list) removes every split's rows as part of the volume write,
    so no stop between the two can leave the new volume with the old rows, and a same-candidates re-put keeps them."""
    led = Ledger(tmp_path / "l.sqlite")
    led.put_buffer("b", {})
    planned = dataclasses.replace(vol("a"), artifact="art1", samples={"val": ({"plane": 0},)})
    assert led.put_volume("b", planned) == 0
    led.extend_frozen("b", "val", [{"volume": "a", "candidate": 0, "seq": 0}])
    led.extend_frozen("b", "test", [{"volume": "a", "candidate": 0, "seq": 0}])
    assert led.put_volume("b", dataclasses.replace(planned, weight=0.5)) == 0 and len(led.frozen("b", "val")) == 1
    assert led.put_volume("b", dataclasses.replace(planned, artifact="art2")) == 2
    assert led.frozen("b", "val") == [] and led.frozen("b", "test") == []
    led.extend_frozen("b", "val", [{"volume": "a", "candidate": 0, "seq": 0}])
    assert led.put_volume("b", dataclasses.replace(planned, artifact="art2", samples={"val": ({"plane": 1},)})) == 1


def test_an_artifact_built_again_with_other_crops_has_them_in_every_buffer_that_holds_it(tmp_path):
    """An artifact has one list of candidates: a pyramid staged again under its id may hold other crops (its draws
    end at the job's byte cap). When one buffer registers the second build, every buffer that holds the artifact
    has the new candidates and none keeps a frozen row of the old ones, so no draw names a crop that is not staged."""
    led = Ledger(tmp_path / "l.sqlite")
    first = dataclasses.replace(vol("rec/a"), artifact="art1", samples={"val": ({"plane": 0}, {"plane": 1})})
    for buffer in ("b1", "b2", "b3"):
        led.put_buffer(buffer, {})
    led.put_volume("b1", first)
    led.put_volume("b2", dataclasses.replace(first, weight=0.5))
    led.put_volume("b3", dataclasses.replace(first, artifact="art0"))  # the same record under another recipe
    for buffer in ("b1", "b2", "b3"):
        led.extend_frozen(buffer, "val", [{"volume": "rec/a", "candidate": 1, "seq": 0}])
    assert led.volumes("b2")[0].samples == first.samples  # read, so kept: the write below must replace it
    second = dataclasses.replace(first, samples={"val": ({"plane": 7},)})
    assert led.put_volume("b1", second) == 1
    for buffer in ("b1", "b2"):
        assert led.volumes(buffer)[0].samples == {"val": ({"plane": 7},)} and led.frozen(buffer, "val") == []
    assert led.volumes("b2")[0].weight == 0.25  # half the candidates: half the weight it had
    assert led.volumes("b3")[0].samples == first.samples and len(led.frozen("b3", "val")) == 1
    led.extend_frozen("b2", "val", [{"volume": "rec/a", "candidate": 0, "seq": 0}])
    assert led.put_volume("b1", second) == 0 and len(led.frozen("b2", "val")) == 1  # the same crops: nothing moves


def test_backup_is_a_consistent_copy(tmp_path):
    led = Ledger(tmp_path / "l.sqlite")
    led.put_buffer("b", {"x": 1})
    led.backup(tmp_path / "bk" / "copy.sqlite")
    assert Ledger(tmp_path / "bk" / "copy.sqlite").buffer("b") == {"x": 1}
    assert not (tmp_path / "bk" / "copy.tmp").exists()


def test_backup_does_not_take_the_service_lock(tmp_path):
    """The copy goes to a shared disk; a request must not wait for it, nor the copy for a request."""
    led = Ledger(tmp_path / "l.sqlite")
    led.put_buffer("b", {"x": 1})
    copier = threading.Thread(target=led.backup, args=(tmp_path / "copy.sqlite",), daemon=True)
    with led._lock:
        copier.start()
        copier.join(timeout=30)
        assert not copier.is_alive()
    assert Ledger(tmp_path / "copy.sqlite").buffer("b") == {"x": 1}


def test_put_asset_merges_and_filters(tmp_path):
    ledger = Ledger(tmp_path / "l.sqlite")
    ledger.put_asset("raw", "rec", {"state": "waiting-drop", "job": "1", "path": "/netfs/lab/raw/rec"})
    merged = ledger.put_asset("raw", "rec", {"bytes": 10, "scanned_at": 5.0})
    assert merged["state"] == "waiting-drop" and merged["job"] == "1" and merged["bytes"] == 10
    ledger.put_asset("staged", "art1", {"state": "ready", "record": "rec", "bytes": 100})
    ledger.put_asset("staged", "art2", {"state": "evicted", "record": "rec", "bytes": 0})
    ledger.add_ref("b", "staged", "ref-only")
    assert [a["key"] for a in ledger.assets("staged", state="ready")] == ["art1"]
    assert [a["key"] for a in ledger.assets("staged", record="rec")] == ["art1", "art2"]
    assert [a["key"] for a in ledger.assets("staged")] == ["art1", "art2", "ref-only"]
    assert ledger.asset_bytes("staged") == 100 and ledger.asset_bytes("raw") == 10


def test_an_asset_list_reads_its_references_in_one_query(tmp_path):
    ledger = Ledger(tmp_path / "l.sqlite")

    def queries(count: int) -> int:
        """How many statements `assets("raw")` runs once `count` assets each have a reference."""
        for index in range(count):
            ledger.put_asset("raw", f"rec-{index:03d}", {"state": "ready"})
            ledger.add_ref("b2", "raw", f"rec-{index:03d}")
            ledger.add_ref("b1", "raw", f"rec-{index:03d}")
        ledger.add_ref("b1", "staged", "rec-000")  # another kind's reference is not this list's
        seen: list[str] = []
        ledger._db.set_trace_callback(seen.append)
        try:
            listed = ledger.assets("raw")
        finally:
            ledger._db.set_trace_callback(None)
        assert [row["key"] for row in listed] == [f"rec-{index:03d}" for index in range(count)]
        assert all(row["refs"] == ["b1", "b2"] for row in listed)
        return len(seen)

    assert queries(3) == queries(40) == 2  # the rows, then every reference of the kind


def test_sync_assets_marks_missing_but_keeps_building_rows(tmp_path):
    ledger = Ledger(tmp_path / "l.sqlite")
    ledger.put_asset("staged", "gone", {"state": "ready", "bytes": 5})
    ledger.put_asset("staged", "building", {"state": "staging", "job": "7"})
    ledger.put_asset("staged", "back", {"state": "missing"})
    ledger.put_asset("raw", "rec", {"state": "ready"})
    found = {
        ("staged", "back"): {"path": "/netfs/lab/s/p/rec/back", "bytes": 3, "scanned_at": 9.0},
        ("staged", "new"): {"path": "/netfs/lab/s/p/rec/new", "bytes": 4, "scanned_at": 9.0, "record": "rec"},
    }
    counts = ledger.sync_assets(found, older_than=time.time() + 1, kinds=("staged",))
    by_key = {a["key"]: a["data"] for a in ledger.assets("staged")}
    assert by_key["gone"]["state"] == "missing" and by_key["building"]["state"] == "staging"
    assert by_key["back"]["state"] == "ready" and by_key["new"]["state"] == "ready" and by_key["new"]["record"] == "rec"
    assert counts == {"scanned": 2, "new": 1, "missing": 1, "dropped": 0}
    assert by_key["new"]["last_used"] == 9.0  # first seen: used then
    assert by_key["back"]["last_used"] == 9.0  # known, but without last_used (from before it): as first seen
    ledger.sync_assets({("staged", "new"): {"bytes": 4, "scanned_at": 99.0}}, older_than=time.time() + 1, kinds=())
    assert ledger.asset("staged", "new")["last_used"] == 9.0  # a later scan is not a use
    assert ledger.asset("raw", "rec")["state"] == "ready"  # a kind not scanned is never demoted
    # a row written after the scan started is left alone
    ledger.put_asset("staged", "late", {"state": "ready"})
    ledger.sync_assets({}, older_than=time.time() - 60)
    assert {a["key"]: a["data"]["state"] for a in ledger.assets("staged")}["late"] == "ready"


def test_sync_assets_readies_stateless_and_evicted_rows_and_skips_rows_written_during_the_scan(tmp_path):
    ledger = Ledger(tmp_path / "l.sqlite")
    ledger.put_asset("staged", "old", {"binding_hash": "b", "bytes": 1})  # a milestone-B row: no state
    ledger.put_asset("staged", "evicted", {"state": "evicted", "bytes": 0})
    started = time.time() + 1
    found = {("staged", key): {"bytes": 7, "scanned_at": 9.0} for key in ("old", "evicted")}
    assert ledger.sync_assets(found, older_than=started) == {"scanned": 2, "new": 0, "missing": 0, "dropped": 0}
    assert ledger.asset("staged", "old") == {
        "binding_hash": "b",
        "bytes": 7,
        "scanned_at": 9.0,
        "state": "ready",
        "last_used": 9.0,  # a pre-C row is not evictable at once: the hold rule counts from its first scan
    }
    assert ledger.asset("staged", "evicted")["state"] == "ready"
    # evicted by a worker after the scan saw the directory: the scan's row is not merged back
    ledger.put_asset("staged", "evicted", {"state": "evicted", "bytes": 0})
    ledger.sync_assets({("staged", "evicted"): {"bytes": 7, "scanned_at": 10.0}}, older_than=time.time() - 60)
    assert ledger.asset("staged", "evicted") == {"state": "evicted", "bytes": 0, "scanned_at": 9.0, "last_used": 9.0}


def test_staged_last_used_comes_from_draws(tmp_path):
    ledger = Ledger(tmp_path / "l.sqlite")
    ledger.put_buffer("b", {})
    ledger.put_volume("b", dataclasses.replace(vol("a"), artifact="art1"))
    ledger.put_volume("b", vol("plain"))  # no artifact: never in the map
    ledger.put_asset("staged", "art1", {"state": "ready", "last_used": 1.0})
    assert ledger.staged_last_used() == {}
    before = time.time()
    ledger.record_draws("b", "c", [{"volume": "a"}, {"volume": "plain"}])
    after = time.time()
    used = ledger.staged_last_used()
    assert list(used) == ["art1"] and before <= used["art1"] <= after
    ledger.sync_assets({("staged", "art1"): {"bytes": 1, "scanned_at": after}})
    assert ledger.asset("staged", "art1")["last_used"] == used["art1"]
    ledger.put_asset("staged", "art1", {"last_used": after + 100})  # newer than every draw: kept
    ledger.sync_assets({("staged", "art1"): {"bytes": 1, "scanned_at": after}})
    assert ledger.asset("staged", "art1")["last_used"] == after + 100


def test_a_start_leaves_the_board_row_of_a_dataset_under_rebuild(tmp_path):
    """A version keeps the volume of a dataset whose pyramid went missing while the round stages it again, so a
    volume in the ledger never says its dataset is servable: opening the ledger changes no board row."""
    path = tmp_path / "l.sqlite"
    ledger = Ledger(path)
    ledger.put_volume("b1", vol("rec/a"))
    ledger.set_volume_missing("b1", "rec/a", True, "/staged/rec/a")
    row = ledger.put_buffer_dataset("b1", "rec", "waiting-lock", "another round holds the record", at=100.0)
    ledger.close()
    assert Ledger(path).buffer_datasets("b1") == [row]


def test_a_board_write_with_no_reason_keeps_the_rows_words_while_its_status_holds(tmp_path):
    """A round's rows hold no text, so its write of the whole board names statuses only: a row that has the
    status keeps its reason, its job and its host, a row that has another loses them, and a new row is written
    bare."""
    ledger = Ledger(tmp_path / "l.sqlite")
    ledger.put_buffer_dataset("b1", "rec", "failed", "stage failed: boom", job="j1", at=1.0, host="a.example.org")
    kept = ledger.put_buffer_dataset("b1", "rec", "failed", None, at=2.0)
    assert (kept["reason"], kept["job"], kept["updated_at"]) == ("stage failed: boom", "j1", 2.0)
    assert kept["host"] == "a.example.org"
    moved = ledger.put_buffer_dataset("b1", "rec", "servable", None, at=3.0)
    assert (moved["status"], moved["reason"], moved["job"], moved["host"]) == ("servable", "", None, "")
    new = ledger.put_buffer_dataset("b1", "other", "pending", None, at=3.0)
    assert (new["reason"], new["job"]) == ("", None)
    # a write that names a reason is the row's own: it replaces what was there
    own = ledger.put_buffer_dataset("b1", "rec", "servable", "", job="j2", at=4.0)
    assert (own["reason"], own["job"]) == ("", "j2")


def test_status_board_and_events(tmp_path):
    ledger = Ledger(tmp_path / "l.sqlite")
    ledger.put_buffer_dataset("b1", "rec", "staging", job="j1")
    row = ledger.put_buffer_dataset("b1", "rec", "servable")
    assert row["status"] == "servable" and row["job"] is None and ledger.buffer_datasets("b1")[0]["record"] == "rec"
    # board writes are not delivered in order: one decided before the row on the board changes nothing
    late = ledger.put_buffer_dataset("b1", "rec", "staging", at=row["updated_at"] - 1)
    assert late == row and ledger.buffer_datasets("b1") == [row]
    assert ledger.put_buffer_dataset("b1", "rec", "staging", at=row["updated_at"])["status"] == "staging"
    assert ledger.put_buffer_dataset("b1", "rec", "servable")["status"] == "servable"  # no time given: now
    assert ledger.buffer_datasets("b2") == [] and ledger.latest_event("b1") is None
    first = ledger.add_event("b1", "planning", issue=2, event_id="e1", detail="")
    ledger.add_event("b1", "serving", issue=2, event_id=None, detail="2 of 2")
    assert first["seq"] == 1 and ledger.latest_event("b1")["kind"] == "serving" and len(ledger.events("b1")) == 2
    assert ledger.add_event("b2", "planning", issue=None, event_id=None, detail="")["seq"] == 1  # per buffer


def test_retire_drops_only_this_buffers_refs(tmp_path):
    ledger = Ledger(tmp_path / "l.sqlite")
    ledger.put_buffer("b1", {})
    ledger.put_buffer("b2", {})
    ledger.put_volume("b1", vol("a"), refs=[("staged", "artA"), ("raw", "rec")])
    ledger.put_volume("b2", vol("b"), refs=[("staged", "artB"), ("raw", "rec")])
    cid = ledger.add_consumer("b1", INFO)
    ledger.record_draws("b1", cid, [{"volume": "a"}, {"volume": "a"}])
    ledger.record_draws("b2", cid, [{"volume": "b"}])
    out = ledger.retire("b1", tmp_path / "archive")
    assert out["refs"] == 2 and out["draws"] == 2 and (tmp_path / "archive" / "b1.draws.jsonl.gz").is_file()
    assert ledger.refs("staged", "artA") == [] and ledger.refs("raw", "rec") == ["b2"]
    assert ledger.max_seq("b1") == 0 and len(ledger.volumes("b1")) == 1  # volumes stay for the page
    assert ledger.max_seq("b2") == 1 and ledger.buffer("b1") == {}
    with gzip.open(tmp_path / "archive" / "b1.draws.jsonl.gz", "rt") as fh:
        lines = [json.loads(line) for line in fh]
    assert [line["seq"] for line in lines] == [1, 2] and set(lines[0]) == {"seq", "consumer", "ts", "descriptor"}
    assert lines[0]["consumer"] == cid and lines[0]["descriptor"]["volume"] == "a"
    again = ledger.retire("b1", tmp_path / "archive")  # a retried retire keeps the archive it wrote
    assert again["refs"] == 0 and again["draws"] == 0
    with gzip.open(tmp_path / "archive" / "b1.draws.jsonl.gz", "rt") as fh:
        assert len(fh.readlines()) == 2
    ledger.record_draws("b1", cid, [{"volume": "a"}])
    ledger.retire("b1", tmp_path / "archive")  # a later retire appends, never overwrites
    with gzip.open(tmp_path / "archive" / "b1.draws.jsonl.gz", "rt") as fh:
        assert len(fh.readlines()) == 3
    kept = ledger.retire("b2", None)  # a dev service keeps the draws
    assert kept == {"refs": 2, "draws": 0, "archive": None} and ledger.max_seq("b2") == 1


def test_buffers_summary_and_missing_flag(tmp_path):
    ledger = Ledger(tmp_path / "l.sqlite")
    ledger.put_buffer("b1", {"spec_name": "s"})
    ledger.put_buffer("b2", {})
    ledger.put_volume("b1", vol("a"))
    ledger.put_volume("b1", vol("c"))
    ledger.set_volume_missing("b1", "c", True, "/elsewhere")  # a stat of an old path changes nothing
    assert not ledger.volumes("b1")[1].missing
    ledger.set_volume_missing("b1", "c", True, "/staged/c")
    assert [volume.missing for volume in ledger.volumes("b1")] == [False, True]
    ledger.add_event("b1", "serving", issue=1, event_id=None, detail="")
    cid = ledger.add_consumer("b1", INFO)
    ledger.record_draws("b1", cid, [{"volume": "a"}, {"volume": "a"}])
    with ledger._lock:  # one draw from yesterday
        ledger._db.execute("UPDATE draws SET ts = ts - 86400 WHERE seq = 1")
    one, two = ledger.buffers()
    assert one["id"] == "b1" and one["config"] == {"spec_name": "s"} and one["latest_event"]["kind"] == "serving"
    assert one["volumes"] == 2 and one["missing"] == 1 and one["servable"] == {"train": 1}
    assert one["draws_today"] == 1 and one["consumers_seen"] is not None
    assert two == {
        "id": "b2",
        "config": {},
        "latest_event": None,
        "volumes": 0,
        "missing": 0,
        "servable": {},
        "consumers_seen": None,
        "draws_today": 0,
    }
    ledger.set_volume_missing("b1", "c", False, "/staged/c")
    assert ledger.buffers()[0]["servable"] == {"train": 2}
    ledger.add_event("b0", "plan-review", issue=3, event_id=None, detail="")  # planned, never sourced: no config yet
    ledger.add_event("b1", "stopped", issue=1, event_id=None, detail="")  # a configured buffer is listed once
    planned, *rest = ledger.buffers()
    assert [row["id"] for row in rest] == ["b1", "b2"]
    assert planned["id"] == "b0" and planned["config"] is None and planned["latest_event"]["kind"] == "plan-review"
    assert (planned["volumes"], planned["draws_today"], planned["servable"]) == (0, 0, {})


def test_retire_keeps_a_draw_recorded_while_the_archive_is_written(tmp_path, monkeypatch):
    """The archive is read outside the lock: a draw recorded meanwhile has a newer seq and stays in the table."""
    ledger = Ledger(tmp_path / "l.sqlite")
    ledger.put_buffer("b1", {})
    cid = ledger.add_consumer("b1", INFO)
    ledger.record_draws("b1", cid, [{"volume": "a"}, {"volume": "a"}])
    archive_draws = ledger._archive_draws

    def draw_meanwhile(buffer, archive, last):
        archive_draws(buffer, archive, last)
        ledger.record_draws("b1", cid, [{"volume": "late"}])  # would deadlock if the archive held the lock

    monkeypatch.setattr(ledger, "_archive_draws", draw_meanwhile)
    out = ledger.retire("b1", tmp_path / "archive")
    assert out["draws"] == 2 and ledger.max_seq("b1") == 3
    with gzip.open(tmp_path / "archive" / "b1.draws.jsonl.gz", "rt") as fh:
        assert [json.loads(line)["seq"] for line in fh] == [1, 2]


def test_usage_counts_empty_answers_and_merges_live_draws(tmp_path):
    led = Ledger(tmp_path / "l.sqlite")
    day = time.strftime("%Y-%m-%d", time.gmtime())
    led.count_empty("b", day)
    led.count_empty("b", day)
    led.count_empty("b", "2026-01-01")
    led.count_empty("other", day)
    assert led.usage("b") == [
        {"day": "2026-01-01", "draws": 0, "consumers": 0, "empty": 1},
        {"day": day, "draws": 0, "consumers": 0, "empty": 2},
    ]
    led.record_draws("b", "c1", [{"volume": "a"}, {"volume": "a"}])
    led.record_draws("b", "c2", [{"volume": "a"}])
    assert led.usage("b")[1] == {"day": day, "draws": 3, "consumers": 2, "empty": 2}
    assert led.last_hour("b") == {"draws": 3, "requests": 2}  # two requests, three crops
    assert led.last_hour("other") == {"draws": 0, "requests": 0}
    assert led.retire("b", tmp_path / "archive")["draws"] == 3
    assert led.usage("b")[1] == {"day": day, "draws": 3, "consumers": 2, "empty": 2}  # materialised, empty kept
    led.record_draws("b", "c3", [{"volume": "a"}])  # a draw after the retire adds to the materialised day
    assert led.usage("b")[1] == {"day": day, "draws": 4, "consumers": 2, "empty": 2}


def test_kv(tmp_path):
    led = Ledger(tmp_path / "l.sqlite")
    assert led.kv("keeper") is None
    led.put_kv("keeper", {"a": 1})
    led.put_kv("keeper", {"b": 2})
    assert led.kv("keeper") == {"b": 2}


def test_sync_assets_drops_a_raw_row_with_nothing_cached_that_the_scan_skipped(tmp_path):
    """The scan skips an empty raw directory; its row (registered by an earlier scan) goes rather than turning
    `missing`. A row with content is still marked missing."""
    ledger = Ledger(tmp_path / "l.sqlite")
    ledger.put_asset("raw", "phantom", {"state": "ready", "bytes": 0, "files": {}})
    ledger.put_asset("raw", "wiped", {"state": "ready", "bytes": 12, "files": {}})
    counts = ledger.sync_assets({}, older_than=time.time() + 1, kinds=("raw",))
    by_key = {a["key"]: a["data"] for a in ledger.assets("raw")}
    assert "phantom" not in by_key and by_key["wiped"]["state"] == "missing"
    assert counts == {"scanned": 0, "new": 0, "missing": 1, "dropped": 1}


def test_sync_assets_readies_a_raw_row_left_partial_or_fetching(tmp_path):
    """A raw cache has no state but at rest: a row at `partial` or `fetching`, which no job completes, is `ready`
    once the scan finds its directory, so the keeper may evict it. A staged row at `partial` is a failed build
    and stays one."""
    ledger = Ledger(tmp_path / "l.sqlite")
    ledger.put_asset("raw", "half", {"state": "partial", "bytes": 3, "scanned_at": 1.0, "last_used": 1.0})
    ledger.put_asset("raw", "busy", {"state": "fetching", "bytes": 3, "job": "1", "last_used": 1.0})
    ledger.put_asset("staged", "failed", {"state": "partial", "bytes": 3})
    found = {
        ("raw", "half"): {"bytes": 10, "scanned_at": 9.0},  # a stage with no report wrote 7 more bytes
        ("raw", "busy"): {"bytes": 3, "scanned_at": 9.0},
        ("staged", "failed"): {"bytes": 3, "scanned_at": 9.0},
    }
    ledger.sync_assets(found, older_than=time.time() + 1)
    half = ledger.asset("raw", "half")
    assert half["state"] == "ready" and half["bytes"] == 10 and half["last_used"] == 1.0
    busy = ledger.asset("raw", "busy")
    assert busy["state"] == "ready" and busy["job"] is None  # the job that held it is long gone
    assert ledger.asset("staged", "failed")["state"] == "partial"
    ledger.put_asset("raw", "gone", {"state": "fetching", "bytes": 3, "job": "1"})
    ledger.sync_assets({}, older_than=time.time() + 1, kinds=("raw",))
    assert ledger.asset("raw", "gone")["state"] == "missing"  # not on disk: no job holds a raw row


# --- assessments, budgets, revoked rows, quarantined volumes ------------------------


def test_assessments_are_append_only_and_filterable(tmp_path):
    from mia_core.judge.policy import new_assessment

    led = Ledger(tmp_path / "l.sqlite")
    first = new_assessment(
        gate="crops", subject_kind="crop_set", subject_ref="i7-e11:s", verdict="approve", by="human:a", at=10.0
    )
    second = new_assessment(
        gate="staged", subject_kind="artifact", subject_ref="art1", verdict="reject", by="human:b", at=20.0
    )
    assert led.put_assessment(first) == first and led.put_assessment({**first, "verdict": "reject"}) == first
    led.put_assessment(second)
    assert [row["id"] for row in led.assessments()] == [second["id"], first["id"]]  # newest first
    assert led.assessments(subject_kind="artifact", subject_ref="art1") == [second]
    assert led.assessments(gate="crops") == [first] and led.assessment("nope") is None
    assert led.assessments(limit=1) == [second]


def test_reserve_enforces_the_caps_atomically_and_settles_once(tmp_path):
    led = Ledger(tmp_path / "l.sqlite")
    caps = {"max_usd": 10, "max_fetch_bytes": 100, "max_jobs": 3, "max_concurrent_jobs": 2, "max_days": 14}
    root = "o/buffers#7"
    first = led.reserve(root, "job-1", "match", 6.0, caps, now=1000.0)
    assert first["ok"] and first["usage"]["reserved_usd"] == 6.0 and first["usage"]["running"] == 1
    assert led.reserve(root, "job-1", "match", 6.0, caps, now=1001.0)["usage"]["reserved_usd"] == 6.0  # a retry
    over = led.reserve(root, "job-2", "match", 5.0, caps, now=1002.0)
    assert not over["ok"]
    assert over["reason"] == "root o/buffers#7: usd 6.00 reserved or spent + 5.00 would exceed max_usd 10"
    assert led.reserve(root, "job-2", "stage", 0.0, caps, now=1002.0)["ok"]  # jobs: 2 running of 2
    busy = led.reserve(root, "job-3", "stage", 0.0, caps, now=1003.0)
    assert busy["reason"] == "root o/buffers#7: 2 jobs running, max_concurrent_jobs 2"
    settled = led.settle(root, "job-1", usd=2.5)
    assert (settled["reserved_usd"], settled["spent_usd"], settled["running"], settled["jobs"]) == (0.0, 2.5, 1, 2)
    assert led.settle(root, "job-1", usd=2.5) == settled  # settling twice changes nothing
    assert led.settle(root, "never", fetched_bytes=5) == settled  # an unknown reservation: a no-op
    assert led.reserve(root, "job-3", "stage", 0.0, caps, now=1004.0)["ok"]
    assert led.settle(root, "job-2", fetched_bytes=60)["fetched_bytes"] == 60
    launched = led.reserve(root, "job-4", "fetch", 0.0, caps, now=1005.0)
    assert launched["reason"] == "root o/buffers#7: 3 jobs launched, max_jobs 3"
    assert led.settle(root, "job-3", usd=None)["spent_usd"] == 2.5  # a job reserved at 0 without a cost: nothing added
    assert led.settle(root, "job-3", fetched_bytes=50) == led.budget(root)  # closed already: a no-op
    roomy = {**caps, "max_jobs": 99}
    assert led.reserve(root, "job-5", "fetch", 0.0, roomy, now=1006.0)["ok"]
    assert led.settle(root, "job-5", fetched_bytes=50)["fetched_bytes"] == 110
    bytes_over = led.reserve(root, "job-6", "fetch", 0.0, roomy, now=1007.0)
    assert bytes_over["reason"] == "root o/buffers#7: 110 bytes fetched, over max_fetch_bytes 100"
    old = led.reserve(root, "job-9", "stage", 0.0, {**roomy, "max_fetch_bytes": 1e9}, now=1000.0 + 15 * 86400)
    assert old["ok"] and old["usage"]["epochs"] == 2 and old["usage"]["jobs"] == 1  # idle past max_days: a fresh epoch
    assert led.budget("nobody") is None and [row["root"] for row in led.budgets()] == [root]


def test_sync_datasets_never_touches_a_revoked_row(tmp_path):
    led = Ledger(tmp_path / "l.sqlite")
    led.put_dataset("bad", {"state": "revoked", "revoked_by": "human:a"})
    out = led.sync_datasets({"bad": {"folder": "f-bad"}, "good": {"folder": "f-good"}})
    assert out == {"prepared": 1, "demoted": 0, "revoked_kept": 1}
    assert led.dataset("bad")["state"] == "revoked" and "folder" not in led.dataset("bad")
    assert led.dataset("good")["state"] == "prepared"


def test_delete_volume_drops_its_frozen_rows_and_an_orphaned_ref(tmp_path):
    led = Ledger(tmp_path / "l.sqlite")
    led.put_buffer("b", {})
    led.put_volume("b", dataclasses.replace(vol("rec/a"), artifact="art1"), refs=[("staged", "art1"), ("raw", "rec")])
    led.put_volume("b", dataclasses.replace(vol("rec/b"), artifact="art1"), refs=[("staged", "art1")])
    led.extend_frozen("b", "val", [{"volume": "rec/a", "seq": 0}, {"volume": "rec/b", "seq": 1}])
    led.extend_frozen("b", "test", [{"volume": "rec/b", "seq": 0}, {"volume": "rec/a", "seq": 1}])
    assert led.delete_volume("b", "rec/a") and not led.delete_volume("b", "rec/a")
    assert [v.id for v in led.volumes("b")] == ["rec/b"]
    assert led.frozen("b", "val") == [{"volume": "rec/b", "seq": 0}]  # the list closed up: its index and seq moved
    assert led.frozen("b", "test") == [{"volume": "rec/b", "seq": 0}]
    led.extend_frozen("b", "val", [{"volume": "rec/b", "seq": 1}])  # appends at the count: no hole, no collision
    assert [d["seq"] for d in led.frozen("b", "val")] == [0, 1]
    assert led.refs("staged", "art1") == ["b"]  # rec/b still lives in art1
    assert led.delete_volume("b", "rec/b") and led.refs("staged", "art1") == []
    assert led.volume_rows("b") == []


def test_quarantined_volumes_are_those_whose_artifact_is_quarantined(tmp_path):
    led = Ledger(tmp_path / "l.sqlite")
    led.put_volume("b", dataclasses.replace(vol("rec/a"), artifact="art1"))
    led.put_volume("b", dataclasses.replace(vol("rec/b"), artifact="art2"))
    led.put_asset("staged", "art1", {"quarantined": True, "quarantined_at": 1.0})
    assert led.quarantined_volumes("b") == ["rec/a"]
    assert led.volume_rows("b")[0] == {"id": "rec/a", "artifact": "art1", "record": "rec", "missing": False}


def test_an_unknown_cost_keeps_the_reservation_as_spent(tmp_path):
    led = Ledger(tmp_path / "l.sqlite")
    caps = {"max_usd": 10}
    assert led.reserve("r", "job-1", "match", 5.0, caps, now=1.0)["ok"]
    settled = led.settle("r", "job-1", usd=None)  # the report was unreadable: the reservation is what it cost
    assert (settled["reserved_usd"], settled["spent_usd"]) == (0.0, 5.0)
    assert led.reserve("r", "job-2", "match", 5.0, caps, now=2.0)["ok"]
    assert not led.reserve("r", "job-3", "match", 1.0, caps, now=3.0)["ok"]  # 5 spent + 5 reserved: full


def test_a_concurrency_refusal_asks_the_caller_to_wait(tmp_path):
    led = Ledger(tmp_path / "l.sqlite")
    caps = {"max_concurrent_jobs": 1, "max_jobs": 1}
    assert led.reserve("r", "job-1", "stage", 0.0, caps, now=1.0)["ok"]
    busy = led.reserve("r", "job-2", "stage", 0.0, caps, now=2.0)
    assert not busy["ok"] and busy["wait"] is True and "max_concurrent_jobs" in busy["reason"]
    led.settle("r", "job-1")
    full = led.reserve("r", "job-2", "stage", 0.0, caps, now=3.0)
    assert not full["ok"] and full["wait"] is False and "max_jobs" in full["reason"]


def test_a_job_refused_a_slot_is_noted_as_waiting_until_it_gets_one(tmp_path):
    """The repair agent reads the note: a round that waits for a slot has no job and no activity to show."""
    led = Ledger(tmp_path / "l.sqlite")
    caps = {"max_concurrent_jobs": 1, "max_jobs": 2}
    assert led.reserve("r", "job-1", "match", 0.0, caps, now=1.0)["usage"]["waiting"] == {}
    led.reserve("r", "job-2", "match", 0.0, caps, now=2.0)
    led.reserve("r", "job-3", "match", 0.0, caps, now=3.0)
    assert led.budget("r")["waiting"] == {"job-2": 2.0, "job-3": 3.0}
    led.reserve("r", "job-2", "match", 0.0, caps, now=9.0)  # it asks again, and is refused again
    assert led.budget("r")["waiting"] == {"job-2": 9.0, "job-3": 3.0}
    led.settle("r", "job-1")
    assert led.reserve("r", "job-2", "match", 0.0, caps, now=10.0)["ok"]
    assert led.budget("r")["waiting"] == {"job-3": 3.0}
    led.settle("r", "job-2")
    assert not led.reserve("r", "job-3", "match", 0.0, caps, now=11.0)["wait"]  # max_jobs: the round ends, no wait
    assert led.budget("r")["waiting"] == {}


def test_a_first_reservation_refused_for_the_disk_is_noted_as_waiting(tmp_path):
    """Spec share-layout §5.4: the wait is the ledger's, so the repair agent reads a wait and never a hung round."""
    led = Ledger(tmp_path / "l.sqlite")
    short = "work_root has 1 B free"
    answer = led.reserve("r", "job-1", "crop", 0.0, {}, now=5.0, hosts=["files.example.org"], short=short)
    assert (answer["ok"], answer["wait"], answer["host"], answer["hosts"]) == (False, True, "", [])
    assert answer["reason"] == short
    row = led.budget("r")
    assert row["waiting"] == {"job-1": 5.0} and row["open"] == {} and led.slots_held() == {}
    assert led.host_waits("files.example.org", 5.0) == []  # it waits for the disk, not for the host
    assert led.reserve("r", "job-1", "crop", 0.0, {}, now=6.0, hosts=["files.example.org"])["ok"]
    assert led.budget("r")["waiting"] == {}


def test_a_reservation_already_given_answers_ok_while_the_share_is_short(tmp_path):
    led = Ledger(tmp_path / "l.sqlite")
    caps = {"max_jobs": 1}
    assert led.reserve("r", "job-1", "crop", 0.0, caps, now=1.0, hosts=["files.example.org"])["ok"]
    again = led.reserve("r", "job-1", "crop", 0.0, caps, now=2.0, hosts=["files.example.org"], short="short")
    assert again["ok"] and again["hosts"] == ["files.example.org"]
    over = led.reserve("r", "job-2", "crop", 0.0, caps, now=3.0, short="short")  # a cap ends the round as before
    assert not over["ok"] and over["wait"] is False and "max_jobs" in over["reason"]


def test_an_idle_root_past_max_days_starts_a_new_epoch(tmp_path):
    led = Ledger(tmp_path / "l.sqlite")
    caps = {"max_days": 14, "max_jobs": 2}
    assert led.reserve("r", "job-1", "match", 1.0, caps, now=0.0)["ok"]
    assert led.reserve("r", "job-2", "match", 1.0, caps, now=1.0)["ok"]
    assert "max_jobs" in led.reserve("r", "job-3", "match", 1.0, caps, now=2.0)["reason"]
    led.settle("r", "job-1", usd=1.0)
    late = led.reserve("r", "job-3", "match", 1.0, caps, now=15 * 86400.0)
    assert "15.0 days old" in late["reason"]  # job-2 still runs: the request is a runaway, not an old one
    led.settle("r", "job-2", usd=1.0)
    fresh = led.reserve("r", "job-3", "match", 1.0, caps, now=15 * 86400.0)
    assert fresh["ok"] and fresh["usage"]["since"] == 15 * 86400.0 and fresh["usage"]["jobs"] == 1
    assert fresh["usage"]["epochs"] == 2 and fresh["usage"]["spent_usd"] == 0.0


def test_assessments_before_cursor_and_by_filter(tmp_path):
    from mia_core.judge.policy import new_assessment

    led = Ledger(tmp_path / "l.sqlite")
    rows = [
        new_assessment(gate="crops", subject_kind="crop_set", subject_ref=f"s{i}", verdict="approve", by=by, at=at)
        for i, (by, at) in enumerate([("human:a", 10.0), ("judge", 20.0), ("human:b", 30.0)])
    ]
    for row in rows:
        led.put_assessment(row)
    assert [r["by"] for r in led.assessments()] == ["human:b", "judge", "human:a"]
    assert [r["by"] for r in led.assessments(before=rows[2]["id"])] == ["judge", "human:a"]
    assert led.assessments(before=rows[2]["id"], limit=1) == [rows[1]]
    assert led.assessments(by="judge") == [rows[1]] and led.assessments(before=rows[0]["id"]) == []


def test_a_judges_decision_a_person_overturned_later_is_counted_and_named(tmp_path):
    """spec judge-decides §6: what the judge decided and a person then overturned is shown as overturned."""
    from mia_core.judge.policy import new_assessment

    led = Ledger(tmp_path / "l.sqlite")

    def put(ref, verdict, by, at):
        led.put_assessment(
            new_assessment(gate="crops", subject_kind="crop_set", subject_ref=ref, verdict=verdict, by=by, at=at)
        )

    put("sent-back", "reject", "judge", 10.0)  # the judge sent it back; a person accepted the set afterwards
    put("sent-back", "approve", "human:alice", 20.0)
    put("saved", "approve", "judge", 30.0)  # the judge approved; a person rejected the saved set afterwards
    put("saved", "reject", "human:bob", 40.0)
    put("first", "reject", "human:carol", 50.0)  # the person spoke first: a disagreement, nothing overturned
    put("first", "approve", "judge", 60.0)
    put("agreed", "approve", "judge", 70.0)
    put("agreed", "approve", "human:alice", 80.0)
    out = led.agreement("crops")
    assert (out["judged"], out["agree"], out["disagree"], out["overturned"]) == (4, 1, 3, 2)
    pairs = {pair["subject"]: pair for pair in out["pairs"]}
    assert pairs["crop_set:sent-back"]["overturned_by"] == "human:alice"
    assert pairs["crop_set:sent-back"]["overturned_at"] == "1970-01-01T00:00:20+00:00"
    assert pairs["crop_set:saved"]["overturned_by"] == "human:bob"
    assert pairs["crop_set:first"]["overturned_by"] is None and pairs["crop_set:agreed"]["overturned_by"] is None


def test_agreement_pairs_judge_with_newest_human(tmp_path):
    from mia_core.judge.policy import new_assessment

    led = Ledger(tmp_path / "l.sqlite")

    def put(ref, verdict, by, at):
        led.put_assessment(
            new_assessment(gate="crops", subject_kind="crop_set", subject_ref=ref, verdict=verdict, by=by, at=at)
        )

    put("s1", "reject", "human:a", 10.0)  # relabelled later: the newest human verdict counts
    put("s1", "approve", "judge", 11.0)
    put("s1", "approve", "human:a", 12.0)
    put("s2", "approve", "judge", 20.0)  # no human yet
    put("s3", "reject", "judge", 30.0)
    put("s3", "approve", "human:b", 31.0)
    put("s4", "approve", "human:c", 40.0)  # never judged: not a pair
    put("s5", "escalate", "judge", 45.0)  # abstained: neither agreement nor disagreement
    put("s5", "approve", "human:c", 46.0)
    put("art", "approve", "judge", 50.0)  # another gate's row must not count here
    led.put_assessment(
        new_assessment(
            gate="staged", subject_kind="artifact", subject_ref="art", verdict="approve", by="judge", at=51.0
        )
    )
    out = led.agreement("crops")
    assert (out["judged"], out["agree"], out["disagree"], out["abstain"], out["pending"]) == (5, 1, 1, 1, 2)
    assert {pair["subject"]: pair["agree"] for pair in out["pairs"]}["crop_set:s5"] is None
    by_subject = {pair["subject"]: pair for pair in out["pairs"]}
    assert by_subject["crop_set:s1"]["agree"] is True and by_subject["crop_set:s1"]["human"] == "approve"
    assert by_subject["crop_set:s3"] == {
        "subject": "crop_set:s3",
        "judge": "reject",
        "human": "approve",
        "agree": False,
        "at": by_subject["crop_set:s3"]["at"],
        "overturned_by": "human:b",  # the judge rejected first, the person approved afterwards
        "overturned_at": "1970-01-01T00:00:31+00:00",
    }
    assert by_subject["crop_set:s2"]["agree"] is None and "crop_set:s4" not in by_subject
    assert led.agreement("staged")["judged"] == 1 and led.agreement("review") == {
        "judged": 0,
        "agree": 0,
        "disagree": 0,
        "overturned": 0,
        "abstain": 0,
        "pending": 0,
        "pairs": [],
    }


def test_adopt_subject_is_idempotent_and_keeps_a_written_stage(tmp_path):
    ledger = Ledger(tmp_path / "l.sqlite")
    row = ledger.adopt_subject("dataset", 234, "rec-a", stage="review", data={"note": 1})
    assert {name: row[name] for name in ("kind", "number", "key", "stage", "revision", "issue", "data")} == {
        "kind": "dataset",
        "number": 234,
        "key": "rec-a",
        "stage": "review",
        "revision": 0,
        "issue": 234,
        "data": {"note": 1},
    }
    # until a workflow writes a stage, the label is the truth: a second adoption refreshes stage and data
    assert ledger.adopt_subject("dataset", 234, "rec-a", stage="done")["stage"] == "done"
    assert ledger.set_subject_stage("dataset", 234, "testing")["revision"] == 1
    again = ledger.adopt_subject("dataset", 234, "rec-a", stage="new", data={"note": 2})
    assert (again["stage"], again["revision"], again["data"]) == ("testing", 1, {})


def test_subject_keys_are_unique_within_a_kind(tmp_path):
    ledger = Ledger(tmp_path / "l.sqlite")
    ledger.adopt_subject("buffer", 8, "em pool")
    with pytest.raises(ValueError, match="em pool"):
        ledger.adopt_subject("buffer", 9, "em pool")
    assert ledger.adopt_subject("prep", 9, "em pool")["number"] == 9  # another kind may hold the same key


def test_find_subjects_by_issue_and_key(tmp_path):
    ledger = Ledger(tmp_path / "l.sqlite")
    ledger.adopt_subject("dataset", 234, "rec-a")
    ledger.adopt_subject("buffer", 234, "pool")
    assert [row["kind"] for row in ledger.find_subjects(issue=234)] == ["buffer", "dataset"]
    assert [row["number"] for row in ledger.find_subjects(key="pool")] == [234]
    assert len(ledger.find_subjects()) == 2
    assert ledger.subject("dataset", "rec-a")["number"] == 234 and ledger.subject("dataset", "nope") is None
    assert ledger.set_subject_stage("dataset", 999, "new") is None


def test_timeline_entries_are_once_per_marker_and_a_stage_always_moves(tmp_path):
    ledger = Ledger(tmp_path / "l.sqlite")
    assert ledger.append_entry("dataset", 1, body="x", marker="m") is None  # no such subject
    ledger.adopt_subject("dataset", 1, "rec-a")
    subject, entry = ledger.append_entry(
        "dataset", 1, body="testing\nm1", marker="m1", round_id="i1-e2", stage="testing"
    )
    assert (subject["stage"], subject["revision"]) == ("testing", 1)
    assert {name: entry[name] for name in ("seq", "round", "stage", "body", "marker")} == {
        "seq": 1,
        "round": "i1-e2",
        "stage": "testing",
        "body": "testing\nm1",
        "marker": "m1",
    }
    ledger.append_entry("dataset", 1, body="review", marker="m2", stage="review")
    # the round enters testing again: nothing is appended, the stage and the revision still move
    subject, again = ledger.append_entry("dataset", 1, body="other text", marker="m1", stage="testing")
    assert (subject["stage"], subject["revision"], again["seq"], again["body"]) == ("testing", 3, 1, "testing\nm1")
    subject, none = ledger.append_entry("dataset", 1, stage="done")  # a stage with nothing to say
    assert (subject["stage"], none) == ("done", None)
    assert [row["seq"] for row in ledger.timeline("dataset", 1)] == [1, 2]


def test_new_subjects_get_numbers_from_the_clock_that_never_repeat(tmp_path, monkeypatch):
    from mia_buffers import ledger as ledger_module

    now = [ledger_module.NUMBER_EPOCH + 1000.5]
    monkeypatch.setattr(ledger_module.time, "time", lambda: now[0])
    ledger = Ledger(tmp_path / "l.sqlite")
    first = ledger.create_subject("dataset", "rec-a", data={"x": 1})
    assert (first["number"], first["issue"], first["stage"], first["data"]) == (1000, None, "new", {"x": 1})
    assert ledger.create_subject("dataset", "rec-a")["number"] == 1000  # the key exists: the same subject
    assert ledger.create_subject("buffer", "pool")["number"] == 1001  # one sequence for every kind, bumped
    ledger.backup(tmp_path / "backup.sqlite")
    assert ledger.create_subject("prep", "prep-x")["number"] == 1002
    now[0] += 60  # the backup is restored a minute later: its counter is old, the clock is not
    restored = Ledger(tmp_path / "backup.sqlite")
    assert restored.create_subject("prep", "prep-y")["number"] == 1060
    adopted = ledger.create_subject("dataset", "rec-b", number=234)  # a dataset whose GitHub issue is known
    assert (adopted["number"], adopted["issue"]) == (234, 234)


def test_an_action_is_recorded_once_per_key_and_settled_with_its_entry(tmp_path, monkeypatch):
    from mia_buffers import ledger as ledger_module

    now = [1_800_000_000.25]
    monkeypatch.setattr(ledger_module.time, "time", lambda: now[0])
    ledger = Ledger(tmp_path / "l.sqlite")
    number = ledger.create_subject("dataset", "rec-a")["number"]
    action, created = ledger.add_action("dataset", number, "go", "page", key="k1", payload={"root": "o/b#8"})
    assert created and action["id"] == 1_800_000_000_250 and action["state"] == "pending"
    assert (action["kind"], action["number"], action["action"], action["actor"]) == ("dataset", number, "go", "page")
    assert action["payload"] == {"root": "o/b#8"} and action["at"].startswith("2027-01-15T08:00:00")
    again, created = ledger.add_action("dataset", number, "go", "page", key="k1")
    assert not created and again["id"] == action["id"]  # a repeat of the key is the same action
    with pytest.raises(ValueError, match="k1"):
        ledger.add_action("dataset", number, "approve", "page", key="k1")  # the key names another request
    second, _ = ledger.add_action("dataset", number, "cancel", "page")  # the same millisecond: bumped
    assert second["id"] == action["id"] + 1 and second["key"] is None
    sent = ledger.settle_action(action["id"], "sent", entry=("**Action:** `go`", "<!-- action -->"))
    assert sent["state"] == "sent" and [row["body"] for row in ledger.timeline("dataset", number)] == [
        "**Action:** `go`"
    ]
    failed = ledger.settle_action(second["id"], "failed", "Temporal is away")
    assert (failed["state"], failed["detail"]) == ("failed", "Temporal is away")
    assert [row["id"] for row in ledger.actions("dataset", number)] == [action["id"], second["id"]]
    assert ledger.action(action["id"])["state"] == "sent" and ledger.action(1) is None
    assert ledger.settle_action(1, "sent") is None


def test_subject_data_can_be_written(tmp_path):
    ledger = Ledger(tmp_path / "l.sqlite")
    number = ledger.create_subject("buffer", "pool", data={"spec": "a"})["number"]
    assert ledger.set_subject_data("buffer", number, {"spec": "b"})["data"] == {"spec": "b"}
    assert ledger.set_subject_data("buffer", number + 1, {"spec": "c"}) is None  # no such subject


def test_cases_are_opened_updated_and_listed_by_state_or_age(tmp_path):
    ledger = Ledger(tmp_path / "l.sqlite")
    first = ledger.open_case("dataset", 224, "empiar-10791", "no run", "working", {"seen": "no run", "plan": []})
    left = ledger.open_case("job", None, "issue-9/i9-e1/crops-1", "left-over job", "open", {})
    assert first["id"] != left["id"] and first["data"] == {"seen": "no run", "plan": []} and left["number"] is None
    done = ledger.update_case(first["id"], state="resolved", data={"seen": "no run", "steps": ["cancel"]})
    assert done is not None and done["state"] == "resolved" and done["rule"] == "no run"
    assert done["data"]["steps"] == ["cancel"] and done["updated"] >= first["updated"]
    assert ledger.update_case(999, state="resolved") is None
    assert [case["id"] for case in ledger.cases()] == [left["id"], first["id"]]  # newest first
    assert [case["id"] for case in ledger.cases(states=("open", "working"))] == [left["id"]]
    assert [case["id"] for case in ledger.cases(states=("open",), since=0.0)] == [left["id"], first["id"]]


def test_a_case_stored_as_needs_person_is_read_as_gave_up(tmp_path):
    ledger = Ledger(tmp_path / "l.sqlite")
    case = ledger.open_case("dataset", 7, "rec-a", "diagnosis", "open", {})
    ledger._db.execute("UPDATE cases SET state = 'needs-person' WHERE id = ?", (case["id"],))
    ledger.close()
    assert [row["state"] for row in Ledger(tmp_path / "l.sqlite").cases()] == ["gave-up"]


def test_what_the_repair_agent_stored_as_cleaner_is_renamed_at_start(tmp_path):
    """spec overview §6: the actor of its stored actions, the key each was sent under (so a step sent before is
    still sent once) and its last report read `repair`; a timeline entry stays as written, a second start changes
    nothing, and a report written since is not replaced."""
    ledger = Ledger(tmp_path / "l.sqlite")
    ledger.adopt_subject("dataset", 7, "rec-a")
    ledger.append_entry("dataset", 7, body="**Repair agent:** it stopped\n\n<!-- mia: cleaner 3 start -->", marker="m")
    sent = [("cancel", "cleaner", "cleaner/3/0"), ("go", "cleaner-advice", "cleaner/3/1"), ("resume", "page", "click")]
    for action, actor, key in sent:
        ledger.add_action("dataset", 7, action, actor, key=key)
    ledger.put_kv("cleaner", {"mode": "act", "at": 5.0})
    ledger.close()
    for _ in range(2):
        ledger = Ledger(tmp_path / "l.sqlite")
        stored = [(row["action"], row["actor"], row["key"]) for row in ledger.actions("dataset", 7)]
        assert sorted(stored) == [
            ("cancel", "repair", "repair/3/0"),
            ("go", "repair-advice", "repair/3/1"),
            ("resume", "page", "click"),
        ]
        # the step sent under the old key is the same action under the new one
        assert ledger.add_action("dataset", 7, "cancel", "repair", key="repair/3/0")[1] is False
        assert ledger.kv("repair") == {"mode": "act", "at": 5.0} and ledger.kv("cleaner") is None
        assert "mia: cleaner 3 start" in ledger.timeline("dataset", 7)[0]["body"]
        ledger.close()
    ledger = Ledger(tmp_path / "l.sqlite")
    ledger.put_kv("repair", {"mode": "act", "at": 9.0})
    ledger.put_kv("cleaner", {"mode": "report", "at": 1.0})
    ledger.close()
    ledger = Ledger(tmp_path / "l.sqlite")
    assert ledger.kv("repair") == {"mode": "act", "at": 9.0} and ledger.kv("cleaner") is None


def test_a_stage_and_an_event_stored_as_needs_human_are_renamed_at_start(tmp_path):
    """spec overview §3.3: a buffer's and a request's stage and a version's event become `stopped`, a dataset's
    stage and the stage its row holds become `failed`; a timeline entry stays as it was written, a subject's
    revision as it was, and a second start changes nothing."""
    ledger = Ledger(tmp_path / "l.sqlite")
    for number, kind in enumerate(("buffer", "prep", "dataset"), 1):
        ledger.adopt_subject(kind, number, f"k{number}")
        ledger.append_entry(kind, number, body="it stopped", marker="m", stage="new")
        ledger._db.execute("UPDATE subjects SET stage = 'needs-human' WHERE kind = ?", (kind,))
        ledger._db.execute("UPDATE timeline SET stage = 'needs-human' WHERE kind = ?", (kind,))
    ledger.adopt_subject("buffer", 4, "serving", stage="serving")
    ledger.add_event("b", "serving", issue=1, event_id=None, detail="")
    ledger.add_event("b", "needs-human", issue=1, event_id=None, detail="below the floor")
    ledger.put_dataset("k3", {"state": "needs-human", "data_stage": "needs-human"})
    ledger.put_dataset("verdict", {"state": "needs-human", "data_stage": "review"})
    ledger.put_dataset("other", {"state": "in-progress", "data_stage": "testing"})
    before = {kind: ledger.subject(kind, f"k{number}") for number, kind in enumerate(("buffer", "prep", "dataset"), 1)}
    ledger.close()
    for _ in range(2):
        ledger = Ledger(tmp_path / "l.sqlite")
        stages = {kind: ledger.subject(kind, row["key"])["stage"] for kind, row in before.items()}
        assert stages == {"buffer": "stopped", "prep": "stopped", "dataset": "failed"}
        assert all(ledger.subject(kind, row["key"])["revision"] == row["revision"] for kind, row in before.items())
        assert ledger.subject("buffer", "serving")["stage"] == "serving"
        assert [event["kind"] for event in ledger.events("b")] == ["serving", "stopped"]
        assert ledger.dataset("k3")["data_stage"] == "failed" and ledger.dataset("other")["data_stage"] == "testing"
        # a row that said a person has to act says what holds of the data: a round open at review, or one ended
        states = {record: ledger.dataset(record)["state"] for record in ("k3", "verdict", "other")}
        assert states == {"k3": "stopped", "verdict": "in-progress", "other": "in-progress"}
        assert [entry["stage"] for entry in ledger.timeline("buffer", 1)] == ["needs-human"]
        ledger.close()


def test_a_buffers_stage_and_a_versions_events_stored_under_old_words_are_renamed_at_start(tmp_path):
    """spec buffer-states §3.6: a buffer's stage and each event of a version take the word they are now. An
    event keeps its place and its detail, none is deleted, a request's and a dataset's stage are not a buffer's,
    and a second start changes nothing."""
    ledger = Ledger(tmp_path / "l.sqlite")
    for number, stage in enumerate(("ready", "idle", "staged"), 1):
        ledger.adopt_subject("buffer", number, f"k{number}", stage=stage)
    ledger.adopt_subject("dataset", 9, "rec", stage="review")
    for kind in ("created", "planned", "sourcing", "staged", "approved", "ready", "idle"):
        ledger.add_event("b", kind, issue=1, event_id=None, detail=f"was {kind}")
    revisions = [ledger.subject("buffer", f"k{number}")["revision"] for number in (1, 2, 3)]
    ledger.close()
    for _ in range(2):
        ledger = Ledger(tmp_path / "l.sqlite")
        assert [ledger.subject("buffer", f"k{number}")["stage"] for number in (1, 2, 3)] == [
            "serving",
            "serving",
            "staged",
        ]
        assert [ledger.subject("buffer", f"k{number}")["revision"] for number in (1, 2, 3)] == revisions
        assert ledger.subject("dataset", "rec")["stage"] == "review"
        events = ledger.events("b")
        kinds = ["planning", "plan-review", "sourcing", "staged", "serving", "serving", "serving"]
        assert [event["kind"] for event in events] == kinds and [event["seq"] for event in events] == [
            1,
            2,
            3,
            4,
            5,
            6,
            7,
        ]
        assert events[-1]["detail"] == "was idle" and ledger.latest_event("b")["kind"] == "serving"
        ledger.close()


ROW = {
    "minute": 100,
    "host": "a.org",
    "requests": 2,
    "connection_seconds": 3.5,
    "peak": 1,
    "bytes": 10,
    "answers": {"206": 2},
    "recovered": {},
    "final": {},
    "asked_wait_seconds": 0.0,
    "backoff_seconds": 0.0,
}


def test_a_transfer_row_put_again_replaces_itself(tmp_path):
    ledger = Ledger(tmp_path / "l.sqlite")
    assert ledger.put_transfers("r1/stage-1", "buffers", [ROW, {**ROW, "minute": 101}]) == 2
    ledger.put_transfers("r1/stage-1", "buffers", [{**ROW, "bytes": 99}])
    ledger.put_transfers("r1/stage-2", "buffers", [ROW])
    assert ledger.transfers(100, 100, "a.org") == [
        {**ROW, "bytes": 99, "job": "r1/stage-1", "service": "buffers"},
        {**ROW, "job": "r1/stage-2", "service": "buffers"},
    ]
    assert len(ledger.transfers(0, 200)) == 3 and ledger.transfers(100, 101, "b.org") == []


def test_host_approvals_are_one_row_per_host_and_record(tmp_path):
    ledger = Ledger(tmp_path / "l.sqlite")
    row = {
        "host": "a.org",
        "record": "rec-a",
        "state": "approved",
        "at": "2026-12-11T00:00:00Z",
        "by": "page",
        "kind": "dataset",
        "number": 3,
        "round": "",
    }
    ledger.put_host_approvals([row, {**row, "record": ""}])
    ledger.put_host_approvals([{**row, "state": "withdrawn", "by": "kr"}])
    assert [(r["record"], r["state"], r["by"]) for r in ledger.host_approvals()] == [
        ("", "approved", "page"),
        ("rec-a", "withdrawn", "kr"),
    ]
    assert ledger.host_approvals("rec-b") == [{**row, "record": ""}]
    assert ledger.approved_hosts() == ["a.org"]
    ledger.put_host_approvals([], drop=[("a.org", "")])
    assert ledger.approved_hosts() == []


# --- host slots: a reservation takes one on each host its job is given (spec host-slots §5.1, §5.2) --------


def _slot(led, name, at, hosts, limits, record=""):
    """Reserve `name` under the root `r#1` for a job given `hosts`."""
    return led.reserve("r#1", name, "stage", 0.0, {}, at, hosts=hosts, record=record, limits=limits)


def test_room_is_what_the_cap_and_each_limit_leave_free(tmp_path):
    led = Ledger(tmp_path / "l.sqlite")
    limits = {"files.example.org": 3, "mirror.example.org": 1}
    _slot(led, "job-a", 100.0, ["files.example.org", "mirror.example.org"], limits)
    _slot(led, "job-b", 101.0, ["files.example.org"], limits)
    assert led.room("r#1", {"max_concurrent_jobs": 4}, limits) == {
        "jobs": 2,
        "hosts": {"files.example.org": 1, "mirror.example.org": 0},
    }
    assert led.room("r#1", {}, {"mirror.example.org": 0})["hosts"] == {"mirror.example.org": -1}  # a limit that fell
    assert led.room("r#2", {"max_concurrent_jobs": 4}, {}) == {"jobs": 4, "hosts": {}}  # a root with no budget


def test_slot_rows_freed_over_thirty_days_ago_go_when_the_ledger_is_opened(tmp_path, monkeypatch):
    led = Ledger(tmp_path / "l.sqlite")
    limits = {"files.example.org": 3}
    month_ago = time.time() - 31 * 86400
    _slot(led, "old", month_ago, ["files.example.org"], limits)
    _slot(led, "held-since", month_ago, ["files.example.org"], limits)  # a job that still runs keeps its slot
    with monkeypatch.context() as clock:
        clock.setattr(time, "time", lambda: month_ago + 60)
        led.settle("r#1", "old")
    _slot(led, "new", time.time() - 60, ["files.example.org"], limits)
    led.settle("r#1", "new")
    led.close()
    kept = Ledger(tmp_path / "l.sqlite").host_slots("files.example.org")
    assert [row["reservation"] for row in kept] == ["held-since", "new"]


def test_a_job_takes_a_slot_on_each_host_or_none(tmp_path):
    led = Ledger(tmp_path / "l.sqlite")
    limits = {"files.example.org": 1, "mirror.example.org": 1}
    first = _slot(led, "job-a", 100.0, ["files.example.org"], limits, "a/crop-1")
    assert first["ok"] and first["host"] == "" and led.slots_held() == {"files.example.org": 1}
    both = _slot(led, "job-b", 101.0, ["mirror.example.org", "files.example.org"], limits, "b/crop-1")
    assert (both["ok"], both["wait"], both["host"]) == (False, True, "files.example.org")
    assert both["reason"] == "files.example.org: 1 job holds a slot, its limit is 1"
    assert led.slots_held() == {"files.example.org": 1}  # nothing taken on the host that had room
    assert "job-b" not in led.budget("r#1")["open"] and led.budget("r#1")["running"] == 1
    assert "job-b" in led.budget("r#1")["waiting"]  # the round has something to show for the wait
    assert [wait["reservation"] for wait in led.host_waits("files.example.org", now=102.0)] == ["job-b"]
    led.settle("r#1", "job-a")
    assert led.slots_held() == {}
    assert _slot(led, "job-b", 103.0, ["mirror.example.org", "files.example.org"], limits, "b/crop-1")["ok"]
    assert led.host_waits("files.example.org", now=104.0) == []
    assert led.budget("r#1")["open"]["job-b"]["record"] == "b/crop-1"
    assert led.slots_held() == {"files.example.org": 1, "mirror.example.org": 1}


def _ask(led, root, name, at, limit=3):
    """Reserve `name` under `root` for a job given the one host, whose limit is `limit`."""
    return led.reserve(
        root, name, "stage", 0.0, {}, at, hosts=["files.example.org"], limits={"files.example.org": limit}
    )


@pytest.mark.parametrize("waiting", [9, 200])
def test_a_root_that_holds_a_hosts_slots_gets_none_that_frees_while_a_root_with_none_waits(tmp_path, waiting):
    led, limits = Ledger(tmp_path / "l.sqlite"), {"files.example.org": 3}
    for name in ("b-1", "b-2", "b-3"):
        assert _ask(led, "buffer#1", name, 100.0)["ok"]
    for count in range(waiting):
        assert _ask(led, "buffer#1", f"b-wait-{count}", 101.0)["wait"]
    for count in range(8):
        assert _ask(led, "prep#2", f"p-{count}", 102.0)["wait"]  # they began to wait after every job of the buffer
    led.settle("buffer#1", "b-1")
    refused = _ask(led, "buffer#1", "b-wait-0", 110.0)
    assert (refused["ok"], refused["wait"], refused["host"]) == (False, True, "files.example.org")
    assert refused["reason"] == "files.example.org: prep#2 waits for a slot and holds 0, buffer#1 holds 2"
    assert _ask(led, "new#3", "n-1", 110.0)["ok"] is True  # a root that holds nothing is not held back
    led.settle("new#3", "n-1")
    assert led.room("buffer#1", {}, limits, now=111.0)["hosts"] == {"files.example.org": 0}  # the look says the same
    assert led.room("prep#2", {}, limits, now=111.0)["hosts"] == {"files.example.org": 1}
    assert _ask(led, "prep#2", "p-0", 112.0)["ok"]
    led.settle("buffer#1", "b-2")  # each holds one now, and the buffer was given its last slot before the request
    assert led.room("buffer#1", {}, limits, now=113.0)["hosts"] == {"files.example.org": 1}
    assert _ask(led, "buffer#1", "b-wait-0", 113.0)["ok"]
    held = {row["reservation"] for row in led.host_slots("files.example.org") if row["freed"] is None}
    assert held == {"b-3", "b-wait-0", "p-0"}


def _contend(led, roots, limit, frees):
    """Every root of `roots` always has a job to run on the one host and they ask in that order, the first
    first, each time a slot frees: who was given each of the `frees` slots that freed."""
    jobs, held, given, at = dict.fromkeys(roots, 0), [], [], 100.0

    def ask_all():
        for root in roots:
            name = f"{root}-{jobs[root]}"
            if _ask(led, root, name, at, limit)["ok"]:
                jobs[root] += 1
                held.append((root, name))
                given.append(root)

    ask_all()
    del given[:]  # the first slots go to whoever asked first: nobody had waited
    for _ in range(frees):
        at += 60.0
        led.settle(*held.pop(0))  # the job that has run longest ends
        ask_all()
    return given


def test_roots_that_hold_the_same_take_turns_on_a_host_of_one_slot(tmp_path):
    given = _contend(Ledger(tmp_path / "l.sqlite"), ["buffer#1", "prep#2"], 1, 12)
    assert given == ["prep#2", "buffer#1"] * 6  # the buffer asks first each time, and gets every other slot


def test_four_roots_on_a_host_of_three_slots_are_each_given_as_many(tmp_path):
    roots = ["buffer#1", "buffer#2", "buffer#3", "prep#4"]
    given = _contend(Ledger(tmp_path / "l.sqlite"), roots, 3, 12)
    assert len(given) == 12 and {root: given.count(root) for root in roots} == dict.fromkeys(roots, 3)


def test_a_wait_noted_over_twenty_five_minutes_ago_holds_no_root_back(tmp_path):
    led = Ledger(tmp_path / "l.sqlite")
    for name in ("b-1", "b-2", "b-3"):
        _ask(led, "buffer#1", name, 100.0)
    assert _ask(led, "prep#2", "p-0", 100.0)["wait"]
    led.settle("buffer#1", "b-1")
    assert _ask(led, "buffer#1", "b-4", 100.0 + WAIT_FRESH_S)["wait"]  # the request asked within the time
    assert _ask(led, "buffer#1", "b-4", 101.0 + WAIT_FRESH_S)["ok"]  # its round has stopped looking
    assert WAIT_FRESH_S > SLOT_WAIT_MAX.total_seconds()  # a round that still waits has looked within it


def test_a_root_alone_on_a_host_takes_every_slot_whatever_of_its_own_waits(tmp_path):
    led = Ledger(tmp_path / "l.sqlite")
    for name in ("a", "b", "c"):
        assert _ask(led, "buffer#1", name, 100.0)["ok"]
    assert _ask(led, "buffer#1", "d", 101.0)["wait"] and _ask(led, "buffer#1", "e", 101.0)["wait"]
    led.settle("buffer#1", "a")
    assert _ask(led, "buffer#1", "e", 102.0)["ok"]


def test_a_host_is_one_slot_however_it_is_written(tmp_path):
    led = Ledger(tmp_path / "l.sqlite")
    _slot(led, "job-a", 1.0, ["Files.Example.ORG", "files.example.org"], {"files.example.org": 3})
    assert led.slots_held() == {"files.example.org": 1}


def test_a_repeated_call_takes_no_second_slot_and_a_settled_id_takes_none(tmp_path):
    led = Ledger(tmp_path / "l.sqlite")
    limits = {"files.example.org": 3}
    assert _slot(led, "job-a", 1.0, ["files.example.org"], limits)["ok"]
    assert _slot(led, "job-a", 2.0, ["files.example.org"], limits)["ok"]
    assert led.slots_held() == {"files.example.org": 1}
    led.settle("r#1", "job-a")
    assert _slot(led, "job-a", 3.0, ["files.example.org"], limits)["ok"]  # the id is closed: given as before
    assert led.slots_held() == {}  # and nothing is taken


def test_a_host_over_a_fallen_limit_gives_no_slot_until_it_has_drained(tmp_path):
    led = Ledger(tmp_path / "l.sqlite")
    for name in ("a", "b", "c"):
        assert _slot(led, name, 1.0, ["files.example.org"], {"files.example.org": 3})["ok"]
    fallen = {"files.example.org": 1}
    assert not _slot(led, "d", 2.0, ["files.example.org"], fallen)["ok"]
    led.settle("r#1", "a")
    led.settle("r#1", "b")
    assert not _slot(led, "d", 3.0, ["files.example.org"], fallen)["ok"]  # one still runs, and the limit is one
    led.settle("r#1", "c")
    assert _slot(led, "d", 4.0, ["files.example.org"], fallen)["ok"]


def test_a_reservation_that_names_no_host_takes_no_slot(tmp_path):
    led = Ledger(tmp_path / "l.sqlite")
    answer = led.reserve("r#1", "old", "crop", 0.0, {})
    assert answer["ok"] and answer["host"] == "" and led.slots_held() == {}
    assert led.budget("r#1")["open"]["old"]["record"] == ""


def test_a_wait_that_stopped_asking_an_hour_ago_is_not_listed(tmp_path):
    led = Ledger(tmp_path / "l.sqlite")
    limits = {"files.example.org": 1}
    _slot(led, "job-a", 0.0, ["files.example.org"], limits)
    _slot(led, "job-b", 10.0, ["files.example.org"], limits)
    assert len(led.host_waits(now=3600.0)) == 1 and led.host_waits(now=3611.0) == []


def test_slot_rows_keep_when_a_slot_was_taken_and_freed(tmp_path):
    led = Ledger(tmp_path / "l.sqlite")
    _slot(led, "job-a", 60.0, ["files.example.org"], {"files.example.org": 3}, "a/stage-x")
    led.settle("r#1", "job-a")
    (row,) = led.host_slots("files.example.org")
    assert (row["reservation"], row["root"], row["kind"], row["record"]) == ("job-a", "r#1", "stage", "a/stage-x")
    assert row["taken"] == 60.0 and row["freed"] >= row["taken"]
    assert led.host_slots("files.example.org", since=row["freed"] + 1) == []  # freed before the window
    assert led.host_slots("other.example.org") == []


def test_the_arrival_of_a_jobs_transfers_is_noted_on_its_slots(tmp_path):
    led = Ledger(tmp_path / "l.sqlite")
    _slot(led, "job-a", 60.0, ["files.example.org"], {"files.example.org": 3}, "a/stage-x")
    assert [row["transfers"] for row in led.host_slots("files.example.org")] == [0]
    led.put_transfers("a/stage-x", "mia-buffers", [])  # a job with no rows delivers an empty list
    assert [row["transfers"] for row in led.host_slots("files.example.org")] == [1]


def test_a_ledger_whose_wait_notes_name_no_round_gets_the_columns_and_keeps_its_notes(tmp_path):
    """Spec host-slots §5.3, §5.6: a wait note names the round to wake. A ledger written before notes did keeps
    the waits it holds, which wake nobody, and takes a note that names one."""
    path = tmp_path / "l.sqlite"
    with sqlite3.connect(path) as db:
        db.execute(
            "CREATE TABLE host_waits (host TEXT, reservation TEXT, root TEXT, at REAL, PRIMARY KEY (host, reservation))"
        )
        db.execute("INSERT INTO host_waits VALUES ('files.example.org', 'old-wait', 'o/prep#8', ?)", (time.time(),))
    ledger = Ledger(path)
    limits = {"files.example.org": 1}
    assert ledger.reserve("o/buffers#7", "job-1", "stage", 0.0, {}, hosts=list(limits), limits=limits)["ok"]
    asked = ("o/prep#8", "job-b", "crop", 0.0, {})
    assert ledger.reserve(*asked, hosts=list(limits), limits=limits, waiter=("data-ns", "data/1"))["wait"]
    assert [wait["reservation"] for wait in ledger.host_waits("files.example.org")] == ["old-wait", "job-b"]
    ledger.settle("o/buffers#7", "job-1")
    assert ledger.next_waiters("files.example.org", 1) == [("data-ns", "data/1")]


def test_the_commit_of_a_crop_set_is_read_from_a_later_attempts_id_too():
    from mia_buffers.ledger import head_of

    sha = "0123456789ab"
    assert head_of({"kind": "crop_set", "ref": f"i7-e11:i7-e11-{sha}"}) == sha
    assert head_of({"kind": "crop_set", "ref": f"i7-e11:i7-e11-{sha}-a2"}) == sha  # a resumed round's set
    assert head_of({"kind": "pr_head", "ref": sha + "c" * 28}) == sha
    assert head_of({"kind": "crop_set", "ref": "i7-e11:revoked"}) is None


# --- a round's waiting list and its turn (spec buffer-round-history §5.3, §5.4) -----------------

HOSTS = {"files.example.org": 1, "mirror.example.org": 1}


def _entry(name, hosts, weight=1.0):
    """One job of a waiting list: its reservation, its hosts, its dataset's weight and its record's address."""
    record = f"{name}/stage"
    return {"reservation": name, "kind": "stage", "hosts": hosts, "weight": weight, "record": record, "dataset": name}


def _listed(led, entries, generation=1, at=1.0, **how):
    return led.open_turns("r#1", "round-1", generation, joined=entries, now=at, **how)


def _turn(led, at, generation=1, limits=HOSTS, caps=None, skip=()):
    answer = led.turn("r#1", "round-1", generation, caps or {}, limits, at, skip=skip)
    return answer, {name: job["state"] for name, job in answer["jobs"].items()}


def test_a_turn_gives_the_lists_jobs_their_reservations_heaviest_first_each_all_or_none(tmp_path):
    led = Ledger(tmp_path / "l.sqlite")
    files, mirror = "files.example.org", "mirror.example.org"
    jobs = [_entry("job-light", [files], 1.0), _entry("job-heavy", [files], 5.0)]
    _listed(led, [*jobs, _entry("job-both", [files, mirror], 3.0), _entry("job-other", [mirror], 0.5)])
    answer, states = _turn(led, 100.0)
    assert states == {"job-heavy": "open", "job-both": "waiting", "job-light": "waiting", "job-other": "open"}
    assert answer["jobs"]["job-light"]["reason"] == "files.example.org: 1 job holds a slot, its limit is 1"
    assert answer["hosts"] == [files, mirror] and led.slots_held() == {files: 1, mirror: 1}
    budget = led.budget("r#1")
    assert sorted(budget["open"]) == ["job-heavy", "job-other"] and budget["running"] == 2
    assert budget["open"]["job-heavy"]["record"] == "job-heavy/stage"
    assert sorted(budget["waiting"]) == ["job-both", "job-light"]  # the round has something to show for the wait
    assert [wait["reservation"] for wait in led.host_waits(files, now=101.0)] == ["job-both", "job-light"]
    answer, again = _turn(led, 130.0)  # the same generation asks again: what is open stays, nothing is taken twice
    assert again == states and answer["hosts"] == [] and led.budget("r#1")["jobs"] == 2
    assert led.budget("r#1")["waiting"]["job-light"] == 130.0  # and every ask renews the notes


@pytest.mark.parametrize("waiting", [2, 3000])
def test_a_list_written_whole_by_the_run_that_took_it_over_gives_back_what_was_given_when_it_closes(tmp_path, waiting):
    """Datasets hold reservations whose jobs were not started, their run hands the round over, and the round
    is cancelled before the new run's first wait: the new run wrote the whole list in one write, which keeps
    the mark of every reservation that was given, and the close gives each back. The same with thousands
    waiting behind them."""
    led = Ledger(tmp_path / "l.sqlite")
    entries = [_entry(f"job-{number:04d}", [], float(waiting - number)) for number in range(waiting)]
    _listed(led, entries)
    given = sorted(
        name for name, state in _turn(led, 100.0, caps={"max_concurrent_jobs": 2})[1].items() if state == "open"
    )
    assert given == ["job-0000", "job-0001"] and sorted(led.budget("r#1")["open"]) == given
    assert not _listed(led, entries, generation=2, whole=True)["stale"]  # the run that took the round over
    closed = led.open_turns("r#1", "round-1", 3, closed=True)
    assert sorted(closed["released"]) == given and led.budget("r#1")["open"] == {} and led.slots_held() == {}


def test_a_turn_holds_the_roots_jobs_at_once_to_its_cap(tmp_path):
    led = Ledger(tmp_path / "l.sqlite")
    _listed(led, [_entry(f"job-{n}", [], float(n)) for n in range(4)])
    answer, states = _turn(led, 100.0, caps={"max_concurrent_jobs": 2})
    assert states == {"job-3": "open", "job-2": "open", "job-1": "waiting", "job-0": "waiting"}
    assert answer["jobs"]["job-0"]["reason"] == "root r#1: 2 jobs running, max_concurrent_jobs 2"
    led.settle("r#1", "job-3")
    led.turn_started("r#1", "round-1", "job-3")
    assert _turn(led, 130.0, caps={"max_concurrent_jobs": 2})[1] == {
        "job-2": "open",
        "job-1": "open",
        "job-0": "waiting",
    }


def test_a_reservation_is_open_closed_or_unknown_and_a_turn_says_which(tmp_path):
    led = Ledger(tmp_path / "l.sqlite")
    _listed(led, [_entry("job-a", ["files.example.org"])])
    assert led.reservation_state("r#1", "job-a") == "unknown"
    assert _turn(led, 100.0)[1] == {"job-a": "open"} and led.reservation_state("r#1", "job-a") == "open"
    led.settle("r#1", "job-a")  # the repair agent closed it: its start never ran
    assert led.reservation_state("r#1", "job-a") == "closed"
    assert _turn(led, 130.0)[1] == {"job-a": "closed"} and led.slots_held() == {}


def test_a_reservation_given_back_unused_was_no_job(tmp_path):
    led = Ledger(tmp_path / "l.sqlite")
    caps = {"max_jobs": 2}
    for attempt in range(10):  # kept by a lock ten times
        name = f"job-a-t{attempt}"
        _listed(led, [_entry(name, ["files.example.org"])], generation=attempt + 1)
        assert _turn(led, 100.0 + attempt, generation=attempt + 1, caps=caps)[1] == {name: "open"}
        led.release("r#1", name)
        led.open_turns("r#1", "round-1", attempt + 1, left=[name])
        assert led.reservation_state("r#1", name) == "unknown" and led.slots_held() == {}
    budget = led.budget("r#1")
    assert (budget["jobs"], budget["running"], budget["open"], budget["closed"]) == (0, 0, {}, [])
    assert led.host_slots("files.example.org") == []  # a slot that ran no job is no evidence about its host
    led.release("r#1", "job-a-t3")  # said twice: nothing to give back
    assert led.budget("r#1")["jobs"] == 0


def test_an_ask_of_an_older_generation_is_given_nothing_and_notes_nothing(tmp_path):
    led = Ledger(tmp_path / "l.sqlite")
    _listed(led, [_entry("job-a", ["files.example.org"])])
    assert _listed(led, [], generation=2) == {"stale": False, "generation": 2, "released": [], "hosts": []}
    answer, states = _turn(led, 100.0, generation=1)  # the activity of the run that handed over
    assert answer["stale"] and states == {} and led.slots_held() == {}
    assert led.budget("r#1") is None and led.host_waits(now=101.0) == []
    assert _listed(led, [_entry("job-b", [])], generation=1)["stale"]  # nor does it change the list
    assert _turn(led, 102.0, generation=2)[1] == {"job-a": "open"}


def test_a_closed_list_frees_what_was_never_started_and_refuses_every_ask(tmp_path):
    led = Ledger(tmp_path / "l.sqlite")
    files, mirror = "files.example.org", "mirror.example.org"
    _listed(led, [_entry("job-run", [files], 3.0), _entry("job-given", [mirror], 2.0), _entry("job-wait", [files])])
    assert _turn(led, 100.0)[1] == {"job-run": "open", "job-given": "open", "job-wait": "waiting"}
    led.turn_started("r#1", "round-1", "job-run")  # its job was submitted
    closed = led.open_turns("r#1", "round-1", 2, closed=True, now=110.0)
    assert closed["released"] == ["job-given"] and closed["hosts"] == [files, mirror]
    assert led.slots_held() == {files: 1} and sorted(led.budget("r#1")["open"]) == ["job-run"]
    assert led.budget("r#1")["waiting"] == {} and led.host_waits(now=111.0) == []
    for generation in (2, 3):
        assert _turn(led, 120.0, generation=generation)[0]["stale"]
        assert _listed(led, [_entry("job-late", [])], generation=generation)["stale"]
    assert led.slots_held() == {files: 1}


def test_a_list_sent_whole_keeps_what_was_given_and_drops_the_notes_of_what_left(tmp_path):
    led = Ledger(tmp_path / "l.sqlite")
    files = "files.example.org"
    _listed(led, [_entry("job-a", [files], 3.0), _entry("job-b", [files], 2.0), _entry("job-c", [files], 1.0)])
    assert _turn(led, 100.0)[1] == {"job-a": "open", "job-b": "waiting", "job-c": "waiting"}
    # the run that takes the round over: it never heard of job-a's reservation, and job-c was dropped
    taken_over = _listed(led, [_entry("job-a", [files], 3.0), _entry("job-b", [files], 2.0)], 2, whole=True)
    assert taken_over["hosts"] == [files] and sorted(led.budget("r#1")["waiting"]) == ["job-b"]
    assert _turn(led, 130.0, generation=2)[1] == {"job-a": "open", "job-b": "waiting"}
    assert led.slots_held() == {files: 1}


def test_a_dataset_that_could_not_start_is_not_asked_for_and_holds_no_turn_at_a_host(tmp_path):
    led = Ledger(tmp_path / "l.sqlite")
    files = "files.example.org"
    _listed(led, [_entry("job-locked", [files], 5.0), _entry("job-free", [files], 1.0)])
    assert _turn(led, 100.0, limits={files: 0})[1] == {"job-locked": "waiting", "job-free": "waiting"}
    answer, states = _turn(led, 130.0, skip=["job-locked"])  # another owner holds its record's lock
    assert states == {"job-locked": "waiting", "job-free": "open"} and answer["jobs"]["job-locked"]["reason"] == ""
    assert led.host_waits(files, now=131.0) == []
    assert led.budget("r#1")["waiting"] == {"job-locked": 130.0}  # it waits, and the repair agent reads that


def test_a_reservation_given_back_or_named_as_left_is_in_no_list_and_never_given_again(tmp_path):
    led = Ledger(tmp_path / "l.sqlite")
    _listed(led, [_entry("job-kept", ["files.example.org"]), _entry("job-left", ["mirror.example.org"])])
    assert _turn(led, 100.0)[1] == {"job-kept": "open", "job-left": "open"}
    assert led.release("r#1", "job-kept") == ["files.example.org"]  # its start was kept: it takes its next try
    assert _turn(led, 130.0)[1] == {"job-left": "open"} and led.reservation_state("r#1", "job-kept") == "unknown"
    answer = _listed(led, [], generation=2, left=["job-left"])  # dropped before the round heard of the grant
    assert answer["released"] == ["job-left"] and answer["hosts"] == ["mirror.example.org"]
    assert led.slots_held() == {} and led.budget("r#1")["jobs"] == 0 and _turn(led, 160.0, generation=2)[1] == {}


def test_an_ask_that_gives_nothing_says_what_the_list_holds(tmp_path):
    led = Ledger(tmp_path / "l.sqlite")
    files = "files.example.org"
    _listed(led, [_entry("job-a", [files], 5.0), _entry("job-b", [files], 1.0)])
    look = led.turn("r#1", "round-1", 1, {}, HOSTS, 100.0, give=False)
    assert {name: (job["state"], job["dataset"]) for name, job in look["jobs"].items()} == {
        "job-a": ("waiting", "job-a"),
        "job-b": ("waiting", "job-b"),
    }
    assert led.slots_held() == {} and led.host_waits(files, now=101.0) == []
    assert _turn(led, 130.0)[1] == {"job-a": "open", "job-b": "waiting"}  # the host holds one slot
    look = led.turn("r#1", "round-1", 1, {}, HOSTS, 140.0, give=False)  # what was given is open to a look too
    assert {name: job["state"] for name, job in look["jobs"].items()} == {"job-a": "open", "job-b": "waiting"}


def test_a_cap_that_ends_work_refuses_a_job_for_good(tmp_path):
    led = Ledger(tmp_path / "l.sqlite")
    _listed(led, [_entry("job-a", [], 2.0), _entry("job-b", [], 1.0)])
    answer, states = _turn(led, 100.0, caps={"max_jobs": 1})
    assert states == {"job-a": "open", "job-b": "refused"}
    assert answer["jobs"]["job-b"]["reason"] == "root r#1: 1 jobs launched, max_jobs 1"
    assert "job-b" not in led.budget("r#1")["waiting"]


def test_a_job_whose_time_has_not_come_is_asked_for_nothing_and_no_cap_is_looked_at_for_it(tmp_path):
    """A dataset whose stage job gave up waits for its next attempt in the list. Until its time the turn passes
    over it: it holds its root no turn at a host, and a cap that ends the root's work does not refuse it."""
    led = Ledger(tmp_path / "l.sqlite")
    files = "files.example.org"
    later = {**_entry("job-later", [files], 5.0), "due": 1000.0, "attempt": 2}
    _listed(led, [later, _entry("job-now", [files], 1.0)])
    answer, states = _turn(led, 100.0)
    assert states == {"job-later": "waiting", "job-now": "open"}
    assert answer["jobs"]["job-later"] == {
        "state": "waiting",
        "reason": "",
        "host": "",
        "dataset": "job-later",
        "online": True,
        "due": 1000.0,
    }
    assert led.host_waits(files, now=101.0) == [] and led.budget("r#1")["waiting"] == {"job-later": 100.0}
    assert _turn(led, 500.0, caps={"max_jobs": 1})[1]["job-later"] == "waiting"  # the cap is the next attempt's
    led.settle("r#1", "job-now")
    led.turn_started("r#1", "round-1", "job-now")
    answer, states = _turn(led, 1000.0)  # its time has come: it asks like any other
    assert states == {"job-later": "open"} and "due" not in answer["jobs"]["job-later"]
    look = led.turn("r#1", "round-1", 1, {}, HOSTS, 900.0, give=False)  # a look says the time too
    assert look["jobs"]["job-later"]["state"] == "open"


def test_on_a_resting_host_a_dataset_that_was_never_tried_goes_before_a_heavier_one_on_its_fifth_attempt(tmp_path):
    led = Ledger(tmp_path / "l.sqlite")
    files, mirror = "files.example.org", "mirror.example.org"
    fifth = {**_entry("job-fifth", [files], 9.0), "attempt": 4}
    second = {**_entry("job-second", [files], 5.0), "attempt": 1}
    elsewhere = {**_entry("job-elsewhere", [mirror], 0.5), "attempt": 4}  # its host serves: its weight decides
    _listed(led, [fifth, second, _entry("job-new", [files], 1.0), elsewhere])
    rests = {files: {"since": 0.0, "until": 50.0, "jobs": 3}}
    answer = led.turn("r#1", "round-1", 1, {}, {files: 6, mirror: 6}, 100.0, rests=rests)
    states = {name: job["state"] for name, job in answer["jobs"].items()}
    assert states == {"job-new": "open", "job-second": "waiting", "job-fifth": "waiting", "job-elsewhere": "open"}
    assert list(answer["jobs"]) == ["job-new", "job-elsewhere", "job-second", "job-fifth"]
    assert answer["rests"] == rests
    led.settle("r#1", "job-new")
    led.turn_started("r#1", "round-1", "job-new")
    answer = led.turn("r#1", "round-1", 1, {}, {files: 6, mirror: 6}, 200.0, rests=rests)
    assert answer["jobs"]["job-second"]["state"] == "open" and answer["jobs"]["job-fifth"]["state"] == "waiting"


def test_a_ledger_made_before_a_job_had_a_time_gives_its_waiting_lists_the_columns(tmp_path):
    import sqlite3

    path = tmp_path / "l.sqlite"
    with sqlite3.connect(path) as db:
        db.execute(
            "CREATE TABLE turn_jobs (root TEXT, name TEXT, reservation TEXT, kind TEXT, hosts TEXT NOT NULL, "
            "weight REAL, record TEXT, dataset TEXT, given REAL, PRIMARY KEY (root, name, reservation))"
        )
        db.execute(
            "INSERT INTO turn_jobs VALUES ('r#1', 'round-1', 'job-old', 'stage', '[]', 1.0, '', 'job-old', NULL)"
        )
    led = Ledger(path)
    led.open_turns("r#1", "round-1", 1, joined=[_entry("job-new", [], 2.0)], now=1.0)
    assert _turn(led, 100.0)[1] == {"job-new": "open", "job-old": "open"}


def test_a_ledger_that_stored_a_buffers_reference_to_a_download_opens_without_it(tmp_path):
    led = Ledger(tmp_path / "l.sqlite")
    led.add_ref("buf-1", "staged", "/s/p256/u937")
    led.add_ref("buf-1", "raw", "u937")
    again = Ledger(tmp_path / "l.sqlite")
    assert again.refs("raw", "u937") == [] and again.refs("staged", "/s/p256/u937") == ["buf-1"]
