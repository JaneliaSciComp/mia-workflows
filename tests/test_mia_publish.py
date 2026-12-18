import hashlib
import json
import os
import shutil
import threading
import time

import pytest

from mia_data.publish import (
    SHAPES_FILE,
    Conflict,
    prepared_row,
    publish,
    raw_access,
    raw_scales,
    raw_shapes,
    reindex,
)

AGE = 3600


def _src(tmp_path, ids=("c1", "c2"), snippet="tiff-zip-member", name="src"):
    src, verified = tmp_path / name, []
    for c in ids:
        d = src / c
        (d / "labels").mkdir(parents=True)
        files = {
            "raw.png": b"png" + c.encode(),
            "labels/k-x-instance.png": b"lab" + c.encode(),
            "crop.json": json.dumps(
                {"crop_id": c, "plane": {"z": 0, "c": 0}, "snippets": [{"name": snippet, "commit": "4c1d"}]}
            ).encode(),
        }
        for rel, data in files.items():
            (d / rel).write_bytes(data)
        verified.append({"crop_id": c, "files": {r: hashlib.sha256(v).hexdigest() for r, v in files.items()}})
    return src, verified


def test_publish_twice_is_idempotent(tmp_path):
    src, verified = _src(tmp_path)
    ds = tmp_path / "ds"
    assert publish(ds, src, verified, {}, tmp_max_age_s=AGE) == {"published": ["c1", "c2"], "already": [], "total": 2}
    assert publish(ds, src, verified, {}, tmp_max_age_s=AGE) == {"published": [], "already": ["c1", "c2"], "total": 2}
    assert not list(ds.glob(".tmp-*"))


def test_previews_go_beside_the_crops_and_backfill(tmp_path):
    src, verified = _src(tmp_path)
    ds = tmp_path / "ds"
    publish(ds, src, verified, {}, tmp_max_age_s=AGE)  # a round before previews: none
    preview = tmp_path / "verify-1" / "preview"
    (preview / "c2").mkdir(parents=True)
    (preview / "c2" / "overlay.png").write_bytes(b"ov2")
    (preview / "c1").mkdir()
    (preview / "c1" / "overlay.png").symlink_to(preview / "c2" / "overlay.png")  # job output: a symlink is refused
    src3, verified3 = _src(tmp_path, ids=("c3",), name="src3")
    assert publish(ds, src3, verified3, {}, tmp_max_age_s=AGE, previews=[preview])["total"] == 3
    assert (ds / "c2" / "overlay.png").read_bytes() == b"ov2"  # backfilled beside an already published crop
    assert not (ds / "c1" / "overlay.png").exists() and not (ds / "c3" / "overlay.png").exists()
    manifest = json.loads((ds / "manifest.json").read_text())
    assert all("overlay.png" not in crop["files"] for crop in manifest["crops"])  # outside the checksums
    publish(ds, src, verified, {}, tmp_max_age_s=AGE)  # idempotent still: the preview is not a conflict
    (ds / "binding.yaml").write_bytes(b"record: r\n")
    reindex(ds, {})
    assert prepared_row(ds)["previews"] == ["c2"]


def test_conflicting_crop_raises(tmp_path):
    src, verified = _src(tmp_path)
    ds = tmp_path / "ds"
    publish(ds, src, verified, {}, tmp_max_age_s=AGE)
    (ds / "c1" / "raw.png").write_bytes(b"different")
    with pytest.raises(Conflict):
        publish(ds, src, verified, {}, tmp_max_age_s=AGE)


def test_bad_crop_id_or_path_rejected(tmp_path):
    src, verified = _src(tmp_path)
    for bad in ({"crop_id": "../x", "files": {}}, {"crop_id": "c1", "files": {"../raw.png": "0"}}):
        with pytest.raises(ValueError):
            publish(tmp_path / "ds", src, [bad], {}, tmp_max_age_s=AGE)


def test_leftover_tmp_young_kept_old_removed(tmp_path):
    src, verified = _src(tmp_path)
    ds = tmp_path / "ds"
    young, old = ds / ".tmp-c1-aaaa", ds / ".tmp-c1-bbbb"
    for t in (young, old):
        shutil.copytree(src / "c1", t)  # a crash between copy and rename
    os.utime(old, (time.time() - 2 * AGE,) * 2)
    r = publish(ds, src, verified, {}, tmp_max_age_s=AGE)
    assert r["published"] == ["c1", "c2"]
    assert young.exists() and not old.exists()
    assert json.loads((ds / "manifest.json").read_text())["count"] == 2  # dot-dirs are not crops


def test_concurrent_publishers(tmp_path, monkeypatch):
    ids = [f"c{i}" for i in range(5)]
    srcs = [_src(tmp_path, ids=ids, name=f"src{n}") for n in range(2)]
    ds, results, errors = tmp_path / "ds", [], []
    barrier, rename = threading.Barrier(2), os.rename

    def lockstep(a, b):  # both attempts have copied the crop; both now rename it
        barrier.wait(timeout=10)
        rename(a, b)

    monkeypatch.setattr("mia_data.publish.os.rename", lockstep)

    def run(src, verified):
        try:
            results.append(publish(ds, src, verified, {}, tmp_max_age_s=AGE))
        except Exception as e:  # noqa: BLE001
            errors.append(e)

    ts = [threading.Thread(target=run, args=s) for s in srcs]
    [t.start() for t in ts], [t.join() for t in ts]
    assert errors == []
    assert sorted(results[0]["published"] + results[1]["published"]) == ids  # each rename race has one winner
    assert sorted(results[0]["already"] + results[1]["already"]) == ids
    assert sorted(p.name for p in ds.iterdir()) == ids + ["manifest.json"]


def test_manifest_marks_withdrawn(tmp_path):
    ds = tmp_path / "ds"
    a, va = _src(tmp_path, ids=["c1"], name="a")
    b, vb = _src(tmp_path, ids=["c2"], snippet="bad-snippet", name="b")
    publish(ds, a, va, {}, tmp_max_age_s=AGE)
    publish(ds, b, vb, {"bad-snippet": "transposes yx"}, tmp_max_age_s=AGE)
    m = json.loads((ds / "manifest.json").read_text())
    assert m["count"] == 2 and [c["crop_id"] for c in m["crops"]] == ["c1", "c2"]
    assert (m["crops"][0]["withdrawn"], m["crops"][0]["withdrawn_reason"]) == (False, None)
    assert (m["crops"][1]["withdrawn"], m["crops"][1]["withdrawn_reason"]) == (True, "transposes yx")
    assert m["crops"][1]["plane"] == {"z": 0, "c": 0}
    reindex(ds, {})
    assert not any(c["withdrawn"] for c in json.loads((ds / "manifest.json").read_text())["crops"])


def test_manifest_entries_carry_file_checksums(tmp_path):
    src, verified = _src(tmp_path)
    ds = tmp_path / "ds"
    publish(ds, src, verified, {}, tmp_max_age_s=AGE)
    m = json.loads((ds / "manifest.json").read_text())
    assert [c["files"] for c in m["crops"]] == [v["files"] for v in verified]  # harness verify --existing reads these


def test_conflict_still_reindexes(tmp_path):
    src, verified = _src(tmp_path)
    ds = tmp_path / "ds"
    publish(ds, src, verified[:1], {}, tmp_max_age_s=AGE)
    (src / "c2" / "raw.png").write_bytes(b"changed after verify")
    (ds / "manifest.json").unlink()
    with pytest.raises(Conflict):
        publish(ds, src, verified, {}, tmp_max_age_s=AGE)
    assert json.loads((ds / "manifest.json").read_text())["count"] == 1


def test_symlinked_source_file_is_refused(tmp_path):
    src, verified = _src(tmp_path)
    real = tmp_path / "real.png"
    real.write_bytes((src / "c1" / "raw.png").read_bytes())
    (src / "c1" / "raw.png").unlink()
    (src / "c1" / "raw.png").symlink_to(real)
    with pytest.raises(Conflict, match="c1/raw.png"):
        publish(tmp_path / "ds", src, verified, {}, tmp_max_age_s=AGE)


def test_publish_writes_binding_and_manifest_sha(tmp_path):
    src, verified = _src(tmp_path)
    ds, binding = tmp_path / "ds", tmp_path / "b.yaml"
    binding.write_text("record: r\n")
    digest = hashlib.sha256(b"record: r\n").hexdigest()
    publish(ds, src, verified, {}, tmp_max_age_s=AGE, binding=binding)
    assert (ds / "binding.yaml").read_text() == "record: r\n"
    assert json.loads((ds / "manifest.json").read_text())["binding"] == {"sha256": digest}
    publish(ds, src, verified, {}, tmp_max_age_s=AGE)  # no binding passed: the published one stays
    assert json.loads((ds / "manifest.json").read_text())["binding"] == {"sha256": digest}
    assert not list(ds.glob(".tmp-*"))


def test_a_conflict_does_not_publish_the_new_binding(tmp_path):
    """A set that fails its checksum leaves the folder prepared for the earlier binding, or for none."""
    src, verified = _src(tmp_path)
    ds, old, new = tmp_path / "ds", tmp_path / "old.yaml", tmp_path / "new.yaml"
    old.write_text("record: r\n")
    new.write_text("record: r\nraw: [x]\n")
    (src / "c2" / "raw.png").write_bytes(b"changed after verify")
    with pytest.raises(Conflict):
        publish(ds, src, verified, {}, tmp_max_age_s=AGE, binding=new)  # a fresh folder: no binding at all
    assert not (ds / "binding.yaml").exists() and prepared_row(ds) is None
    publish(ds, src, verified[:1], {}, tmp_max_age_s=AGE, binding=old)
    with pytest.raises(Conflict):
        publish(ds, src, verified, {}, tmp_max_age_s=AGE, binding=new)
    assert (ds / "binding.yaml").read_text() == "record: r\n"  # the earlier publication stands
    assert prepared_row(ds) is not None and json.loads((ds / "manifest.json").read_text())["count"] == 1


def test_manifest_without_binding_says_null(tmp_path):
    src, verified = _src(tmp_path)
    publish(tmp_path / "ds", src, verified, {}, tmp_max_age_s=AGE)
    assert json.loads((tmp_path / "ds" / "manifest.json").read_text())["binding"] is None


def test_prepared_row_requires_matching_manifest(tmp_path):
    ds = tmp_path / "confocal-human-u937"
    ds.mkdir()
    binding = b"record: u937\nsnippets_commit: 4c1d\n"
    (ds / "binding.yaml").write_bytes(binding)
    assert prepared_row(ds) is None  # no manifest yet
    (ds / "manifest.json").write_text(json.dumps({"crops": [], "count": 3, "binding": {"sha256": "0" * 64}}))
    assert prepared_row(ds) is None  # a stale manifest: a new binding, crops not re-verified
    src, verified = _src(tmp_path)
    publish(ds, src, verified, {}, tmp_max_age_s=AGE)
    row = prepared_row(ds)
    assert row is not None and row.pop("published_at").endswith("+00:00")
    assert row == {
        "state": "prepared",
        "record": "u937",
        "folder": "confocal-human-u937",
        "binding_hash": hashlib.sha256(binding).hexdigest(),
        "binding_commit": "4c1d",
        "crops": 2,
        "previews": [],
        "raw_shapes": None,
        "raw_access": None,
        "raw_scales": None,
        "raw_labels": None,
    }
    (ds / "binding.yaml").write_bytes(b"snippets_commit: 4c1d\n")  # no record
    reindex(ds, {})
    assert prepared_row(ds) is None


def test_a_revoked_folder_is_not_prepared(tmp_path):
    from mia_data.publish import REVOKED_FILE
    from tests.test_buffers_sync import write_prepared

    write_prepared(tmp_path / "f", "rec")
    assert prepared_row(tmp_path / "f")["state"] == "prepared"
    (tmp_path / "f" / REVOKED_FILE).write_text('{"by": "human:a"}')
    assert prepared_row(tmp_path / "f") is None


def test_raw_shapes_reduces_the_crop_report():
    report = {
        "source_shapes": {"1": {"axes": "yx", "shape": [817, 686]}, "0": {"axes": "zcyx", "shape": [9, 3, 224, 224]}}
    }
    assert raw_shapes(report) == [{"z": 9, "c": 3, "y": 224, "x": 224}, {"y": 817, "x": 686}]
    for odd in (
        None,
        {},
        {"source_shapes": {}},
        {"source_shapes": {"1": {"axes": "yx", "shape": [8, 8]}}},  # no raw 0: not every bound array
        {"source_shapes": {"0": {"axes": "yx", "shape": [8]}}},
        {"source_shapes": {"0": {"axes": "yx", "shape": [8, "8"]}}},
        {"source_shapes": {"0": {"axes": "yx", "shape": [8, True]}}},
        {"source_shapes": {"0": {"axes": "yy", "shape": [8, 8]}}},
        {"source_shapes": {"0": {"axes": "yx", "shape": [8, 0]}}},
    ):
        assert raw_shapes(odd) is None


def test_raw_access_reduces_the_crop_report():
    assert raw_access({"source_access": {"1": "plane", "0": "chunk"}}) == ["chunk", "plane"]
    assert raw_access({"source_access": {"0": "frame", "1": "file"}}) == ["frame", "file"]
    for odd in (
        None,
        {},  # a crop job of a harness that reports none
        {"source_access": {}},
        {"source_access": {"1": "plane"}},  # no raw 0: not every bound array
        {"source_access": {"0": "volume"}},
        {"source_access": {"0": ["plane"]}},
        {"source_access": ["plane"]},
    ):
        assert raw_access(odd) is None


def test_raw_scales_reduces_the_crop_report():
    halved, quartered = {"z": 2, "y": 2, "x": 2}, {"z": 4, "y": 4, "x": 4}
    assert raw_scales({"source_scales": {"1": [], "0": [halved, quartered]}}) == [[halved, quartered], []]
    for odd in (
        None,
        {},  # a reader that offers no scale, or a harness that reads none
        {"source_scales": {}},
        {"source_scales": {"1": [halved]}},  # no raw 0: not every bound array
        {"source_scales": {"0": halved}},
        {"source_scales": {"0": [{"y": 2.0, "x": 2.0}]}},
        {"source_scales": {"0": [{"y": 0, "x": 2}]}},
        {"source_scales": {"0": [{"t": 2}]}},
        {"source_scales": {"0": [{}]}},
        {"source_scales": {"0": [halved] * 33}},
        {"source_scales": [[halved]]},
    ):
        assert raw_scales(odd) is None


def test_the_scales_of_each_bound_array_are_saved_with_its_shape(tmp_path):
    ds = tmp_path / "ds"
    binding = tmp_path / "binding.yaml"
    binding.write_text("record: r\nraw: [{snippet: a}, {snippet: a}]\n")
    shapes = [{"z": 9, "y": 224, "x": 224}, {"z": 5, "y": 817, "x": 686}]
    scales = [[{"z": 2, "y": 2, "x": 2}], []]
    src, verified = _src(tmp_path)
    publish(ds, src, verified, {}, tmp_max_age_s=AGE, binding=binding, shapes=shapes)
    assert prepared_row(ds)["raw_scales"] is None  # a reader that offers none: the row says none
    publish(
        ds, src, verified, {}, tmp_max_age_s=AGE, binding=binding, shapes=shapes, access=["chunk"] * 2, scales=scales
    )
    row = prepared_row(ds)
    assert row["raw_scales"] == scales and row["raw_access"] == ["chunk", "chunk"] and row["raw_shapes"] == shapes
    publish(ds, src, verified, {}, tmp_max_age_s=AGE, shapes=shapes, scales=scales[:1])  # not one per bound array
    assert prepared_row(ds)["raw_scales"] is None
    binding.write_text("record: r\nraw: [{snippet: b}, {snippet: b}]\n")
    publish(ds, src, verified, {}, tmp_max_age_s=AGE, binding=binding)  # another binding: it says nothing of it
    assert prepared_row(ds)["raw_scales"] is None


def test_the_row_counts_the_labels_the_binding_pairs_with_each_raw(tmp_path):
    from tests.test_buffers_sync import write_prepared

    def labels_of(name: str, arrays: str) -> list[int] | None:
        write_prepared(tmp_path / name, "r")
        (tmp_path / name / "binding.yaml").write_text(f"record: r\n{arrays}\n")
        reindex(tmp_path / name, {})
        return prepared_row(tmp_path / name)["raw_labels"]

    raws = "raw: [{snippet: a}, {snippet: a}, {snippet: a}]"
    assert labels_of("none", raws) == [0, 0, 0]  # classes or paired images: nothing a `labelled` filter passes
    paired = "labels: [{pairs_with: 2}, {pairs_with: 0}, {pairs_with: 2}]"
    assert labels_of("some", f"{raws}\n{paired}") == [1, 0, 2]
    for odd in ("labels: [{pairs_with: 3}]", "labels: [{pairs_with: '0'}]", "labels: [x]", "labels: {a: 1}"):
        assert labels_of(f"odd{len(odd)}", f"{raws}\n{odd}") is None  # not as mia-data writes them: says nothing
    assert labels_of("no-raw", "labels: [{pairs_with: 0}]") is None


def test_the_bound_shapes_are_saved_for_the_binding_they_were_read_with(tmp_path):
    ds = tmp_path / "ds"
    binding = tmp_path / "binding.yaml"
    binding.write_text("record: r\nraw: [{snippet: a}, {snippet: a}]\n")
    shapes = [{"y": 224, "x": 224}, {"z": 5, "y": 817, "x": 686}]
    src, verified = _src(tmp_path)
    publish(ds, src, verified, {}, tmp_max_age_s=AGE, binding=binding, shapes=shapes)
    assert prepared_row(ds)["raw_shapes"] == shapes
    publish(ds, src, verified, {}, tmp_max_age_s=AGE)  # a save without a report keeps what the binding's said
    assert prepared_row(ds)["raw_shapes"] == shapes
    binding.write_text("record: r\nraw: [{snippet: b}, {snippet: b}]\n")
    publish(ds, src, verified, {}, tmp_max_age_s=AGE, binding=binding)  # another binding: they say nothing of it
    assert prepared_row(ds)["raw_shapes"] is None
    publish(ds, src, verified, {}, tmp_max_age_s=AGE, shapes=shapes[:1])  # not one shape per bound array
    assert prepared_row(ds)["raw_shapes"] is None
    (ds / SHAPES_FILE).write_text("not json")
    assert prepared_row(ds)["raw_shapes"] is None


def test_the_access_of_each_bound_array_is_saved_with_its_shape(tmp_path):
    ds = tmp_path / "ds"
    binding = tmp_path / "binding.yaml"
    binding.write_text("record: r\nraw: [{snippet: a}, {snippet: a}]\n")
    shapes = [{"y": 224, "x": 224}, {"z": 5, "y": 817, "x": 686}]
    src, verified = _src(tmp_path)
    publish(ds, src, verified, {}, tmp_max_age_s=AGE, binding=binding, shapes=shapes)
    assert prepared_row(ds)["raw_access"] is None  # a crop job that reported none: the row says none
    publish(ds, src, verified, {}, tmp_max_age_s=AGE, binding=binding, shapes=shapes, access=["chunk", "plane"])
    row = prepared_row(ds)
    assert row["raw_access"] == ["chunk", "plane"] and row["raw_shapes"] == shapes
    publish(ds, src, verified, {}, tmp_max_age_s=AGE, shapes=shapes, access=["plane"])  # not one per bound array
    assert prepared_row(ds)["raw_access"] is None and prepared_row(ds)["raw_shapes"] == shapes
    binding.write_text("record: r\nraw: [{snippet: b}, {snippet: b}]\n")
    publish(ds, src, verified, {}, tmp_max_age_s=AGE, binding=binding)  # another binding: it says nothing of it
    assert prepared_row(ds)["raw_access"] is None
