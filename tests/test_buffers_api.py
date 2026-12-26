"""buffer-api: spec v0.5 §5 routes over the ledger, through handle() and once over a real socket."""

import collections
import dataclasses
import gzip
import json
import re
import shutil
import threading
import time
from pathlib import Path
from urllib.parse import quote

import httpx
import pytest
import yaml
from layout_helpers import layout_of

from mia_buffers import api as api_module
from mia_buffers.api import BufferService, ledger_path, make_server, open_ledger, prune_backups
from mia_buffers.config import RepairCfg
from mia_buffers.dispatch import DispatchError
from mia_buffers.hosts import RAW_GITHUB, HostCheck
from mia_buffers.ledger import Ledger
from mia_buffers.plan import NO_LABELS, load_records
from mia_buffers.repair import APPROVED_SINCE, sighting
from mia_core.hosts import IMPORTED_KEY, allowed_patterns, covered, generate_policy, missing_hosts, pattern_domain
from mia_core.locks import LockDir
from mia_data.config import NetworkCfg
from mia_data.models import LabelEvent
from tests.test_buffers_config import make_cfg
from tests.test_buffers_plan import CATALOG as FIXTURE_CATALOG
from tests.test_buffers_plan import FIXTURES, ONE_CH, U937
from tests.test_buffers_sync import write_prepared
from tests.test_core_hosts import SHORTHAND_IPS

# what a record needs beside a data URL for its dataset to be started: the shape of its raw array
SHAPE = {"technical": {"arrays": [{"role": "raw", "axes": "yx", "shape": [512, 512]}]}}


def _spec_2d_text() -> str:
    """The fixture spec restricted to 2D, as the `spec_2d` fixture builds it, as YAML text."""
    data = yaml.safe_load((FIXTURES / "spec.yaml").read_text())
    data["select"]["where"]["dims"] = {"in": ["2D"]}
    data["select"]["where"]["annotations"]["source"] = "any"
    data["select"]["exclude"].update(ids=[ONE_CH], reasons={ONE_CH: "one channel"})
    return yaml.safe_dump(data)


SPEC_2D_TEXT = _spec_2d_text()

CFG = {
    "spec_name": "s",
    "spec_hash": "h",
    "levels": [1, 2, 4],
    "patch": 256,
    "channels": 1,
    "splits": {"train": 0.8, "val": 0.2},
    "split_sizes": {"val": 4},
}
CONSUMER = {"name": "n", "host": "h", "pid": 1, "split": "train"}


def body(vid="a", extent=2048, planes=5, split_planes=None):
    return {
        "path": f"/staged/{vid}/v0.zarr",
        "record": "rec",
        "axes": "czyx",
        "shape": [1, planes, extent, extent],
        "levels": [
            {
                "factor": f,
                "shape": [1, planes, extent // f, extent // f],
                "scale_nm": {"z": 1.0, "y": 10.0 * f, "x": 10.0 * f},
                "translation_nm": {"z": 0.0, "y": 5.0 * (f - 1), "x": 5.0 * (f - 1)},
            }
            for f in (1, 2, 4)
        ],
        "split_planes": split_planes or {"train": [0, 1, 2, 3], "val": [4]},
        "weight": 1.0,
        "channels_stored": 1,
        "recipe": {"op": "channel", "index": 0},
        "voxel_size_nm": {"y": 10.0, "x": 10.0},
    }


def svc(tmp_path):
    return BufferService(Ledger(tmp_path / "l.sqlite"))


def call(s, method, path, query=None, payload=None):
    return s.handle(method, path, query or {}, json.dumps(payload).encode() if payload is not None else b"")


def approve(s, buffer="b"):
    """Authorize the buffer to serve: consumers are refused until its state is `serving`."""
    return worker(s, "POST", f"/buffers/{buffer}/events", {"kind": "serving"})


def test_register_and_draw(tmp_path):
    s = svc(tmp_path)
    assert call(s, "PUT", "/buffers/b", payload=CFG)[0] == 200
    approve(s)
    assert call(s, "PUT", "/buffers/b/volumes/a", payload=body())[0] == 200
    status, out, _ = call(s, "PUT", "/buffers/b/volumes/small", payload=body("small", extent=1000))
    assert status == 422 and out["error"] == "footprint 1024 exceeds 1000×1000"
    assert call(s, "PUT", "/buffers/zz/volumes/a", payload=body())[0] == 404
    status, out, _ = call(s, "POST", "/buffers/b/consumers", payload=CONSUMER)
    assert status == 201
    cid = out["consumer_id"]
    status, out, _ = call(s, "GET", "/buffers/b/next", {"n": "3", "consumer": cid})
    assert status == 200 and [d["seq"] for d in out["descriptors"]] == [1, 2, 3]
    assert all(d["plane"]["z"] in (0, 1, 2, 3) and d["path"] == "/staged/a/v0.zarr" for d in out["descriptors"])
    assert call(s, "GET", "/buffers/b/next", {"n": "1", "consumer": "nope"})[0] == 404
    st = call(s, "GET", "/buffers/b/status")[1]
    assert st["draws"] == {"a": 3} and st["servable"] == {"train": 1, "val": 1} and len(st["consumers"]) == 1
    assert st["volumes"] == 1 and st["config"]["levels"] == [1, 2, 4]


def test_frozen_split_is_stable_and_bounded(tmp_path):
    s = svc(tmp_path)
    call(s, "PUT", "/buffers/b", payload=CFG)
    approve(s)
    call(s, "PUT", "/buffers/b/volumes/a", payload=body())
    cid = call(s, "POST", "/buffers/b/consumers", payload={**CONSUMER, "split": "val"})[1]["consumer_id"]
    first = call(s, "GET", "/buffers/b/split/val", {"from": "0", "n": "4", "consumer": cid})[1]
    again = call(s, "GET", "/buffers/b/split/val", {"from": "2", "n": "10", "consumer": cid})[1]
    assert first["size"] == 4 and len(first["descriptors"]) == 4
    assert all(d["plane"]["z"] == 4 for d in first["descriptors"])
    assert again["descriptors"] == first["descriptors"][2:]
    assert call(s, "GET", "/buffers/b/split/val", {"from": "4", "n": "1", "consumer": cid})[0] == 416
    # a new service over the same ledger serves the same list
    second = BufferService(Ledger(tmp_path / "l.sqlite"))
    assert call(second, "GET", "/buffers/b/split/val", {"from": "0", "n": "4", "consumer": cid})[1] == first
    assert call(s, "GET", "/buffers/b/split/train", {"from": "0", "n": "1", "consumer": cid})[1]["size"] == 256


CANDS = [
    {"plane": {"z": 4}, "centre_nm": [10240.0 + i, 10240.0], "levels": [1, 2, 4], "patch": 256, "starts": {}}
    for i in range(4)
]


def test_frozen_list_stops_when_candidates_run_out(tmp_path):
    s = svc(tmp_path)
    call(s, "PUT", "/buffers/b", payload=CFG)  # val list of 4
    approve(s)
    call(s, "PUT", "/buffers/b/volumes/a", payload={**body(), "samples": {"val": CANDS[:2]}})
    cid = call(s, "POST", "/buffers/b/consumers", payload={**CONSUMER, "split": "val"})[1]["consumer_id"]
    head = call(s, "GET", "/buffers/b/split/val", {"from": "0", "n": "1", "consumer": cid})[1]
    assert head["size"] == 2 and head["exhausted"] is True  # what a client sizes its dataset from
    out = call(s, "GET", "/buffers/b/split/val", {"from": "0", "n": "4", "consumer": cid})[1]
    assert len(out["descriptors"]) == 2 and out["size"] == 2 and out["exhausted"] is True
    assert {d["candidate"] for d in out["descriptors"]} == {0, 1} and out["descriptors"][:1] == head["descriptors"]
    assert [d["seq"] for d in out["descriptors"]] == [0, 1]
    assert call(s, "GET", "/buffers/b/split/val", {"from": "2", "n": "1", "consumer": cid})[0] == 416


def test_frozen_rows_stay_readable_when_a_volume_goes_missing(tmp_path):
    staged = tmp_path / "staged"
    s = BufferService(Ledger(tmp_path / "l.sqlite"), staged_root=staged)
    call(s, "PUT", "/buffers/b", payload=CFG)  # val list of 4
    approve(s)
    for vid, candidates in (("a", CANDS[:2]), ("c", CANDS[2:])):
        (staged / vid / "v0.zarr").mkdir(parents=True)
        path = str(staged / vid / "v0.zarr")
        call(s, "PUT", f"/buffers/b/volumes/{vid}", payload={**body(vid), "path": path, "samples": {"val": candidates}})
    cid = call(s, "POST", "/buffers/b/consumers", payload={**CONSUMER, "split": "val"})[1]["consumer_id"]
    whole = call(s, "GET", "/buffers/b/split/val", {"from": "0", "n": "4", "consumer": cid})[1]
    assert len(whole["descriptors"]) == 4 and whole["size"] == 4
    shutil.rmtree(staged / "c")
    assert call(s, "GET", "/buffers/b/status")[1]["missing"] == ["c"]  # its 2 candidates leave `capacity`
    status, tail, _ = call(s, "GET", "/buffers/b/split/val", {"from": "2", "n": "2", "consumer": cid})
    assert status == 200 and tail["descriptors"] == whole["descriptors"][2:] and tail["size"] == 4
    assert call(s, "GET", "/buffers/b/split/val", {"from": "4", "n": "1", "consumer": cid})[0] == 416


def test_zero_weight_candidates_end_the_list_without_an_error(tmp_path):
    s = svc(tmp_path)
    call(s, "PUT", "/buffers/b", payload=CFG)
    approve(s)
    call(s, "PUT", "/buffers/b/volumes/a", payload={**body("a"), "samples": {"val": CANDS[:1]}})
    call(s, "PUT", "/buffers/b/volumes/z", payload={**body("z"), "weight": 0.0, "samples": {"val": CANDS[1:3]}})
    cid = call(s, "POST", "/buffers/b/consumers", payload={**CONSUMER, "split": "val"})[1]["consumer_id"]
    for _ in range(2):  # a later read replays the same prefix
        status, out, _ = call(s, "GET", "/buffers/b/split/val", {"from": "0", "n": "4", "consumer": cid})
        assert status == 200 and out["size"] == 1 and out["exhausted"] is True
        assert [(d["volume"], d["candidate"]) for d in out["descriptors"]] == [("a", 0)]


def test_re_put_replaces_candidates_and_keeps_frozen(tmp_path):
    s = svc(tmp_path)
    call(s, "PUT", "/buffers/b", payload=CFG)
    approve(s)
    planned = {**body(), "samples": {"val": CANDS}}
    call(s, "PUT", "/buffers/b/volumes/a", payload=planned)
    cid = call(s, "POST", "/buffers/b/consumers", payload={**CONSUMER, "split": "val"})[1]["consumer_id"]
    first = call(s, "GET", "/buffers/b/split/val", {"from": "0", "n": "2", "consumer": cid})[1]
    assert first["size"] == 4 and first["exhausted"] is False
    assert call(s, "PUT", "/buffers/b/volumes/a", payload=planned)[0] == 200
    again = call(s, "GET", "/buffers/b/split/val", {"from": "0", "n": "2", "consumer": cid})[1]
    assert again == first and call(s, "GET", "/buffers/b/status")[1]["volumes"] == 1
    whole = call(s, "GET", "/buffers/b/split/val", {"from": "0", "n": "4", "consumer": cid})[1]
    assert whole["descriptors"][:2] == first["descriptors"] and {d["candidate"] for d in whole["descriptors"]} == {
        0,
        1,
        2,
        3,
    }


def test_re_put_under_a_new_artifact_clears_frozen(tmp_path):
    """A rebuild changes the candidates a frozen row indexes, so the lists start over; a same-artifact re-put keeps
    them (test_re_put_replaces_candidates_and_keeps_frozen)."""
    s = svc(tmp_path)
    call(s, "PUT", "/buffers/b", payload=CFG)
    approve(s)
    planned = {**body(), "samples": {"val": CANDS}, "artifact": "aaaa"}
    assert call(s, "PUT", "/buffers/b/volumes/a", payload=planned)[1]["frozen_cleared"] == 0
    cid = call(s, "POST", "/buffers/b/consumers", payload={**CONSUMER, "split": "val"})[1]["consumer_id"]
    first = call(s, "GET", "/buffers/b/split/val", {"from": "0", "n": "4", "consumer": cid})[1]
    assert len(first["descriptors"]) == 4
    assert call(s, "PUT", "/buffers/b/volumes/a", payload=planned)[1]["frozen_cleared"] == 0
    rebuilt = {**planned, "artifact": "bbbb", "samples": {"val": CANDS[:2]}}
    assert call(s, "PUT", "/buffers/b/volumes/a", payload=rebuilt)[1]["frozen_cleared"] == 4
    again = call(s, "GET", "/buffers/b/split/val", {"from": "0", "n": "4", "consumer": cid})[1]
    assert again["size"] == 2 and {d["candidate"] for d in again["descriptors"]} == {0, 1}


def test_empty_split_is_204_and_bad_bodies_are_422(tmp_path):
    s = svc(tmp_path)
    call(s, "PUT", "/buffers/b", payload=CFG)
    approve(s)
    call(s, "PUT", "/buffers/b/volumes/a", payload=body(split_planes={"train": [0, 1, 2, 3, 4]}))
    cid = call(s, "POST", "/buffers/b/consumers", payload={**CONSUMER, "split": "val"})[1]["consumer_id"]
    status, out, headers = call(s, "GET", "/buffers/b/split/val", {"from": "0", "n": "4", "consumer": cid})
    assert status == 204 and out is None and headers["Retry-After"] == "30"
    assert call(s, "GET", "/buffers/b/next", {"n": "1", "consumer": cid})[0] == 204
    status, out, _ = call(s, "PUT", "/buffers/b", payload={**CFG, "bogus": 1})
    assert status == 422 and "bogus" in out["error"]
    assert call(s, "PUT", "/buffers/b", payload=None)[0] == 422
    assert call(s, "GET", "/nothing")[0] == 404
    assert call(s, "GET", "/buffers/zz/status")[0] == 404
    assert call(s, "GET", "/buffers/b/next", {"n": "x", "consumer": cid})[0] == 422


def test_concurrent_next_gives_unique_seqs(tmp_path):
    s = svc(tmp_path)
    call(s, "PUT", "/buffers/b", payload=CFG)
    approve(s)
    call(s, "PUT", "/buffers/b/volumes/a", payload=body())
    cids = [call(s, "POST", "/buffers/b/consumers", payload={**CONSUMER, "pid": i})[1]["consumer_id"] for i in range(3)]
    seqs: list[int] = []

    def pull(cid):
        for _ in range(10):
            out = call(s, "GET", "/buffers/b/next", {"n": "4", "consumer": cid})[1]
            seqs.extend(d["seq"] for d in out["descriptors"])

    threads = [threading.Thread(target=pull, args=(c,)) for c in cids]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert sorted(seqs) == list(range(1, 121))


def test_over_http(tmp_path):
    server = make_server(BufferService(Ledger(tmp_path / "l.sqlite"), token="t"), "127.0.0.1", 0)
    threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True).start()
    base = f"http://127.0.0.1:{server.server_address[1]}"
    try:
        auth = {"Authorization": "Bearer t"}
        assert httpx.put(f"{base}/buffers/b", json=CFG).status_code == 401
        assert httpx.put(f"{base}/buffers/b", json=CFG, headers=auth).status_code == 200
        assert httpx.post(f"{base}/buffers/b/events", json={"kind": "serving"}, headers=auth).status_code == 200
        assert httpx.put(f"{base}/buffers/b/volumes/a", json=body(), headers=auth).status_code == 200
        cid = httpx.post(f"{base}/buffers/b/consumers", json=CONSUMER).json()["consumer_id"]
        r = httpx.get(f"{base}/buffers/b/next", params={"n": 2, "consumer": cid})
        assert r.status_code == 200 and len(r.json()["descriptors"]) == 2
        assert httpx.get(f"{base}/buffers/b/status").json()["draws"] == {"a": 2}
        empty = httpx.get(f"{base}/buffers/b/split/val", params={"from": 0, "n": 1, "consumer": cid})
        assert empty.status_code == 200
        assert httpx.get(f"{base}/nothing").status_code == 404
        assert httpx.put(f"{base}/buffers/b/volumes/rec%2Fv0.zarr", json=body("rec"), headers=auth).status_code == 200
        assert httpx.get(f"{base}/buffers/b/status").json()["volumes"] == 2
    finally:
        server.shutdown()


def test_worker_routes_need_the_token(tmp_path):
    s = BufferService(Ledger(tmp_path / "l.sqlite"), token="secret")
    assert call(s, "PUT", "/buffers/b", payload=CFG)[:2] == (401, {"error": "unauthorized"})
    for bad in ({}, {"Authorization": "Bearer secre"}, {"Authorization": "Bearer "}, {"authorization": "secret"}):
        assert s.handle("PUT", "/buffers/b", {}, json.dumps(CFG).encode(), bad)[0] == 401
    ok = {"Authorization": "Bearer secret"}
    assert s.handle("PUT", "/buffers/b", {}, json.dumps(CFG).encode(), ok)[0] == 200
    assert s.handle("PUT", "/assets/raw/r", {}, b"{}", {"authorization": "Bearer secret"})[0] == 200  # any case
    assert s.handle("PUT", "/buffers/b", {}, b"not json", {})[0] == 401  # refused before parsing


def test_consumer_and_read_routes_are_open(tmp_path):
    s = BufferService(Ledger(tmp_path / "l.sqlite"), token="secret")
    ok = {"Authorization": "Bearer secret"}
    s.handle("PUT", "/buffers/b", {}, json.dumps(CFG).encode(), ok)
    s.handle("POST", "/buffers/b/events", {}, json.dumps({"kind": "serving"}).encode(), ok)
    assert call(s, "POST", "/buffers/b/consumers", payload=CONSUMER)[0] == 201
    assert call(s, "GET", "/buffers/b/status")[0] == 200
    assert call(s, "GET", "/assets/raw")[0] == 200


def test_next_n_is_bounded_and_from_is_non_negative(tmp_path):
    s = svc(tmp_path)
    call(s, "PUT", "/buffers/b", payload=CFG)
    approve(s)
    call(s, "PUT", "/buffers/b/volumes/a", payload=body())
    cid = call(s, "POST", "/buffers/b/consumers", payload=CONSUMER)[1]["consumer_id"]
    assert call(s, "GET", "/buffers/b/next", {"n": "0", "consumer": cid})[0] == 422
    assert call(s, "GET", "/buffers/b/next", {"n": "100000", "consumer": cid})[0] == 422
    assert call(s, "GET", "/buffers/b/next", {"n": "1024", "consumer": cid})[0] == 200
    assert call(s, "GET", "/buffers/b/split/val", {"from": "-1", "n": "1", "consumer": cid})[0] == 422


def test_volume_levels_are_validated_and_errors_never_drop_the_connection(tmp_path):
    s = svc(tmp_path)
    call(s, "PUT", "/buffers/b", payload=CFG)
    broken = body()
    del broken["levels"][0]["shape"]
    status, out, _ = call(s, "PUT", "/buffers/b/volumes/a", payload=broken)
    assert status == 422 and "shape" in out["error"]
    no_yx = body()
    no_yx["levels"][0]["scale_nm"] = {"z": 1.0}
    status, out, _ = call(s, "PUT", "/buffers/b/volumes/a", payload=no_yx)
    assert status == 422 and "scale_nm" in out["error"]
    short = body()
    short["levels"] = short["levels"][:2]
    status, out, _ = call(s, "PUT", "/buffers/b/volumes/a", payload=short)
    assert status == 422 and "levels" in out["error"] and "4" in out["error"]
    s.ledger.put_volume = lambda *a, **k: 1 / 0
    status, out, _ = call(s, "PUT", "/buffers/b/volumes/a", payload=body())
    assert status == 500 and out["error"].startswith("ZeroDivisionError")


def test_restart_does_not_replay_the_train_stream(tmp_path):
    s = svc(tmp_path)
    call(s, "PUT", "/buffers/b", payload=CFG)
    approve(s)
    call(s, "PUT", "/buffers/b/volumes/a", payload=body())
    cid = call(s, "POST", "/buffers/b/consumers", payload=CONSUMER)[1]["consumer_id"]
    first = [
        {k: v for k, v in d.items() if k != "seq"}
        for d in call(s, "GET", "/buffers/b/next", {"n": "5", "consumer": cid})[1]["descriptors"]
    ]
    restarted = BufferService(Ledger(tmp_path / "l.sqlite"))
    again = [
        {k: v for k, v in d.items() if k != "seq"}
        for d in call(restarted, "GET", "/buffers/b/next", {"n": "5", "consumer": cid})[1]["descriptors"]
    ]
    assert again != first


def test_consumer_lookup_is_by_id(tmp_path):
    led = Ledger(tmp_path / "l.sqlite")
    led.put_buffer("b", {})
    cid = led.add_consumer("b", {**CONSUMER, "rank": 0, "mode": "local"})
    assert led.consumer("b", cid)["split"] == "train" and led.consumer("b", "nope") is None


def test_descriptor_carries_normalize(tmp_path):
    s = svc(tmp_path)
    assert call(s, "PUT", "/buffers/b", payload=CFG)[0] == 200
    approve(s)
    bounds = {"lo": [1], "hi": [200]}
    assert call(s, "PUT", "/buffers/b/volumes/a", payload={**body(), "normalize": bounds})[0] == 200
    assert call(s, "PUT", "/buffers/b/volumes/c", payload=body("c", split_planes={"test": [0]}))[0] == 200
    cid = call(s, "POST", "/buffers/b/consumers", payload=CONSUMER)[1]["consumer_id"]
    descriptors = call(s, "GET", "/buffers/b/next", {"n": "2", "consumer": cid})[1]["descriptors"]
    assert all(d["normalize"] == bounds for d in descriptors)  # only a has train planes
    test = call(s, "GET", "/buffers/b/split/test", {"from": "0", "n": "1", "consumer": cid})[1]["descriptors"]
    assert test and test[0]["volume"] == "c" and test[0]["normalize"] is None  # c registered without bounds


def test_assets_registry_and_refs_from_registered_volumes(tmp_path):
    """`PUT/GET assets/<kind>/<key>` keep what exists on disk; registering a volume references its staged
    directory and its record's raw cache for the buffer, so a retire can count what is still in use."""
    from urllib.parse import quote

    s = svc(tmp_path)
    key = quote("/staged/a", safe="")
    assert call(s, "GET", f"/assets/staged/{key}")[0] == 404
    assert call(s, "PUT", f"/assets/staged/{key}", payload=[1])[0] == 422  # a JSON object, nothing else
    assert call(s, "PUT", f"/assets/staged/{key}", payload={"record": "rec", "ok": True})[0] == 200
    status, out, _ = call(s, "GET", f"/assets/staged/{key}")
    assert status == 200 and out == {
        "kind": "staged",
        "key": "/staged/a",
        "data": {"record": "rec", "ok": True},
        "refs": [],
    }
    assert call(s, "PUT", "/buffers/b", payload=CFG)[0] == 200
    assert call(s, "PUT", "/buffers/b/volumes/a", payload=body())[0] == 200  # path /staged/a/v0.zarr, record rec
    assert call(s, "GET", f"/assets/staged/{key}")[1]["refs"] == ["b"]
    assert call(s, "GET", "/assets/raw/rec")[1] == {"kind": "raw", "key": "rec", "data": None, "refs": ["b"]}
    assert call(s, "GET", "/assets/staged")[1] == {
        "kind": "staged",
        "assets": [{"key": "/staged/a", "data": {"record": "rec", "ok": True}, "refs": ["b"]}],
        "bytes": 0,
    }
    assert call(s, "GET", "/assets/nope/x")[0] == 404


def test_records_datasets_and_plan(tmp_path):
    s = svc(tmp_path)
    ref = "a" * 40
    records = [{"path": p, "record": r} for p, r in load_records(FIXTURE_CATALOG)]
    assert call(s, "PUT", f"/records/{ref}", payload={"records": records})[1]["count"] == len(records)
    assert call(s, "PUT", "/records/main", payload={"records": []})[0] == 422
    assert call(s, "PUT", f"/records/{ref}", payload={"records": [{"path": "p"}]})[0] == 422
    assert call(s, "GET", "/catalogs")[1]["catalogs"][0]["ref"] == ref
    text = re.sub(r"ref: [0-9a-f]{40}", f"ref: {ref}", SPEC_2D_TEXT)  # the 2D fixture spec's text, at the synced ref
    status, out, _ = call(s, "POST", "/plan", payload={"spec": text})
    assert status == 200 and all(row["prepared"] == "unprepared" for row in out["rows"])
    assert all(row["rule"] == "not prepared" for row in out["rows"] if row["fit"] and row["fit"]["ok"])
    assert call(s, "PUT", f"/datasets/{U937}", payload={"state": "prepared", "crops": 16})[1]["crops"] == 16
    assert call(s, "PUT", f"/datasets/{U937}", payload={"state": "nope"})[0] == 422
    assert call(s, "PUT", f"/datasets/{U937}", payload=["state"])[0] == 422
    assert call(s, "GET", f"/datasets/{U937}")[1]["state"] == "prepared"
    assert call(s, "GET", "/datasets/absent")[0] == 404
    assert [d["id"] for d in call(s, "GET", "/datasets", {"state": "prepared"})[1]["datasets"]] == [U937]
    out = call(s, "POST", "/plan", payload={"spec": text})[1]
    by_id = {row["id"]: row for row in out["rows"]}
    assert by_id[U937]["prepared"] == "prepared" and by_id[U937]["admitted"] and by_id[U937]["weight"] > 0
    labelled = yaml.safe_load(text)  # under `labelled`, a dataset whose binding reads no label is left out
    labelled["sampling"]["filters"] = [{"name": "labelled"}]

    def fit_of_u937() -> dict:
        rows = call(s, "POST", "/plan", payload={"spec": yaml.safe_dump(labelled)})[1]["rows"]
        return next(row["fit"] for row in rows if row["id"] == U937)

    assert fit_of_u937()["ok"]
    call(s, "PUT", f"/datasets/{U937}", payload={"raw_labels": [0]})
    assert fit_of_u937()["reason"] == NO_LABELS  # the dataset's labels changed: not the plan kept from before
    # a page of the plan names each fitting dimensionality's crop and the buffer's axes, for the page to show
    mixed = yaml.safe_load(text)
    mixed["select"]["where"]["dims"] = {"in": ["2D", "3D"]}
    mixed["sampling"]["patch"]["c"] = 1
    paged_plan = call(s, "POST", "/plan", payload={"spec": yaml.safe_dump(mixed), "page": {"limit": 5}})[1]
    assert paged_plan["crop_sizes"] == {"2D": "256 × 256", "3D": "32 × 256 × 256"} and paged_plan["axes"] == "zyx"
    clash = yaml.safe_load(text)  # blocks that name two depths: refused where a definition is saved
    clash["select"]["where"]["dims"] = "any"
    clash["sampling"]["patch"]["3D+t"] = {"z": 16, "y": 256, "x": 256}
    status, out, _ = act(s, "/specs", {"spec": yaml.safe_dump(clash)})
    assert status == 422 and "one size per axis; z is 3D 32, 3D+t 16" in out["error"]
    status, out, _ = call(s, "POST", "/plan", payload={"spec": SPEC_2D_TEXT})  # the fixture's own ref is not synced
    assert status == 409 and "mia-buffers catalog sync --ref ab6a013d5da39c80651ddc845915d034b2eae82a" in out["error"]
    assert call(s, "POST", "/plan", payload={"spec": "schema_version: 2"})[0] == 422


def test_sync_datasets_route(tmp_path):
    root = tmp_path / "crops"
    write_prepared(root / "confocal-human-u937", U937)
    write_prepared(root / "tem-mouse-stale", "stale", match=False)
    s = BufferService(Ledger(tmp_path / "l.sqlite"), storage_root=root)
    s.ledger.put_dataset("busy", {"state": "in-progress"})
    assert call(s, "POST", "/sync/datasets")[1] == {"prepared": 1, "demoted": 0, "revoked_kept": 0}
    assert call(s, "GET", "/datasets/stale")[0] == 404 and call(s, "GET", "/datasets/busy")[1]["state"] == "in-progress"
    assert call(s, "GET", f"/datasets/{U937}")[1]["folder"] == "confocal-human-u937"
    assert call(s, "POST", "/sync/datasets")[0] == 200
    assert BufferService(Ledger(tmp_path / "l2.sqlite")).handle("POST", "/sync/datasets", {}, b"")[0] == 503
    worker = BufferService(Ledger(tmp_path / "l3.sqlite"), token="t", storage_root=root)
    assert worker.handle("POST", "/sync/datasets", {}, b"")[0] == 401


def test_gallery_png_route_serves_a_rounds_crops_from_its_workspace(tmp_path):
    """A round at review has published nothing: its crops are in its crop job's workspace, their overlays in its
    verify job's, and the newest attempt that has the file is the one served."""
    sha, round_id = "c" * 40, "i7-e99"
    round_dir = tmp_path / "work" / "issue-7" / round_id
    for attempt, raw in ((1, b"old"), (2, b"new")):
        (round_dir / f"crop-{sha}-{attempt}" / "crops" / "c1").mkdir(parents=True)
        (round_dir / f"crop-{sha}-{attempt}" / "crops" / "c1" / "raw.png").write_bytes(raw)
    (round_dir / f"verify-{sha}-1" / "preview" / "c1").mkdir(parents=True)
    (round_dir / f"verify-{sha}-1" / "preview" / "c1" / "overlay.png").write_bytes(b"overlay")
    (round_dir / f"verify-{sha}-2" / "preview").mkdir(parents=True)  # the second attempt drew nothing for c1
    (round_dir / f"crop-{sha}-2" / "crops" / "c2").symlink_to(round_dir / f"crop-{sha}-1" / "crops" / "c1")
    (round_dir / f"crop-{sha}-3").symlink_to(round_dir / f"crop-{sha}-1")  # no workspace of the round's
    s = BufferService(Ledger(tmp_path / "l.sqlite"), layout=layout_of(tmp_path / "work"))
    status, body, headers = s.handle("GET", f"/gallery/{round_id}/{sha}/c1/raw.png", {}, b"")
    assert (status, body, headers["Content-Type"]) == (200, b"new", "image/png")
    assert s.handle("GET", f"/gallery/{round_id}/{sha}/c1/overlay.png", {}, b"")[1] == b"overlay"
    for missing in (
        f"/gallery/{round_id}/{sha}/c2/raw.png",  # a symlink
        f"/gallery/{round_id}/{'d' * 40}/c1/raw.png",  # another snippets commit
        f"/gallery/i8-e99/{sha}/c1/raw.png",  # another dataset
        f"/gallery/{round_id}/{sha}/..%2F..%2Fc1/raw.png",
        f"/gallery/{round_id}/{sha}/.hidden/raw.png",
        f"/gallery/{round_id}/{sha}/c1/crop.json",
        f"/gallery/..%2Fissue-7/{sha}/c1/raw.png",
    ):
        assert s.handle("GET", missing, {}, b"")[0] == 404, missing
    without = BufferService(Ledger(tmp_path / "l2.sqlite"))
    assert without.handle("GET", f"/gallery/{round_id}/{sha}/c1/raw.png", {}, b"")[0] == 503


def test_crop_png_route_serves_storage_root_only(tmp_path):
    root = tmp_path / "crops"
    (root / "confocal-human-u937" / "c1").mkdir(parents=True)
    (root / "confocal-human-u937" / "c1" / "overlay.png").write_bytes(b"png")
    (root / "confocal-human-u937" / "c1" / "raw.png").symlink_to(root / "confocal-human-u937" / "c1" / "overlay.png")
    s = BufferService(Ledger(tmp_path / "l.sqlite"), storage_root=root)
    status, body, headers = s.handle("GET", "/crops/confocal-human-u937/c1/overlay.png", {}, b"")
    assert (status, body, headers["Content-Type"]) == (200, b"png", "image/png")
    assert s.handle("GET", "/crops/confocal-human-u937/c1/raw.png", {}, b"")[0] == 404  # a symlink
    assert s.handle("GET", "/crops/confocal-human-u937/c2/overlay.png", {}, b"")[0] == 404
    assert s.handle("GET", "/crops/..%2F..%2Fetc/c1/overlay.png", {}, b"")[0] == 404
    assert s.handle("GET", "/crops/.hidden/c1/overlay.png", {}, b"")[0] == 404
    assert s.handle("GET", "/crops/confocal-human-u937/c1/labels.png", {}, b"")[0] == 404
    assert BufferService(Ledger(tmp_path / "l2.sqlite")).handle("GET", "/crops/a/b/raw.png", {}, b"")[0] == 503


def test_a_job_address_that_leaves_the_records_root_is_refused(tmp_path):
    """With the records in a root of their own, a record is served from there, and an address still cannot name
    a file beside that root or in the work root."""
    from mia_core.layout import Layout

    work, where = tmp_path / "work", "issue-12/i12-e345/match-1"
    layout = Layout(work_root=work, state_dir=tmp_path / "state", records_root=tmp_path / "records")
    path = layout.record_file(where)
    assert path == tmp_path / "records" / f"{where}.json.gz"
    path.parent.mkdir(parents=True)
    path.write_bytes(gzip.compress(b"{}"))
    (tmp_path / "x.json.gz").write_bytes(path.read_bytes())  # beside the records root
    (work / "issue-12").mkdir(parents=True)
    (work / "issue-12" / "x.json.gz").write_bytes(path.read_bytes())  # in the work root, where no record is
    s = BufferService(Ledger(tmp_path / "l.sqlite"), layout=layout)
    assert s.handle("GET", f"/jobs/{where}", {}, b"")[0] == 200
    for missing in ("/jobs/../x", "/jobs/%2E%2E/x", "/jobs/issue-12/..%2F..%2Fx", "/jobs/issue-12/x"):
        assert s.handle("GET", missing, {}, b"")[0] == 404, missing


def test_job_record_route_serves_the_file_as_it_is_and_nothing_outside_the_records(tmp_path, monkeypatch):
    """A job's record goes out as the gzip on disk, under the address of its workspace; an address that leaves the
    records directory, names a symlink or names nothing is a 404."""
    work, where = tmp_path / "work", "issue-12/i12-e345/match-1"
    record = {"schema": 1, "request": {"name": "match", "command": "claude -p …"}, "outcome": {"state": "DONE"}}
    path = layout_of(work).record_file(where)
    path.parent.mkdir(parents=True)
    path.write_bytes(gzip.compress(json.dumps(record).encode()))
    path.with_name("linked.json.gz").symlink_to(path)
    (work / "secret.json.gz").write_bytes(path.read_bytes())  # beside the records, not among them
    (work / "_jobs" / "out").symlink_to(work)  # a directory that leads out of the records
    s = BufferService(Ledger(tmp_path / "l.sqlite"), layout=layout_of(work))
    status, body, headers = s.handle("GET", f"/jobs/{where}", {}, b"")
    assert status == 200 and body == path.read_bytes() and json.loads(gzip.decompress(body)) == record
    assert headers == {"Content-Type": "application/json", "Content-Encoding": "gzip", "Cache-Control": "no-cache"}
    for missing in (
        "/jobs/../secret",
        "/jobs/%2E%2E/secret",
        "/jobs/issue-12/..%2F..%2Fsecret",
        f"/jobs/issue-12/../{where}",
        f"/jobs/{path.with_suffix('').with_suffix('')}",  # an absolute path
        f"/jobs//{where}",
        f"/jobs/{where}/",
        "/jobs/issue-12/i12-e345/.match-1",
        "/jobs/issue-12/i12-e345/match-1%0A",
        "/jobs/issue-12/i12-e345/linked",  # a symlink
        "/jobs/out/secret",
        "/jobs/issue-12/i12-e345/match-2",  # a job that left no record
        "/jobs/issue-12/i12-e345",  # a directory
        "/jobs/",
    ):
        assert s.handle("GET", missing, {}, b"")[0] == 404, missing
    assert BufferService(Ledger(tmp_path / "l2.sqlite")).handle("GET", f"/jobs/{where}", {}, b"")[0] == 503

    server = make_server(s, "127.0.0.1", 0)  # over a socket the gzip goes out untouched and a client inflates it
    threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True).start()
    try:
        with httpx.stream("GET", f"http://127.0.0.1:{server.server_address[1]}/jobs/{where}") as answer:
            assert answer.headers["content-encoding"] == "gzip" and b"".join(answer.iter_raw()) == path.read_bytes()
        assert httpx.get(f"http://127.0.0.1:{server.server_address[1]}/jobs/{where}").json() == record
    finally:
        server.shutdown()
    monkeypatch.setattr(api_module, "JOB_RECORD_LIMIT", len(body) - 1)  # a record over the cap is never sent cut
    assert s.handle("GET", f"/jobs/{where}", {}, b"")[0] == 500


def test_sync_keeps_a_row_prepared_during_the_scan(tmp_path, monkeypatch):
    root = tmp_path / "crops"
    write_prepared(root / "u937", U937)
    s = BufferService(Ledger(tmp_path / "l.sqlite"), storage_root=root)
    s.ledger.put_dataset("old", {"state": "prepared"})

    def scan_while_set_stage_runs(path):
        s.ledger.put_dataset("late", {"state": "prepared"})  # mia-data's set_stage("done"), after the scan passed
        return {}

    monkeypatch.setattr("mia_buffers.api.scan_storage", scan_while_set_stage_runs)
    assert call(s, "POST", "/sync/datasets")[1] == {"prepared": 0, "demoted": 1, "revoked_kept": 0}
    assert s.ledger.dataset("late")["state"] == "prepared" and s.ledger.dataset("old") is None


def test_records_with_a_shared_or_integer_id_all_land(tmp_path):
    s = svc(tmp_path)
    ref = "a" * 40
    records = [
        {"path": "datasets/a.yaml", "record": {"id": "same"}},
        {"path": "datasets/b.yaml", "record": {"id": "same"}},
        {"path": "datasets/c.yaml", "record": {"id": 2024}},
    ]
    assert call(s, "PUT", f"/records/{ref}", payload={"records": records}) == (200, {"ref": ref, "count": 3}, {})
    assert [path for path, _ in s.ledger.records(ref)] == ["datasets/a.yaml", "datasets/b.yaml", "datasets/c.yaml"]


def test_sync_refuses_a_missing_or_empty_storage_root(tmp_path):
    led = Ledger(tmp_path / "l.sqlite")
    led.put_dataset("rec", {"state": "prepared", "folder": "rec"})
    for root in (tmp_path / "unmounted", tmp_path / "empty"):
        if root.name == "empty":
            root.mkdir()
        status, out, _ = call(BufferService(led, storage_root=root), "POST", "/sync/datasets")
        assert status == 503 and out == {"error": f"storage_root {root} is missing or empty; not syncing"}
    assert led.dataset("rec")["state"] == "prepared"


def test_sync_409_while_running(tmp_path):
    root = tmp_path / "crops"
    write_prepared(root / "u937", U937)
    s = BufferService(Ledger(tmp_path / "l.sqlite"), storage_root=root)
    with s._sync_lock:
        status, out, _ = call(s, "POST", "/sync/datasets")
    assert status == 409 and out == {"error": "a sync is running"}
    assert s.ledger.datasets() == []


def buffers_cfg(tmp_path, local_root):
    return make_cfg(tmp_path, paths={"local_root": str(local_root) if local_root else None})


def test_open_ledger_refuses_a_missing_ledger_when_backups_exist(tmp_path):
    cfg = buffers_cfg(tmp_path, tmp_path / "local")
    backups = cfg.paths.state_dir / "backups"
    for stamp in ("20261001T000000Z", "20261024T120000Z"):
        Ledger(backups / f"buffers-{stamp}.sqlite").put_buffer("b", {"x": 1})
    with pytest.raises(RuntimeError, match="buffers-20261024T120000Z.sqlite") as err:
        open_ledger(cfg)
    assert str(ledger_path(cfg)) in str(err.value) and not ledger_path(cfg).exists()


def test_open_ledger_first_install_starts_empty(tmp_path):
    led = open_ledger(buffers_cfg(tmp_path, tmp_path / "local"))
    assert led.catalogs() == [] and led.datasets() == []


def test_prune_backups_keeps_the_newest(tmp_path):
    for i in range(50):
        (tmp_path / f"buffers-2026010100{i:02d}00Z.sqlite").write_text("")
    prune_backups(tmp_path, keep=48)
    assert len(list(tmp_path.glob("buffers-*.sqlite"))) == 48
    assert not (tmp_path / "buffers-20260101000000Z.sqlite").exists()


def test_serve_refuses_without_local_root(tmp_path):
    with pytest.raises(RuntimeError, match="local_root"):
        ledger_path(buffers_cfg(tmp_path, None))


def test_serve_refuses_a_network_root(tmp_path, monkeypatch):
    monkeypatch.setattr("mia_core.fs.mount_type", lambda path, mounts=None: "nfs4")
    with pytest.raises(RuntimeError, match="network filesystem"):
        open_ledger(buffers_cfg(tmp_path, tmp_path / "local"))


def test_volume_refs_are_keyed_by_artifact(tmp_path):
    s = svc(tmp_path)
    call(s, "PUT", "/buffers/b", payload=CFG)
    call(s, "PUT", "/buffers/b/volumes/a", payload={**body(), "artifact": "art1"})
    assert call(s, "GET", "/assets/staged/art1")[1]["refs"] == ["b"]
    call(s, "PUT", "/buffers/b/volumes/c", payload=body("c"))  # no artifact: the directory
    assert call(s, "GET", "/assets/staged/%2Fstaged%2Fc")[1]["refs"] == ["b"]


def test_assets_merge_filter_and_totals(tmp_path):
    s = svc(tmp_path)
    assert call(s, "PUT", "/assets/staged/a1", payload={"state": "staging", "record": "rec", "job": "7"})[0] == 200
    status, out, _ = call(s, "PUT", "/assets/staged/a1", payload={"state": "ready", "bytes": 100})
    assert status == 200 and out == {
        "kind": "staged",
        "key": "a1",
        "data": {"state": "ready", "record": "rec", "job": "7", "bytes": 100},
    }
    call(s, "PUT", "/assets/staged/a2", payload={"state": "evicted", "record": "rec", "bytes": 50})
    status, out, _ = call(s, "PUT", "/assets/staged/a1", payload={"state": "gone"})
    assert status == 422 and "state must be one of" in out["error"]
    assert call(s, "PUT", "/assets/staged/a1", payload=[1])[0] == 422
    assert s.handle("PUT", "/assets/staged/a1", {}, b"not json")[0] == 422
    status, out, _ = call(s, "GET", "/assets/staged", {"state": "ready"})
    assert status == 200 and [a["key"] for a in out["assets"]] == ["a1"] and out["bytes"] == 100
    assert [a["key"] for a in call(s, "GET", "/assets/staged", {"record": "rec"})[1]["assets"]] == ["a1", "a2"]


def test_locks_route_lists_holders(tmp_path):
    locks = LockDir(tmp_path / "locks")
    assert locks.take("raw", "rec", "job-1", 900)
    s = BufferService(Ledger(tmp_path / "l.sqlite"), token="t", locks=locks)
    status, out, _ = call(s, "GET", "/locks")  # a read route: no token
    assert status == 200 and [(h["kind"], h["key"], h["owner"], h["stale"]) for h in out["locks"]] == [
        ("raw", "rec", "job-1", False)
    ]
    assert call(svc(tmp_path / "other"), "GET", "/locks")[1] == {"locks": []}


def test_sync_assets_skips_a_missing_or_empty_root(tmp_path):
    raw = tmp_path / "raw"
    (raw / "rec").mkdir(parents=True)
    (raw / "rec" / "k").write_bytes(b"x" * 8)
    led = Ledger(tmp_path / "l.sqlite")
    led.put_asset("staged", "art", {"state": "ready", "bytes": 5})
    led.put_asset("raw", "gone", {"state": "ready", "bytes": 5})
    s = BufferService(led, raw_root=raw, staged_root=tmp_path / "unmounted")
    status, out, _ = call(s, "POST", "/sync/assets")
    assert status == 200 and out == {
        "scanned": 1,
        "new": 1,
        "missing": 1,
        "dropped": 0,
        "building": [],
        "empty": [],
        "skipped": ["staged"],
    }
    assert led.asset("staged", "art")["state"] == "ready" and led.asset("raw", "gone")["state"] == "missing"
    assert led.asset("raw", "rec")["state"] == "ready" and led.asset("raw", "rec")["bytes"] == 8
    assert BufferService(led).handle("POST", "/sync/assets", {}, b"")[0] == 503
    worker = BufferService(led, token="t", raw_root=raw)
    assert worker.handle("POST", "/sync/assets", {}, b"")[0] == 401


def test_sync_assets_is_exclusive(tmp_path):
    s = BufferService(Ledger(tmp_path / "l.sqlite"), raw_root=tmp_path / "raw", staged_root=tmp_path / "staged")
    with s._sync_lock:
        status, out, _ = call(s, "POST", "/sync/assets")
    assert status == 409 and out == {"error": "a sync is running"}


AUTH = {"Authorization": "Bearer t"}


def worker(s, method, path, payload=None):
    return s.handle(method, path, {}, json.dumps(payload).encode() if payload is not None else b"", AUTH)


def test_records_route_defaults_to_the_newest_ref(tmp_path):
    s = svc(tmp_path)
    assert call(s, "GET", "/records")[:2] == (404, {"error": "no catalog synced"})
    old, new = "a" * 40, "b" * 40
    call(s, "PUT", f"/records/{old}", payload={"records": [{"path": "x.yaml", "record": {"id": "x"}}]})
    call(s, "PUT", f"/records/{new}", payload={"records": [{"path": "y.yaml", "record": {"id": "y"}}]})
    status, out, _ = call(s, "GET", "/records")
    assert status == 200 and out == {"ref": new, "records": [{"path": "y.yaml", "record": {"id": "y"}}]}
    assert call(s, "GET", "/records", {"ref": old})[1]["records"][0]["path"] == "x.yaml"
    assert call(s, "GET", "/records", {"ref": "c" * 40})[0] == 404


def test_status_board_routes(tmp_path):
    s = BufferService(Ledger(tmp_path / "l.sqlite"), token="t")
    worker(s, "PUT", "/buffers/b", CFG)
    assert call(s, "PUT", "/buffers/b/datasets/rec", payload={"status": "staging"})[0] == 401
    status, out, _ = worker(s, "PUT", "/buffers/b/datasets/rec", {"status": "staging", "job": "j1"})
    assert status == 200 and out["status"] == "staging" and out["job"] == "j1"
    status, out, _ = worker(s, "PUT", "/buffers/b/datasets/rec", {"status": "done"})
    assert status == 422 and "status must be one of" in out["error"]
    assert worker(s, "PUT", "/buffers/b/datasets/rec", {"status": "failed", "nope": 1})[0] == 422
    assert worker(s, "PUT", "/buffers/zz/datasets/rec", {"status": "failed"})[0] == 404
    worker(s, "PUT", "/buffers/b/datasets/rec", {"status": "failed", "reason": "boom"})
    rows = call(s, "GET", "/buffers/b/datasets")[1]["datasets"]
    assert [(row["record"], row["status"], row["reason"], row["job"]) for row in rows] == [
        ("rec", "failed", "boom", None)
    ]
    assert call(s, "POST", "/buffers/b/events", payload={"kind": "planning"})[0] == 401
    status, out, _ = worker(s, "POST", "/buffers/b/events", {"kind": "planning", "issue": 3, "event_id": "e1"})
    assert status == 200 and out["seq"] == 1 and out["detail"] == "" and out["issue"] == 3
    # a stage write scheduled before the event was renamed sends it as `needs-human`: it is stored as `stopped`
    worker(s, "POST", "/buffers/b/events", {"kind": "needs-human", "detail": "why"})
    status, out, _ = worker(s, "POST", "/buffers/b/events", {"kind": "exploded"})
    assert status == 422 and "kind must be one of" in out["error"]
    events = call(s, "GET", "/buffers/b/events")[1]["events"]
    assert [(event["seq"], event["kind"]) for event in events] == [(1, "planning"), (2, "stopped")]
    assert call(s, "GET", "/buffers")[1]["buffers"][0]["latest_event"]["kind"] == "stopped"
    # a round's `planning` and `plan-review` come before its buffer config: the events routes need none
    assert worker(s, "POST", "/buffers/early/events", {"kind": "planning"})[0] == 200
    assert [event["kind"] for event in call(s, "GET", "/buffers/early/events")[1]["events"]] == ["planning"]


def test_a_buffer_at_the_staged_gate_reads_working_while_datasets_are_still_to_be_staged(tmp_path):
    """A round is offered at `staged` once enough of its weight has finished, and its other datasets go on being
    staged: nothing waits for a person until the last of them landed. The buffer reads `working` while the board
    of its version at `staged` holds a dataset with a job or waiting for a slot, and `needs human` once it holds
    none; Approve is offered throughout. The page hears of the board row that changes the status."""
    s = BufferService(Ledger(tmp_path / "l.sqlite"), token="t")
    worker(s, "PUT", "/subjects/buffer/9", {"key": "pool", "stage": "staged"})
    worker(s, "PUT", "/buffers/i9-e4", CFG)
    worker(s, "POST", "/buffers/i9-e4/events", {"kind": "staged", "issue": 9})
    worker(s, "PUT", "/buffers/i9-e4/datasets/a", {"status": "servable"})
    worker(s, "PUT", "/buffers/i9-e4/datasets/locked", {"status": "waiting-lock"})  # waits outside the round
    worker(s, "PUT", "/buffers/i9-e2", CFG)  # an earlier round's version, ended with a job on its board
    worker(s, "POST", "/buffers/i9-e2/events", {"kind": "retired", "issue": 9})
    worker(s, "PUT", "/buffers/i9-e2/datasets/a", {"status": "staging"})
    for outside in ("waiting-host", "waiting-retry"):  # a host that rests, an attempt that waits for its time
        worker(s, "PUT", f"/buffers/i9-e4/datasets/{outside}", {"status": outside})
    assert call(s, "GET", "/subjects/buffer/pool")[1]["status"] == "needs human"
    for unfinished in ("pending", "staging", "waiting-slot"):
        worker(s, "PUT", "/buffers/i9-e4/datasets/b", {"status": unfinished})
        view = call(s, "GET", "/subjects/buffer/pool")[1]
        assert (view["status"], view["phase"]) == ("working", "waiting") and "approve" in view["actions"]
    assert call(s, "GET", "/subjects", {"status": "working"})[1]["counts"]["buffer"] == {"working": 1}
    told = len(s.changes._recent)
    worker(s, "PUT", "/buffers/i9-e4/datasets/b", {"status": "servable"})
    assert call(s, "GET", "/subjects/buffer/pool")[1]["status"] == "needs human"
    assert [change[1:] for change in list(s.changes._recent)[told:]] == [("buffer", 9)]
    worker(s, "PUT", "/buffers/i9-e4/datasets/a", {"status": "failed"})  # a row that changes no status: no word
    assert len(s.changes._recent) == told + 1


def test_retire_route_archives_and_frees_refs(tmp_path):
    s = BufferService(Ledger(tmp_path / "l.sqlite"), token="t", archive_dir=tmp_path / "archive")
    worker(s, "PUT", "/buffers/b", CFG)
    approve(s)
    worker(s, "PUT", "/buffers/b/volumes/a", {**body(), "artifact": "art1"})
    cid = call(s, "POST", "/buffers/b/consumers", payload=CONSUMER)[1]["consumer_id"]
    call(s, "GET", "/buffers/b/next", {"n": "3", "consumer": cid})
    assert call(s, "DELETE", "/buffers/b/refs")[0] == 401
    status, out, _ = worker(s, "DELETE", "/buffers/b/refs")
    archive = tmp_path / "archive" / "b.draws.jsonl.gz"
    assert status == 200 and out == {"refs": 2, "draws": 3, "archive": str(archive)}
    with gzip.open(archive, "rt") as fh:
        assert [json.loads(line)["seq"] for line in fh] == [1, 2, 3]
    assert call(s, "GET", "/assets/staged/art1")[0] == 404  # no row and no reference left
    assert call(s, "GET", "/buffers/b/status")[1]["volumes"] == 1  # the page still shows the retired buffer
    assert worker(s, "DELETE", "/buffers/zz/refs")[0] == 404


def test_events_accept_sourcing_and_staged(tmp_path):
    """The staged gate's lifecycle: `sourcing` when sourcing starts, `staged` at the gate (spec §15)."""
    s = BufferService(Ledger(tmp_path / "l.sqlite"))
    call(s, "PUT", "/buffers/b", payload=CFG)
    assert worker(s, "POST", "/buffers/b/events", {"kind": "sourcing"})[0] == 200
    assert worker(s, "POST", "/buffers/b/events", {"kind": "staged"})[0] == 200
    assert [e["kind"] for e in call(s, "GET", "/buffers/b/events")[1]["events"]] == ["sourcing", "staged"]


def test_only_an_approved_buffer_serves(tmp_path):
    """Serving needs an affirmative authorization (spec autonomous-gates §3): the version's state must be
    `serving` (spec buffer-states §3.2). Anything else is 409 with a reason; `retired` is 410; no events is 409."""
    s = BufferService(Ledger(tmp_path / "l.sqlite"))
    call(s, "PUT", "/buffers/b", payload=CFG)
    call(s, "PUT", "/buffers/b/volumes/a", payload=body())
    no_events = (409, {"error": "buffer has no approved event"})
    assert call(s, "POST", "/buffers/b/consumers", payload=CONSUMER)[:2] == no_events
    for kind in ("planning", "plan-review", "sourcing", "staged"):
        worker(s, "POST", "/buffers/b/events", {"kind": kind})
        waiting = (409, {"error": "buffer not approved"})
        assert call(s, "GET", "/buffers/b/next", {"consumer": "x"})[:2] == waiting, kind
        assert call(s, "GET", "/buffers/b/split/val", {"consumer": "x"})[:2] == waiting, kind
        assert call(s, "POST", "/buffers/b/consumers", payload=CONSUMER)[:2] == waiting, kind
    worker(s, "POST", "/buffers/b/events", {"kind": "stopped", "detail": "why"})
    needs = (409, {"error": "buffer stopped"})
    assert call(s, "POST", "/buffers/b/consumers", payload=CONSUMER)[:2] == needs
    assert call(s, "GET", "/buffers/b/status")[0] == 200 and call(s, "GET", "/buffers/b/events")[0] == 200
    worker(s, "POST", "/buffers/b/events", {"kind": "serving"})
    cid = call(s, "POST", "/buffers/b/consumers", payload=CONSUMER)[1]["consumer_id"]
    assert call(s, "GET", "/buffers/b/next", {"consumer": cid})[0] == 200
    worker(s, "POST", "/buffers/b/events", {"kind": "stopped", "detail": "degraded"})
    assert call(s, "GET", "/buffers/b/next", {"consumer": cid})[:2] == needs
    worker(s, "POST", "/buffers/b/events", {"kind": "retired"})
    assert call(s, "GET", "/buffers/b/next", {"consumer": cid})[:2] == (410, {"error": "buffer retired"})


def test_a_retired_buffer_serves_no_consumer(tmp_path):
    s = BufferService(Ledger(tmp_path / "l.sqlite"))
    call(s, "PUT", "/buffers/b", payload=CFG)
    call(s, "PUT", "/buffers/b/volumes/a", payload=body())
    call(s, "POST", "/buffers/b/events", payload={"kind": "serving"})
    cid = call(s, "POST", "/buffers/b/consumers", payload=CONSUMER)[1]["consumer_id"]
    call(s, "POST", "/buffers/b/events", payload={"kind": "retired"})
    gone = (410, {"error": "buffer retired"})
    assert call(s, "GET", "/buffers/b/next", {"consumer": cid})[:2] == gone
    assert call(s, "GET", "/buffers/b/split/val", {"consumer": cid})[:2] == gone
    assert call(s, "POST", "/buffers/b/consumers", payload=CONSUMER)[:2] == gone
    assert call(s, "GET", "/buffers/b/status")[0] == 200  # the page still reads it


def test_status_stats_pyramids_and_next_skips_missing(tmp_path, monkeypatch):
    staged = tmp_path / "staged"
    s = BufferService(Ledger(tmp_path / "l.sqlite"), staged_root=staged)
    call(s, "PUT", "/buffers/b", payload=CFG)
    approve(s)
    for vid in ("a", "c"):
        (staged / vid / "v0.zarr").mkdir(parents=True)
        call(s, "PUT", f"/buffers/b/volumes/{vid}", payload={**body(vid), "path": str(staged / vid / "v0.zarr")})
    out = call(s, "GET", "/buffers/b/status")[1]
    assert out["missing"] == [] and out["servable"] == {"train": 2, "val": 2}
    shutil.rmtree(staged / "c")
    seen = []
    real_exists = __import__("os").path.exists
    monkeypatch.setattr("mia_buffers.api.os.path.exists", lambda path: seen.append(path) or real_exists(path))
    out = call(s, "GET", "/buffers/b/status")[1]
    assert out["missing"] == ["c"] and out["servable"] == {"train": 1, "val": 1} and out["volumes"] == 2
    assert len(seen) == 2  # each volume's path once per call
    cid = call(s, "POST", "/buffers/b/consumers", payload=CONSUMER)[1]["consumer_id"]
    descriptors = call(s, "GET", "/buffers/b/next", {"n": "50", "consumer": cid})[1]["descriptors"]
    assert {d["volume"] for d in descriptors} == {"a"}
    (staged / "c" / "v0.zarr").mkdir(parents=True)  # back on disk: the next status serves it again
    assert call(s, "GET", "/buffers/b/status")[1]["missing"] == []
    assert call(s, "GET", "/buffers/b/status")[1]["servable"] == {"train": 2, "val": 2}


def test_status_without_a_staged_root_does_not_stat(tmp_path, monkeypatch):
    s = svc(tmp_path)  # a dev service has no disk view: every registered volume stays servable
    call(s, "PUT", "/buffers/b", payload=CFG)
    call(s, "PUT", "/buffers/b/volumes/a", payload=body())

    def boom(path):
        raise AssertionError(f"stat {path}")

    monkeypatch.setattr("mia_buffers.api.os.path.exists", boom)
    out = call(s, "GET", "/buffers/b/status")[1]
    assert out["missing"] == [] and out["servable"] == {"train": 1, "val": 1}


def test_buffers_list_does_not_stat(tmp_path, monkeypatch):
    s = BufferService(Ledger(tmp_path / "l.sqlite"), staged_root=tmp_path / "staged")
    call(s, "PUT", "/buffers/b", payload=CFG)
    call(s, "PUT", "/buffers/b/volumes/a", payload=body())  # its path does not exist
    call(s, "GET", "/buffers/b/status")  # marks it missing

    def boom(path):
        raise AssertionError(f"stat {path}")

    monkeypatch.setattr("mia_buffers.api.os.path.exists", boom)
    monkeypatch.setattr("os.path.exists", boom)
    status, out, _ = call(s, "GET", "/buffers")
    assert status == 200 and [row["id"] for row in out["buffers"]] == ["b"]
    assert out["buffers"][0]["missing"] == 1 and out["buffers"][0]["servable"] == {"train": 0, "val": 0}


def test_buffer_config_takes_the_lifecycle_fields(tmp_path):
    s = svc(tmp_path)
    recipe = {"tensorizer": "muvit-2d", "params": {}, "harness_commit": "c", "env_digest": "d"}
    lifecycle = {"recipe": recipe, "plan_hash": "p", "idle_hours": 1.5, "retire_after_days": 2, "auto_approve": True}
    assert call(s, "PUT", "/buffers/b", payload={**CFG, **lifecycle})[0] == 200
    config = call(s, "GET", "/buffers/b/status")[1]["config"]
    assert {key: config[key] for key in lifecycle} == {**lifecycle, "retire_after_days": 2.0}
    assert call(s, "PUT", "/buffers/d", payload=CFG)[0] == 200
    defaults = call(s, "GET", "/buffers/d/status")[1]["config"]
    assert (defaults["idle_hours"], defaults["retire_after_days"], defaults["auto_approve"]) == (72, 365, False)


# --- the page's routes: static files, meta, usage, the keeper's last pass ----------------------------------


def test_root_serves_the_page_and_ui_files(tmp_path):
    ui = tmp_path / "ui"
    ui.mkdir()
    (ui / "index.html").write_text("<!doctype html><title>t</title>")
    (ui / "app.js").write_text("let a = 1;")
    (ui / "notes.txt").write_text("not served")
    s = BufferService(Ledger(tmp_path / "l.sqlite"), ui_dir=ui)
    assert call(s, "GET", "/") == (
        200,
        b"<!doctype html><title>t</title>",
        {"Content-Type": "text/html; charset=utf-8", "Cache-Control": "no-cache"},
    )
    # a module is asked for again on every load: the page never runs files of two deployments together
    assert call(s, "GET", "/ui/app.js") == (
        200,
        b"let a = 1;",
        {"Content-Type": "text/javascript", "Cache-Control": "no-cache"},
    )
    assert call(s, "GET", "/ui/notes.txt")[0] == 404  # not one of the served suffixes
    assert call(s, "GET", "/ui/missing.css")[0] == 404
    assert call(svc(tmp_path), "GET", "/")[0] == 404  # no ui_dir: no page

    server = make_server(s, "127.0.0.1", 0)
    threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True).start()
    base = f"http://127.0.0.1:{server.server_address[1]}"
    try:
        page = httpx.get(f"{base}/")
        assert page.status_code == 200 and page.headers["content-type"] == "text/html; charset=utf-8"
        assert page.content == b"<!doctype html><title>t</title>"
        meta = httpx.get(f"{base}/meta")  # a dict still goes out as JSON
        assert meta.headers["content-type"] == "application/json" and meta.json()["service_url"] is None
        assert httpx.get(f"{base}/keeper").json() is None  # JSON null, not an empty body
    finally:
        server.shutdown()


def test_ui_route_refuses_traversal(tmp_path):
    ui = tmp_path / "ui"
    ui.mkdir()
    (tmp_path / "secret.html").write_text("no")
    (ui / ".hidden.js").write_text("no")
    s = BufferService(Ledger(tmp_path / "l.sqlite"), ui_dir=ui)
    for path in (
        "/ui/..%2Fsecret.html",
        "/ui/%2E%2E%2Fsecret.html",
        "/ui/../secret.html",
        "/ui/.hidden.js",
        "/ui/..",
        "/ui/a%00.js",
        "/ui/sub/x.js",
        "/ui/",
    ):
        assert call(s, "GET", path)[0] == 404, path


def test_meta_route(tmp_path):
    empty = call(svc(tmp_path), "GET", "/meta")[1]
    assert empty == {
        "buffers_repo": None,
        "datasets_repo": None,
        "catalog_repo": None,
        "service_url": None,
        "datasets_workflow_url": None,
        "version": None,
        "address_pattern": None,
        "snippet_address_pattern": None,
        "roots": {},
        "root_paths": {},
        "quota": {},
        "keeper": {},
        "sourcing": {},
        "host_slots": {},
        "disk": {"free": 0, "total": 0, "root": "", "error": "", "short": False},
        "auto_approve": False,
        "lines": {
            "dataset": ["new", "matching", "developing", "testing", "review", "merging", "done"],
            "buffer": ["new", "planning", "plan-review", "sourcing", "staged", "serving", "retired"],
            "prep": ["new", "requested", "done"],
        },
    }
    from mia_buffers.api import page_meta

    cfg = make_cfg(tmp_path, paths={"staged_root": {"path": str(tmp_path / "staged"), "url": "https://fg/staged"}})
    linked = make_cfg(tmp_path, harness={"dir": {"path": str(tmp_path / "harness"), "url": "https://fg/snippets"}})
    meta = page_meta(cfg)
    assert set(meta) | {"disk"} == set(empty) and meta["buffers_repo"] == cfg.github.buffers_repo
    assert (meta["datasets_repo"], meta["catalog_repo"]) == (cfg.github.datasets_repo, cfg.github.catalog_repo)
    assert meta["service_url"] == cfg.service.url
    assert meta["sourcing"] == {"parallel": cfg.autonomy.root.max_concurrent_jobs}
    assert meta["host_slots"] == {"start": 3, "max": 12, "adaptive": False}
    assert meta["datasets_workflow_url"] is None
    cfg.temporal.ui_url = "https://temporal.example.org:8443/"
    repo = quote(cfg.github.datasets_repo, safe="")
    assert page_meta(cfg)["datasets_workflow_url"] == (
        f"https://temporal.example.org:8443/namespaces/mia-data/workflows/mia-data%2F{repo}%2Fissue-"
    )
    assert meta["roots"] == {
        "work_root": None,
        "storage_root": None,
        "raw_root": None,
        "records_root": None,
        "evidence_root": None,
        "staged_root": "https://fg/staged",
        "harness_dir": None,
    }
    assert (meta["address_pattern"], meta["snippet_address_pattern"]) == (
        r"^issue-(\d+)/",
        r"^[^/]+__[^/]+/issue-(\d+)/",
    )
    places = {root: str(path) for root, path in cfg.paths.shared().items()}
    assert meta["root_paths"] == {**places, "harness_dir": str(tmp_path / "harness")}
    # `harness.dir` as {path, url}: the checkout is where it was, and the page gets its URL
    assert linked.harness.dir == cfg.harness.dir and page_meta(linked)["roots"]["harness_dir"] == "https://fg/snippets"
    assert page_meta(linked)["root_paths"] == meta["root_paths"]
    assert meta["root_paths"]["staged_root"] == str(tmp_path / "staged")
    assert meta["quota"] == {"raw_bytes": 0, "staged_bytes": 0, "headroom_bytes": 200e9, "hold_hours": 48}
    assert meta["keeper"] == {"minutes": 30, "catalog_sync_hours": 24}
    # the room of the share is read when the route is asked, never kept with what mia.yaml says
    served = call(BufferService(Ledger(tmp_path / "m.sqlite"), meta=meta), "GET", "/meta")[1]
    assert served == {**meta, "disk": empty["disk"]}


def test_usage_live_and_materialised(tmp_path, monkeypatch):
    import time as time_module
    from datetime import UTC, datetime

    s = BufferService(Ledger(tmp_path / "l.sqlite"), token="t", archive_dir=tmp_path / "archive")
    worker(s, "PUT", "/buffers/b", CFG)
    approve(s)
    assert call(s, "GET", "/usage/zz")[0] == 404
    one, two = (call(s, "POST", "/buffers/b/consumers", payload=CONSUMER)[1]["consumer_id"] for _ in range(2))
    assert call(s, "GET", "/buffers/b/next", {"consumer": one})[0] == 204  # no volume yet: two empty answers
    assert call(s, "GET", "/buffers/b/split/val", {"consumer": one})[0] == 204
    worker(s, "PUT", "/buffers/b/volumes/a", body())
    yesterday = time_module.time() - 86400
    with monkeypatch.context() as patched:
        patched.setattr("mia_buffers.ledger.time.time", lambda: yesterday)
        call(s, "GET", "/buffers/b/next", {"n": "2", "consumer": one})
    call(s, "GET", "/buffers/b/next", {"n": "3", "consumer": one})
    call(s, "GET", "/buffers/b/next", {"n": "1", "consumer": two})
    today = datetime.now(UTC).strftime("%Y-%m-%d")
    before = datetime.fromtimestamp(yesterday, UTC).strftime("%Y-%m-%d")
    expected = [
        {"day": before, "draws": 2, "consumers": 1, "empty": 0},
        {"day": today, "draws": 4, "consumers": 2, "empty": 2},
    ]
    status, out, _ = call(s, "GET", "/usage/b")
    assert status == 200 and out == {
        "buffer": "b",
        "days": expected,
        "last_hour": {"draws": 4, "requests": 2, "empty": 2},  # requests and empty answers share a unit
        "max_empty_fraction": 0.05,
    }
    assert worker(s, "DELETE", "/buffers/b/refs")[1]["draws"] == 6
    assert s.ledger.max_seq("b") == 0  # the draws are gone, the days stay
    assert call(s, "GET", "/usage/b")[1]["days"] == expected


def test_keeper_kv_routes(tmp_path):
    s = BufferService(Ledger(tmp_path / "l.sqlite"), token="t")
    assert call(s, "GET", "/keeper")[:2] == (200, b"null")
    assert call(s, "PUT", "/keeper", payload={"evicted": []})[0] == 401
    assert worker(s, "PUT", "/keeper", [1, 2])[0] == 422
    status, stored, _ = worker(s, "PUT", "/keeper", {"evicted": ["staged a"], "dry_run": False})
    assert status == 200 and stored["evicted"] == ["staged a"] and isinstance(stored["at"], float)
    assert call(s, "GET", "/keeper")[1] == stored
    assert worker(s, "PUT", "/keeper", {"at": 5.0})[1] == {"at": 5.0}  # replaced whole; a given `at` kept


def test_any_action_that_names_a_revision_is_refused_once_the_subject_moved(tmp_path):
    s, gateway = _acting(tmp_path)
    number = act(s, "/datasets/rec-a/actions", {"action": "go"})[1]["number"]
    revision = _stage(s, "dataset", number, "matching")
    stale = {"action": "cancel", "revision": revision - 1, "actor": "repair"}
    status, out, _ = act(s, "/datasets/rec-a/actions", stale, AUTH)
    assert status == 409 and "changed since it was shown" in out["error"]
    assert [sent[2] for sent in gateway.sent] == ["restart"]  # the go alone: no cancel reached the workflow
    sent = act(s, "/datasets/rec-a/actions", {**stale, "revision": revision}, AUTH)
    assert sent[0] == 202 and sent[1]["actor"] == "repair" and gateway.sent[-1][2] == "cancel"


def test_a_dataset_is_stopped_by_the_run_it_names_and_rests_cancelled(tmp_path):
    s, gateway = _acting(tmp_path)
    number = act(s, "/datasets/rec-a/actions", {"action": "go"})[1]["number"]
    _stage(s, "dataset", number, "developing")
    assert act(s, "/datasets/rec-a/actions", {"action": "stop", "run": "run-1"})[0] == 202
    assert gateway.terminated == [("dataset", number, "run-1")]
    out = call(s, "GET", f"/timeline/dataset/{number}")[1]
    assert out["subject"]["stage"] == "cancelled" and "go" in out["subject"]["actions"]
    assert (
        "stopped: workflow stopped. A cluster job that was already running is not killed." in out["entries"][-1]["body"]
    )


def test_a_stop_that_names_a_run_which_is_over_leaves_a_later_run_alone(tmp_path):
    s, gateway = _acting(tmp_path)
    number = act(s, "/datasets/rec-a/actions", {"action": "go"})[1]["number"]
    _stage(s, "dataset", number, "matching")
    gateway.terminate = lambda kind, number, reason, run_id=None: False  # run-0 is over; a later run is open
    status, out, _ = act(s, "/datasets/rec-a/actions", {"action": "stop", "run": "run-0"})
    assert status == 409 and "run run-0 is over and a later run is open" in out["error"]
    assert out["action"]["state"] == "refused"
    assert call(s, "GET", "/subjects/dataset/rec-a")[1]["stage"] == "matching"  # its round is not ended
    gateway.running = False  # no run at all: the round is ended, as for a cancel that finds none
    assert act(s, "/datasets/rec-a/actions", {"action": "stop", "run": "run-0"})[0] == 202
    assert call(s, "GET", "/subjects/dataset/rec-a")[1]["stage"] == "cancelled"


def test_a_stopped_request_is_told_to_look_again(tmp_path):
    s, gateway = _acting(tmp_path)
    number = act(s, "/prep", {"spec": PREP_TEXT})[1]["number"]
    _stage(s, "prep", number, "requested")
    assert act(s, f"/prep/{number}/actions", {"action": "recheck"})[0] == 409  # a round in progress: cancel or stop
    _stage(s, "prep", number, "stopped")
    assert act(s, f"/prep/{number}/actions", {"action": "recheck"})[0] == 202
    assert gateway.sent[-1] == ("prep", number, "recheck")
    gateway.running = False
    status, out, _ = act(s, f"/prep/{number}/actions", {"action": "recheck"})
    assert status == 503 and "no workflow is running" in out["error"]
    assert call(s, "GET", f"/subjects/prep/prep-{number}")[1]["stage"] == "stopped"  # nothing was written


def test_a_timeline_carries_the_cases_of_its_subject(tmp_path):
    """The page shows the repair agent's entries as their case: a subject's timeline answers with every case
    about the subject, whatever its state, each with its job records, and with none about another subject."""
    s = BufferService(Ledger(tmp_path / "l.sqlite"), token="t")
    worker(s, "PUT", "/subjects/dataset/224", {"key": "rec-a"})
    mine = worker(s, "POST", "/cases", {"kind": "dataset", "number": 224, "key": "rec-a", "rule": "no run"})[1]
    worker(s, "PUT", f"/cases/{mine['id']}", {"state": "resolved"})
    newer = worker(s, "POST", "/cases", {"kind": "dataset", "number": 224, "key": "rec-a", "rule": "no run"})[1]
    worker(s, "POST", "/cases", {"kind": "dataset", "number": 225, "key": "rec-b", "rule": "no run"})
    cases = call(s, "GET", "/timeline/dataset/224")[1]["cases"]
    assert [(case["id"], case["state"], case["jobs"]) for case in cases] == [
        (newer["id"], "open", []),
        (mine["id"], "resolved", []),
    ]


def test_case_routes(tmp_path):
    s = BufferService(Ledger(tmp_path / "l.sqlite"), token="t")
    opened = {"kind": "dataset", "number": 224, "key": "rec-a", "rule": "no run", "data": {"seen": "no run"}}
    assert call(s, "POST", "/cases", payload=opened)[0] == 401
    assert worker(s, "POST", "/cases", {**opened, "state": "gone"})[0] == 422
    status, case, _ = worker(s, "POST", "/cases", opened)
    assert status == 201 and case["state"] == "open" and case["data"] == {"seen": "no run"}
    left = worker(s, "POST", "/cases", {"kind": "job", "key": "issue-9/i9-e1/crops-1", "rule": "left-over job"})[1]
    assert worker(s, "PUT", "/cases/999", {"state": "resolved"})[0] == 404
    done = worker(s, "PUT", f"/cases/{case['id']}", {"state": "resolved", "data": {"seen": "no run", "steps": []}})[1]
    assert done["state"] == "resolved" and done["data"]["steps"] == [] and done["rule"] == "no run"
    assert [row["id"] for row in call(s, "GET", "/cases")[1]["cases"]] == [left["id"]]  # what is not over
    assert [row["id"] for row in call(s, "GET", "/cases", {"days": "7"})[1]["cases"]] == [left["id"], case["id"]]
    assert [row["id"] for row in call(s, "GET", "/cases", {"state": "resolved"})[1]["cases"]] == [case["id"]]
    assert call(s, "GET", "/cases", {"state": "gone"})[0] == 422
    # what the repair agent could not resolve is on the subject's row in Needs you
    worker(s, "PUT", "/subjects/dataset/224", {"key": "rec-a"})
    worker(s, "POST", "/timeline/dataset/224", {"stage": "blocked"})
    assert worker(s, "PUT", f"/cases/{left['id']}", {"state": "needs-person"})[0] == 422  # no such ending
    worker(s, "POST", "/cases", {**opened, "state": "gave-up", "data": {"needs": "approve the host"}})
    listed = [row["state"] for row in call(s, "GET", "/cases")[1]["cases"]]
    assert listed == ["gave-up", "open"]  # a case the agent gave up on is listed whatever its age
    assert [row["repair"]["needs"] for row in call(s, "GET", "/subjects")[1]["subjects"]] == ["approve the host"]


def jobs_by_key(s):
    """Each listed case's job records by the case's key, each read from the case's own route."""
    listed = call(s, "GET", "/cases")[1]["cases"]
    return {row["key"]: call(s, "GET", f"/cases/{row['id']}")[1]["jobs"] for row in listed}


def test_the_case_list_looks_up_no_job_records(tmp_path, monkeypatch):
    """Spec page-responsiveness §5.4: the records of a case's jobs are found on disk, a directory listing per
    case, so the list leaves them out and the one case's route gives them."""
    s = BufferService(Ledger(tmp_path / "l.sqlite"), token="t", layout=layout_of(tmp_path / "work"))
    case = worker(s, "POST", "/cases", {"kind": "dataset", "number": 223, "key": "rec-a", "rule": "diagnosis"})[1]
    assert call(s, "GET", f"/cases/{case['id']}")[:2] == (200, {**case, "jobs": []})
    assert call(s, "GET", "/cases/999")[0] == 404
    monkeypatch.setattr(s, "_case_jobs", lambda case: pytest.fail("the list looked for job records"))
    assert call(s, "GET", "/cases", {"days": "7"})[:2] == (200, {"cases": [case]})


def test_a_case_lists_the_records_of_its_rounds_jobs_and_of_its_own(tmp_path):
    """`GET /cases/<id>` gives the case the addresses of the job records it is about: those of the round it saw,
    then those of the repair agent's own jobs for it. A symlink or a name the page could not address is left out."""
    work = tmp_path / "work"
    s = BufferService(Ledger(tmp_path / "l.sqlite"), token="t", layout=layout_of(work))
    seen = {"kind": "dataset", "number": 223, "key": "rec-a", "rule": "diagnosis", "data": {"round": "i223-e1"}}
    case = worker(s, "POST", "/cases", seen)[1]
    worker(s, "POST", "/cases", {"kind": "snippets", "key": "issue-41", "rule": "left-over snippet work"})
    assert jobs_by_key(s) == {"rec-a": [], "issue-41": []}  # no record yet
    for where in ("issue-223/i223-e1/match-1", "issue-223/i223-e1/crops-1", f"repair/case-{case['id']}/diagnose-0"):
        path = layout_of(work).record_file(where)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"record")
    layout_of(work).record_file("issue-223/i223-e0/match-1").parent.mkdir()  # another round's
    layout_of(work).record_file("issue-223/i223-e0/match-1").write_bytes(b"record")
    layout_of(work).record_file("issue-223/i223-e1/linked").symlink_to(
        layout_of(work).record_file("issue-223/i223-e1/match-1")
    )
    layout_of(work).record_file("issue-223/i223-e1/.hidden").write_bytes(b"record")
    jobs = jobs_by_key(s)
    assert jobs == {
        "rec-a": ["issue-223/i223-e1/crops-1", "issue-223/i223-e1/match-1", f"repair/case-{case['id']}/diagnose-0"],
        "issue-41": [],
    }
    for address in jobs["rec-a"]:
        assert s.handle("GET", f"/jobs/{address}", {}, b"")[0] == 200
    # a case whose diagnosis ran under `cleaner/` has its record there: nothing moves a record
    earlier = layout_of(work).record_file(f"cleaner/case-{case['id']}/diagnose-1")
    earlier.parent.mkdir(parents=True)
    earlier.write_bytes(b"record")
    listed = jobs_by_key(s)["rec-a"]
    assert listed[2:] == [f"repair/case-{case['id']}/diagnose-0", f"cleaner/case-{case['id']}/diagnose-1"]
    assert s.handle("GET", f"/jobs/{listed[3]}", {}, b"")[0] == 200


def test_the_snippets_services_job_records_are_served_and_listed_on_the_cases_that_wait_on_its_issues(tmp_path):
    """autodev's jobs on the snippets repo leave their records under that service's work root, at
    `<owner>__<repo>/issue-<n>/<key>/<job>`: `GET /jobs/<address>` reads them too, and a case lists those of the
    snippets issue it is about (a dataset's `party`, a left-over issue's key) after its round's."""
    work, snips = tmp_path / "work", tmp_path / "snips"
    s = BufferService(
        Ledger(tmp_path / "l.sqlite"),
        token="t",
        layout=layout_of(work),
        snippets_layout=layout_of(snips),
        snippets_repo="o/s",
    )
    for root, where in (
        (work, "issue-223/i223-e1/match-1"),
        (snips, "o__s/issue-49/01a1/round-1"),
        (snips, "o__s/issue-49/01a1/judge-r1"),
        (snips, "o__s/issue-41/01a0/round-2"),
        (snips, "o__s/issue-50/01a2/round-1"),  # no case is about it
    ):
        path = layout_of(root).record_file(where)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(where.encode())
    data = {"round": "i223-e1", "party": {"issue": 49, "pr": None}}
    worker(s, "POST", "/cases", {"kind": "dataset", "number": 223, "key": "rec-a", "rule": "diagnosis", "data": data})
    worker(s, "POST", "/cases", {"kind": "snippets", "key": "issue-41", "rule": "left-over snippet work"})
    worker(s, "POST", "/cases", {"kind": "dataset", "number": 9, "key": "rec-b", "rule": "x", "data": {"party": {}}})
    jobs = jobs_by_key(s)
    assert jobs == {
        "rec-a": ["issue-223/i223-e1/match-1", "o__s/issue-49/01a1/judge-r1", "o__s/issue-49/01a1/round-1"],
        "issue-41": ["o__s/issue-41/01a0/round-2"],
        "rec-b": [],
    }
    for address in (*jobs["rec-a"], *jobs["issue-41"]):
        assert s.handle("GET", f"/jobs/{address}", {}, b"")[:2] == (200, address.encode())
    assert s.handle("GET", "/jobs/o__s/issue-49/01a1/round-9", {}, b"")[0] == 404
    assert s.handle("GET", "/jobs/o__s/issue-49/../../../secret", {}, b"")[0] == 404
    only = BufferService(
        Ledger(tmp_path / "m.sqlite"), layout=layout_of(work)
    )  # no snippets service: the rounds' alone
    assert only.handle("GET", "/jobs/o__s/issue-49/01a1/round-1", {}, b"")[0] == 404


def test_the_repair_agents_report_and_the_workers_commits(tmp_path):
    s, _ = _acting(tmp_path)
    assert call(s, "GET", "/repair")[:2] == (200, b"null")
    assert call(s, "PUT", "/repair", payload={"findings": []})[0] == 401
    owed, paused = {"id": "restart mia-data", "text": "a restart is owed"}, {"id": "pause", "text": "paused"}
    stored = worker(s, "PUT", "/repair", {"findings": [owed, paused]})[1]
    assert call(s, "GET", "/repair")[1] == stored and isinstance(stored["at"], float)
    assert call(s, "GET", "/workers")[1] == {"workers": {}}
    assert call(s, "PUT", "/workers/mia-data", payload={"commit": "abc"})[0] == 401
    assert worker(s, "PUT", "/workers/mia-data", {"commit": "abc", "code": "d1"})[1]["commit"] == "abc"
    # the worker started on other code after the sweep: the restart the sweep found owed is not shown any more
    assert call(s, "GET", "/repair")[1]["findings"] == [paused]
    assert worker(s, "PUT", "/workers/mia-buffers", {"commit": None})[0] == 200
    first = call(s, "GET", "/workers")[1]["workers"]["mia-data"]
    again = worker(s, "PUT", "/workers/mia-data", {"commit": "abd", "code": "d1"})[1]  # a commit of docs: same code
    assert again["since"] == first["since"] and again["at"] >= first["at"]
    assert worker(s, "PUT", "/workers/mia-data", {"commit": "abe", "code": "d2"})[1]["since"] > first["since"]
    worker(s, "PUT", "/workers/mia-data", {"commit": "abc", "code": "d1"})
    commits = call(s, "GET", "/workers")[1]["workers"]
    assert {name: row["commit"] for name, row in commits.items()} == {"mia-data": "abc", "mia-buffers": None}
    number = act(s, "/datasets/rec-a/actions", {"action": "go"})[1]["number"]
    assert call(s, "GET", f"/run/dataset/{number}", {"detail": "1"})[1]["run_id"] == "run-1"
    assert call(s, "GET", "/runs")[1]["runs"][0]["type"] == "MiaBufferPoll"
    assert call(s, "GET", "/schedules")[1]["schedules"][0]["id"] == "mia-buffers-keeper"
    bare = svc(tmp_path / "bare")
    assert call(bare, "GET", "/schedules")[1] == {"schedules": []} and call(bare, "GET", "/runs")[0] == 503


# --- assessments, budgets, volumes routes, revoked datasets -------------------------


def test_assessment_routes(tmp_path):
    from mia_core.judge.policy import new_assessment

    s = BufferService(Ledger(tmp_path / "l.sqlite"), token="t")
    row = new_assessment(
        gate="crops", subject_kind="crop_set", subject_ref="i7-e11:s", verdict="approve", by="human:a", at=10.0
    )
    assert call(s, "PUT", f"/assessments/{row['id']}", payload=row)[0] == 401
    assert worker(s, "PUT", f"/assessments/{row['id']}", row)[:2] == (200, row)
    assert worker(s, "PUT", f"/assessments/{row['id']}", {**row, "gate": "vibes"})[0] == 422
    assert worker(s, "PUT", "/assessments/other-id", row)[0] == 422  # the path and the body must agree
    assert call(s, "GET", f"/assessments/{row['id']}")[:2] == (200, row) and call(s, "GET", "/assessments/x")[0] == 404
    listed = call(s, "GET", "/assessments", {"subject_kind": "crop_set", "subject_ref": "i7-e11:s"})[1]
    assert listed == {"assessments": [row]}
    assert call(s, "GET", "/assessments", {"gate": "staged"})[1] == {"assessments": []}
    judged = new_assessment(
        gate="crops", subject_kind="crop_set", subject_ref="i7-e11:s", verdict="approve", by="judge", at=11.0
    )
    worker(s, "PUT", f"/assessments/{judged['id']}", judged)
    assert call(s, "GET", "/assessments", {"by": "judge"})[1] == {"assessments": [judged]}
    assert call(s, "GET", "/assessments", {"before": judged["id"]})[1] == {"assessments": [row]}
    assert call(s, "GET", "/assessments", {"limit": "0"})[0] == 422


def test_decisions_route_is_open_and_returns_agreement(tmp_path):
    from mia_core.judge.policy import GATES, new_assessment

    s = BufferService(Ledger(tmp_path / "l.sqlite"), token="t")
    human = new_assessment(
        gate="crops", subject_kind="crop_set", subject_ref="i7-e11:s", verdict="approve", by="human:a", at=10.0
    )
    judge = new_assessment(
        gate="crops", subject_kind="crop_set", subject_ref="i7-e11:s", verdict="approve", by="judge", at=11.0
    )
    for row in (human, judge):
        worker(s, "PUT", f"/assessments/{row['id']}", row)
    status, out, _ = call(s, "GET", "/decisions")
    assert status == 200 and out["assessments"] == [judge, human] and set(out["agreement"]) == set(GATES)
    assert out["agreement"]["crops"]["agree"] == 1 and out["agreement"]["review"]["judged"] == 0
    only = call(s, "GET", "/decisions", {"gate": "crops", "limit": "1"})[1]
    assert only["assessments"] == [judge] and list(only["agreement"]) == ["crops"]
    assert call(s, "GET", "/decisions", {"offset": "1"})[1]["assessments"] == [human]  # older ones: the next page
    assert call(s, "GET", "/decisions", {"gate": "vibes"})[0] == 422


def test_a_persons_verdict_on_a_pr_heads_crops_names_its_dataset_and_meets_the_judges(tmp_path):
    """A person's verdict on crops made from a snippet PR head is recorded on the head, the crop judge's on the crop
    set: the table names the dataset on both, and the agreement pairs them."""
    from mia_core.judge.policy import new_assessment

    head = "16fe7340f499cbc4d8d70e8af069520fe7711d7e"
    s = BufferService(Ledger(tmp_path / "l.sqlite"), token="t")
    worker(s, "PUT", "/subjects/dataset/7", {"key": "rec-a", "stage": "review"})
    crop_set = f"i7-e11:i7-e11-{head[:12]}"
    rows = [
        new_assessment(
            gate="crops", subject_kind="crop_set", subject_ref=crop_set, verdict="approve", by="judge", at=10.0
        ),
        new_assessment(gate="review", subject_kind="pr_head", subject_ref=head, verdict="approve", by="judge", at=11.0),
        new_assessment(
            gate="crops", subject_kind="pr_head", subject_ref=head, verdict="approve", by="human:page", at=12.0
        ),
    ]
    for row in rows:
        worker(s, "PUT", f"/assessments/{row['id']}", row)
    out = call(s, "GET", "/decisions")[1]
    assert [(row["by"], row["record"]) for row in out["assessments"]] == [
        ("human:page", "rec-a"),
        ("judge", "rec-a"),
        ("judge", "rec-a"),
    ]
    crops = out["agreement"]["crops"]
    assert (crops["judged"], crops["agree"], crops["pending"]) == (1, 1, 0) and crops["pairs"][0]["human"] == "approve"
    only = call(s, "GET", "/decisions", {"gate": "review"})[1]["assessments"]  # one gate's rows still name the dataset
    assert [row["record"] for row in only] == ["rec-a"]
    mine = call(s, "GET", "/decisions", {"record": "rec-a"})[1]["assessments"]  # the dataset page's own list
    assert len(mine) == 3
    # a head no crop set was made from, with nothing to say whose it is, stays unnamed
    other = new_assessment(
        gate="crops", subject_kind="pr_head", subject_ref="ab" * 20, verdict="reject", by="human:page", at=13.0
    )
    worker(s, "PUT", f"/assessments/{other['id']}", other)
    assert "record" not in call(s, "GET", "/decisions")[1]["assessments"][0]


def test_budget_routes(tmp_path):
    s = BufferService(Ledger(tmp_path / "l.sqlite"), token="t")
    root = quote("o/buffers#7", safe="")
    body = {"reservation_id": "job-1", "kind": "match", "usd": 6.0, "caps": {"max_usd": 10}}
    assert call(s, "POST", f"/budgets/{root}/reserve", payload=body)[0] == 401
    status, out, _ = worker(s, "POST", f"/budgets/{root}/reserve", body)
    assert status == 200 and out["ok"] and out["usage"]["root"] == "o/buffers#7"
    refused = worker(s, "POST", f"/budgets/{root}/reserve", {**body, "reservation_id": "job-2"})[1]
    assert not refused["ok"] and "would exceed max_usd 10" in refused["reason"]
    settled = worker(s, "POST", f"/budgets/{root}/settle", {"reservation_id": "job-1", "usd": 1.5})[1]
    assert settled["spent_usd"] == 1.5
    assert call(s, "GET", f"/budgets/{root}")[1]["spent_usd"] == 1.5 and call(s, "GET", "/budgets/nobody")[0] == 404
    assert [row["root"] for row in call(s, "GET", "/budgets")[1]["budgets"]] == ["o/buffers#7"]
    assert worker(s, "POST", f"/budgets/{root}/reserve", {"kind": "x"})[0] == 422


def _reserve_on(s, name, hosts, record=""):
    """Reserve `name` under one root for a job that is given `hosts`; the answer."""
    body = {"reservation_id": name, "kind": "stage", "hosts": hosts, "record": record}
    return worker(s, "POST", "/budgets/o%2Fbuffers%237/reserve", body)


def test_a_reservation_names_its_hosts_and_is_refused_for_a_full_one(tmp_path):
    """Spec host-slots §5.2: a host holds `network.host_slots.start` (3) jobs; the fourth is told to wait, and the
    answer names the host. A settle frees the slot."""
    s = BufferService(Ledger(tmp_path / "l.sqlite"), token="t")
    for name in ("job-1", "job-2", "job-3"):
        assert _reserve_on(s, name, ["Files.Example.ORG"], f"r/{name}")[1]["ok"]
    status, refused, _ = _reserve_on(s, "job-4", ["files.example.org", "mirror.example.org"])
    assert status == 200 and (refused["ok"], refused["wait"], refused["host"]) == (False, True, "files.example.org")
    assert refused["reason"] == "files.example.org: 3 jobs hold a slot, its limit is 3"
    assert s.ledger.slots_held() == {"files.example.org": 3}  # nothing on the host that had room
    worker(s, "POST", "/budgets/o%2Fbuffers%237/settle", {"reservation_id": "job-1"})
    assert _reserve_on(s, "job-4", ["files.example.org", "mirror.example.org"])[1]["ok"]
    assert s.ledger.slots_held() == {"files.example.org": 3, "mirror.example.org": 1}
    assert s.ledger.budget("o/buffers#7")["open"]["job-2"]["record"] == "r/job-2"


def test_the_room_route_says_what_is_free_and_takes_nothing(tmp_path):
    """Spec host-slots §5.3: a round that was told to wait looks before one of its datasets asks again."""
    s = BufferService(Ledger(tmp_path / "l.sqlite"), token="t")
    for name in ("job-1", "job-2"):
        _reserve_on(s, name, ["files.example.org"])
    asked = {"caps": {"max_concurrent_jobs": 5}, "hosts": ["Files.Example.org", "idle.example.org"]}
    assert call(s, "POST", "/budgets/o%2Fbuffers%237/room", payload=asked)[0] == 401
    status, room, _ = worker(s, "POST", "/budgets/o%2Fbuffers%237/room", asked)
    assert status == 200 and room == {"jobs": 3, "hosts": {"files.example.org": 1, "idle.example.org": 3}}
    assert worker(s, "POST", "/budgets/o%2Fbuffers%237/room", {"hosts": []})[1] == {"jobs": None, "hosts": {}}
    assert worker(s, "POST", "/budgets/nobody/room", asked)[1]["jobs"] == 5  # a root with no budget yet
    assert s.ledger.slots_held() == {"files.example.org": 2} and s.ledger.budget("nobody") is None


def test_a_look_for_room_renews_the_wait_note_of_the_job_it_is_for(tmp_path, monkeypatch):
    """Spec host-slots §5.3: a job that was told to wait asks again only when a look found room, so the look says
    that it still waits; else the host's page would list nobody and the repair agent would read a hung round."""
    s = BufferService(Ledger(tmp_path / "l.sqlite"), token="t")
    for name in ("job-1", "job-2", "job-3", "job-4"):
        full = _reserve_on(s, name, ["files.example.org"])[1]
    assert full["wait"] and full["host"] == "files.example.org"
    asked = s.ledger.budget("o/buffers#7")["waiting"]["job-4"]
    monkeypatch.setattr(api_module.time, "time", lambda: asked + 300)
    on = ["Files.Example.org"]
    look = {"hosts": ["files.example.org"], "waiting": {"job-4": on, "job-1": on, "never-asked": on, "capped": []}}
    assert worker(s, "POST", "/budgets/o%2Fbuffers%237/room", look)[1]["hosts"] == {"files.example.org": 0}
    # a job that holds a slot is no waiter; one whose round never let it ask is, and so is one the cap holds back
    assert s.ledger.budget("o/buffers#7")["waiting"] == dict.fromkeys(("job-4", "never-asked", "capped"), asked + 300)
    waits = s.ledger.host_waits("files.example.org", asked + 300)
    assert [(wait["reservation"], wait["at"]) for wait in waits] == [
        ("job-4", asked + 300),
        ("never-asked", asked + 300),
    ]
    assert worker(s, "POST", "/budgets/nobody/room", look)[0] == 200 and s.ledger.budget("nobody") is None
    assert s.ledger.slots_held() == {"files.example.org": 3}  # and still nothing taken


def test_a_rounds_look_keeps_its_notes_by_their_names_and_says_each_waiter_once(tmp_path, monkeypatch):
    """A buffer round with hundreds of waiters looked every five minutes for up to its day limit, and each look
    named them all: its history would have passed Temporal's size limit. A look names a waiter once; after
    that the round's notes stay by the beginning of their names, and the look names those that wait no longer."""
    s = BufferService(Ledger(tmp_path / "l.sqlite"), token="t")
    for name in ("job-1", "job-2", "job-3"):
        _reserve_on(s, name, ["files.example.org"])
    start, on = api_module.time.time(), ["files.example.org"]
    monkeypatch.setattr(api_module.time, "time", lambda: start)
    look = lambda body: worker(s, "POST", "/budgets/o%2Fbuffers%237/room", {"hosts": on} | body)  # noqa: E731
    look({"waiting": {"buf-7-r1-stage-a": on, "buf-7-r1-stage-b": on, "buf-7-r2-stage-c": on}, "renew": "buf-7-r1-"})
    monkeypatch.setattr(api_module.time, "time", lambda: start + 300)
    look({"renew": "buf-7-r1-", "gone": ["buf-7-r1-stage-b"]})
    assert s.ledger.budget("o/buffers#7")["waiting"] == {"buf-7-r1-stage-a": start + 300, "buf-7-r2-stage-c": start}
    waits = s.ledger.host_waits("files.example.org", start + 300)
    assert [(wait["reservation"], wait["at"]) for wait in waits] == [
        ("buf-7-r2-stage-c", start),
        ("buf-7-r1-stage-a", start + 300),
    ]
    look({"waiting": {"buf-7-r1-stage-a": ["other.example.org"]}, "renew": "buf-7-r1-"})  # it waits for another now
    assert [wait["reservation"] for wait in s.ledger.host_waits("files.example.org", start + 300)] == [
        "buf-7-r2-stage-c"
    ]
    assert [wait["reservation"] for wait in s.ledger.host_waits("other.example.org", start + 300)] == [
        "buf-7-r1-stage-a"
    ]


def _waits_on(s, root, name, round_id, hosts=("files.example.org",)):
    """Ask for a reservation under `root` as an activity of the round `round_id` does; the answer."""
    body = {"reservation_id": name, "kind": "stage", "hosts": list(hosts), "namespace": "buf-ns", "workflow": round_id}
    return worker(s, "POST", f"/budgets/{quote(root, safe='')}/reserve", body)[1]


def _settle(s, name, root="o/buffers#7"):
    return worker(s, "POST", f"/budgets/{quote(root, safe='')}/settle", {"reservation_id": name})


def _gave_up(s, name, host="files.example.org", final=None):
    """A stage job that took a slot on the host, asked it, gave up on a request the host answered 503 (or ended
    as `final` says) and ended: its reservation settled and its transfers delivered."""
    assert _reserve_on(s, name, [host], f"r/{name}")[1]["ok"], name
    row = {**ROW, "host": host, "minute": int(time.time() // 60), "answers": {"503": 6}}
    row["final"] = {"503": 1} if final is None else final
    assert worker(s, "PUT", f"/transfers/r/{name}", {"service": "mia-buffers", "rows": [row]})[0] == 200
    assert _settle(s, name)[0] == 200


def test_a_host_whose_jobs_keep_giving_up_takes_no_job_and_then_one_at_a_time(tmp_path, monkeypatch):
    """Incident 2026-12-23 (spec stage-retries §5.3): six jobs were started on a host that answered nothing but
    503, each failed, and the pool held 13 datasets on it. After three jobs gave up the host rests: the next job
    waits, the refusal says the rest in words and as data, and once the wait is over one job is given a slot and
    a second one none. A job that ends without giving up ends the rest. No setting turns it on."""
    s = BufferService(Ledger(tmp_path / "l.sqlite"), token="t")
    for name in ("job-1", "job-2", "job-3"):
        _gave_up(s, name)
    refused = _reserve_on(s, "job-4", ["files.example.org"])[1]
    assert (refused["ok"], refused["wait"], refused["host"]) == (False, True, "files.example.org")
    assert refused["reason"].startswith("files.example.org rests until ")
    assert "its jobs gave up on it since " in refused["reason"] and refused["reason"].endswith("One job at a time.")
    rest = refused["rest"]
    assert rest["host"] == "files.example.org" and rest["jobs"] == 3
    assert rest["until"] - rest["since"] == pytest.approx(900, abs=5)  # one outage: 15 minutes, not a day
    assert _reserve_on(s, "elsewhere", ["other.example.org"])[1]["ok"]  # no other host is held back
    shown = call(s, "GET", "/hosts/files.example.org")[1]["slots"]["rest"]  # the host's page says it too
    assert shown == {key: rest[key] for key in ("since", "until", "jobs")}
    # the wait is over: one job at a time
    clock = time.time
    monkeypatch.setattr(time, "time", lambda: clock() + 901)
    assert _reserve_on(s, "job-4", ["files.example.org"], "r/job-4")[1]["ok"]
    second = _reserve_on(s, "job-5", ["files.example.org"])[1]
    assert second["wait"] and second["rest"]["host"] == "files.example.org"
    assert second["reason"].endswith("One job at a time, and one holds its slot.")
    # the one job is served: the host has its limit again
    row = {**ROW, "host": "files.example.org", "minute": int(time.time() // 60)}
    assert worker(s, "PUT", "/transfers/r/job-4", {"service": "mia-buffers", "rows": [row]})[0] == 200
    assert _settle(s, "job-4")[0] == 200
    for name in ("job-5", "job-6", "job-7"):
        assert (got := _reserve_on(s, name, ["files.example.org"])[1])["ok"], (name, got["reason"])
    assert _reserve_on(s, "job-8", ["files.example.org"])[1]["rest"] is None  # full, as any host is


def test_a_waiting_lists_jobs_on_a_host_that_rests_wait_and_the_turn_says_which_host_rests(tmp_path):
    """Spec stage-retries §5.3, §5.9: a round tells a wait for a host that rests from a wait for a slot by the
    turn's `rests`, never by a reason's words, and a thousand datasets on the host are one answer."""
    s = BufferService(Ledger(tmp_path / "l.sqlite"), token="t")
    for name in ("job-1", "job-2", "job-3"):
        _gave_up(s, name)
    jobs = [_waiting_job(f"w-{n}", float(n)) for n in range(1000)]
    jobs.append(_waiting_job("fine", 0.5, hosts=("other.example.org",)))
    assert not _listed(s, jobs)["stale"]
    answer, states = _turn_of(s)
    assert states["fine"] == "open" and {states[f"w-{n}"] for n in range(1000)} == {"waiting"}
    assert list(answer["rests"]) == ["files.example.org"] and answer["rests"]["files.example.org"]["jobs"] == 3
    assert {answer["jobs"][f"w-{n}"]["host"] for n in range(1000)} == {"files.example.org"}


def test_a_settle_wakes_the_round_that_comes_next_on_the_host_it_freed(tmp_path):
    """Spec host-slots §5.3: a waiting round looked every 5 to 20 minutes, and on dev a third of a host's slots
    stood empty while jobs waited. buffer-api frees the slot and knows who waits, so it tells that round."""
    gateway = Gateway()
    s = BufferService(Ledger(tmp_path / "l.sqlite"), token="t", dispatcher=gateway)
    for name in ("job-1", "job-2", "job-3"):
        _reserve_on(s, name, ["files.example.org", "other.example.org"])
    assert _waits_on(s, "o/buffers#8", "job-b", "buffer/8")["wait"]
    assert _settle(s, "job-1")[0] == 200
    assert gateway.woken == [([("buf-ns", "buffer/8")], "slot_freed")]  # nobody waits for the other host
    _settle(s, "job-1")  # said again, it frees nothing
    assert len(gateway.woken) == 1


def test_a_settle_wakes_the_root_whose_turn_it_is_and_each_round_once(tmp_path, monkeypatch):
    """Spec host-slots §5.2, §5.3: the share between roots decides who may take the freed slot, and only a round
    of that root is told; of its rounds the one that has waited longest is tried first, and a round with several
    waiting jobs is named once. A note that names no round (a snippet round's) wakes nobody."""
    gateway = Gateway()
    s = BufferService(Ledger(tmp_path / "l.sqlite"), token="t", dispatcher=gateway)
    start = api_module.time.time()
    monkeypatch.setattr(api_module.time, "time", lambda: start)
    assert _waits_on(s, "o/buffers#9", "holds-one", "buffer/9")["ok"]
    for name in ("job-1", "job-2"):
        _reserve_on(s, name, ["files.example.org"])
    assert _waits_on(s, "o/buffers#9", "nine-waits", "buffer/9")["wait"]  # holds one: behind a root that holds none
    _reserve_on(s, "no-round", ["files.example.org"])  # root 7 itself waits, with a note that names no round
    for at, (name, round_id) in enumerate([("b-1", "data/2"), ("b-2", "data/1"), ("b-3", "data/2")]):
        monkeypatch.setattr(api_module.time, "time", lambda at=at: start + 1 + at)
        assert _waits_on(s, "o/prep#8", name, round_id)["wait"]
    _settle(s, "job-1")
    assert gateway.woken == [([("buf-ns", "data/2"), ("buf-ns", "data/1")], "slot_freed")]


def test_a_look_names_the_round_to_wake_and_a_renewed_note_keeps_it(tmp_path, monkeypatch):
    """Spec host-slots §5.3: a buffer round's datasets that never asked are noted by its look, which names each
    once and renews the rest by their names; each such note still says which round to wake."""
    gateway = Gateway()
    s = BufferService(Ledger(tmp_path / "l.sqlite"), token="t", dispatcher=gateway)
    for name in ("job-1", "job-2", "job-3"):
        _reserve_on(s, name, ["files.example.org"])
    assert _waits_on(s, "o/buffers#8", "buf-8-r1-stage-z", "buffer/8", ["other.example.org"])["ok"]  # its budget row
    on = ["files.example.org"]
    look = {"hosts": on, "waiting": {"buf-8-r1-stage-a": on}, "renew": "buf-8-r1-"}
    worker(s, "POST", "/budgets/o%2Fbuffers%238/room", look | {"namespace": "buf-ns", "workflow": "buffer/8"})
    worker(s, "POST", "/budgets/o%2Fbuffers%238/room", {"hosts": on, "renew": "buf-8-r1-"})
    _settle(s, "job-2")
    assert gateway.woken == [([("buf-ns", "buffer/8")], "slot_freed")]


def test_a_settle_reads_no_disk_for_its_wake_and_never_fails_with_it(tmp_path):
    """Spec host-slots §5.3: a settle is an accounting write. It must not wait for a file server that does not
    answer, so choosing the round to wake reads the ledger alone, and Temporal being away fails nothing."""
    reads = []
    s = _disk_service(tmp_path, lambda root: reads.append(root) or Reading(1000e9, 950e9, 50e9))
    s.dispatcher = gateway = Gateway()
    limits = {"files.example.org": 1}
    s.ledger.reserve("o/buffers#7", "job-1", "stage", 0.0, {}, hosts=list(limits), limits=limits)
    asked = ("o/prep#8", "job-b", "crop", 0.0, {})
    s.ledger.reserve(*asked, hosts=list(limits), limits=limits, waiter=("buf-ns", "data/1"))
    assert _settle(s, "job-1")[0] == 200 and reads == []
    assert gateway.woken == [([("buf-ns", "data/1")], "slot_freed")]
    s = BufferService(Ledger(tmp_path / "other.sqlite"), token="t", dispatcher=Gateway())
    for name in ("job-1", "job-2", "job-3"):
        _reserve_on(s, name, ["files.example.org"])
    _waits_on(s, "o/prep#8", "job-b", "data/1")
    s.dispatcher.fail = "Temporal is away"
    assert _settle(s, "job-1")[0] == 200 and s.ledger.slots_held() == {"files.example.org": 2}
    s.dispatcher = None
    assert _settle(s, "job-2")[0] == 200


def _had_a_slot(s, root):
    """`root` was given a slot on the host and gave it back: it comes after a root that never had one."""
    assert _waits_on(s, root, "earlier", "data/0")["ok"]
    _settle(s, "earlier", root=root)


def test_a_slot_taken_while_another_is_free_wakes_the_round_that_comes_next(tmp_path):
    """Spec host-slots §5.3, the check of 2026-12-19: a settle woke the one root whose turn it was, and once
    that root had its slot nobody told the next, so a second free slot stood empty until a timed look. A
    reservation that takes a slot tells the round that comes next while the host has a slot left."""
    gateway = Gateway()
    s = BufferService(Ledger(tmp_path / "l.sqlite"), token="t", dispatcher=gateway)
    _had_a_slot(s, "o/prep#9")
    for name in ("job-1", "job-2", "job-3"):
        _reserve_on(s, name, ["files.example.org"])
    assert _waits_on(s, "o/buffers#8", "job-b", "buffer/8")["wait"]
    assert _waits_on(s, "o/prep#9", "job-c", "data/1")["wait"]
    _settle(s, "job-1")
    _settle(s, "job-2")
    assert gateway.woken == [([("buf-ns", "buffer/8")], "slot_freed")] * 2  # two slots free, one root has the turn
    assert _waits_on(s, "o/buffers#8", "job-b", "buffer/8")["ok"]
    assert gateway.woken[2:] == [([("buf-ns", "data/1")], "slot_freed")]  # a slot is left, and the turn moved on
    assert _waits_on(s, "o/prep#9", "job-c", "data/1")["ok"]
    assert len(gateway.woken) == 3  # the host is full: nobody is told


def test_a_round_that_waits_no_longer_wakes_the_round_behind_it(tmp_path):
    """Spec host-slots §5.3: the root whose turn it is keeps every other root from a free slot. When its round
    stops waiting (a cancelled dataset round settles the job it never started, a buffer round's look names it
    `gone`), the root behind it may take the slot, and is told so."""
    gateway = Gateway()
    s = BufferService(Ledger(tmp_path / "l.sqlite"), token="t", dispatcher=gateway)
    _had_a_slot(s, "o/prep#9")
    for name in ("job-1", "job-2", "job-3"):
        _reserve_on(s, name, ["files.example.org"])
    on = ["files.example.org"]
    assert _waits_on(s, "o/buffers#8", "job-b", "buffer/8")["wait"]
    assert _waits_on(s, "o/prep#9", "job-c", "data/1")["wait"]
    _settle(s, "job-1")
    assert gateway.woken == [([("buf-ns", "buffer/8")], "slot_freed")]
    assert worker(s, "POST", "/budgets/o%2Fprep%239/room", {"hosts": on})[1]["hosts"] == {"files.example.org": 0}
    assert _settle(s, "job-b", root="o/buffers#8")[0] == 200  # root 8's round was cancelled while it waited
    assert gateway.woken[1:] == [([("buf-ns", "data/1")], "slot_freed")]
    assert _waits_on(s, "o/buffers#8", "buf-8-r1-stage-a", "buffer/8", ["other.example.org"])["ok"]  # its budget row
    look = {"hosts": on, "waiting": {"buf-8-r1-stage-b": on}, "namespace": "buf-ns", "workflow": "buffer/8"}
    worker(s, "POST", "/budgets/o%2Fbuffers%238/room", look)
    assert len(gateway.woken) == 2  # a look that notes a wait tells nobody
    worker(s, "POST", "/budgets/o%2Fbuffers%238/room", {"hosts": [], "gone": ["buf-8-r1-stage-b"]})
    assert gateway.woken[2:] == [([("buf-ns", "data/1")], "slot_freed")]


def test_a_host_under_a_pattern_the_job_also_names_takes_the_patterns_slot_alone(tmp_path):
    """A job reads `abc.dl.files.example` under the approved `*.dl.files.example` and is given both names: it is
    one job on one archive, so it takes one slot, where the pattern's limit is learned."""
    s = BufferService(Ledger(tmp_path / "l.sqlite"), token="t")
    given = ["abc.dl.files.example", "*.dl.files.example", "dl.files.example", "other.example.org"]
    assert _reserve_on(s, "job-1", given)[1]["ok"]
    assert s.ledger.slots_held() == {"*.dl.files.example": 1, "dl.files.example": 1, "other.example.org": 1}


Reading = collections.namedtuple("Reading", "total used free")
SHORT_DISK = {"free": 50e9, "total": 1000e9, "root": "work_root", "error": "", "short": True}


def _disk_service(tmp_path, usage, **paths):
    """A service that keeps 200 GB of the share free and reads the share's free space through `usage`."""
    work = tmp_path / "work"
    for name in ("", "_jobs", "_cache", "_evidence"):
        (work / name).mkdir(parents=True, exist_ok=True)
    layout = layout_of(work).model_copy(update=paths)
    return BufferService(
        Ledger(tmp_path / "l.sqlite"), token="t", layout=layout, headroom_bytes=200e9, disk_usage=usage
    )


def test_a_reservation_waits_while_the_share_is_short_of_room(tmp_path, monkeypatch):
    """Spec share-layout §5.4: no job is started while the share has less than `quota.headroom_bytes` free; the
    job is noted as waiting, each look renews the note and finds no room, and the job is reserved once the
    space is back."""
    monkeypatch.setattr(api_module, "DISK_READ_S", 0)
    free = [50e9]
    s = _disk_service(tmp_path, lambda path: Reading(1000e9, 0, free[0]))
    status, answer, _ = _reserve_on(s, "job-1", ["files.example.org"])
    assert status == 200 and (answer["ok"], answer["wait"], answer["host"]) == (False, True, "")
    assert answer["reason"] == "work_root has 50.0 GB free, under quota.headroom_bytes (200.0 GB)"
    assert s.ledger.slots_held() == {}
    asked = s.ledger.budget("o/buffers#7")["waiting"]["job-1"]
    monkeypatch.setattr(api_module.time, "time", lambda: asked + 300)
    look = {"caps": {"max_concurrent_jobs": 5}, "hosts": ["files.example.org"], "waiting": {"job-1": []}}
    room = worker(s, "POST", "/budgets/o%2Fbuffers%237/room", look)[1]
    assert room == {"jobs": 0, "hosts": {"files.example.org": 0}}
    assert worker(s, "POST", "/budgets/o%2Fbuffers%237/room", {"waiting": {"job-1": []}})[1]["jobs"] == 0  # no cap
    assert s.ledger.budget("o/buffers#7")["waiting"] == {"job-1": asked + 300}
    assert call(s, "GET", "/meta")[1]["disk"] == SHORT_DISK
    free[0] = 300e9
    assert worker(s, "POST", "/budgets/o%2Fbuffers%237/room", look)[1] == {"jobs": 5, "hosts": {"files.example.org": 3}}
    assert _reserve_on(s, "job-1", ["files.example.org"])[1]["ok"]
    assert call(s, "GET", "/meta")[1]["disk"] == {**SHORT_DISK, "free": 300e9, "short": False}


def test_the_share_is_read_at_most_every_thirty_seconds(tmp_path):
    read = []
    s = _disk_service(tmp_path, lambda path: read.append(path) or Reading(1000e9, 0, 300e9))
    for name in ("job-1", "job-2", "job-3"):
        assert _reserve_on(s, name, [])[1]["ok"]
    assert len(read) == 1 and api_module.DISK_READ_S == 30


@pytest.mark.parametrize("kind", ["verify", "snippet", "diagnose"])
def test_three_kinds_of_job_are_never_told_to_wait_for_the_disk(tmp_path, kind):
    """Spec share-layout §5.4: a verify job follows its crop job with the raw lock in hand, and a wait would let
    the lock lapse; a snippet developer's job and the repair agent's diagnosis write little."""
    s = _disk_service(tmp_path, lambda path: Reading(1000e9, 0, 0))
    body = {"reservation_id": f"{kind}-1", "kind": kind}
    assert worker(s, "POST", "/budgets/o%2Fbuffers%237/reserve", body)[1]["ok"]
    assert _reserve_on(s, "job-1", [])[1]["wait"]


def test_a_read_of_the_share_that_hangs_holds_one_request_and_no_other(tmp_path):
    """A file server that does not answer parks the one thread that asked it: every other request goes on with
    the reading it has, and with none holds no job."""
    asked, answer = threading.Event(), threading.Event()

    def usage(path):
        asked.set()
        answer.wait(10)
        return Reading(1000e9, 0, 0)

    s = _disk_service(tmp_path, usage)
    first = threading.Thread(target=s._disk)
    first.start()
    assert asked.wait(10)
    assert _reserve_on(s, "job-1", [])[1]["ok"] and call(s, "GET", "/meta")[1]["disk"]["total"] == 0
    answer.set()
    first.join(10)
    assert _reserve_on(s, "job-2", [])[1]["wait"]  # the reading is in


def test_the_host_local_root_is_not_asked_for_room(tmp_path):
    """A host disk smaller than the headroom must not stop an installation: only the roots jobs fill are read."""
    local = Path("/proc")  # a filesystem of its own, which reads as full here
    usage = lambda path: Reading(1000e9, 0, 0 if path == local else 300e9)  # noqa: E731
    s = _disk_service(tmp_path, usage, local_root=local, state_dir=local)
    assert _reserve_on(s, "job-1", [])[1]["ok"]


def test_a_root_that_cannot_be_read_holds_no_job(tmp_path):
    def usage(path):
        raise OSError("stale file handle")

    s = _disk_service(tmp_path, usage)
    assert _reserve_on(s, "job-1", [])[1]["ok"]
    disk = call(s, "GET", "/meta")[1]["disk"]
    assert (disk["free"], disk["total"], disk["short"]) == (0, 0, False) and "work_root" in disk["error"]


def test_a_reservation_with_a_name_that_is_no_host_is_refused(tmp_path):
    s = BufferService(Ledger(tmp_path / "l.sqlite"), token="t")
    for bad in (["not a host"], ["files.example.org", "../x"], "files.example.org"):
        assert _reserve_on(s, "job-1", bad)[0] == 422
    assert s.ledger.budget("o/buffers#7") is None and s.ledger.slots_held() == {}
    assert _reserve_on(s, "job-1", ["*.dl.files.example"])[1]["ok"]  # a pattern is counted as it is given
    assert s.ledger.slots_held() == {"*.dl.files.example": 1}


def test_the_hosts_routes_say_slots_held_and_the_limit(tmp_path):
    """Spec host-slots §5.8: the list and a host's own route say how many jobs hold a slot and the limit that
    holds; the host's route also lists the jobs that wait for it."""
    s = BufferService(Ledger(tmp_path / "l.sqlite"), token="t")
    for name in ("job-1", "job-2", "job-3"):
        _reserve_on(s, name, ["files.example.org"])
    _reserve_on(s, "job-4", ["files.example.org"])
    listed = {entry["host"]: entry for entry in call(s, "GET", "/hosts")[1]["hosts"]}
    # listed though it carried nothing yet
    assert listed["files.example.org"]["slots"] == {"held": 3, "limit": 3, "learned": 3, "rest": None}
    one = call(s, "GET", "/hosts/files.example.org")[1]
    assert (one["slots"]["held"], one["slots"]["limit"]) == (3, 3)
    assert [(wait["reservation"], wait["root"]) for wait in one["slots"]["waiting"]] == [("job-4", "o/buffers#7")]
    idle = call(s, "GET", "/hosts/idle.example.org")[1]["slots"]
    assert (idle["held"], idle["limit"], idle["waiting"]) == (0, 3, [])


def test_the_learned_limit_is_shown_and_holds_only_where_limits_are_adaptive(tmp_path, monkeypatch):
    """Spec host-slots §5.5, §9: a host used at its limit for 30 minutes without waiting has learned one more job.
    The limit is shown before it holds: only `network.host_slots.adaptive` makes a reservation go by it."""
    from mia_data.config import HostSlotsCfg

    s, host, root = BufferService(Ledger(tmp_path / "l.sqlite"), token="t"), "files.example.org", "o/buffers#7"
    began = time.time() // 60 * 60 - 3600
    for name in ("old-1", "old-2", "old-3"):
        s.ledger.reserve(root, name, "stage", 0.0, {}, began, hosts=[host], record=f"r/{name}", limits={host: 3})
    with monkeypatch.context() as clock:
        clock.setattr(time, "time", lambda: began + 1800)
        for name in ("old-1", "old-2", "old-3"):
            s.ledger.settle(root, name)
    read = {"host": host, "requests": 9, "connection_seconds": 54.0, "peak": 2, "bytes": 1000, "backoff_seconds": 2.0}
    read |= {"asked_wait_seconds": 4.0, "answers": {"200": 9}, "recovered": {}, "final": {}}
    s.ledger.put_transfers("r/old-1", "mia-buffers", [{**read, "minute": int(began // 60) + i} for i in range(30)])
    for name in ("old-2", "old-3"):
        s.ledger.put_transfers(f"r/{name}", "mia-buffers", [])  # a job that read nothing delivers that too
    for name in ("job-1", "job-2", "job-3"):
        assert _reserve_on(s, name, [host])[1]["ok"]
    assert _reserve_on(s, "job-4", [host])[1]["wait"]  # the learned limit does not hold yet
    slots = call(s, "GET", f"/hosts/{host}")[1]["slots"]
    assert (slots["held"], slots["limit"], slots["learned"]) == (3, 3, 4)
    assert slots["why"] == "4: not yet used at 4 for 30 minutes"
    level = {"level": 3, "minutes": 30, "wait_share": pytest.approx(0.1), "full": False, "again": False}
    assert slots["levels"] == [level]
    listed = {entry["host"]: entry["slots"] for entry in call(s, "GET", "/hosts")[1]["hosts"]}
    assert listed[host] == {"held": 3, "limit": 3, "learned": 4, "rest": None}
    monkeypatch.setattr(s, "_host_slots", lambda: HostSlotsCfg(adaptive=True))
    assert _reserve_on(s, "job-4", [host])[1]["ok"]
    assert call(s, "GET", f"/hosts/{host}")[1]["slots"]["limit"] == 4


def test_volumes_routes_and_quarantined_status(tmp_path):
    s = BufferService(Ledger(tmp_path / "l.sqlite"), token="t")
    worker(s, "PUT", "/buffers/b", CFG)
    worker(s, "PUT", "/buffers/b/volumes/rec%2Fv0.zarr", {**body("rec/v0.zarr"), "artifact": "art1"})
    worker(s, "PUT", "/buffers/b/volumes/other%2Fv0.zarr", {**body("other/v0.zarr"), "artifact": "art2"})
    worker(s, "PUT", "/assets/staged/art1", {"quarantined": True, "quarantined_at": 1.0, "quarantined_by": "human:a"})
    assert call(s, "GET", "/buffers/b/status")[1]["quarantined"] == ["rec/v0.zarr"]
    rows = call(s, "GET", "/buffers/b/volumes")[1]["volumes"]
    assert [(row["id"], row["artifact"], row["record"]) for row in rows] == [
        ("other/v0.zarr", "art2", "other"),
        ("rec/v0.zarr", "art1", "rec"),
    ]
    assert call(s, "DELETE", "/buffers/b/volumes/rec%2Fv0.zarr")[0] == 401
    assert worker(s, "DELETE", "/buffers/b/volumes/rec%2Fv0.zarr")[:2] == (200, {"deleted": "rec/v0.zarr"})
    assert worker(s, "DELETE", "/buffers/b/volumes/rec%2Fv0.zarr")[0] == 404
    assert call(s, "GET", "/buffers/b/status")[1]["quarantined"] == []
    assert call(s, "GET", "/assets/staged/art1")[1]["refs"] == []
    assert call(s, "GET", "/buffers/zz/volumes")[0] == 404


def test_datasets_accept_the_revoked_state(tmp_path):
    s = BufferService(Ledger(tmp_path / "l.sqlite"))
    assert call(s, "PUT", "/datasets/rec", payload={"state": "revoked"})[1]["state"] == "revoked"
    assert call(s, "GET", "/datasets", {"state": "revoked"})[1]["datasets"][0]["id"] == "rec"


def test_a_quarantined_volume_is_never_served_nor_counted(tmp_path):
    """The deterministic backstop of a revocation: buffer-api itself stops serving the volume, before any keeper
    pass or workflow reacts (spec autonomous-gates §6)."""
    s = svc(tmp_path)
    call(s, "PUT", "/buffers/b", payload=CFG)
    approve(s)
    call(s, "PUT", "/buffers/b/volumes/rec%2Fv0.zarr", payload={**body("rec/v0.zarr"), "artifact": "art1"})
    cid = call(s, "POST", "/buffers/b/consumers", payload=CONSUMER)[1]["consumer_id"]
    assert call(s, "GET", "/buffers/b/next", {"n": "2", "consumer": cid})[0] == 200
    assert call(s, "GET", "/buffers/b/status")[1]["servable"] == {"train": 1, "val": 1}
    call(s, "PUT", "/assets/staged/art1", payload={"quarantined": True, "quarantined_at": 1.0})
    assert call(s, "GET", "/buffers/b/next", {"n": "2", "consumer": cid})[0] == 204
    assert call(s, "GET", "/buffers/b/split/val", {"from": "0", "n": "1", "consumer": cid})[0] == 204
    status = call(s, "GET", "/buffers/b/status")[1]
    assert status["servable"] == {"train": 0, "val": 0} and status["quarantined"] == ["rec/v0.zarr"]
    assert call(s, "GET", "/buffers")[1]["buffers"][0]["servable"] == {"train": 0, "val": 0}
    call(s, "PUT", "/assets/staged/art1", payload={"quarantined": False})  # a repair released it
    assert call(s, "GET", "/buffers/b/next", {"n": "2", "consumer": cid})[0] == 200


def test_a_quarantined_volume_leaves_the_frozen_lists_while_another_serves_them(tmp_path):
    """Two volumes share the val list; one is quarantined while the other keeps the split open: the rows frozen
    from the quarantined one are not handed out and the list closes up around the other volume's rows in their
    order (here all of its candidates, so the list is exhausted at four)."""
    s = svc(tmp_path)
    call(s, "PUT", "/buffers/b", payload={**CFG, "split_sizes": {"val": 8}})
    approve(s)
    call(s, "PUT", "/buffers/b/volumes/a", payload={**body("a"), "samples": {"val": CANDS}, "artifact": "art1"})
    call(s, "PUT", "/buffers/b/volumes/c", payload={**body("c"), "samples": {"val": CANDS}, "artifact": "art2"})
    cid = call(s, "POST", "/buffers/b/consumers", payload={**CONSUMER, "split": "val"})[1]["consumer_id"]
    whole = call(s, "GET", "/buffers/b/split/val", {"from": "0", "n": "8", "consumer": cid})[1]
    assert whole["size"] == 8 and {d["volume"] for d in whole["descriptors"]} == {"a", "c"}
    call(s, "PUT", "/assets/staged/art1", payload={"quarantined": True, "quarantined_at": 1.0})
    status, rest = call(s, "GET", "/buffers/b/split/val", {"from": "0", "n": "8", "consumer": cid})[:2]
    kept = [d for d in whole["descriptors"] if d["volume"] == "c"]
    assert status == 200 and rest["size"] == 4 and rest["exhausted"] is True  # c's candidates cap the list
    assert [d["volume"] for d in rest["descriptors"]] == ["c"] * 4
    assert [d["seq"] for d in rest["descriptors"]] == [0, 1, 2, 3]
    assert [d["candidate"] for d in rest["descriptors"]] == [d["candidate"] for d in kept]


# --- subjects: what the page acts on (spec webapp-actions §4.1, §8) ---


def _subjects(tmp_path):
    return BufferService(Ledger(tmp_path / "l.sqlite"), meta={"datasets_repo": "o/data", "buffers_repo": "o/buffers"})


def test_adopt_then_read_a_subject(tmp_path):
    s = _subjects(tmp_path)
    status, row, _ = call(s, "PUT", "/subjects/dataset/234", payload={"key": "rec-a", "stage": "review"})
    assert status == 200 and row["issue"] == 234
    status, row, _ = call(s, "GET", "/subjects/dataset/rec-a")
    assert (status, row["phase"], row["status"], row["actions"]) == (
        200,
        "waiting",
        "needs human",
        ["approve", "cancel", "go", "reject", "resume", "shelve"],
    )
    assert call(s, "GET", "/subjects/dataset/nope")[0] == 404
    assert call(s, "GET", "/subjects/widget/x")[0] == 404
    assert call(s, "PUT", "/subjects/dataset/235", payload={"key": "rec-b", "stage": "bogus"})[0] == 422
    assert call(s, "PUT", "/subjects/dataset/235", payload={"key": "rec-a"})[0] == 409


def test_a_subject_key_with_spaces_a_slash_and_an_accent_round_trips(tmp_path):
    s, key = _subjects(tmp_path), "EM pool / v2 é"
    call(s, "PUT", "/subjects/buffer/8", payload={"key": key, "stage": "serving", "data": {"spec": "name: x"}})
    status, row, _ = call(s, "GET", "/subjects/buffer/" + quote(key, safe=""))
    assert (status, row["key"], row["data"]) == (200, key, {"spec": "name: x"})


def test_needs_lists_what_waits_on_a_person(tmp_path):
    s = _subjects(tmp_path)
    call(s, "PUT", "/subjects/dataset/1", payload={"key": "rec-a", "stage": "review"})
    call(s, "PUT", "/subjects/dataset/2", payload={"key": "rec-b", "stage": "testing"})
    call(s, "PUT", "/subjects/buffer/8", payload={"key": "pool", "stage": "stopped"})
    call(s, "PUT", "/subjects/prep/9", payload={"key": "prep-9", "stage": "done"})
    needs = call(s, "GET", "/subjects")[1]["subjects"]
    assert sorted((row["kind"], row["key"], row["status"]) for row in needs) == [
        ("buffer", "pool", "needs human"),
        ("dataset", "rec-a", "needs human"),
    ]
    # one kind at a time, with every kind's count for the page's toggle buttons
    call(s, "PUT", "/subjects/dataset/3", payload={"key": "rec-c", "stage": "failed"})
    only = call(s, "GET", "/subjects", {"kind": "dataset", "limit": "1"})[1]
    assert len(only["subjects"]) == 1 and only["subjects"][0]["kind"] == "dataset" and only["total"] == 2
    assert sorted(row["key"] for row in call(s, "GET", "/subjects", {"kind": "dataset"})[1]["subjects"]) == [
        "rec-a",
        "rec-c",
    ]
    assert only["kinds"] == {"dataset": 2, "buffer": 1, "prep": 0}
    assert call(s, "GET", "/subjects", {"kind": "prep"})[1]["subjects"] == []
    assert call(s, "GET", "/subjects", {"kind": "issue"})[0] == 422


def test_lookup_by_number_url_and_key(tmp_path):
    s = _subjects(tmp_path)
    call(s, "PUT", "/subjects/dataset/234", payload={"key": "rec-a"})
    call(s, "PUT", "/subjects/buffer/234", payload={"key": "pool"})
    call(s, "PUT", "/subjects/prep/9", payload={"key": "prep-9"})

    def found(text):
        return sorted((row["kind"], row["key"]) for row in call(s, "GET", "/lookup", {"q": text})[1]["subjects"])

    assert found("#234") == found(" 234 ") == [("buffer", "pool"), ("dataset", "rec-a")]
    assert found("https://github.com/o/data/issues/234") == [("dataset", "rec-a")]
    assert found("https://github.com/o/buffers/issues/234#issuecomment-1") == [("buffer", "pool")]
    assert found("https://github.com/o/buffers/issues/9") == [("prep", "prep-9")]
    assert found("rec-a") == [("dataset", "rec-a")]
    assert found("https://github.com/o/other/issues/234") == [] and found("nothing") == []
    assert call(s, "GET", "/lookup")[0] == 422


def test_adopting_needs_the_token_and_reading_does_not(tmp_path):
    s = BufferService(Ledger(tmp_path / "l.sqlite"), token="t")
    assert call(s, "PUT", "/subjects/dataset/1", payload={"key": "rec-a"})[0] == 401
    assert call(s, "GET", "/subjects")[0] == 200 and call(s, "GET", "/lookup", {"q": "1"})[0] == 200


def test_stream_over_http_and_a_reader_that_leaves(tmp_path):
    server = make_server(BufferService(Ledger(tmp_path / "l.sqlite")), "127.0.0.1", 0)
    threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True).start()
    url = f"http://127.0.0.1:{server.server_address[1]}"
    try:
        with httpx.stream("GET", url + "/stream", timeout=5) as response:
            assert response.headers["content-type"] == "text/event-stream"
            assert response.headers["x-accel-buffering"] == "no"  # a proxy must not hold events back
            assert httpx.put(url + "/subjects/dataset/234", json={"key": "rec-a"}).status_code == 200
            assert next(response.iter_lines()) == 'data: {"kind": "dataset", "number": 234}'
        # the reader is gone: the next change must not take the service down
        assert httpx.put(url + "/subjects/dataset/235", json={"key": "rec-b"}).status_code == 200
        assert httpx.get(url + "/subjects/dataset/rec-b").json()["number"] == 235
    finally:
        server.shutdown()


# --- the listener and the slow-request line (spec page-responsiveness §5.1, §5.7) ---


def test_the_listener_queues_a_burst_of_connections(tmp_path):
    server = make_server(BufferService(Ledger(tmp_path / "l.sqlite")), "127.0.0.1", 0)
    try:
        assert server.request_queue_size == 128  # the default of 5 drops a page's burst, which is retried a second on
    finally:
        server.server_close()


def served_once(tmp_path, capsys, seconds, path="/subjects?status=working"):
    """What the service printed for one GET that took `seconds` by the clock it was given."""
    ticks = iter([100.0, 100.0 + seconds])
    server = make_server(BufferService(Ledger(tmp_path / "l.sqlite")), "127.0.0.1", 0, clock=lambda: next(ticks))
    threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True).start()
    try:
        answer = httpx.get(f"http://127.0.0.1:{server.server_address[1]}{path}")
    finally:
        server.shutdown()
        server.server_close()  # joins the request's thread: its line is printed by now
    return answer, capsys.readouterr().out


def test_a_slow_request_leaves_a_line_with_its_query(tmp_path, capsys):
    answer, printed = served_once(tmp_path, capsys, 2.31)
    assert printed == f"slow GET /subjects?status=working 200 2.31s {len(answer.content)}B\n"


def test_a_quick_request_leaves_no_line(tmp_path, capsys):
    assert served_once(tmp_path, capsys, 0.5)[1] == ""  # at the threshold is not over it


# --- the timeline: what a round writes instead of an issue comment (spec webapp-actions §4.3, §7) ---


def test_a_stage_and_an_entry_are_written_and_read(tmp_path):
    s = svc(tmp_path)
    call(s, "PUT", "/subjects/dataset/234", payload={"key": "rec-a"})
    entry = {"body": "testing\n<!-- m -->", "marker": "<!-- m -->", "round": "i234-e5", "stage": "testing"}
    status, out, _ = call(s, "POST", "/timeline/dataset/234", payload=entry)
    assert status == 200 and out["subject"]["status"] == "working" and out["entry"]["seq"] == 1
    assert call(s, "POST", "/timeline/dataset/234", payload=entry)[1]["entry"]["seq"] == 1  # a retry appends nothing
    status, out, _ = call(s, "POST", "/timeline/dataset/234", payload={"stage": "review"})  # a stage with no text
    assert (out["subject"]["stage"], out["entry"]) == ("review", None)
    status, out, _ = call(s, "GET", "/timeline/dataset/234")
    assert status == 200 and out["subject"]["key"] == "rec-a" and [row["seq"] for row in out["entries"]] == [1]


def test_a_stage_write_can_carry_subject_data_which_a_later_write_without_any_leaves(tmp_path):
    s = svc(tmp_path)
    call(s, "PUT", "/subjects/dataset/234", payload={"key": "rec-a", "data": {"name": "kept"}})
    sets = {"review": "i234-e5:t1", "held": None, "saved": None}
    status, out, _ = call(s, "POST", "/timeline/dataset/234", payload={"stage": "review", "data": {"sets": sets}})
    assert status == 200 and out["subject"]["data"] == {"name": "kept", "sets": sets}
    call(s, "POST", "/timeline/dataset/234", payload={"stage": "merging"})
    assert call(s, "GET", "/subjects/dataset/rec-a")[1]["data"] == {"name": "kept", "sets": sets}
    held = {"review": None, "held": {"set": "i234-e5:t1", "by": "judge"}, "saved": None}
    call(s, "POST", "/timeline/dataset/234", payload={"stage": "developing", "data": {"sets": held}})
    assert call(s, "GET", "/subjects/dataset/rec-a")[1]["data"]["sets"] == held  # replaced whole, not merged
    # data alone is taken too (the judge's look ended): no entry, and the subject has not moved
    revision = call(s, "GET", "/subjects/dataset/rec-a")[1]["revision"]
    alone = call(s, "POST", "/timeline/dataset/234", payload={"data": {"sets": sets}})
    assert alone[0] == 200 and alone[1]["entry"] is None and alone[1]["subject"]["data"]["sets"] == sets
    assert alone[1]["subject"]["revision"] == revision
    assert call(s, "POST", "/timeline/dataset/234", payload={})[0] == 422  # nothing to write


def test_timeline_writes_are_checked(tmp_path):
    s = svc(tmp_path)
    call(s, "PUT", "/subjects/dataset/1", payload={"key": "rec-a"})
    assert call(s, "POST", "/timeline/dataset/2", payload={"stage": "testing"})[0] == 404  # no such subject
    assert call(s, "POST", "/timeline/widget/1", payload={"stage": "testing"})[0] == 404
    assert call(s, "POST", "/timeline/dataset/1", payload={"stage": "bogus"})[0] == 422
    assert call(s, "POST", "/timeline/dataset/1", payload={})[0] == 422  # nothing to write
    assert call(s, "POST", "/timeline/dataset/1", payload={"body": "text"})[0] == 422  # an entry needs its marker
    assert call(s, "GET", "/timeline/dataset/2")[0] == 404
    guarded = BufferService(Ledger(tmp_path / "g.sqlite"), token="t")
    assert call(guarded, "POST", "/timeline/dataset/1", payload={"stage": "testing"})[0] == 401


# --- actions: what the page's buttons call (spec webapp-actions §4.2, §5, §10) ---

JSON = {"Content-Type": "application/json", "Host": "svc:8765"}
REF_A = "a" * 40


def act(s, path, payload, headers=None):
    return s.handle("POST", path, {}, json.dumps(payload).encode(), {**JSON, **(headers or {})})


class Gateway:
    """Stands in for the Temporal gateway: records what was sent; `fail` makes Temporal unreachable."""

    def __init__(self, running=True):
        self.sent, self.fail, self.running, self.terminated = [], None, running, []
        self.woken: list[tuple[list[tuple[str, str]], str]] = []  # each wake: the rounds to try, the signal

    def terminate(self, kind, number, reason, run_id=None):
        self.terminated.append((kind, number, run_id) if run_id else (kind, number))
        return self.running

    def terminate_run(self, namespace, workflow_id, run_id, reason):
        self.terminated.append((namespace, workflow_id, run_id))
        return self.running

    def send(self, kind, number, signal, event):
        if self.fail:
            raise DispatchError(self.fail)
        self.sent.append((kind, number, signal, event))

    def signal_running(self, kind, number, signal, *args):
        if self.fail:
            raise DispatchError(self.fail)
        if self.running:
            self.sent.append((kind, number, signal, *args))
        return self.running

    def wake(self, rounds, signal):
        if self.fail:
            raise DispatchError(self.fail)
        self.woken.append((rounds, signal))

    def health(self):
        return {"temporal": True, "queues": {"mia-data": True, "mia-buffers": False}}

    def run_status(self, kind, number):
        return "RUNNING" if self.running else None

    def run(self, kind, number):
        return {"status": "RUNNING", "run_id": "run-1", "task": None, "activities": []} if self.running else None

    def open_runs(self):
        return [{"namespace": "mia-buffers", "id": "old/1", "run_id": "run-0", "type": "MiaBufferPoll"}]

    def schedules(self):
        return [{"namespace": "mia-buffers", "id": "mia-buffers-keeper", "every_s": 1800.0, "last": 5.0}]


def _acting(tmp_path, **gateway_kwargs):
    """A service with a worker token, a gateway stand-in and a synced catalog holding rec-a and rec-b."""
    gateway = Gateway(**gateway_kwargs)
    s = BufferService(Ledger(tmp_path / "l.sqlite"), token="t", dispatcher=gateway)
    records = [
        {
            "path": f"{name}.yaml",
            "record": {"id": name, "data": {"download_url": f"https://data.example.org/{name}.zip"}, **SHAPE},
        }
        for name in ("rec-a", "rec-b")
    ]
    assert worker(s, "PUT", f"/records/{REF_A}", {"records": records})[0] == 200
    return s, gateway


def test_a_dataset_whose_record_names_no_data_url_cannot_be_started(tmp_path):
    """The record is read from the newest synced catalog on every request: while it names no data URL the dataset
    has no Start and its go is refused, and a sync that brings a record with one makes it startable again."""
    s, gateway = _acting(tmp_path)

    def sync(ref, record):
        assert worker(s, "PUT", f"/records/{ref}", {"records": [{"path": "rec-a.yaml", "record": record}]})[0] == 200

    assert act(s, "/datasets/rec-a/actions", {"action": "go", "key": "click-1"})[0] == 202
    assert call(s, "GET", "/subjects/dataset/rec-a")[1]["gaps"] == []
    sync("b" * 40, {"id": "rec-a", "landing_url": "https://data.example.org/rec-a"})
    status, refused, _ = act(s, "/datasets/rec-a/actions", {"action": "go", "key": "click-2"})
    assert status == 409 and "the record cannot be run: it names no data URL" in refused["error"]
    subject = call(s, "GET", "/subjects/dataset/rec-a")[1]
    assert "go" not in subject["actions"] and subject["gaps"] and len(gateway.sent) == 1
    assert call(s, "GET", "/catalog/datasets/rec-a")[1]["row"]["gaps"] == subject["gaps"]
    sync("c" * 40, {"id": "rec-a", "data": {"download_url": "https://data.example.org/rec-a.zip"}, **SHAPE})
    subject = call(s, "GET", "/subjects/dataset/rec-a")[1]
    assert "go" in subject["actions"] and subject["gaps"] == []
    assert call(s, "GET", "/catalog/datasets/rec-a")[1]["row"]["gaps"] == []
    # a record without the shape of its raw array can be: its round measures the arrays, and a plan takes those
    sync("d" * 40, {"id": "rec-a", "data": {"download_url": "https://data.example.org/rec-a.zip"}})
    row = call(s, "GET", "/catalog/datasets/rec-a")[1]["row"]
    assert row["gaps"] == [] and "array shape" in row["lacks"] and "data URL" not in row["lacks"]
    assert "go" in call(s, "GET", "/subjects/dataset/rec-a")[1]["actions"]
    # one the planner cannot read cannot: no buffer could take the dataset
    sync("e" * 40, {"id": "rec-a", "data": {"download_url": ["https://data.example.org/rec-a.zip"]}, **SHAPE})
    assert "the planner cannot read it" in call(s, "GET", "/subjects/dataset/rec-a")[1]["gaps"][0]


def test_a_record_with_a_gap_gets_no_subject(tmp_path):
    s, gateway = _acting(tmp_path)
    bare = [{"path": "rec-c.yaml", "record": {"id": "rec-c"}}]
    assert worker(s, "PUT", f"/records/{'b' * 40}", {"records": bare})[0] == 200
    assert act(s, "/datasets/rec-c/actions", {"action": "go", "key": "click-1"})[0] == 409
    assert call(s, "GET", "/subjects/dataset/rec-c")[0] == 404 and not gateway.sent


# --- resume (spec resume-restart §3, §4.3): accepted where a round stopped or waits for a verdict ---


def _dataset_at(s, stage, sets=None, record="rec-a"):
    """A dataset subject a round has left at `stage`; returns its number."""
    number = act(s, f"/datasets/{record}/actions", {"action": "go", "key": f"start-{record}"})[1]["number"]
    data = {} if sets is None else {"data": {"sets": sets}}
    assert worker(s, "POST", f"/timeline/dataset/{number}", {"stage": stage, **data})[0] == 200
    return number


def test_a_resume_is_taken_where_a_round_stopped_and_sent_as_restart_with_its_own_kind(tmp_path):
    """One stage that takes a resume and one that refuses it, through the route; which stages take it is the stage
    table's (`test_every_dataset_stage_has_a_rule`)."""
    s, gateway = _acting(tmp_path)
    number = _dataset_at(s, "failed")
    assert {"go", "resume"} <= set(call(s, "GET", "/subjects/dataset/rec-a")[1]["actions"])
    asked = {"action": "resume", "key": "click-2", "actor": "prep:9", "root": "o/buffers#9"}
    status, action, _ = act(s, "/datasets/rec-a/actions", asked, AUTH)  # a worker's: it names who is charged
    assert status == 202 and (action["action"], action["payload"]) == ("resume", {"root": "o/buffers#9"})
    kind, sent_to, signal, event = gateway.sent[-1]
    assert (kind, sent_to, signal) == ("dataset", number, "restart")  # as a go: the round goes on in a new run
    assert (event.kind, event.event_id, event.actor) == ("resume", str(action["id"]), "prep:9")
    assert s.ledger.timeline("dataset", number)[-1]["body"] == "**Action:** `resume` by `prep:9`"


def test_a_resume_is_refused_where_a_round_works(tmp_path):
    s, gateway = _acting(tmp_path)
    _dataset_at(s, "matching")
    assert "resume" not in call(s, "GET", "/subjects/dataset/rec-a")[1]["actions"]
    status, refused, _ = act(s, "/datasets/rec-a/actions", {"action": "resume", "key": "click-2"})
    assert status == 409 and "not `resume`" in refused["error"] and len(gateway.sent) == 1


def test_a_dataset_that_never_ran_takes_no_resume(tmp_path):
    s, gateway = _acting(tmp_path)
    assert act(s, "/datasets/rec-a/actions", {"action": "resume", "key": "click-1"})[0] == 404
    assert not gateway.sent


def test_a_dataset_whose_saved_crops_were_revoked_takes_a_go_and_no_resume(tmp_path):
    s, gateway = _acting(tmp_path)
    _dataset_at(s, "blocked", sets={"review": None, "held": None, "saved": None, "revoked": True})
    actions = call(s, "GET", "/subjects/dataset/rec-a")[1]["actions"]
    assert "go" in actions and "resume" not in actions
    assert act(s, "/datasets/rec-a/actions", {"action": "resume", "key": "click-2"})[0] == 409


def test_a_dataset_whose_row_says_revoked_takes_no_resume_whatever_its_round_says(tmp_path):
    """A round from before a revoke was marked on its sets: the registry row is what says it was revoked."""
    s, gateway = _acting(tmp_path)
    _dataset_at(s, "blocked", sets={"review": None, "held": None, "saved": {"set": "i1-e1:t", "approved_by": "a"}})
    assert worker(s, "PUT", "/datasets/rec-a", {"state": "revoked", "data_stage": "blocked", "folder": "f"})[0] == 200
    actions = call(s, "GET", "/subjects/dataset/rec-a")[1]["actions"]
    assert "go" in actions and "resume" not in actions
    assert act(s, "/datasets/rec-a/actions", {"action": "resume", "key": "click-2"})[0] == 409


def test_a_dataset_whose_record_cannot_be_run_takes_neither_go_nor_resume(tmp_path):
    s, gateway = _acting(tmp_path)
    _dataset_at(s, "blocked")
    bare = [{"path": "rec-a.yaml", "record": {"id": "rec-a"}}]
    assert worker(s, "PUT", f"/records/{'f' * 40}", {"records": bare})[0] == 200
    actions = call(s, "GET", "/subjects/dataset/rec-a")[1]["actions"]
    assert "go" not in actions and "resume" not in actions
    status, refused, _ = act(s, "/datasets/rec-a/actions", {"action": "resume", "key": "click-2"})
    assert status == 409 and "the record cannot be run" in refused["error"]


def test_a_first_go_creates_the_dataset_subject_and_starts_its_workflow(tmp_path):
    s, gateway = _acting(tmp_path)
    status, action, _ = act(s, "/datasets/rec-a/actions", {"action": "go", "key": "click-1"})
    assert status == 202 and (action["state"], action["actor"], action["action"]) == ("sent", "page", "go")
    subject = call(s, "GET", "/subjects/dataset/rec-a")[1]
    assert subject["issue"] is None and subject["number"] == action["number"] > 20_000_000  # from the clock
    (sent,) = gateway.sent
    event = LabelEvent("go", str(action["id"]), "page", action["at"])
    assert sent == ("dataset", subject["number"], "restart", event)  # a dataset's go: its round starts in a new run
    assert event.kind == "go"
    timeline = call(s, "GET", f"/timeline/dataset/{subject['number']}")[1]
    assert [entry["body"] for entry in timeline["entries"]] == ["**Action:** `go` by `page`"]
    assert timeline["entries"][0]["marker"] == f"<!-- mia: action {action['id']} -->"
    assert [row["id"] for row in timeline["actions"]] == [action["id"]]
    # a double click, or a retry after a lost answer: the same key is the same action and starts nothing
    assert act(s, "/datasets/rec-a/actions", {"action": "go", "key": "click-1"})[1]["id"] == action["id"]
    assert len(gateway.sent) == 1


def test_a_go_for_a_dataset_with_a_known_issue_keeps_that_issues_number(tmp_path):
    s, gateway = _acting(tmp_path)
    worker(s, "PUT", "/datasets/rec-b", {"state": "stopped", "issue": 234})  # labelled once, never adopted
    assert act(s, "/datasets/rec-b/actions", {"action": "go"})[0] == 202
    subject = call(s, "GET", "/subjects/dataset/rec-b")[1]
    assert (subject["number"], subject["issue"]) == (234, 234) and gateway.sent[0][1] == 234


def test_a_dataset_whose_row_holds_an_open_rounds_stage_gets_its_subject_at_that_stage(tmp_path):
    s, gateway = _acting(tmp_path)
    worker(s, "PUT", "/datasets/rec-b", {"state": "in-progress", "data_stage": "developing", "issue": 234})
    status, out, _ = act(s, "/datasets/rec-b/actions", {"action": "go"})
    assert status == 409 and "`developing`" in out["error"] and "cancel" in out["error"] and gateway.sent == []
    subject = call(s, "GET", "/subjects/dataset/rec-b")[1]
    assert (subject["number"], subject["stage"], subject["actions"]) == (234, "developing", ["cancel", "stop"])
    assert act(s, "/datasets/rec-b/actions", {"action": "cancel"})[0] == 202  # the round can be cancelled
    # a subject already made at `new`, which no workflow has written, is corrected by the next click
    worker(s, "PUT", "/datasets/rec-a", {"state": "in-progress", "data_stage": "testing", "issue": 7})
    worker(s, "PUT", "/subjects/dataset/7", {"key": "rec-a", "stage": "new"})
    assert act(s, "/datasets/rec-a/actions", {"action": "go"})[0] == 409
    assert call(s, "GET", "/subjects/dataset/rec-a")[1]["stage"] == "testing"


def test_an_action_for_something_that_is_not_there_is_refused(tmp_path):
    s, gateway = _acting(tmp_path)
    assert act(s, "/datasets/nope/actions", {"action": "go"})[0] == 404  # not a record of the synced catalog
    assert act(s, "/datasets/rec-a/actions", {"action": "approve", "revision": 0})[0] == 404  # nothing to approve
    assert act(s, "/datasets/rec-a/actions", {"action": "dance"})[0] == 422
    assert gateway.sent == [] and call(s, "GET", "/subjects/dataset/rec-a")[0] == 404


def test_only_the_actions_the_stage_accepts_are_taken(tmp_path):
    s, gateway = _acting(tmp_path)
    worker(s, "PUT", "/subjects/dataset/7", {"key": "rec-a", "stage": "testing"})
    status, out, _ = act(s, "/datasets/rec-a/actions", {"action": "go"})
    assert status == 409 and "`testing`" in out["error"] and "cancel" in out["error"]  # says what it would take
    assert act(s, "/datasets/rec-a/actions", {"action": "revoke"})[0] == 409
    assert gateway.sent == [] and call(s, "GET", "/timeline/dataset/7")[1]["actions"] == []  # nothing recorded
    assert act(s, "/datasets/rec-a/actions", {"action": "cancel"})[0] == 202 and gateway.sent[0][2] == "cancel"


@pytest.mark.parametrize(
    "phase, shelved, state, acting, status",
    [
        ("stopped", True, "working", True, "shelved"),
        ("done", False, "working", True, "in repair"),  # the agent's own cancel, before its resume
        ("stopped", False, "open", True, "in repair"),
        ("working", False, "open", True, "in repair"),
        ("done", False, "open", True, "done"),
        ("stopped", False, "waiting", True, "in repair"),
        ("working", False, "waiting", True, "working"),
        ("stopped", False, "open", False, "needs human"),  # report mode repairs nothing
        ("done", False, "gave-up", True, "needs human"),  # given up where the agent's own step left it
        ("working", False, "gave-up", False, "needs human"),
        ("done", False, None, True, "done"),
        ("not started", False, None, True, "not started"),
        ("working", False, None, True, "working"),
        ("waiting", False, None, True, "needs human"),
        ("stopped", False, None, True, "needs human"),
    ],
)
def test_who_moves_a_subject_next(phase, shelved, state, acting, status):
    from mia_buffers.api import status_of

    repair = {"id": 1, "rule": "diagnosis", "state": state, "needs": None} if state else None
    assert status_of(phase, shelved, repair, acting) == status
    # automation that has the next move (a crop judge's look, a buffer's datasets still to be staged) makes a
    # subject that would need a human `working`, and nothing else
    judged = "working" if status == "needs human" and state != "gave-up" else status
    assert status_of(phase, shelved, repair, acting, busy=True) == judged


@pytest.mark.parametrize(
    "phase, shelved, repair, acting, status",
    [
        ("stopped", False, {"state": "working", "awaits": "catalog"}, True, "needs catalog"),
        ("waiting", False, {"state": "open", "awaits": "catalog"}, True, "needs catalog"),
        ("stopped", False, {"state": "working", "awaits": "catalog"}, False, "needs human"),  # the agent only reports
        ("stopped", False, {"state": "gave-up", "awaits": None}, True, "needs human"),
        ("stopped", True, {"state": "working", "awaits": "catalog"}, True, "shelved"),
        ("stopped", False, {"state": "working", "awaits": None}, True, "in repair"),
        ("stopped", False, {"state": "waiting", "awaits": "catalog"}, True, "in repair"),  # its go was sent
    ],
)
def test_a_subject_whose_fix_waits_at_the_catalog_needs_nobody_here(phase, shelved, repair, acting, status):
    """The human who has to act is outside the system: the status says so, and it is not `needs human`."""
    from mia_buffers.api import status_of

    assert status_of(phase, shelved, {"id": 1, "rule": "record gap", "needs": "merge it", **repair}, acting) == status


def test_a_status_list_builds_the_views_of_its_page(tmp_path, monkeypatch):
    """Spec page-responsiveness §5.2: the list is sorted and cut by the stored rows and their status, and only
    the rows it returns get their full view."""
    s = svc(tmp_path)
    for number in range(1, 8):
        worker(s, "PUT", f"/subjects/dataset/{number}", {"key": f"rec-{number}", "stage": "blocked"})
    worker(s, "PUT", "/subjects/dataset/8", {"key": "rec-8"})  # not started: in the counts, not in the list
    worker(s, "PUT", "/subjects/prep/9", {"key": "prep-9", "stage": "stopped"})
    whole = call(s, "GET", "/subjects", {"status": "needs human"})[1]
    assert len(whole["subjects"]) == 8 and "total" not in whole
    built = []
    view_of = s._subject_view
    monkeypatch.setattr(s, "_subject_view", lambda row, *rest: built.append(row["key"]) or view_of(row, *rest))
    asked = {"status": "needs human", "limit": "3", "offset": "2", "sort": "key", "dir": "desc"}
    page = call(s, "GET", "/subjects", asked)[1]
    by_key = sorted(whole["subjects"], key=lambda view: view["key"], reverse=True)
    assert page["subjects"] == by_key[2:5] and page["total"] == 8
    assert (page["counts"], page["kinds"]) == (whole["counts"], whole["kinds"])
    assert sorted(built) == sorted(view["key"] for view in page["subjects"])
    found = call(s, "GET", "/subjects", {**asked, "offset": "0", "q": "prep"})[1]
    assert [view["key"] for view in found["subjects"]] == ["prep-9"] and found["total"] == 1


def test_a_dataset_that_waits_for_the_catalog_is_listed_under_its_own_status(tmp_path):
    s, _ = _acting(tmp_path)
    worker(s, "PUT", "/subjects/dataset/7", {"key": "rec-a", "stage": "blocked"})
    data = {"seen": "it stopped", "awaits": "catalog", "needs": "the catalog has to merge pull request #12"}
    opened = {"kind": "dataset", "number": 7, "key": "rec-a", "rule": "record gap", "data": data}
    case = worker(s, "POST", "/cases", opened)[1]
    worker(s, "PUT", f"/cases/{case['id']}", {"state": "working", "data": data})
    worker(s, "PUT", "/repair", {"mode": "act"})
    view = call(s, "GET", "/subjects/dataset/rec-a")[1]
    assert (view["status"], view["repair"]["awaits"]) == ("needs catalog", "catalog")
    assert view["repair"]["needs"] == "the catalog has to merge pull request #12"
    listed = call(s, "GET", "/subjects", {"status": "needs catalog"})[1]
    assert [row["key"] for row in listed["subjects"]] == ["rec-a"] and listed["counts"]["dataset"] == {
        "needs catalog": 1
    }
    assert call(s, "GET", "/subjects", {"status": "needs human"})[1]["subjects"] == []
    assert call(s, "GET", "/subjects", {"status": "in repair"})[1]["subjects"] == []


def test_a_subject_that_needs_a_human_carries_the_entry_that_put_it_at_its_stage(tmp_path):
    """The page says why a subject needs a human in the words of the entry that set its stage, so the view and
    Overview's list carry that entry's body (`stage_entry`); a subject nobody has to act on carries none."""
    s, _ = _acting(tmp_path)
    worker(s, "PUT", "/subjects/dataset/7", {"key": "rec-a", "stage": "blocked"})
    view = lambda: call(s, "GET", "/subjects/dataset/rec-a")[1]  # noqa: E731
    assert view()["stage_entry"] is None  # a stage with no text
    entry = lambda stage, n: {"body": f"{stage} {n}", "marker": f"<!-- {n} -->", "round": "r1", "stage": stage}  # noqa: E731
    for stage, n in [("blocked", 1), ("matching", 2), ("blocked", 3), (None, 4)]:
        worker(s, "POST", "/timeline/dataset/7", entry(stage, n))
    assert view()["stage_entry"] == "blocked 3"  # the newest that set the stage, not the newest entry
    assert [row["stage_entry"] for row in call(s, "GET", "/subjects")[1]["subjects"]] == ["blocked 3"]
    worker(s, "POST", "/timeline/dataset/7", entry("matching", 5))
    assert (view()["status"], view()["stage_entry"]) == ("working", None)


def test_a_subjects_status_merges_its_stage_with_the_repair_agents_case(tmp_path):
    """Only the status says a human is needed (spec overview §3.2, §4): a case in work makes the subject `in
    repair` while the agent acts, and a case the agent gave up on is on the view until the subject moves."""
    s, _ = _acting(tmp_path)
    worker(s, "PUT", "/subjects/dataset/7", {"key": "rec-a", "stage": "blocked"})
    view = lambda: call(s, "GET", "/subjects/dataset/rec-a")[1]  # noqa: E731
    assert (view()["status"], view()["repair"]) == ("needs human", None)
    opened = {"kind": "dataset", "number": 7, "key": "rec-a", "rule": "diagnosis", "data": {"seen": "it stopped"}}
    case = worker(s, "POST", "/cases", opened)[1]
    assert view()["status"] == "needs human"  # no sweep has said the agent acts
    worker(s, "PUT", "/repair", {"mode": "report"})
    assert view()["status"] == "needs human"
    worker(s, "PUT", "/repair", {"mode": "act", "at": time.time() - 3 * 3600, "every_s": 600})
    assert view()["status"] == "needs human"  # no sweep has reported for hours: nobody is repairing
    worker(s, "PUT", "/repair", {"mode": "act"})
    assert (view()["status"], view()["repair"]["id"], view()["repair"]["state"]) == ("in repair", case["id"], "open")
    assert [row["status"] for row in call(s, "GET", "/subjects/dataset")[1]["subjects"]] == ["in repair"]
    data = {"needs": "approve the host", "ended_revision": view()["revision"]}
    worker(s, "PUT", f"/cases/{case['id']}", {"state": "gave-up", "data": data})
    assert (view()["status"], view()["repair"]["needs"]) == ("needs human", "approve the host")
    worker(s, "POST", "/timeline/dataset/7", {"stage": "done"})  # it moved: the case is history
    assert (view()["status"], view()["repair"]) == ("done", None)


def test_a_case_that_ended_before_it_recorded_a_revision_holds_until_the_subject_is_written(tmp_path):
    s, _ = _acting(tmp_path)
    worker(s, "PUT", "/subjects/dataset/7", {"key": "rec-a", "stage": "cancelled"})
    opened = {"kind": "dataset", "number": 7, "key": "rec-a", "rule": "diagnosis", "state": "gave-up"}
    worker(s, "POST", "/cases", {**opened, "data": {"needs": "look"}})
    view = call(s, "GET", "/subjects/dataset/rec-a")[1]
    assert (view["phase"], view["status"], view["repair"]["needs"]) == ("done", "needs human", "look")
    worker(s, "POST", "/timeline/dataset/7", {"stage": "done"})
    view = call(s, "GET", "/subjects/dataset/rec-a")[1]
    assert (view["status"], view["repair"]) == ("done", None)


def test_a_subject_view_carries_the_phase_of_its_stage(tmp_path):
    s, _ = _acting(tmp_path)
    for number, (key, stage) in enumerate({"rec-a": "review", "rec-b": "blocked", "rec-c": "testing"}.items()):
        worker(s, "PUT", f"/subjects/dataset/{number + 7}", {"key": key, "stage": stage})
    phases = [call(s, "GET", f"/subjects/dataset/{key}")[1]["phase"] for key in ("rec-a", "rec-b", "rec-c")]
    assert phases == ["waiting", "stopped", "working"]


def test_a_shelved_subject_takes_unshelve_alone_and_leaves_needs_and_every_plan(tmp_path):
    """Shelving is a person's decision beside the stage (spec shelved-subjects): no workflow hears of it, the
    stage stays, and the dataset reads `shelved` to whatever asks which datasets are prepared."""
    s, gateway = _acting(tmp_path)
    worker(s, "PUT", "/subjects/dataset/7", {"key": "rec-a", "stage": "failed"})
    worker(s, "PUT", "/subjects/dataset/8", {"key": "rec-b", "stage": "testing"})
    worker(s, "PUT", "/datasets/rec-a", {"state": "prepared", "data_stage": "failed", "folder": "f"})
    assert call(s, "GET", "/subjects/dataset/rec-a")[1]["actions"] == ["go", "resume", "revoke", "shelve"]
    assert act(s, "/datasets/rec-b/actions", {"action": "shelve", "note": "later"})[0] == 409  # a round is open
    assert act(s, "/datasets/rec-a/actions", {"action": "shelve", "note": "  "})[0] == 422  # it says why
    assert act(s, "/datasets/rec-a/actions", {"action": "unshelve"})[0] == 409  # nothing to take back
    assert act(s, "/datasets/rec-a/actions", {"action": "shelve", "note": "x", "approve_hosts": ["a.org"]})[0] == 422

    status, action, _ = act(
        s, "/datasets/rec-a/actions", {"action": "shelve", "note": "the masks @need work", "key": "k"}
    )
    assert (status, action["state"], action["actor"]) == (202, "sent", "page") and gateway.sent == []
    assert act(s, "/datasets/rec-a/actions", {"action": "shelve", "note": "again", "key": "k"})[1]["id"] == action["id"]
    view = call(s, "GET", "/subjects/dataset/rec-a")[1]
    assert (view["stage"], view["status"], view["actions"]) == ("failed", "shelved", ["unshelve"])
    assert view["phase"] == "stopped"  # the hold changes what is asked of it, not where its round stands
    assert view["shelved"]["reason"] == "the masks @need work" and view["shelved"]["by"] == "page"
    entries = call(s, "GET", "/timeline/dataset/7")[1]["entries"]
    assert len(entries) == 1 and entries[0]["body"].startswith(
        "**Action:** `shelve` by `page`\n\n> the masks @\u200bneed"
    )
    # nobody starts it, a worker included; it is not in Needs you, and no plan or request finds it prepared
    assert act(s, "/datasets/rec-a/actions", {"action": "go"})[0] == 409
    assert act(s, "/datasets/rec-a/actions", {"action": "go", "actor": "prep:9", "root": "prep:9"}, AUTH)[0] == 409
    needs = call(s, "GET", "/subjects")[1]
    assert needs["subjects"] == [] and needs["counts"]["dataset"] == {"shelved": 1, "working": 1}
    held = call(s, "GET", "/subjects", {"status": "shelved"})[1]
    assert [row["key"] for row in held["subjects"]] == ["rec-a"] and held["kinds"]["dataset"] == 1
    row = call(s, "GET", "/datasets/rec-a")[1]
    assert (row["state"], row["reason"], row["folder"]) == ("shelved", "the masks @need work", "f")
    assert call(s, "GET", "/datasets", {"state": "prepared"})[1]["datasets"] == []
    assert [d["id"] for d in call(s, "GET", "/datasets", {"state": "shelved"})[1]["datasets"]] == ["rec-a"]
    assert worker(s, "PUT", "/datasets/rec-a", {"state": "shelved"})[0] == 422  # no worker writes it
    # a folder scan does not bring it back: the stored row is read again only once it is unshelved
    worker(s, "PUT", "/datasets/rec-a", {"crops": 4})
    assert call(s, "GET", "/datasets/rec-a")[1]["state"] == "shelved"

    assert act(s, "/datasets/rec-a/actions", {"action": "unshelve"})[0] == 202
    view = call(s, "GET", "/subjects/dataset/rec-a")[1]
    assert (view["phase"], view["actions"], view["shelved"]) == ("stopped", ["go", "resume", "revoke", "shelve"], None)
    assert [row["key"] for row in call(s, "GET", "/subjects")[1]["subjects"]] == ["rec-a"]
    assert call(s, "GET", "/datasets/rec-a")[1]["state"] == "prepared"
    assert [e["body"].split("\n")[0] for e in call(s, "GET", "/timeline/dataset/7")[1]["entries"]] == [
        "**Action:** `shelve` by `page`",
        "**Action:** `unshelve` by `page`",
    ]


def test_a_request_at_needs_human_is_told_when_a_dataset_it_names_settles(tmp_path):
    """Shelving a dataset, or a worker writing it `prepared`, sends `recheck` to each request resting at
    `stopped` that names it (one that selects by rule too); the request's workflow decides whether it is done."""
    s, gateway = _acting(tmp_path)
    spec = {"schema_version": 1, "kind": "preparation", "catalog": {"repo": "o/catalog", "ref": REF_A}}
    texts = [
        yaml.safe_dump({**spec, "records": ["rec-a", "rec-b"]}),  # 10: names both
        yaml.safe_dump({**spec, "records": ["rec-b"]}),  # 11: names the other one
        yaml.safe_dump({**spec, "select": {"modality": ["em"]}}),  # 12: by rule, so its records are not known here
        yaml.safe_dump({**spec, "records": ["rec-a"]}),  # 13: names it, and is not at `stopped`
    ]
    for number, text in enumerate(texts, start=10):
        stage = "requested" if number == 13 else "stopped"
        worker(s, "PUT", f"/subjects/prep/{number}", {"key": f"prep-{number}", "stage": stage, "data": {"spec": text}})
    worker(s, "PUT", "/subjects/dataset/7", {"key": "rec-a", "stage": "blocked"})
    assert act(s, "/datasets/rec-a/actions", {"action": "shelve", "note": "needs a data engineer"})[0] == 202
    assert gateway.sent == [("prep", 10, "recheck"), ("prep", 12, "recheck")]
    assert worker(s, "PUT", "/datasets/rec-b", {"state": "in-progress"})[0] == 200  # not settled: nobody is told
    assert worker(s, "PUT", "/datasets/rec-b", {"state": "prepared"})[0] == 200
    assert gateway.sent[2:] == [("prep", 10, "recheck"), ("prep", 11, "recheck"), ("prep", 12, "recheck")]
    gateway.fail = "Temporal is away"  # best effort: the dataset's write stands
    assert worker(s, "PUT", "/datasets/rec-b", {"state": "prepared"})[0] == 200
    assert act(s, "/datasets/rec-a/actions", {"action": "unshelve"})[0] == 202  # an unshelve tells nobody
    assert len(gateway.sent) == 5


def test_a_start_tells_every_request_at_needs_human_to_look_again(tmp_path):
    """At start each request resting at `stopped` gets a `recheck`, whatever it names: one whose datasets
    settled with nobody telling it (Temporal away, or settled before it rested) is found then. Best effort."""
    s, gateway = _acting(tmp_path)
    for number, stage in ((10, "stopped"), (11, "requested"), (12, "stopped")):
        worker(s, "PUT", f"/subjects/prep/{number}", {"key": f"prep-{number}", "stage": stage, "data": {}})
    s.recheck_resting()
    assert gateway.sent == [("prep", 10, "recheck"), ("prep", 12, "recheck")]
    gateway.fail = "Temporal is away"
    s.recheck_resting()  # logged, not raised: the service starts


def test_a_start_tells_every_buffer_to_write_its_board_again(tmp_path):
    """At start each buffer's workflow, if one runs, gets a `write_board`: the status board is the workflow's
    again where a write was lost or the ledger was put back from a copy. Best effort."""
    s, gateway = _acting(tmp_path)
    for number in (20, 21):
        worker(s, "PUT", f"/subjects/buffer/{number}", {"key": f"buffer-{number}", "stage": "serving", "data": {}})
    worker(s, "PUT", "/subjects/prep/10", {"key": "prep-10", "stage": "stopped", "data": {}})
    s.write_boards()
    assert gateway.sent == [("buffer", 20, "write_board"), ("buffer", 21, "write_board")]
    gateway.fail = "Temporal is away"
    s.write_boards()  # logged, not raised: the service starts


def test_a_shelve_at_review_cancels_the_round_first(tmp_path):
    """A round that waits for a person's verdict is cancelled by the shelve that sets its subject aside: its
    workflow gets the cancel, then the hold is written. A cancel that is not delivered shelves nothing."""
    s, gateway = _acting(tmp_path)
    worker(s, "PUT", "/subjects/dataset/7", {"key": "rec-a", "stage": "review"})
    assert "shelve" in call(s, "GET", "/subjects/dataset/rec-a")[1]["actions"]
    shelve = {"action": "shelve", "note": "later", "key": "k"}
    gateway.fail = "temporal is away"
    assert act(s, "/datasets/rec-a/actions", shelve)[0] == 503
    assert call(s, "GET", "/subjects/dataset/rec-a")[1]["shelved"] is None
    gateway.fail = None
    status, action, _ = act(s, "/datasets/rec-a/actions", shelve)
    assert (status, action["action"], action["state"]) == (202, "shelve", "sent")
    assert [sent[:3] for sent in gateway.sent] == [("dataset", 7, "cancel")]
    view = call(s, "GET", "/subjects/dataset/rec-a")[1]
    assert (view["stage"], view["status"], view["actions"]) == ("review", "shelved", ["unshelve"])
    assert view["asked"]["action"] == "cancel"  # the round has not answered yet
    worker(s, "POST", "/timeline/dataset/7", {"stage": "cancelled"})  # the workflow's answer
    view = call(s, "GET", "/subjects/dataset/rec-a")[1]
    assert (view["stage"], view["status"], view["asked"]) == ("cancelled", "shelved", None)
    said = [entry["body"].split("\n")[0] for entry in call(s, "GET", "/timeline/dataset/7")[1]["entries"]]
    assert said[:2] == ["**Action:** `cancel` by `page`", "**Action:** `shelve` by `page`"]
    # a click that shelved with no round open, sent again once the subject was taken back and started, cancels nothing
    worker(s, "PUT", "/subjects/dataset/8", {"key": "rec-b", "stage": "failed"})
    early = {"action": "shelve", "note": "later", "key": "b"}
    first = act(s, "/datasets/rec-b/actions", early)[1]
    assert act(s, "/datasets/rec-b/actions", {"action": "unshelve"})[0] == 202
    worker(s, "POST", "/timeline/dataset/8", {"stage": "matching"})
    assert act(s, "/datasets/rec-b/actions", early)[1]["id"] == first["id"] and len(gateway.sent) == 1


def test_a_shelve_at_review_ends_a_round_no_workflow_runs(tmp_path):
    s, gateway = _acting(tmp_path, running=False)
    worker(s, "PUT", "/subjects/dataset/7", {"key": "rec-a", "stage": "review"})
    assert act(s, "/datasets/rec-a/actions", {"action": "shelve", "note": "later"})[0] == 202
    view = call(s, "GET", "/subjects/dataset/rec-a")[1]
    assert (view["stage"], view["status"], gateway.sent) == ("cancelled", "shelved", [])


def test_shelving_covers_specs_requests_and_a_dataset_that_never_ran(tmp_path):
    s, gateway = _acting(tmp_path)
    worker(s, "PUT", "/subjects/buffer/8", {"key": "pool", "stage": "stopped"})
    worker(s, "PUT", "/subjects/buffer/9", {"key": "wait", "stage": "staged"})
    worker(s, "PUT", "/subjects/prep/10", {"key": "prep-10", "stage": "done"})
    worker(s, "PUT", "/subjects/dataset/7", {"key": "rec-a"})  # `new`, with no row in the datasets table
    assert act(s, "/specs/pool/actions", {"action": "shelve", "note": "n"})[0] == 202
    assert act(s, "/prep/10/actions", {"action": "shelve", "note": "n"})[0] == 202
    assert act(s, "/datasets/rec-a/actions", {"action": "shelve", "note": "no reader yet"})[0] == 202
    assert (
        gateway.sent == []
        and sum(kind.get("shelved", 0) for kind in call(s, "GET", "/subjects")[1]["counts"].values()) == 3
    )
    assert act(s, "/specs/wait/actions", {"action": "shelve", "note": "n"})[0] == 202  # at its review: cancelled
    assert [sent[:3] for sent in gateway.sent] == [("buffer", 9, "cancel")]
    assert [v["status"] for v in call(s, "GET", "/subjects/buffer")[1]["subjects"]] == ["shelved", "shelved"]
    row = call(s, "GET", "/datasets/rec-a")[1]
    assert (row["state"], row["reason"]) == ("shelved", "no reader yet") and row["updated_at"] > 0
    assert act(s, "/datasets/rec-a/actions", {"action": "unshelve"})[0] == 202
    assert call(s, "GET", "/datasets/rec-a")[0] == 404  # the made-up row goes with the hold


def test_a_shelved_buffer_takes_retire_and_reaching_retired_ends_its_hold(tmp_path):
    """A buffer is retired from wherever it is, also from the shelf, and a retired one is not shelved (spec
    retire-anywhere §3.1, §3.4): buffer-api ends the hold with the stage write, whoever wrote it."""
    s, gateway = _acting(tmp_path)
    worker(s, "PUT", "/subjects/buffer/8", {"key": "pool", "stage": "cancelled"})
    worker(s, "PUT", "/subjects/dataset/7", {"key": "rec-a"})
    assert act(s, "/specs/pool/actions", {"action": "shelve", "note": "n"})[0] == 202
    assert act(s, "/datasets/rec-a/actions", {"action": "shelve", "note": "n"})[0] == 202
    assert call(s, "GET", "/subjects/buffer/pool")[1]["actions"] == ["retire", "unshelve"]
    assert call(s, "GET", "/subjects/dataset/rec-a")[1]["actions"] == ["unshelve"]  # a dataset has no retire
    assert act(s, "/specs/pool/actions", {"action": "retire"})[0] == 202
    assert [sent[:3] for sent in gateway.sent] == [("buffer", 8, "retire")]
    worker(s, "POST", "/timeline/buffer/8", {"stage": "stopped", "body": "stopped", "marker": "m1"})
    assert call(s, "GET", "/subjects/buffer/pool")[1]["status"] == "shelved"  # no other stage ends a hold
    worker(s, "POST", "/timeline/buffer/8", {"stage": "retired", "body": "Retired by page.", "marker": "m2"})
    view = call(s, "GET", "/subjects/buffer/pool")[1]
    assert (view["stage"], view["status"], view["shelved"]) == ("retired", "done", None)
    assert view["actions"] == ["edit", "go", "shelve"]  # a retired buffer has nothing left to retire
    said = [entry["body"].splitlines()[0] for entry in call(s, "GET", "/timeline/buffer/8")[1]["entries"]]
    assert said[-2:] == ["Retired by page.", "unshelved: the buffer was retired"]
    worker(s, "POST", "/timeline/buffer/8", {"stage": "retired", "body": "Retired again.", "marker": "m3"})
    said = [entry["body"].splitlines()[0] for entry in call(s, "GET", "/timeline/buffer/8")[1]["entries"]]
    assert said.count("unshelved: the buffer was retired") == 1  # nothing to end: no entry
    assert call(s, "GET", "/subjects/dataset/rec-a")[1]["status"] == "shelved"


def test_decisions_show_what_the_person_wrote_with_their_verdict(tmp_path):
    """An assessment names the action it came from, and the note is read from that action, whatever else the
    person did before or after."""
    from mia_core.judge.policy import new_assessment

    s, _ = _acting(tmp_path)
    worker(s, "PUT", "/subjects/dataset/7", {"key": "rec-a"})
    worker(s, "POST", "/timeline/dataset/7", {"stage": "review"})
    for note in ("the masks are empty", "and the axes are swapped"):  # two rejects by one person, moments apart
        assert act(s, "/datasets/rec-a/actions", {"action": "reject", "revision": 1, "note": note})[0] == 202
    first, second = s.ledger.actions("dataset", 7)

    def verdict(by, at, action=None):
        row = new_assessment(
            gate="crops",
            subject_kind="crop_set",
            subject_ref="i7-e11:i7-e11-abc",
            verdict="reject",
            by=by,
            at=at,
            action=action,
        )
        worker(s, "PUT", f"/assessments/{row['id']}", row)

    verdict("judge", 10.0)
    verdict("human:page", 11.0)  # one that names no action shows no note
    verdict("human:page", 12.0, first["id"])  # written after both actions, and still the first one's
    rows = call(s, "GET", "/decisions", {"record": "rec-a"})[1]["assessments"]
    assert [(row["by"], row.get("note")) for row in rows] == [
        ("human:page", "the masks are empty"),
        ("human:page", None),
        ("judge", None),
    ]
    assert second["payload"]["note"] == "and the axes are swapped"


def _at(s, number, record, stage, sets):
    """A dataset subject at `stage` whose round wrote these sets; its view."""
    worker(s, "PUT", f"/subjects/dataset/{number}", {"key": record})
    worker(s, "POST", f"/timeline/dataset/{number}", {"stage": stage, "data": {"sets": sets}})
    return call(s, "GET", f"/subjects/dataset/{record}")[1]


def test_a_verdict_names_its_set(tmp_path):
    """spec judge-decides §5.4: a verdict says which set it is about, and at review that is the set under review."""
    s, gateway = _acting(tmp_path)
    view = _at(s, 7, "rec-a", "review", {"review": "i7-e1:t2", "saved": None})
    verdict = {"action": "approve", "revision": view["revision"]}
    status, out, _ = act(s, "/datasets/rec-a/actions", verdict)
    assert status == 422 and "names the set" in out["error"]
    for action in ("approve", "reject"):
        other = {**verdict, "action": action, "set": "i7-e1:t1", "note": "n"}
        status, out, _ = act(s, "/datasets/rec-a/actions", other)
        assert status == 409 and "not the one under review" in out["error"] and gateway.sent == []
    status, action, _ = act(s, "/datasets/rec-a/actions", {**verdict, "set": "i7-e1:t2"})
    assert status == 202 and action["payload"] == {"set": "i7-e1:t2"}
    kind, number, signal, event = gateway.sent[-1]
    assert (signal, event.set, event.kind) == ("approve", "i7-e1:t2", "approve")


def test_a_dataset_takes_an_approve_at_review_only(tmp_path):
    """A set that was sent back for rework takes no verdict of its own, whatever the row's `sets` carry."""
    s, gateway = _acting(tmp_path)
    held = {"set": "i7-e1:t1", "by": "judge", "worst": "bad", "findings": [], "gallery": None}
    stages = ("developing", "testing", "merging", "debugging", "blocked", "failed", "cancelled")
    for number, stage in enumerate(stages, 7):
        view = _at(s, number, f"rec-{number}", stage, {"review": None, "held": held, "saved": None})
        assert "approve" not in view["actions"], stage
        verdict = {"action": "approve", "revision": view["revision"], "set": "i7-e1:t1"}
        status, out, _ = act(s, f"/datasets/rec-{number}/actions", verdict)
        assert status == 409 and "it takes" in out["error"], stage
    assert gateway.sent == []


def test_a_reject_at_done_names_the_saved_set_and_is_a_start(tmp_path):
    s, gateway = _acting(tmp_path)
    saved = {"set": "i7-e1:t1", "approved_by": "judge"}
    view = _at(s, 7, "rec-a", "done", {"review": None, "saved": saved})
    assert "reject" in view["actions"]
    reject = {"action": "reject", "revision": view["revision"], "note": "the labels are shifted"}
    assert act(s, "/datasets/rec-a/actions", {**reject, "set": "i7-e0:t0"})[0] == 409
    status, action, _ = act(s, "/datasets/rec-a/actions", {**reject, "set": "i7-e1:t1"})
    assert status == 202 and action["payload"] == {"note": "the labels are shifted", "set": "i7-e1:t1"}
    assert gateway.sent[-1][2] == "reject" and gateway.sent[-1][3].set == "i7-e1:t1"
    nothing_saved = _at(s, 8, "rec-b", "done", {"review": None, "saved": None})
    assert "reject" not in nothing_saved["actions"]


def test_a_subject_whose_round_wrote_no_sets_takes_a_verdict_as_before(tmp_path):
    """A run from before sets writes none: its verdict is about the set under review, and names nothing."""
    s, gateway = _acting(tmp_path)
    worker(s, "PUT", "/subjects/dataset/7", {"key": "rec-a"})
    worker(s, "POST", "/timeline/dataset/7", {"stage": "review"})
    assert act(s, "/datasets/rec-a/actions", {"action": "approve", "revision": 1})[0] == 202
    assert gateway.sent[-1][3].set == ""
    worker(s, "PUT", "/subjects/dataset/8", {"key": "rec-b"})
    worker(s, "POST", "/timeline/dataset/8", {"stage": "developing"})
    assert "approve" not in call(s, "GET", "/subjects/dataset/rec-b")[1]["actions"]


def test_a_verdict_names_the_revision_the_person_saw(tmp_path):
    s, gateway = _acting(tmp_path)
    worker(s, "PUT", "/subjects/dataset/7", {"key": "rec-a"})
    worker(s, "POST", "/timeline/dataset/7", {"stage": "review"})  # revision 1: the set the page shows
    assert act(s, "/datasets/rec-a/actions", {"action": "approve"})[0] == 422  # a verdict must say what it saw
    worker(s, "POST", "/timeline/dataset/7", {"stage": "testing"})
    worker(s, "POST", "/timeline/dataset/7", {"stage": "review"})  # revision 3: another set since
    status, out, _ = act(s, "/datasets/rec-a/actions", {"action": "approve", "revision": 1})
    assert status == 409 and "changed" in out["error"] and gateway.sent == []
    note = "the labels are shifted <!-- mia-data: x --> by one plane"
    status, action, _ = act(s, "/datasets/rec-a/actions", {"action": "reject", "revision": 3, "note": note})
    assert status == 202 and action["payload"] == {"note": note} and gateway.sent[0][2] == "reject"
    body = call(s, "GET", "/timeline/dataset/7")[1]["entries"][-1]["body"]
    assert body.startswith("**Action:** `reject` by `page`") and "shifted" in body and "<!-- mia-data" not in body


def test_temporal_away_fails_the_action_and_a_retry_sends_the_same_one(tmp_path):
    s, gateway = _acting(tmp_path)
    gateway.fail = "Temporal did not answer within 10 seconds"
    status, out, _ = act(s, "/datasets/rec-a/actions", {"action": "go", "key": "click-1"})
    assert status == 503 and out["action"]["state"] == "failed" and "did not answer" in out["action"]["detail"]
    number = out["action"]["number"]
    assert call(s, "GET", f"/timeline/dataset/{number}")[1]["entries"] == []  # nothing is claimed to have happened
    gateway.fail = None
    worker(s, "POST", f"/timeline/dataset/{number}", {"stage": "matching"})  # the first try did arrive after all
    status, again, _ = act(s, "/datasets/rec-a/actions", {"action": "go", "key": "click-1"})  # Retry: the same key
    assert status == 202 and (again["id"], again["state"]) == (out["action"]["id"], "sent")
    assert [sent[3].event_id for sent in gateway.sent] == [str(again["id"])]  # the workflow drops a repeat by this id


def test_a_cancel_with_no_workflow_running_settles_the_subject_itself(tmp_path):
    s, gateway = _acting(tmp_path, running=False)
    worker(s, "PUT", "/subjects/dataset/7", {"key": "rec-a", "stage": "matching"})  # its run was terminated by hand
    assert act(s, "/datasets/rec-a/actions", {"action": "cancel"})[0] == 202 and gateway.sent == []
    subject = call(s, "GET", "/subjects/dataset/rec-a")[1]
    assert (subject["stage"], subject["actions"]) == ("cancelled", ["go", "resume", "revoke", "shelve"])
    assert "no workflow was running" in call(s, "GET", "/timeline/dataset/7")[1]["entries"][-1]["body"]


def test_action_routes_take_json_from_this_origin_only_and_a_named_actor_needs_the_token(tmp_path):
    s, gateway = _acting(tmp_path)
    go = json.dumps({"action": "go"}).encode()
    form = {"Content-Type": "application/x-www-form-urlencoded", "Host": "svc:8765"}
    assert s.handle("POST", "/datasets/rec-a/actions", {}, go, form)[0] == 415
    assert act(s, "/datasets/rec-a/actions", {"action": "go"}, {"Origin": "http://evil.example"})[0] == 403
    assert gateway.sent == []
    assert act(s, "/datasets/rec-a/actions", {"action": "go"}, {"Origin": "http://svc:8765"})[0] == 202
    named = {"action": "go", "actor": "prep:9", "root": "o/buffers#9"}
    assert act(s, "/datasets/rec-b/actions", named)[0] == 401  # anyone may click; only a worker may be someone
    status, action, _ = act(s, "/datasets/rec-b/actions", named, AUTH)
    assert status == 202 and action["actor"] == "prep:9" and action["payload"] == {"root": "o/buffers#9"}
    assert gateway.sent[-1][3].actor == "prep:9"


def test_a_sent_action_is_asked_until_its_workflow_answers(tmp_path):
    """Between a click and its workflow's first write the stage is still the old one. The subject says what was
    asked, so the page does not offer the old stage's buttons as if nothing had been clicked."""
    s, _ = _acting(tmp_path)
    action = act(s, "/datasets/rec-a/actions", {"action": "go"})[1]
    number = action["number"]
    view = call(s, "GET", "/subjects/dataset/rec-a")[1]
    assert (view["stage"], view["actions"]) == ("new", ["go"])  # the stage table is not bent
    assert act(s, "/datasets/rec-a/actions", {"action": "shelve", "note": "n"})[0] == 409  # nor shelved under a go
    assert (view["asked"]["id"], view["asked"]["action"]) == (action["id"], "go") and 0 < view["asked"]["wait_s"] <= 60
    assert call(s, "GET", f"/timeline/dataset/{number}")[1]["subject"]["asked"]["id"] == action["id"]
    assert call(s, "GET", "/subjects/dataset", {"limit": "5"})[1]["subjects"][0]["asked"]["id"] == action["id"]
    # data written alone is not the workflow's answer
    worker(s, "POST", f"/timeline/dataset/{number}", {"data": {"sets": {"review": None}}})
    assert call(s, "GET", "/subjects/dataset/rec-a")[1]["asked"]["id"] == action["id"]
    # a stage the workflow writes is
    worker(s, "POST", f"/timeline/dataset/{number}", {"stage": "matching"})
    view = call(s, "GET", "/subjects/dataset/rec-a")[1]
    assert view["asked"] is None and view["actions"] == ["cancel", "stop"]


def test_what_ends_an_asked_action(tmp_path, monkeypatch):
    s, gateway = _acting(tmp_path)
    worker(s, "PUT", "/subjects/dataset/7", {"key": "rec-a", "stage": "failed"})
    asked = lambda: call(s, "GET", "/subjects/dataset/rec-a")[1]["asked"]  # noqa: E731
    assert asked() is None  # nothing was clicked
    # an entry of the workflow's, with no stage
    act(s, "/datasets/rec-a/actions", {"action": "go"})
    assert asked()["action"] == "go"
    worker(s, "POST", "/timeline/dataset/7", {"body": "a round is running", "marker": "m1"})
    assert asked() is None
    # a refusal
    action = act(s, "/datasets/rec-a/actions", {"action": "go"})[1]
    worker(s, "PUT", f"/actions/{action['id']}", {"state": "refused", "detail": "a round is running"})
    assert asked() is None
    # an action that never reached Temporal was not asked of any workflow
    gateway.fail = "temporal is away"
    assert act(s, "/datasets/rec-a/actions", {"action": "go"})[0] == 503
    assert asked() is None
    gateway.fail = None
    # the service's own answer: a cancel with no workflow running, and a force stop
    worker(s, "POST", "/timeline/dataset/7", {"stage": "testing"})
    gateway.running = False
    assert act(s, "/datasets/rec-a/actions", {"action": "cancel"})[0] == 202
    view = call(s, "GET", "/subjects/dataset/rec-a")[1]
    assert (view["stage"], view["asked"]) == ("cancelled", None)
    gateway.running = True
    # a workflow that never answers does not hold the buttons for ever
    act(s, "/datasets/rec-a/actions", {"action": "go"})
    assert asked()["action"] == "go"
    monkeypatch.setattr(api_module, "ASKED_WAIT_S", 0)
    assert asked() is None


def test_a_worker_marks_an_action_refused(tmp_path):
    s, _ = _acting(tmp_path)
    action = act(s, "/datasets/rec-a/actions", {"action": "go"})[1]
    path = f"/actions/{action['id']}"
    assert call(s, "PUT", path, payload={"state": "refused", "detail": "a round is running"})[0] == 401
    status, out, _ = worker(s, "PUT", path, {"state": "refused", "detail": "a round is running"})
    assert status == 200 and (out["state"], out["detail"]) == ("refused", "a round is running")
    assert call(s, "GET", path)[1]["state"] == "refused" and call(s, "GET", "/actions/1")[0] == 404
    assert worker(s, "PUT", "/actions/1", {"state": "refused", "detail": "x"})[0] == 404
    assert worker(s, "PUT", path, {"state": "sent", "detail": ""})[0] == 422  # only a refusal comes from a worker


def test_health_run_status_and_the_lookup_by_issue(tmp_path):
    s, _ = _acting(tmp_path)
    assert call(s, "GET", "/health")[1] == {"temporal": True, "queues": {"mia-data": True, "mia-buffers": False}}
    number = act(s, "/datasets/rec-a/actions", {"action": "go"})[1]["number"]
    assert call(s, "GET", f"/run/dataset/{number}")[1] == {"status": "RUNNING"}
    s.ledger._set_subject(
        "dataset", number, "issue", 240
    )  # a subject that was given an issue while issues were written
    assert [row["key"] for row in call(s, "GET", "/lookup", {"q": "#240"})[1]["subjects"]] == ["rec-a"]
    bare = svc(tmp_path / "bare")  # no gateway: a dev service says so instead of pretending
    assert call(bare, "GET", "/health")[1] == {"temporal": False, "queues": {}}
    worker(bare, "PUT", "/subjects/dataset/7", {"key": "rec-a"})
    assert act(bare, "/datasets/rec-a/actions", {"action": "go"})[0] == 503


# --- buffer specs and preparation requests from the page (spec webapp-actions §4.4, §5) ---

SPEC_TEXT = (FIXTURES / "spec.yaml").read_text()
SPEC_NAME = yaml.safe_load(SPEC_TEXT)["name"]
SPEC_ACTIONS = f"/specs/{quote(SPEC_NAME, safe='')}/actions"
PREP_TEXT = yaml.safe_dump(
    {"schema_version": 1, "kind": "preparation", "catalog": {"repo": "o/catalog", "ref": REF_A}, "records": ["rec-a"]}
)


def test_a_stage_written_under_its_old_name_is_stored_under_the_new_one(tmp_path):
    """spec overview §3.3: an activity scheduled before `needs-human` was renamed is carried out after it with
    the stage it was scheduled with. Every route that writes a stage takes the old word, stores what it is called
    now (`stopped` for a buffer and a request, `failed` for a dataset) and never gives the old word back."""
    s = _subjects(tmp_path)
    for number, (kind, now) in enumerate((("buffer", "stopped"), ("prep", "stopped"), ("dataset", "failed")), 1):
        adopted = call(s, "PUT", f"/subjects/{kind}/{number}", payload={"key": f"k{number}", "stage": "needs-human"})
        assert adopted[0] == 200 and adopted[1]["stage"] == now and adopted[1]["phase"] == "stopped"
        call(s, "POST", f"/timeline/{kind}/{number}", payload={"stage": "new" if kind != "prep" else "requested"})
        entry = {"stage": "needs-human", "body": "it stopped", "marker": "m"}
        written = call(s, "POST", f"/timeline/{kind}/{number}", payload=entry)[1]
        assert written["subject"]["stage"] == now and written["entry"]["stage"] == now
        assert call(s, "GET", f"/subjects/{kind}/k{number}")[1]["stage"] == now
    assert call(s, "PUT", "/datasets/rec", payload={"data_stage": "needs-human"})[1]["data_stage"] == "failed"
    # spec overview §3.4: so does a dataset's row. A worker on the code of before says `needs-human` of a round
    # that waits at review, which is open, and of one that ended
    for stage, now in (("review", "in-progress"), ("failed", "stopped"), ("needs-human", "stopped")):
        row = call(s, "PUT", "/datasets/rec", payload={"state": "needs-human", "data_stage": stage})[1]
        assert row["state"] == now and call(s, "GET", "/datasets/rec")[1]["state"] == now
    assert call(s, "PUT", "/datasets/rec", payload={"state": "waiting"})[0] == 422


def test_a_buffers_old_state_words_are_stored_as_the_one_they_are_now(tmp_path):
    """spec buffer-states §3.6: a run that began before a buffer and its versions had one list of states still
    writes `ready`, `idle`, `approved`, `created` and `planned`. The stage route and the events route take each,
    store the word it is now and never give the old one back; a version written so serves."""
    s = _subjects(tmp_path)
    call(s, "PUT", "/subjects/buffer/1", payload={"key": "k1"})
    call(s, "PUT", "/buffers/b", payload=CFG)
    call(s, "PUT", "/buffers/b/volumes/a", payload=body())
    words = (
        ("created", "planning"),
        ("planned", "plan-review"),
        ("approved", "serving"),
        ("ready", "serving"),
        ("idle", "serving"),
    )
    for old, now in words:
        assert call(s, "POST", "/buffers/b/events", payload={"kind": old})[1]["kind"] == now
        assert call(s, "GET", "/buffers")[1]["buffers"][0]["latest_event"]["kind"] == now
    assert call(s, "POST", "/buffers/b/consumers", payload=CONSUMER)[0] == 201  # written as `idle`, it serves
    for old in ("ready", "idle"):
        written = call(s, "POST", "/timeline/buffer/1", payload={"stage": old, "body": "it serves", "marker": old})[1]
        assert written["subject"]["stage"] == written["entry"]["stage"] == "serving"
        view = call(s, "GET", "/subjects/buffer/k1")[1]
        assert (view["stage"], view["phase"]) == ("serving", "done") and "keep" not in view["actions"]


def test_a_dataset_the_judge_is_looking_at_is_working(tmp_path):
    """spec overview §3.5: at `review`, while the round says the crop judge owes its verdict on the set under
    review, automation has the next move. The phase stays `waiting`, and so do the verdict's buttons: a person
    outranks the judge."""
    s = _subjects(tmp_path)
    call(s, "PUT", "/subjects/dataset/1", payload={"key": "rec-a"})
    status = lambda: call(s, "GET", "/subjects/dataset/rec-a")[1]["status"]  # noqa: E731
    write = lambda **fields: call(s, "POST", "/timeline/dataset/1", payload=fields)  # noqa: E731
    write(stage="review", data={"sets": {"review": "i1-e2:t1", "judging": "i1-e2:t1"}})
    view = call(s, "GET", "/subjects/dataset/rec-a")[1]
    assert (view["status"], view["phase"]) == ("working", "waiting") and "approve" in view["actions"]
    listed = lambda status: [row["key"] for row in call(s, "GET", "/subjects", {"status": status})[1]["subjects"]]  # noqa: E731
    assert listed("working") == ["rec-a"] and listed("needs human") == []
    assert call(s, "GET", "/subjects")[1]["counts"]["dataset"] == {"working": 1}
    write(data={"sets": {"review": "i1-e2:t1", "judging": None}})  # the judge left the set to a person
    assert status() == "needs human" and listed("needs human") == ["rec-a"]
    write(data={"sets": {"review": "i1-e2:t2", "judging": "i1-e2:t1"}})  # it owes one on another set
    assert status() == "needs human"
    write(stage="testing", data={"sets": {"review": None, "judging": "i1-e2:t1"}})
    write(stage="blocked")  # of no effect once the stage leaves review, whatever the data holds
    assert status() == "needs human"


def _stage(s, kind, number, stage):
    """Write a stage as a worker would; the subject's new revision."""
    return worker(s, "POST", f"/timeline/{kind}/{number}", {"stage": stage})[1]["subject"]["revision"]


def test_every_spec_posted_is_a_new_one_and_names_may_repeat(tmp_path):
    s, gateway = _acting(tmp_path)
    status, out, _ = act(s, "/specs", {"spec": SPEC_TEXT})
    first = out["subject"]
    assert status == 200 and (first["key"], first["name"], first["stage"]) == (SPEC_NAME, SPEC_NAME, "new")
    assert first["data"] == {"spec": SPEC_TEXT, "name": SPEC_NAME} and "frozen" not in first
    assert gateway.sent == []  # saved, not run
    status, action, _ = act(s, "/specs", {"spec": SPEC_TEXT, "action": "go", "plan_first": True, "key": "c1"})
    assert status == 202 and action["payload"] == {"spec": SPEC_TEXT, "plan_first": True}
    second = action["number"]
    assert second != first["number"] and gateway.sent[0][:3] == ("buffer", second, "plan")  # the plan signal
    entry = call(s, "GET", f"/timeline/buffer/{second}")[1]["entries"][0]["body"]
    assert entry.startswith("**Action:** `go` by `page` (plan first)") and f"```yaml\n{SPEC_TEXT}```" in entry
    named = [(row["key"], row["data"]["name"]) for row in s.ledger.find_subjects(kind="buffer")]
    assert sorted(named) == sorted([(SPEC_NAME, SPEC_NAME), (f"buffer-{second}", SPEC_NAME)])
    again = act(s, "/specs", {"spec": SPEC_TEXT, "action": "go", "plan_first": True, "key": "c1"})  # the same click
    assert again[1]["id"] == action["id"] and len(s.ledger.find_subjects(kind="buffer")) == 2
    found = call(s, "GET", "/lookup", {"q": SPEC_NAME})[1]["subjects"]  # a name finds every spec that has it
    assert sorted(row["number"] for row in found) == sorted([first["number"], second])
    status, out, _ = act(s, "/specs", {"spec": "name: [not a spec"})
    assert status == 422 and "error" in out
    assert act(s, "/specs", {"spec": PREP_TEXT})[0] == 422  # a preparation request is not a buffer spec
    assert len(s.ledger.find_subjects(kind="buffer")) == 2


def test_a_go_takes_a_changed_text_after_a_buffer_was_built_unless_it_serves(tmp_path):
    s, gateway = _acting(tmp_path)
    number = act(s, "/specs", {"spec": SPEC_TEXT, "action": "go", "plan_first": True})[1]["number"]
    _stage(s, "buffer", number, "plan-review")
    renamed = SPEC_TEXT.replace(f"name: {SPEC_NAME}", "name: another-name") + "# tuned\n"
    status, action, _ = act(s, SPEC_ACTIONS, {"action": "go", "spec": renamed, "plan_first": True})  # edit, plan again
    assert status == 202 and action["payload"] == {"spec": renamed, "plan_first": True}
    subject = call(s, "GET", f"/subjects/buffer/{quote(SPEC_NAME, safe='')}")[1]  # the same buffer under its new name
    assert (subject["number"], subject["name"]) == (number, "another-name") and "frozen" not in subject
    assert subject["data"] == {"spec": renamed, "name": "another-name"}
    worker(s, "PUT", f"/buffers/i{number}-e3", CFG)  # the round was approved: its buffer exists
    _stage(s, "buffer", number, "serving")
    sent = len(gateway.sent)
    status, out, _ = act(s, SPEC_ACTIONS, {"action": "go", "spec": renamed + "# again\n"})
    assert status == 409 and "serving" in out["error"] and len(gateway.sent) == sent  # a serving buffer is fixed
    assert act(s, SPEC_ACTIONS, {"action": "go"})[0] == 202  # the text it has is planned again
    _stage(s, "buffer", number, "retired")
    again = renamed + "# again\n"
    assert act(s, SPEC_ACTIONS, {"action": "go", "spec": again})[0] == 202  # built a buffer once, changed all the same
    assert call(s, "GET", f"/subjects/buffer/{quote(SPEC_NAME, safe='')}")[1]["data"]["spec"] == again


def test_an_edit_stores_the_text_and_the_name_and_says_so_in_the_timeline(tmp_path):
    """`edit` is settled by buffer-api: the definition and its name change, the stage does not, no workflow hears."""
    s, gateway = _acting(tmp_path)
    saved = act(s, "/specs", {"spec": SPEC_TEXT})[1]["subject"]
    assert "edit" in saved["actions"]
    renamed = SPEC_TEXT.replace(f"name: {SPEC_NAME}", "name: another-name")
    edit = {"action": "edit", "spec": renamed, "revision": saved["revision"], "key": "e1"}
    status, action, _ = act(s, SPEC_ACTIONS, edit)
    assert status == 202 and (action["action"], action["state"], action["payload"]) == (
        "edit",
        "sent",
        {"spec": renamed},
    )
    subject = call(s, "GET", f"/subjects/buffer/{quote(SPEC_NAME, safe='')}")[1]
    assert (subject["stage"], subject["name"], subject["data"]) == (
        "new",
        "another-name",
        {"spec": renamed, "name": "another-name"},
    )
    assert subject["revision"] > saved["revision"] and gateway.sent == []
    entries = call(s, "GET", f"/timeline/buffer/{saved['number']}")[1]["entries"]
    assert len(entries) == 1 and entries[0]["body"].startswith("**Action:** `edit` by `page`")
    assert f"```yaml\n{renamed}```" in entries[0]["body"]
    assert act(s, SPEC_ACTIONS, edit)[1]["id"] == action["id"]  # the same click again
    assert len(call(s, "GET", f"/timeline/buffer/{saved['number']}")[1]["entries"]) == 1


def test_an_edit_that_is_not_a_spec_or_is_stale_changes_nothing(tmp_path):
    s, _gateway = _acting(tmp_path)
    saved = act(s, "/specs", {"spec": SPEC_TEXT})[1]["subject"]
    stored = lambda: call(s, "GET", f"/subjects/buffer/{quote(SPEC_NAME, safe='')}")[1]  # noqa: E731
    assert act(s, SPEC_ACTIONS, {"action": "edit"})[0] == 422  # no text
    assert act(s, SPEC_ACTIONS, {"action": "edit", "spec": "name: [not a spec"})[0] == 422
    assert act(s, SPEC_ACTIONS, {"action": "edit", "spec": PREP_TEXT})[0] == 422
    status, out, _ = act(
        s, SPEC_ACTIONS, {"action": "edit", "spec": SPEC_TEXT + "# x\n", "revision": saved["revision"] - 1}
    )
    assert status == 409 and "changed since it was shown" in out["error"]
    assert stored()["data"] == saved["data"] and stored()["revision"] == saved["revision"]
    assert call(s, "GET", f"/timeline/buffer/{saved['number']}")[1]["entries"] == []


def test_an_edit_is_refused_while_a_round_is_open(tmp_path):
    """One stage that refuses an edit and one that takes it after a round, through the route; which stages take it
    is the stage table's (`test_every_buffer_and_prep_stage_has_a_rule`)."""
    s, _gateway = _acting(tmp_path)
    saved = act(s, "/specs", {"spec": SPEC_TEXT})[1]["subject"]
    _stage(s, "buffer", saved["number"], "sourcing")
    status, out, _ = act(s, SPEC_ACTIONS, {"action": "edit", "spec": SPEC_TEXT + "# x\n"})
    assert status == 409 and "is at `sourcing`" in out["error"]
    assert call(s, "GET", f"/subjects/buffer/{quote(SPEC_NAME, safe='')}")[1]["data"]["spec"] == SPEC_TEXT


def test_an_edit_is_taken_where_a_buffer_rests_after_a_round(tmp_path):
    s, _gateway = _acting(tmp_path)
    saved = act(s, "/specs", {"spec": SPEC_TEXT})[1]["subject"]
    _stage(s, "buffer", saved["number"], "cancelled")
    assert act(s, SPEC_ACTIONS, {"action": "edit", "spec": SPEC_TEXT + "# x\n"})[0] == 202
    subject = call(s, "GET", f"/subjects/buffer/{quote(SPEC_NAME, safe='')}")[1]
    assert (subject["stage"], subject["data"]["spec"]) == ("cancelled", SPEC_TEXT + "# x\n")


def test_the_buffers_list_names_the_version_being_served(tmp_path):
    """The list's `serving` is the id a training run names: the buffer's newest version whose latest event serves."""
    s, _gateway = _acting(tmp_path)
    number = act(s, "/specs", {"spec": SPEC_TEXT})[1]["subject"]["number"]
    other = act(s, "/specs", {"spec": SPEC_TEXT})[1]["subject"]["number"]
    listed = lambda: {row["number"]: row["serving"] for row in call(s, "GET", "/subjects/buffer")[1]["subjects"]}  # noqa: E731
    assert listed() == {number: None, other: None}
    for version, kinds in (
        (f"i{number}-e3", ["planning", "serving", "retired"]),
        (f"i{number}-e7", ["planning", "serving"]),
    ):
        worker(s, "PUT", f"/buffers/{version}", CFG)
        for kind in kinds:
            worker(s, "POST", f"/buffers/{version}/events", {"kind": kind})
    assert listed() == {number: f"i{number}-e7", other: None}
    # a newer round that is only planned has no config and serves nothing: the buffer's own page names e7 too
    worker(s, "POST", f"/buffers/i{number}-e9/events", {"kind": "plan-review"})
    (key,) = [row["key"] for row in call(s, "GET", "/subjects/buffer")[1]["subjects"] if row["number"] == number]
    assert listed()[number] == call(s, "GET", f"/subjects/buffer/{key}")[1]["serving"] == f"i{number}-e7"
    worker(s, "POST", f"/buffers/i{number}-e7/events", {"kind": "retired"})
    assert listed() == {number: None, other: None}


def test_a_spec_is_parsed_for_the_page(tmp_path):
    s = svc(tmp_path)
    status, out, _ = call(s, "POST", "/specs/parse", payload={"spec": SPEC_TEXT})
    assert status == 200 and out["spec"]["name"] == SPEC_NAME and "warnings" not in out["spec"]
    assert out["spec"]["select"]["where"]["license"]["in"] and out["spec"]["sampling"]["patch"]["2D"]["y"] == 256
    assert out["spec"]["sampling"]["crops"] == {"train": 1000, "val": 20, "test": 20}
    assert call(s, "POST", "/specs/parse", payload={"spec": "name: [not a spec"})[0] == 422
    assert s.ledger.find_subjects(kind="buffer") == []  # it writes nothing


def test_buffer_actions_follow_the_stage_table(tmp_path):
    s, gateway = _acting(tmp_path)
    number = act(s, "/specs", {"spec": SPEC_TEXT})[1]["subject"]["number"]
    status, action, _ = act(s, SPEC_ACTIONS, {"action": "go"})  # runs the stored spec
    assert (
        status == 202 and action["payload"] == {"spec": SPEC_TEXT} and gateway.sent[-1][:3] == ("buffer", number, "go")
    )
    _stage(s, "buffer", number, "sourcing")
    for refused in ("go", "approve", "revoke"):
        assert act(s, SPEC_ACTIONS, {"action": refused, "revision": 1, "records": ["rec-a"]})[0] == 409, refused
    assert act(s, SPEC_ACTIONS, {"action": "retire"})[0] == 202  # a retire ends a round in progress too
    revision = _stage(s, "buffer", number, "staged")
    assert act(s, SPEC_ACTIONS, {"action": "approve", "revision": revision - 1})[0] == 409  # an older board
    assert act(s, SPEC_ACTIONS, {"action": "approve", "revision": revision})[0] == 202
    _stage(s, "buffer", number, "serving")
    assert act(s, SPEC_ACTIONS, {"action": "cancel"})[0] == 409  # a serving buffer is not a round in progress
    assert act(s, SPEC_ACTIONS, {"action": "revoke"})[0] == 422  # which records?
    status, action, _ = act(s, SPEC_ACTIONS, {"action": "revoke", "records": ["rec-a", "rec-b"]})
    assert status == 202 and action["payload"] == {"records": ["rec-a", "rec-b"]}
    assert act(s, SPEC_ACTIONS, {"action": "keep"})[0] == 422  # a version nobody draws from stays serving
    assert act(s, SPEC_ACTIONS, {"action": "retire"})[0] == 202
    assert [sent[2] for sent in gateway.sent] == ["go", "retire", "approve", "revoke", "retire"]
    _stage(s, "buffer", number, "retired")
    assert act(s, SPEC_ACTIONS, {"action": "retire"})[0] == 409  # nothing is left to retire
    assert act(s, "/specs/nope/actions", {"action": "go"})[0] == 404


def test_files_are_in_place_is_refused_while_a_copy_is_still_writing(tmp_path):
    import os
    import time

    gateway = Gateway()
    s = BufferService(Ledger(tmp_path / "l.sqlite"), token="t", raw_root=tmp_path / "raw", dispatcher=gateway)
    number = act(s, "/specs", {"spec": SPEC_TEXT})[1]["subject"]["number"]
    _stage(s, "buffer", number, "sourcing")
    dropped = {"action": "dropped", "record": "rec-a"}
    status, out, _ = act(s, SPEC_ACTIONS, dropped)
    assert status == 409 and "no file" in out["error"]
    incoming = tmp_path / "raw" / "rec-a" / "incoming"
    incoming.mkdir(parents=True)
    (incoming / "a.tif").write_bytes(b"x")
    status, out, _ = act(s, SPEC_ACTIONS, dropped)
    assert status == 409 and "still being written" in out["error"] and gateway.sent == []
    old = time.time() - 300
    os.utime(incoming / "a.tif", (old, old))
    assert act(s, SPEC_ACTIONS, dropped)[0] == 202 and gateway.sent == [("buffer", number, "dropped", "rec-a")]
    assert act(s, SPEC_ACTIONS, {"action": "dropped"})[0] == 422  # which record?
    _stage(s, "buffer", number, "serving")  # approved while the dataset waited: it joins when its files land
    assert act(s, SPEC_ACTIONS, dropped)[0] == 202
    assert act(s, SPEC_ACTIONS, {"action": "dropped", "record": "../x"})[0] == 422


def test_a_retry_names_a_failed_dataset_of_the_round_and_the_job_that_failed(tmp_path):
    """Spec stage-retries §5.5: `retry` is accepted where a round's datasets are staged and sends one dataset
    back. It names the dataset and the job that failed; buffer-api refuses one for a row that is not `failed`
    and one that names another job than the row's: a diagnosis of the first attempt may arrive after the
    dataset was sent back and failed again, and a board row does not move the buffer's revision."""
    s, gateway = _acting(tmp_path)
    number = act(s, "/specs", {"spec": SPEC_TEXT})[1]["subject"]["number"]
    go = act(s, SPEC_ACTIONS, {"action": "go"})[1]
    buffer, job = f"i{number}-e{go['id']}", f"issue-{number}/round/stage-rec-a"
    retry = {"action": "retry", "record": "rec-a", "job": job}
    _stage(s, "buffer", number, "plan-review")
    assert act(s, SPEC_ACTIONS, retry)[0] == 409  # nothing is staged there
    _stage(s, "buffer", number, "staged")
    assert act(s, SPEC_ACTIONS, {"action": "retry", "record": "rec-a"})[0] == 422  # which job?
    assert act(s, SPEC_ACTIONS, {"action": "retry", "job": job})[0] == 422  # which dataset?
    status, out, _ = act(s, SPEC_ACTIONS, retry)
    assert status == 409 and "not in the pool" in out["error"]
    s.ledger.put_buffer_dataset(buffer, "rec-a", "servable", job=job)
    status, out, _ = act(s, SPEC_ACTIONS, retry)
    assert status == 409 and "`rec-a` is `servable`" in out["error"] and "only a failed dataset" in out["error"]
    s.ledger.put_buffer_dataset(buffer, "rec-a", "failed", "raw 0: the reader raised", job=job + "-a1")
    status, out, _ = act(s, SPEC_ACTIONS, retry)
    assert status == 409 and "failed again since, in another job" in out["error"]
    sent = len(gateway.sent)
    again = {**retry, "job": job + "-a1", "key": "page/1"}
    status, action, _ = act(s, SPEC_ACTIONS, again)
    asked = {"record": "rec-a", "job": job + "-a1", "buffer": buffer}
    assert status == 202 and action["payload"] == asked and action["actor"] == "page"
    assert gateway.sent[sent:] == [("buffer", number, "retry", ["rec-a", job + "-a1", buffer])]
    s.ledger.put_buffer_dataset(buffer, "rec-a", "waiting-retry", "sent back")  # the workflow's answer
    assert act(s, SPEC_ACTIONS, again)[0] == 202 and len(gateway.sent) == sent + 1  # the same click, sent once
    assert s._asking("buffer", number) is None  # the dataset's row is its answer: nothing stays asked
    for stage in ("sourcing", "serving"):
        _stage(s, "buffer", number, stage)
        s.ledger.put_buffer_dataset(buffer, "rec-a", "failed", "boom", job=job + stage)
        assert act(s, SPEC_ACTIONS, {**retry, "job": job + stage})[0] == 202, stage
    gateway.running = False
    s.ledger.put_buffer_dataset(buffer, "rec-a", "failed", "boom", job=job)
    assert act(s, SPEC_ACTIONS, retry)[0] == 503  # no workflow runs: nothing would stage it


def test_stop_terminates_the_run_retires_the_subjects_buffers_and_says_what_it_leaves(tmp_path):
    s, gateway = _acting(tmp_path)
    number = act(s, "/specs", {"spec": SPEC_TEXT})[1]["subject"]["number"]
    mine, other = f"i{number}-e5", "i999-e1"
    for buffer in (mine, other):
        worker(s, "PUT", f"/buffers/{buffer}", CFG)
        worker(s, "POST", f"/buffers/{buffer}/events", {"kind": "serving"})
    assert act(s, SPEC_ACTIONS, {"action": "stop"})[0] == 409  # nothing live at `new`
    _stage(s, "buffer", number, "serving")
    assert act(s, SPEC_ACTIONS, {"action": "stop"})[0] == 202
    assert gateway.terminated == [("buffer", number)]
    assert call(s, "GET", f"/subjects/buffer/{quote(SPEC_NAME, safe='')}")[1]["stage"] == "retired"
    latest = {row["id"]: (row["latest_event"] or {}).get("kind") for row in call(s, "GET", "/buffers")[1]["buffers"]}
    assert latest == {mine: "retired", other: "serving"}
    said = call(s, "GET", f"/timeline/buffer/{number}")[1]["entries"][-1]["body"]
    assert "workflow stopped" in said and f"`{mine}`" in said and "cluster job" in said


@pytest.mark.parametrize("stage", ["done", "stopped", "cancelled"])
def test_a_request_takes_a_resume_where_it_takes_a_go_and_hears_it_as_its_go_signal(tmp_path, stage):
    """spec resume-restart §5: the request's round reads from its action how it runs its datasets."""
    s, gateway = _acting(tmp_path)
    number = act(s, "/prep", {"spec": PREP_TEXT, "key": "selection-1"})[1]["number"]
    _stage(s, "prep", number, stage)
    assert {"go", "resume"} <= set(call(s, "GET", f"/subjects/prep/prep-{number}")[1]["actions"])
    status, action, _ = act(s, f"/prep/{number}/actions", {"action": "resume", "key": "click-2"})
    assert status == 202 and (action["action"], action["payload"]) == ("resume", {"spec": PREP_TEXT})
    kind, sent_to, signal, event = gateway.sent[-1]
    assert (kind, sent_to, signal, event.kind) == ("prep", number, "go", "resume")


def test_a_request_in_progress_takes_no_resume(tmp_path):
    s, gateway = _acting(tmp_path)
    number = act(s, "/prep", {"spec": PREP_TEXT, "key": "selection-1"})[1]["number"]
    _stage(s, "prep", number, "requested")
    assert act(s, f"/prep/{number}/actions", {"action": "resume"})[0] == 409 and len(gateway.sent) == 1


def test_a_preparation_request_is_filed_and_run_in_one_post(tmp_path):
    s, gateway = _acting(tmp_path)
    status, action, _ = act(s, "/prep", {"spec": PREP_TEXT, "key": "selection-1"})
    assert status == 202 and action["payload"] == {"spec": PREP_TEXT}
    number = action["number"]
    subject = call(s, "GET", f"/subjects/prep/prep-{number}")[1]
    assert subject["data"] == {"spec": PREP_TEXT} and gateway.sent[-1][:3] == ("prep", number, "go")
    assert act(s, "/prep", {"spec": PREP_TEXT, "key": "selection-1"})[1]["id"] == action["id"]  # a double click
    assert len(s.ledger.find_subjects(kind="prep")) == 1 and len(gateway.sent) == 1
    assert act(s, "/prep", {"spec": SPEC_TEXT})[0] == 422  # a buffer spec is not a preparation request
    _stage(s, "prep", number, "requested")
    actions = f"/prep/{number}/actions"
    assert act(s, actions, {"action": "go"})[0] == 409  # a request in progress is cancelled first
    assert act(s, actions, {"action": "cancel"})[0] == 202 and gateway.sent[-1][2] == "cancel"
    assert act(s, actions, {"action": "stop"})[0] == 202 and gateway.terminated == [("prep", number)]
    assert call(s, "GET", f"/subjects/prep/prep-{number}")[1]["stage"] == "done"
    assert "dataset rounds" in call(s, "GET", f"/timeline/prep/{number}")[1]["entries"][-1]["body"]
    assert act(s, actions, {"action": "go"})[0] == 202 and gateway.sent[-1][3].kind == "go"  # run again
    assert act(s, "/prep/1/actions", {"action": "go"})[0] == 404


def test_a_request_is_filed_for_a_buffer_and_listed_under_it(tmp_path):
    """Step 3 of a buffer files a request that names the buffer; the step lists the requests that name it."""
    s, _gateway = _acting(tmp_path)
    buffer = act(s, "/specs", {"spec": SPEC_TEXT})[1]["subject"]["number"]
    mine = act(s, "/prep", {"spec": PREP_TEXT, "key": "mine", "buffer": buffer})[1]["number"]
    other = act(s, "/prep", {"spec": PREP_TEXT, "key": "other"})[1]["number"]
    assert call(s, "GET", f"/subjects/prep/prep-{mine}")[1]["data"] == {"spec": PREP_TEXT, "buffer": buffer}
    assert call(s, "GET", f"/subjects/prep/prep-{other}")[1]["data"] == {"spec": PREP_TEXT}
    listed = call(s, "GET", "/subjects/prep", {"buffer": str(buffer)})[1]["subjects"]
    assert [row["number"] for row in listed] == [mine]
    paged_rows = call(s, "GET", "/subjects/prep", {"buffer": str(buffer), "limit": "10"})[1]
    assert (paged_rows["total"], [row["number"] for row in paged_rows["subjects"]]) == (1, [mine])
    assert len(call(s, "GET", "/subjects/prep")[1]["subjects"]) == 2
    assert call(s, "GET", "/subjects/prep", {"buffer": "x"})[0] == 422


def test_a_request_names_only_a_buffer_that_exists(tmp_path):
    s, gateway = _acting(tmp_path)
    status, out, _ = act(s, "/prep", {"spec": PREP_TEXT, "buffer": 12345})
    assert status == 422 and "no buffer #12345" in out["error"]
    assert s.ledger.find_subjects(kind="prep") == [] and gateway.sent == []


def test_needs_names_the_actions_that_were_not_delivered(tmp_path):
    s, gateway = _acting(tmp_path)
    gateway.fail = "Temporal is away"
    failed = act(s, "/datasets/rec-a/actions", {"action": "go", "key": "k"})[1]["action"]
    needs = call(s, "GET", "/subjects")[1]
    assert [(row["id"], row["subject"]["key"]) for row in needs["failed"]] == [(failed["id"], "rec-a")]
    gateway.fail = None
    act(s, "/datasets/rec-a/actions", {"action": "go", "key": "k"})  # retried: delivered
    assert call(s, "GET", "/subjects")[1]["failed"] == []


def test_a_kinds_subjects_are_listed_and_a_number_finds_its_subject(tmp_path):
    s, _ = _acting(tmp_path)
    number = act(s, "/prep", {"spec": PREP_TEXT})[1]["number"]  # a request filed on the page: no issue yet
    worker(s, "PUT", "/subjects/prep/9", {"key": "prep-9", "stage": "done"})
    worker(s, "PUT", "/subjects/buffer/8", {"key": "pool"})
    listed = call(s, "GET", "/subjects/prep")[1]["subjects"]
    assert [(row["key"], row["status"]) for row in listed] == [("prep-9", "done"), (f"prep-{number}", "not started")]
    assert call(s, "GET", "/subjects/widget")[0] == 404
    found = call(s, "GET", "/lookup", {"q": str(number)})[1]["subjects"]  # a round id shows the number, not an issue
    assert [row["key"] for row in found] == [f"prep-{number}"]


# --- found by the whole-branch review ---


def test_a_retry_long_after_the_failure_is_checked_against_the_stage_again(tmp_path, monkeypatch):
    """A Retry sends the same key so an action that did arrive is not run twice; it must not carry an old click
    past the stage table for ever. A revoke that failed, retried after a new round began, is refused."""
    from mia_buffers import ledger as ledger_module

    now = [1_800_000_000.0]
    monkeypatch.setattr(ledger_module.time, "time", lambda: now[0])
    monkeypatch.setattr("mia_buffers.api.time.time", lambda: now[0])
    s, gateway = _acting(tmp_path)
    worker(s, "PUT", "/subjects/dataset/7", {"key": "rec-a", "stage": "done"})
    gateway.fail = "Temporal is away"
    assert act(s, "/datasets/rec-a/actions", {"action": "revoke", "key": "r1"})[0] == 503
    gateway.fail = None
    now[0] += 30  # soon after: the same click, sent again (the first may have arrived after all)
    worker(s, "POST", "/timeline/dataset/7", {"stage": "matching"})
    assert act(s, "/datasets/rec-a/actions", {"action": "revoke", "key": "r1"})[0] == 202
    gateway.fail = "Temporal is away"
    worker(s, "POST", "/timeline/dataset/7", {"stage": "done"})
    assert act(s, "/datasets/rec-a/actions", {"action": "revoke", "key": "r2"})[0] == 503
    gateway.fail = None
    now[0] += 3600  # an hour later a new round is running: the stale notice's Retry is a new decision
    worker(s, "POST", "/timeline/dataset/7", {"stage": "matching"})
    status, out, _ = act(s, "/datasets/rec-a/actions", {"action": "revoke", "key": "r2"})
    assert status == 409 and "`matching`" in out["error"] and len(gateway.sent) == 1


def test_a_note_cannot_mention_anyone_from_the_bots_account(tmp_path):
    s, _ = _acting(tmp_path)
    worker(s, "PUT", "/subjects/dataset/7", {"key": "rec-a"})
    revision = _stage(s, "dataset", 7, "review")
    note = "ask @octocat or @org/team about the shift"
    assert act(s, "/datasets/rec-a/actions", {"action": "reject", "revision": revision, "note": note})[0] == 202
    body = call(s, "GET", "/timeline/dataset/7")[1]["entries"][-1]["body"]
    assert "@octocat" not in body and "@org/team" not in body and "octocat" in body  # mirrored text pings nobody
    assert s.ledger.actions("dataset", 7)[-1]["payload"]["note"] == note  # the agent still reads it as written


def test_needs_lists_a_buffer_whose_dataset_waits_for_its_files(tmp_path):
    s, _ = _acting(tmp_path)
    go = act(s, "/specs", {"spec": SPEC_TEXT, "action": "go"})[1]
    number, buffer = go["number"], f"i{go['number']}-e{go['id']}"
    _stage(s, "buffer", number, "sourcing")
    assert call(s, "GET", "/subjects")[1]["subjects"] == []  # working, and nothing waits on a person
    worker(s, "PUT", f"/buffers/{buffer}", CFG)
    worker(s, "PUT", f"/buffers/{buffer}/datasets/rec-a", {"status": "waiting-drop", "reason": "", "job": None})
    worker(s, "PUT", f"/buffers/{buffer}/datasets/rec-b", {"status": "staging", "reason": "", "job": None})
    (waiting,) = call(s, "GET", "/subjects")[1]["subjects"]
    assert (waiting["key"], waiting["status"], waiting["drops"]) == (SPEC_NAME, "working", ["rec-a"])
    _stage(s, "buffer", number, "serving")  # approved as it is: the waiting dataset joins when its files land
    (waiting,) = call(s, "GET", "/subjects")[1]["subjects"]
    assert (waiting["status"], waiting["drops"]) == ("done", ["rec-a"])
    _stage(s, "buffer", number, "retired")
    assert call(s, "GET", "/subjects")[1]["subjects"] == []  # the round is over: a waiting row of it asks for nothing


# --- one page of a list (docs/plans/2026-11-12-ui-domain-flow.md): with `limit`, a route answers a page and a total


def test_assets_paged_name_their_dataset_and_sort_by_it(tmp_path):
    s = svc(tmp_path)
    call(s, "PUT", "/datasets/rec-b", payload={"state": "prepared", "issue": 12})
    call(
        s, "PUT", "/assets/staged/a1", payload={"state": "ready", "record": "rec-b", "bytes": 100, "levels_key": "p256"}
    )
    call(s, "PUT", "/assets/staged/a2", payload={"state": "evicted", "record": "rec-a", "bytes": 50})
    call(s, "PUT", "/assets/staged/a3", payload={"state": "ready", "record": "rec-c"})
    whole = call(s, "GET", "/assets/staged")[1]
    assert [a["key"] for a in whole["assets"]] == ["a1", "a2", "a3"] and "total" not in whole
    assert set(whole["assets"][0]) == {"key", "data", "refs"}  # a worker's answer is what it was
    status, out, _ = call(s, "GET", "/assets/staged", {"limit": "2", "sort": "dataset"})
    assert status == 200 and out["total"] == 3 and out["bytes"] == 100
    assert [(a["record"], a["issue"], a["key"]) for a in out["assets"]] == [("rec-a", None, "a2"), ("rec-b", 12, "a1")]
    out = call(s, "GET", "/assets/staged", {"limit": "2", "offset": "2", "sort": "dataset"})[1]
    assert [a["record"] for a in out["assets"]] == ["rec-c"] and out["total"] == 3
    out = call(s, "GET", "/assets/staged", {"limit": "5", "sort": "bytes", "dir": "desc"})[1]
    assert [a["key"] for a in out["assets"]] == ["a1", "a2", "a3"]  # no bytes sorts last
    out = call(s, "GET", "/assets/staged", {"limit": "5", "q": "P256"})[1]
    assert [a["key"] for a in out["assets"]] == ["a1"] and out["total"] == 1
    out = call(s, "GET", "/assets/staged", {"limit": "5", "record": "rec-a"})[1]
    assert [a["key"] for a in out["assets"]] == ["a2"]
    status, out, _ = call(s, "GET", "/assets/staged", {"limit": "5", "sort": "nope"})
    assert status == 422 and "sort must be one of" in out["error"]
    assert call(s, "GET", "/assets/staged", {"limit": "500"})[0] == 422


def test_a_raw_asset_is_its_dataset(tmp_path):
    s = svc(tmp_path)
    call(s, "PUT", "/datasets/rec-a", payload={"state": "prepared", "issue": 7})
    call(s, "PUT", "/assets/raw/rec-a", payload={"state": "ready", "bytes": 10})
    out = call(s, "GET", "/assets/raw", {"limit": "5"})[1]
    assert [(a["record"], a["issue"]) for a in out["assets"]] == [("rec-a", 7)] and out["total"] == 1


def test_locks_paged(tmp_path):
    locks = LockDir(tmp_path / "locks")
    for record in ("rec-b", "rec-a", "rec-c"):
        assert locks.take("raw", record, f"job-{record}", 900)
    s = BufferService(Ledger(tmp_path / "l.sqlite"), locks=locks)
    out = call(s, "GET", "/locks", {"limit": "2", "sort": "key"})[1]
    assert [h["key"] for h in out["locks"]] == ["rec-a", "rec-b"] and out["total"] == 3
    assert call(svc(tmp_path / "other"), "GET", "/locks", {"limit": "2"})[1] == {"locks": [], "total": 0}


def catalog_service(tmp_path):
    """A service with the fixture catalog synced at REF_A."""
    s = svc(tmp_path)
    records = [{"path": p, "record": r} for p, r in load_records(FIXTURE_CATALOG)]
    assert call(s, "PUT", f"/records/{REF_A}", payload={"records": records})[0] == 200
    return s


HEMIBRAIN = "janelia-hemibrain-v1-2-fib-sem-connectome"


def test_catalog_datasets_filters_by_what_a_record_lacks(tmp_path):
    """The Datasets list flags what each record lacks and filters by one of them, or by any."""
    s = svc(tmp_path)
    records = [{"path": p, "record": r} for p, r in load_records(FIXTURE_CATALOG)]
    bare = next(item for item in records if U937 in item["path"])
    for array in bare["record"]["technical"]["arrays"]:
        array.pop("shape", None)
    assert call(s, "PUT", f"/records/{REF_A}", payload={"records": records})[0] == 200
    out = call(s, "GET", "/catalog/datasets", {"lacks": "array shape"})[1]
    assert U937 in [row["id"] for row in out["rows"]] and all("array shape" in row["lacks"] for row in out["rows"])
    assert out["facets"]["lacks"]["array shape"] == out["total"] < len(records)  # counted over the whole catalog
    assert out["facets"]["lacks"]["anything"] >= out["total"]
    anything = call(s, "GET", "/catalog/datasets", {"lacks": "anything"})[1]
    assert anything["total"] == out["facets"]["lacks"]["anything"] and all(row["lacks"] for row in anything["rows"])
    nothing = call(s, "GET", "/catalog/datasets", {"lacks": "nothing"})[1]
    assert nothing["total"] == nothing["facets"]["lacks"]["nothing"] == len(records) - anything["total"]
    assert nothing["total"] and not any(row["lacks"] for row in nothing["rows"])
    assert call(s, "GET", "/catalog/datasets", {"lacks": "patience"})[0] == 422


def test_catalog_datasets_joins_each_record_with_what_the_registry_knows(tmp_path):
    assert call(svc(tmp_path / "empty"), "GET", "/catalog/datasets")[:2] == (404, {"error": "no catalog synced"})
    s = catalog_service(tmp_path)
    call(s, "PUT", f"/datasets/{U937}", payload={"state": "prepared", "issue": 9, "data_stage": "done", "crops": 16})
    call(s, "PUT", f"/assets/raw/{U937}", payload={"state": "ready", "bytes": 10})
    call(s, "PUT", "/assets/staged/p256/a1", payload={"state": "ready", "record": U937, "bytes": 5})
    call(s, "PUT", "/assets/staged/p256/a2", payload={"state": "evicted", "record": U937})
    status, out, _ = call(s, "GET", "/catalog/datasets", {"sort": "dataset"})
    assert status == 200 and out["total"] == 6 and out["ref"] == REF_A
    assert [row["id"] for row in out["rows"]][:2] == [
        "empiar-11037-cem-mitolab-mitochondria",
        "github-bcss-breast-cancer-semantic-segmentation",
    ]
    row = next(row for row in out["rows"] if row["id"] == U937)
    assert (row["state"], row["stage"], row["issue"], row["crops"]) == ("prepared", "done", 9, 16)
    assert (row["dims"], row["modality"], row["licence"], row["bytes"]) == ("2D", "confocal", "CC-BY-4.0", 1153470226)
    assert row["title"].startswith("Dataset of confocal images") and row["in_catalog"] is True
    assert row["raw"] == {"state": "ready", "bytes": 10} and row["staged"] == 1 and row["quarantined"] is False
    other = next(row for row in out["rows"] if row["id"] == HEMIBRAIN)
    assert (other["state"], other["raw"], other["staged"], other["issue"]) == ("unprepared", None, 0, None)
    assert out["facets"]["state"] == {"prepared": 1, "unprepared": 5} and out["facets"]["dims"] == {"2D": 5, "3D": 1}
    assert out["facets"]["modality"]["TEM"] == 2 and out["facets"]["licence"]["CC0-1.0"] == 2

    def found(**query):
        return [row["id"] for row in call(s, "GET", "/catalog/datasets", {"sort": "dataset", **query})[1]["rows"]]

    assert found(state="prepared") == [U937] and found(dims="3D") == [HEMIBRAIN]
    assert found(modality="TEM") == [ONE_CH, "synthetic-em-2d-dup"] and len(found(licence="CC0-1.0")) == 2
    assert found(q="HEMIBRAIN") == [HEMIBRAIN] and found(q="confocal") == [U937]  # the id, the title, the modality
    assert found(sort="bytes", dir="desc")[0] == HEMIBRAIN and found(limit="2", offset="4") == found()[4:]
    assert found(state="prepared", q="nothing") == []
    assert call(s, "GET", "/catalog/datasets", {"sort": "nope"})[0] == 422


def test_catalog_datasets_lists_a_dataset_whose_record_left_the_catalog(tmp_path):
    s = catalog_service(tmp_path)
    call(s, "PUT", "/datasets/rec-gone", payload={"state": "stopped", "issue": 3})
    out = call(s, "GET", "/catalog/datasets", {"q": "rec-gone"})[1]
    assert [(row["id"], row["state"], row["in_catalog"], row["title"]) for row in out["rows"]] == [
        ("rec-gone", "stopped", False, "")  # it has no subject, so the list has its row's word alone
    ]
    assert call(s, "GET", "/catalog/datasets")[1]["total"] == 7


def test_catalog_datasets_of_a_request(tmp_path):
    s = catalog_service(tmp_path)
    text = yaml.safe_dump(
        {
            "schema_version": 1,
            "kind": "preparation",
            "catalog": {"repo": "o/c", "ref": REF_A},
            "records": [U937, ONE_CH],
        }
    )
    number = s.ledger.create_subject("prep", None, data={"spec": text})["number"]
    out = call(s, "GET", "/catalog/datasets", {"request": str(number), "sort": "dataset"})[1]
    assert [row["id"] for row in out["rows"]] == [ONE_CH, U937] and out["total"] == 2
    assert call(s, "GET", "/catalog/datasets", {"request": "5"})[0] == 404
    assert call(s, "GET", "/catalog/datasets", {"request": "x"})[0] == 422


def test_one_dataset_with_everything_known_about_it(tmp_path):
    s = catalog_service(tmp_path)
    path = f"/catalog/datasets/{U937}"
    status, out, _ = call(s, "GET", path)
    assert status == 200 and out["row"]["state"] == "unprepared" and out["record"]["id"] == U937
    assert out["path"].endswith(".yaml") and out["ref"] == REF_A
    assert (out["dataset"], out["raw_asset"], out["staged_assets"], out["requests"], out["subject"]) == (
        None, None, [], [], None
    )  # fmt: skip
    call(s, "PUT", f"/datasets/{U937}", payload={"state": "prepared", "issue": 9, "binding_hash": "b" * 64})
    call(s, "PUT", f"/assets/raw/{U937}", payload={"state": "ready", "bytes": 10})
    call(s, "PUT", "/assets/staged/a1", payload={"state": "ready", "record": U937})
    call(s, "PUT", "/buffers/i5-e6", payload=CFG)
    call(s, "PUT", f"/buffers/i5-e6/datasets/{U937}", payload={"status": "servable"})
    text = yaml.safe_dump(
        {"schema_version": 1, "kind": "preparation", "catalog": {"repo": "o/c", "ref": REF_A}, "records": [U937]}
    )
    request = s.ledger.create_subject("prep", None, data={"spec": text})
    call(s, "PUT", "/subjects/dataset/9", payload={"key": U937, "stage": "review"})
    out = call(s, "GET", path)[1]
    assert out["dataset"]["binding_hash"] == "b" * 64 and out["raw_asset"]["data"]["bytes"] == 10
    assert [asset["key"] for asset in out["staged_assets"]] == ["a1"]
    held = call(s, "GET", "/buffers", {"limit": "5", "record": U937})[1]["buffers"]  # the buffers whose pool holds it
    assert [(b["id"], b["spec"], b["board"]["status"]) for b in held] == [("i5-e6", None, "servable")]
    assert [(r["key"], r["number"]) for r in out["requests"]] == [(request["key"], request["number"])]
    assert out["subject"]["stage"] == "review" and "approve" in out["subject"]["actions"]
    assert call(s, "GET", "/catalog/datasets/no-such-record")[0] == 404
    call(s, "PUT", "/datasets/rec-gone", payload={"state": "stopped"})
    gone = call(s, "GET", "/catalog/datasets/rec-gone")[1]
    assert gone["record"] is None and gone["row"]["in_catalog"] is False and gone["dataset"]["state"] == "stopped"


def test_one_datasets_row_is_the_row_the_list_has_for_it(tmp_path):
    """A dataset's page asks for one row: the same one the Datasets list builds, without building the list."""
    s = catalog_service(tmp_path)
    call(s, "PUT", f"/datasets/{U937}", payload={"state": "prepared", "issue": 9, "binding_hash": "b" * 64})
    call(s, "PUT", f"/assets/raw/{U937}", payload={"state": "ready", "bytes": 10})
    call(s, "PUT", "/assets/staged/a1", payload={"state": "ready", "record": U937, "levels_key": "p256"})
    call(s, "PUT", "/assets/staged/a2", payload={"state": "ready", "record": ONE_CH})
    call(s, "PUT", "/buffers/i5-e6", payload=CFG)
    call(s, "PUT", f"/buffers/i5-e6/datasets/{U937}", payload={"status": "servable"})
    call(s, "PUT", "/subjects/dataset/9", payload={"key": U937, "stage": "review"})
    call(s, "PUT", "/subjects/dataset/11", payload={"key": "rec-gone", "stage": "blocked"})
    call(s, "PUT", "/datasets/rec-gone", payload={"state": "stopped"})  # the registry knows it, the catalog does not
    ref, rows = s._dataset_rows()
    assert {U937, ONE_CH, "rec-gone"} <= {row["id"] for row in rows}
    for row in rows:
        assert s._dataset_rows(row["id"]) == (ref, [row]), row["id"]
    assert s._dataset_rows("no-such-record") == (ref, [])


def test_one_datasets_page_reads_the_open_cases_no_more_often_with_more_requests(tmp_path, monkeypatch):
    """A dataset's page is one read of the holds and the cases, however many requests there are."""
    s = catalog_service(tmp_path)
    reads = []
    cases = s.ledger.cases
    monkeypatch.setattr(s.ledger, "cases", lambda *args, **kwargs: reads.append(1) or cases(*args, **kwargs))

    def reads_of_a_page() -> int:
        reads.clear()
        assert call(s, "GET", f"/catalog/datasets/{U937}")[0] == 200
        return len(reads)

    spec = {"schema_version": 1, "kind": "preparation", "catalog": {"repo": "o/c", "ref": REF_A}, "records": [U937]}
    s.ledger.create_subject("prep", None, data={"spec": yaml.safe_dump(spec)})
    with_one = reads_of_a_page()
    for _ in range(3):
        s.ledger.create_subject("prep", None, data={"spec": yaml.safe_dump(spec)})
    assert reads_of_a_page() == with_one


def test_the_datasets_list_shows_who_moves_a_dataset_that_is_neither_prepared_nor_revoked(tmp_path):
    """spec overview §3.4: the row says what holds of the data; the list, its filter and its counts show
    `prepared`, `revoked`, `shelved` and `unprepared` as they are and for every other dataset its subject's
    status. The row a worker reads has the status beside its state."""
    s = catalog_service(tmp_path)
    stood = {U937: ("done", "prepared"), ONE_CH: ("review", "in-progress"), HEMIBRAIN: ("failed", "stopped")}
    for number, (record, (stage, state)) in enumerate(stood.items(), 1):
        call(s, "PUT", f"/subjects/dataset/{number}", payload={"key": record, "stage": stage})
        call(s, "PUT", f"/datasets/{record}", payload={"state": state, "data_stage": stage, "issue": number})
    listed = lambda **query: {row["id"]: row["state"] for row in call(s, "GET", "/catalog/datasets", query)[1]["rows"]}  # noqa: E731
    shown = lambda: {record: listed()[record] for record in stood}  # noqa: E731
    assert shown() == {U937: "prepared", ONE_CH: "needs human", HEMIBRAIN: "needs human"}
    assert listed(state="needs human") == {ONE_CH: "needs human", HEMIBRAIN: "needs human"}
    facets = call(s, "GET", "/catalog/datasets", {"limit": "1"})[1]["facets"]["state"]
    assert facets == {"needs human": 2, "prepared": 1, "unprepared": 3}
    rows = {row["id"]: (row["state"], row["status"]) for row in call(s, "GET", "/datasets")[1]["datasets"]}
    assert rows == {
        U937: ("prepared", "done"),
        ONE_CH: ("in-progress", "needs human"),
        HEMIBRAIN: ("stopped", "needs human"),
    }
    assert call(s, "GET", f"/datasets/{HEMIBRAIN}")[1]["status"] == "needs human"
    # the judge looks at the set under review, and the repair agent works on the round that failed
    sets = {"sets": {"review": "i2-e1:t1", "judging": "i2-e1:t1"}}
    call(s, "POST", "/timeline/dataset/2", payload={"data": sets})
    call(s, "POST", "/cases", payload={"kind": "dataset", "number": 3, "key": HEMIBRAIN, "rule": "diagnosis"})
    call(s, "PUT", "/repair", payload={"mode": "act"})
    assert shown() == {U937: "prepared", ONE_CH: "working", HEMIBRAIN: "in repair"}
    assert call(s, "GET", f"/datasets/{HEMIBRAIN}")[1]["status"] == "in repair"
    # a round a person cancelled asks for nobody; a dataset that is set aside or withdrawn says so
    call(s, "POST", "/timeline/dataset/3", payload={"stage": "cancelled"})
    assert shown()[HEMIBRAIN] == "done" and call(s, "GET", f"/datasets/{HEMIBRAIN}")[1]["state"] == "stopped"
    call(s, "PUT", f"/datasets/{HEMIBRAIN}", payload={"state": "revoked"})
    assert shown()[HEMIBRAIN] == "revoked"


def test_decisions_are_paged_and_name_their_dataset(tmp_path):
    from mia_core.judge.policy import new_assessment

    s = catalog_service(tmp_path)
    call(s, "PUT", f"/datasets/{U937}", payload={"state": "prepared", "issue": 7})
    call(s, "PUT", "/subjects/dataset/31", payload={"key": ONE_CH})
    call(s, "PUT", "/assets/staged/p256/abc123", payload={"state": "ready", "record": HEMIBRAIN})
    rows = [
        new_assessment(
            gate="crops", subject_kind="crop_set", subject_ref="i7-e11:s", verdict="approve", by="judge", at=10.0
        ),
        new_assessment(
            gate="crops", subject_kind="crop_set", subject_ref="i31-e2:s", verdict="reject", by="human:a", at=11.0
        ),
        new_assessment(
            gate="staged", subject_kind="artifact", subject_ref="abc123", verdict="reject", by="human:a", at=12.0
        ),
        new_assessment(
            gate="code", subject_kind="pr_head", subject_ref="f" * 40, verdict="approve", by="human:a", at=13.0
        ),
    ]
    for row in rows:
        s.ledger.put_assessment(row)
    status, out, _ = call(s, "GET", "/decisions")
    assert status == 200 and out["total"] == 4
    assert [row.get("record") for row in out["assessments"]] == [None, HEMIBRAIN, ONE_CH, U937]  # newest first
    later = new_assessment(
        gate="crops", subject_kind="crop_set", subject_ref="i7-e11:s", verdict="reject", by="human:a", at=14.0
    )
    s.ledger.put_assessment(later)
    marked = call(s, "GET", "/decisions", {"record": U937})[1]["assessments"]
    assert [(row["verdict"], row.get("overruled")) for row in marked] == [("reject", None), ("approve", True)]
    with s.ledger._transaction() as db:
        db.execute("DELETE FROM assessments WHERE id = ?", (later["id"],))
    out = call(s, "GET", "/decisions", {"limit": "2", "offset": "2"})[1]
    assert [row["subject"]["ref"] for row in out["assessments"]] == ["i31-e2:s", "i7-e11:s"] and out["total"] == 4
    out = call(s, "GET", "/decisions", {"record": U937})[1]
    assert [row["subject"]["ref"] for row in out["assessments"]] == ["i7-e11:s"] and out["total"] == 1
    assert call(s, "GET", "/decisions", {"record": HEMIBRAIN, "gate": "crops"})[1]["total"] == 0
    assert call(s, "GET", "/decisions", {"limit": "500"})[0] == 422


def test_plan_paged_answers_a_page_and_the_numbers_over_the_whole_plan(tmp_path):
    s = catalog_service(tmp_path)
    call(s, "PUT", f"/datasets/{U937}", payload={"state": "prepared", "issue": 9})
    call(s, "PUT", f"/assets/raw/{U937}", payload={"state": "ready", "bytes": 10})
    text = re.sub(r"ref: [0-9a-f]{40}", f"ref: {REF_A}", SPEC_2D_TEXT)
    whole = call(s, "POST", "/plan", payload={"spec": text})[1]
    assert "summary" not in whole and "total" not in whole  # without `page`: the plan as it always was
    status, out, _ = call(s, "POST", "/plan", payload={"spec": text, "page": {"limit": 2, "sort": "dataset"}})
    assert status == 200 and out["total"] == len(whole["rows"]) and len(out["rows"]) == 2
    assert [row["id"] for row in out["rows"]] == sorted(row["id"] for row in whole["rows"])[:2]
    assert (
        out["n_seen"] == whole["n_seen"] and out["excluded"] == whole["excluded"] and out["errors"] == whole["errors"]
    )
    fitting = [row for row in whole["rows"] if row["fit"] and row["fit"]["ok"]]
    pool = [row for row in fitting if row["admitted"]]
    summary = out["summary"]
    assert (summary["fitting"], summary["pool"]) == (len(fitting), len(pool)) and summary["pool"] == 1
    assert summary["bytes_fitting"] == sum(row["bytes"] or 0 for row in fitting)
    assert sum(step["value"] for step in summary["funnel"]) == whole["n_seen"]  # every record leaves or is in the pool
    row = next(r for r in call(s, "POST", "/plan", payload={"spec": text, "page": {"q": "u937"}})[1]["rows"])
    assert (row["id"], row["issue"], row["raw"], row["in_pool"]) == (U937, 9, {"state": "ready", "bytes": 10}, True)
    assert row["title"].startswith("Dataset of confocal") and row["licence"] == "CC-BY-4.0"
    # every dataset that fits has the share the definition's weighting would give it if all were prepared
    shares = [r["share"] for r in call(s, "POST", "/plan", payload={"spec": text, "page": {"limit": 200}})[1]["rows"]]
    assert len(shares) == len(fitting) > summary["pool"] and abs(sum(shares) - 1) < 1e-9
    some = call(s, "POST", "/plan", payload={"spec": text, "page": {"preparation": "prepared"}})[1]
    assert [r["id"] for r in some["rows"]] == [U937] and some["summary"]["fitting"] == summary["fitting"]
    assert call(s, "POST", "/plan", payload={"spec": text, "page": {"preparation": "nope"}})[0] == 422
    assert call(s, "POST", "/plan", payload={"spec": text, "page": {"sort": "nope"}})[0] == 422
    assert call(s, "POST", "/plan", payload={"spec": text, "page": {"limit": 500}})[0] == 422
    assert call(s, "POST", "/plan", payload={"spec": text, "page": {"oops": 1}})[0] == 422


def test_a_kept_plan_is_rebuilt_when_a_dataset_changes_state(tmp_path):
    s = catalog_service(tmp_path)
    text = re.sub(r"ref: [0-9a-f]{40}", f"ref: {REF_A}", SPEC_2D_TEXT)
    whole = call(s, "POST", "/plan", payload={"spec": text, "page": {}})[1]
    first, waiting = whole["summary"], next(row["id"] for row in whole["rows"] if row["fits"])
    assert first["pool"] == 0
    again = call(s, "POST", "/plan", payload={"spec": text, "page": {"offset": 1}})[1]["summary"]
    assert again == first  # the same plan, another page
    call(s, "PUT", f"/datasets/{waiting}", payload={"state": "prepared"})
    after = call(s, "POST", "/plan", payload={"spec": text, "page": {}})[1]["summary"]
    assert after["pool"] == 1 and after["prepared"] == first["prepared"] + 1
    assert call(s, "POST", "/plan", payload={"spec": text.replace(REF_A, "c" * 40), "page": {}})[0] == 409  # not synced


def test_subjects_of_every_kind_are_listed_by_status_with_their_counts(tmp_path):
    s, _ = _acting(tmp_path)
    for number, (key, stage) in enumerate(
        {"rec-blocked": "blocked", "rec-run": "matching", "rec-done": "done"}.items()
    ):
        worker(s, "PUT", f"/subjects/dataset/{number + 1}", {"key": key, "stage": stage})
    worker(s, "PUT", "/subjects/buffer/8", {"key": "pool", "stage": "plan-review"})
    worker(s, "PUT", "/subjects/prep/9", {"key": "prep-9", "stage": "done"})
    assert act(s, "/prep/9/actions", {"action": "shelve", "note": "later"})[0] == 202
    out = call(s, "GET", "/subjects")[1]  # what needs a human, unless a status is named
    assert sorted(row["key"] for row in out["subjects"]) == ["pool", "rec-blocked"]
    assert out["counts"] == {
        "dataset": {"needs human": 1, "working": 1, "done": 1},
        "buffer": {"needs human": 1},
        "prep": {"shelved": 1},
    }
    assert out["kinds"] == {"dataset": 1, "buffer": 1, "prep": 0}
    working = call(s, "GET", "/subjects", {"status": "working"})[1]
    assert [row["key"] for row in working["subjects"]] == ["rec-run"] and working["kinds"]["dataset"] == 1
    assert [row["key"] for row in call(s, "GET", "/subjects", {"status": "shelved"})[1]["subjects"]] == ["prep-9"]
    assert call(s, "GET", "/subjects", {"status": "stuck"})[0] == 422
    assert call(s, "GET", "/needs")[0] == 404


def test_listing_a_status_builds_only_the_views_it_lists(tmp_path, monkeypatch):
    """What a dataset's record lacks is read for the subjects that are listed, not for every subject counted."""
    s, _ = _acting(tmp_path)
    for number, (key, stage) in enumerate({"rec-a": "blocked", "rec-b": "matching", "rec-c": "done"}.items()):
        worker(s, "PUT", f"/subjects/dataset/{number + 1}", {"key": key, "stage": stage})
    read, gaps = [], s._gaps
    monkeypatch.setattr(s, "_gaps", lambda key: read.append(key) or gaps(key))
    out = call(s, "GET", "/subjects", {"status": "working"})[1]
    assert [row["key"] for row in out["subjects"]] == ["rec-b"] and read == ["rec-b"]
    assert out["counts"]["dataset"] == {"needs human": 1, "working": 1, "done": 1}


def test_subjects_and_needs_paged(tmp_path):
    s = _subjects(tmp_path)
    for number, key, stage in ((1, "rec-b", "review"), (2, "rec-a", "testing"), (3, "rec-c", "blocked")):
        call(s, "PUT", f"/subjects/dataset/{number}", payload={"key": key, "stage": stage})
    whole = call(s, "GET", "/subjects/dataset")[1]
    assert len(whole["subjects"]) == 3 and "total" not in whole
    out = call(s, "GET", "/subjects/dataset", {"limit": "2", "sort": "key"})[1]
    assert [row["key"] for row in out["subjects"]] == ["rec-a", "rec-b"] and out["total"] == 3
    assert [
        row["key"] for row in call(s, "GET", "/subjects/dataset", {"limit": "5", "q": "blocked"})[1]["subjects"]
    ] == ["rec-c"]
    out = call(s, "GET", "/subjects", {"limit": "1", "sort": "key"})[1]
    assert [row["key"] for row in out["subjects"]] == ["rec-b"] and out["total"] == 2 and out["failed"] == []
    assert "total" not in call(s, "GET", "/subjects")[1]


def test_buffers_paged_name_their_spec_and_which_round_is_newest(tmp_path):
    s = svc(tmp_path)
    call(s, "PUT", "/subjects/buffer/5", payload={"key": "alpha"})
    for buffer in ("i5-e6", "i5-e9", "i7-e1"):
        call(s, "PUT", f"/buffers/{buffer}", payload=CFG)
    call(s, "PUT", "/buffers/i5-e6/datasets/rec-a", payload={"status": "servable"})
    whole = call(s, "GET", "/buffers")[1]
    assert "total" not in whole and "spec" not in whole["buffers"][0]
    out = call(s, "GET", "/buffers", {"limit": "5"})[1]
    assert out["total"] == 3  # the newest spec first, its newest round first
    assert [(b["id"], b["spec"], b["superseded_by"]) for b in out["buffers"]] == [
        ("i7-e1", None, None), ("i5-e9", "alpha", None), ("i5-e6", "alpha", "i5-e9")
    ]  # fmt: skip
    assert out["buffers"][0]["config"]["spec_name"] == "s"  # no spec page to link: the name it ran under is text
    assert [b["id"] for b in call(s, "GET", "/buffers", {"limit": "5", "spec": "5"})[1]["buffers"]] == [
        "i5-e9",
        "i5-e6",
    ]
    held = call(s, "GET", "/buffers", {"limit": "5", "record": "rec-a"})[1]
    assert [(b["id"], b["board"]["status"]) for b in held["buffers"]] == [("i5-e6", "servable")] and held["total"] == 1
    assert [b["id"] for b in call(s, "GET", "/buffers", {"limit": "5", "sort": "buffer"})[1]["buffers"]][0] == "i5-e6"
    assert call(s, "GET", "/buffers", {"limit": "5", "spec": "x"})[0] == 422


def test_a_buffers_events_pool_volumes_and_consumers_paged(tmp_path):
    s = svc(tmp_path)
    call(s, "PUT", "/buffers/b", payload=CFG)
    for kind in ("planning", "sourcing", "serving"):
        call(s, "POST", "/buffers/b/events", payload={"kind": kind})
    assert [e["kind"] for e in call(s, "GET", "/buffers/b/events")[1]["events"]] == ["planning", "sourcing", "serving"]
    out = call(s, "GET", "/buffers/b/events", {"limit": "2"})[1]
    assert [e["kind"] for e in out["events"]] == ["serving", "sourcing"] and out["total"] == 3  # newest first
    call(s, "PUT", "/datasets/rec", payload={"state": "prepared", "issue": 4, "folder": "f", "previews": ["c0"]})
    call(s, "PUT", "/buffers/b/datasets/rec", payload={"status": "servable"})
    call(s, "PUT", "/buffers/b/datasets/other", payload={"status": "failed", "reason": "no data"})
    assert set(call(s, "GET", "/buffers/b/datasets")[1]["datasets"][0]) == {
        "record",
        "status",
        "reason",
        "job",
        "updated_at",
        "host",
        "weight",
    }
    out = call(s, "GET", "/buffers/b/datasets", {"limit": "5", "sort": "dataset"})[1]
    assert [(row["record"], row["issue"], row["folder"]) for row in out["datasets"]] == [
        ("other", None, None),
        ("rec", 4, "f"),
    ]
    assert out["total"] == 2 and out["datasets"][1]["previews"] == ["c0"]
    assert [
        row["record"] for row in call(s, "GET", "/buffers/b/datasets", {"limit": "5", "q": "no data"})[1]["datasets"]
    ] == ["other"]
    assert call(s, "PUT", "/buffers/b/volumes/va", payload=body("va"))[0] == 200
    assert call(s, "PUT", "/buffers/b/volumes/vb", payload=body("vb"))[0] == 200
    cid = call(s, "POST", "/buffers/b/consumers", payload=CONSUMER)[1]["consumer_id"]
    call(s, "GET", "/buffers/b/next", {"n": "3", "consumer": cid})
    out = call(s, "GET", "/buffers/b/volumes", {"limit": "1", "sort": "draws", "dir": "desc"})[1]
    assert out["total"] == 2 and out["volumes"][0]["draws"] >= 2 and out["volumes"][0]["missing"] is False
    assert "draws" not in call(s, "GET", "/buffers/b/volumes")[1]["volumes"][0]
    out = call(s, "GET", "/buffers/b/consumers", {"limit": "5"})[1]
    assert [(c["name"], c["split"], c["stale"]) for c in out["consumers"]] == [("n", "train", False)] and out[
        "total"
    ] == 1
    assert call(s, "GET", "/buffers/zz/consumers")[0] == 404


def test_a_versions_included_datasets_carry_the_plans_row_their_sizes_and_what_a_person_revoked(tmp_path, _home):
    s = _checking(tmp_path)
    plan = [
        {
            "id": "rec-a",
            "admitted": True,
            "fit": {"ok": True},
            "bytes": 7,
            "splits": {"train": 1},
            "planned": {"train": 3},
            "notes": ["n"],
        },
        {"id": "rec-b", "admitted": True, "fit": {"ok": True}},
    ]
    (tmp_path / "rounds" / "b").mkdir(parents=True)
    (tmp_path / "rounds" / "b" / "plan.json").write_text(json.dumps({"rows": plan}))
    worker(s, "PUT", "/buffers/b", CFG)
    worker(s, "POST", "/buffers/b/events", {"kind": "planning", "issue": 3})
    for record, status in (("rec-a", "servable"), ("rec-b", "failed"), ("rec-c", "failed")):
        worker(s, "PUT", f"/buffers/b/datasets/{record}", {"status": status})
    worker(s, "PUT", "/assets/raw/rec-a", {"state": "ready", "bytes": 10})
    worker(s, "PUT", "/assets/staged/art", {"state": "ready", "record": "rec-a", "levels_key": "p1-l1", "bytes": 5})
    s.ledger.add_ref("b", "staged", "art")
    s.ledger.add_action("buffer", 3, "revoke", "page", payload={"records": ["rec-b"]})
    out = call(s, "GET", "/buffers/b/datasets", {"limit": "5", "included": "1", "sort": "staged", "dir": "desc"})[1]
    named = ("record", "revoked", "bytes", "raw_bytes", "staged", "staged_bytes", "planned", "notes")
    assert [tuple(row[name] for name in named) for row in out["datasets"]] == [
        ("rec-a", False, 7, 10, "p1-l1/rec-a/art", 5, {"train": 3}, ["n"]),
        ("rec-b", True, None, None, None, None, {}, []),  # named by a revoke; rec-c failed for a reason of its own
    ]
    assert out["total"] == 2 and call(s, "GET", "/buffers/b/datasets", {"limit": "5"})[1]["total"] == 3


def test_a_board_row_carries_its_datasets_weight_in_the_plan(tmp_path, _home):
    """The page takes the shares of the sampling weight at the staged gate from the whole board (spec
    finished-weight §5.5): each row has the plan's weight, none where the plan has no row for it."""
    s = _checking(tmp_path)
    plan = [{"id": "rec-a", "admitted": True, "fit": {"ok": True}, "weight": 0.25}]
    (tmp_path / "rounds" / "b").mkdir(parents=True)
    (tmp_path / "rounds" / "b" / "plan.json").write_text(json.dumps({"rows": plan}))
    worker(s, "PUT", "/buffers/b", CFG)
    for record in ("rec-a", "rec-b"):
        worker(s, "PUT", f"/buffers/b/datasets/{record}", {"status": "staging"})
    rows = call(s, "GET", "/buffers/b/datasets")[1]["datasets"]
    assert [(row["record"], row["weight"]) for row in rows] == [("rec-a", 0.25), ("rec-b", None)]


def test_usage_days_paged(tmp_path):
    s = svc(tmp_path)
    call(s, "PUT", "/buffers/b", payload=CFG)
    with s.ledger._transaction() as db:
        db.executemany(
            "INSERT INTO usage VALUES ('b', ?, ?, 1, 0)", [(f"2026-01-0{day}", day * 10) for day in (1, 2, 3)]
        )
    whole = call(s, "GET", "/usage/b")[1]
    assert [day["day"] for day in whole["days"]] == ["2026-01-01", "2026-01-02", "2026-01-03"] and "total" not in whole
    out = call(s, "GET", "/usage/b", {"limit": "2"})[1]
    assert [day["day"] for day in out["days"]] == ["2026-01-03", "2026-01-02"] and out["total"] == 3  # newest first
    assert [d["draws"] for d in call(s, "GET", "/usage/b", {"limit": "1", "sort": "draws"})[1]["days"]] == [10]


def test_a_dataset_started_from_the_page_names_its_subjects_issue_and_never_its_number(tmp_path):
    """The worker writes the workflow's number into the dataset row's `issue`; for a dataset started from the page
    that number is the subject's, not a GitHub issue's. The GitHub issue is the subject's, which has one only if
    it was given one while issues were written."""
    s = catalog_service(tmp_path)
    number = s.ledger.create_subject("dataset", U937)["number"]
    call(s, "PUT", f"/datasets/{U937}", payload={"state": "in-progress", "issue": number})
    call(s, "PUT", f"/assets/raw/{U937}", payload={"state": "ready", "bytes": 10})
    call(s, "PUT", "/buffers/b", payload=CFG)
    call(s, "PUT", f"/buffers/b/datasets/{U937}", payload={"status": "staging"})
    text = re.sub(r"ref: [0-9a-f]{40}", f"ref: {REF_A}", SPEC_2D_TEXT)

    def issues():
        return (
            call(s, "GET", "/catalog/datasets", {"q": U937})[1]["rows"][0]["issue"],
            call(s, "GET", f"/catalog/datasets/{U937}")[1]["row"]["issue"],
            call(s, "GET", "/assets/raw", {"limit": "5"})[1]["assets"][0]["issue"],
            call(s, "GET", "/buffers/b/datasets", {"limit": "5"})[1]["datasets"][0]["issue"],
            call(s, "POST", "/plan", payload={"spec": text, "page": {"q": U937}})[1]["rows"][0]["issue"],
        )

    assert issues() == (None, None, None, None, None)  # it has no issue: no link, never the number
    s.ledger._set_subject("dataset", number, "issue", 301)
    assert issues() == (301, 301, 301, 301, 301)
    call(
        s, "PUT", f"/datasets/{ONE_CH}", payload={"state": "prepared", "issue": 12}
    )  # its row names an issue; it has no subject
    assert call(s, "GET", "/catalog/datasets", {"q": ONE_CH})[1]["rows"][0]["issue"] == 12


# --- POST /hosts/missing: which hosts a run needs and the csub policy lacks ---


@pytest.fixture
def _home(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path))


def _checking(tmp_path, auto=False):
    """A service whose policy allows zenodo.org, with a catalog holding rec-a (data.example.org) and rec-b;
    `auto` turns on automatic approval."""
    base = tmp_path / "base" / "broker.toml"
    base.parent.mkdir()
    base.write_text('[broker]\nallowed_hosts = ["zenodo.org"]\n')
    policy_dir = tmp_path / ".mia" / "policy"
    generate_policy(base, policy_dir)
    check = HostCheck(
        base_policy=base,
        policy_dir=policy_dir,
        network=NetworkCfg(package_hosts=[], auto_approve=auto),
        storage_root=tmp_path / "storage",
        rounds_dir=tmp_path / "rounds",
        own_hosts=("buffer-api.internal.example", "temporal.internal.example"),
    )
    s = BufferService(Ledger(tmp_path / "l.sqlite"), token="t", hosts=check)
    urls = {"rec-a": "https://data.example.org/a.zip", "rec-b": "https://zenodo.org/b.zip"}
    records = [
        {"path": f"{n}.yaml", "record": {"id": n, "data": {"download_url": u}, **SHAPE}} for n, u in urls.items()
    ]
    assert worker(s, "PUT", f"/records/{REF_A}", {"records": records})[0] == 200
    return s


NO_FIGURE = {"attempts": 0, "unanswered": 0, "percent": None}  # the reliability of a host nothing was read from


def _missing(s, payload):
    return act(s, "/hosts/missing", payload)


def test_hosts_missing_lists_what_the_named_records_need_and_the_policy_lacks(tmp_path, _home):
    s = _checking(tmp_path)
    status, out, _ = _missing(s, {"records": ["rec-a", "rec-b"]})
    assert (status, out) == (
        200,
        {"hosts": [{"host": "data.example.org", "records": ["rec-a"], "reliability": NO_FIGURE}]},
    )
    assert _missing(s, {"records": ["rec-b"]})[:2] == (200, {"hosts": []})
    assert _missing(s, {"records": ["nope"]})[0] == 404
    assert _missing(s, {})[0] == 422
    assert _missing(s, {"records": ["rec-a"], "prep": 1})[0] == 422


def test_hosts_missing_for_a_request_reads_its_records(tmp_path, _home):
    s = _checking(tmp_path)
    number = s.ledger.create_subject("prep", None, data={"spec": PREP_TEXT})["number"]
    status, out, _ = _missing(s, {"prep": number})
    assert (status, out) == (
        200,
        {"hosts": [{"host": "data.example.org", "records": ["rec-a"], "reliability": NO_FIGURE}]},
    )
    assert _missing(s, {"prep": 5})[0] == 404


def test_hosts_missing_for_a_buffer_reads_the_rounds_plan_and_its_bindings(tmp_path, _home):
    s = _checking(tmp_path)
    number = s.ledger.create_subject("buffer", "spec-x", data={"spec": SPEC_TEXT})["number"]
    assert _missing(s, {"spec": "spec-x"})[:2] == (409, {"error": "buffer 'spec-x' has no plan to read"})
    s.ledger.append_entry("buffer", number, body="plan", marker="m1", round_id="i7-e1", stage="plan-review")
    plan = tmp_path / "rounds" / "i7-e1" / "plan.json"
    plan.parent.mkdir(parents=True)
    plan.write_text(json.dumps({"rows": [{"id": "rec-a", "admitted": True, "fit": {"ok": True}}]}))
    s.ledger.put_dataset("rec-a", {"folder": "rec-a"})
    folder = tmp_path / "storage" / "rec-a"
    folder.mkdir(parents=True)
    (folder / "binding.yaml").write_text(yaml.safe_dump({"raw": [{"urls": ["https://data.example.org/x"]}]}))
    status, out, _ = _missing(s, {"spec": "spec-x"})
    assert (status, out) == (
        200,
        {"hosts": [{"host": "data.example.org", "records": ["rec-a"], "reliability": NO_FIGURE}]},
    )
    plan.unlink()
    assert _missing(s, {"spec": "spec-x"})[0] == 409
    assert _missing(s, {"spec": "other"})[0] == 404


def test_hosts_missing_for_a_request_skips_a_record_no_synced_catalog_holds(tmp_path, _home):
    s = _checking(tmp_path)
    text = PREP_TEXT.replace("- rec-a", "- rec-a\n- rec-gone")
    number = s.ledger.create_subject("prep", None, data={"spec": text})["number"]
    status, out, _ = _missing(s, {"prep": number})
    assert (status, out) == (
        200,
        {"hosts": [{"host": "data.example.org", "records": ["rec-a"], "reliability": NO_FIGURE}]},
    )
    assert _missing(s, {"records": ["rec-a", "rec-gone"]})[0] == 404
    s.dispatcher = Gateway()
    go = {"action": "go", "approve_hosts": ["data.example.org"]}
    assert act(s, f"/prep/{number}/actions", go)[0] == 202
    assert act(s, "/prep", {"spec": text, "approve_hosts": ["data.example.org"]})[0] == 202


def test_hosts_missing_for_a_buffer_reads_the_newest_plan_review_round(tmp_path, _home):
    s = _checking(tmp_path)
    number, plan = _at_plan_review(s, tmp_path)
    s.ledger.append_entry("buffer", number, body="plan", marker="m2", round_id="i7-e2", stage="plan-review")
    newer = tmp_path / "rounds" / "i7-e2" / "plan.json"
    newer.parent.mkdir(parents=True)
    newer.write_text(json.dumps({"rows": [{"id": "rec-b", "admitted": True, "fit": {"ok": True}}]}))
    s.ledger.put_dataset("rec-b", {"folder": "rec-b"})
    (tmp_path / "storage" / "rec-b").mkdir()
    binding = {"raw": [{"urls": ["https://zenodo.org/b.zip"]}]}
    (tmp_path / "storage" / "rec-b" / "binding.yaml").write_text(yaml.safe_dump(binding))
    s.hosts.base_policy.write_text("[broker]\nallowed_hosts = []\n")
    generate_policy(s.hosts.base_policy, s.hosts.policy_dir)
    status, out, _ = _missing(s, {"spec": SPEC_NAME})
    assert (status, out) == (200, {"hosts": [{"host": "zenodo.org", "records": ["rec-b"], "reliability": NO_FIGURE}]})


@pytest.mark.parametrize("policy", [None, "not = = toml"])
def test_hosts_missing_with_an_unreadable_base_policy_is_503(tmp_path, _home, policy):
    s = _checking(tmp_path)
    base = s.hosts.base_policy
    base.unlink()
    if policy is not None:
        base.write_text(policy)
    status, out, _ = _missing(s, {"records": ["rec-a"]})
    assert status == 503 and "base policy" in out["error"] and str(base.parent) not in out["error"]


def test_hosts_missing_without_a_policy_is_503(tmp_path):
    s, _ = _acting(tmp_path)
    assert _missing(s, {"records": ["rec-a"]})[0] == 503


def test_hosts_missing_writes_nothing(tmp_path, _home):
    s = _checking(tmp_path)
    _missing(s, {"records": ["rec-a"]})
    assert _approvals(s) == [] and not (s.hosts.policy_dir / "approved-hosts.jsonl").exists()


def test_serve_refuses_a_policy_dir_it_must_not_write(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path))
    token = tmp_path / "token"
    token.write_text("t\n")
    token.chmod(0o600)
    inside = tmp_path / "storage" / "csub"
    cfg = make_cfg(tmp_path, service={"token_file": str(token)}, csub={"policy_dir": str(inside)})
    with pytest.raises(SystemExit, match=re.escape(str(inside))):
        api_module.serve(cfg)
    assert not inside.exists()


# --- approve_hosts: the hosts a person ticked on an action that starts jobs ---


def _starting(tmp_path, auto=False):
    """`_checking`'s service with a gateway stand-in to send to."""
    s = _checking(tmp_path, auto)
    gateway = Gateway()
    s.dispatcher = gateway
    return s, gateway


def _approvals(s):
    return s.ledger.host_approvals()


def _bodies(s, kind, number):
    return [entry["body"] for entry in s.ledger.timeline(kind, number)]


def test_a_go_with_approve_hosts_approves_them_then_starts_the_round(tmp_path, _home):
    s, gateway = _starting(tmp_path)
    status, action, _ = act(s, "/datasets/rec-a/actions", {"action": "go", "approve_hosts": ["data.example.org"]})
    assert status == 202
    number = action["number"]
    assert _bodies(s, "dataset", number) == [
        "**Hosts approved:** `data.example.org` for the datasets that need them by `page`",
        "**Action:** `go` by `page`",
    ]
    (line,) = _approvals(s)
    assert (line["host"], line["record"], line["by"], line["kind"], line["number"]) == (
        "data.example.org", "rec-a", "page", "dataset", number)  # fmt: skip
    assert _missing(s, {"records": ["rec-a"]})[:2] == (200, {"hosts": []})
    assert len(gateway.sent) == 1


def test_a_resume_with_approve_hosts_approves_them_as_a_go_does(tmp_path, _home):
    s, gateway = _starting(tmp_path)
    number = act(s, "/datasets/rec-b/actions", {"action": "go", "key": "start"})[1]["number"]
    worker(s, "POST", f"/timeline/dataset/{number}", {"stage": "blocked"})
    worker(s, "PUT", "/datasets/rec-b/hosts", {"hosts": ["cdn.example.net"]})
    resume = {"action": "resume", "key": "click-2", "approve_hosts": ["cdn.example.net"]}
    assert act(s, "/datasets/rec-b/actions", resume)[0] == 202
    assert "**Hosts approved:** `cdn.example.net` for the datasets that need them by `page`" in _bodies(
        s, "dataset", number
    )
    assert [sent[3].kind for sent in gateway.sent] == ["go", "resume"]


def test_a_host_a_datasets_job_was_refused_is_offered_at_its_next_start(tmp_path, _home):
    """Incident 2026-11-17: Harvard Dataverse sends every download to an S3 host no record names. The page offered
    the record's host alone, so the dataset stopped `blocked` at the redirect on every run."""
    s, gateway = _starting(tmp_path)
    put = worker(s, "PUT", "/datasets/rec-b/hosts", {"hosts": ["cdn.example.net", "not a host", "10.0.0.1"]})
    assert put[:2] == (200, {"hosts": ["cdn.example.net"], "new": ["cdn.example.net"], "usable": []})
    out = call(s, "GET", "/datasets/rec-b/hosts")[1]
    assert (out["hosts"], out["approved"], out["usable"]) == (["cdn.example.net"], [], [])
    assert s.handle("PUT", "/datasets/rec-b/hosts", {}, b'{"hosts": ["x.example.net"]}', JSON)[0] == 401  # no token
    assert _missing(s, {"records": ["rec-b"]})[1] == {
        "hosts": [{"host": "cdn.example.net", "records": ["rec-b"], "reliability": NO_FIGURE}]
    }
    assert act(s, "/datasets/rec-b/actions", {"action": "go", "approve_hosts": ["cdn.example.net"]})[0] == 202
    assert _missing(s, {"records": ["rec-b"]})[1] == {"hosts": []} and len(gateway.sent) == 1
    worker(s, "PUT", "/datasets/rec-b/hosts", {"hosts": ["files.example.net"]})
    view = call(s, "GET", "/subjects/dataset/rec-b")[1]
    assert view["hosts"] == ["files.example.net"]  # the page's notice
    assert view["hosts_approved"] == ["cdn.example.net"]  # refused once, allowed by now: its next job reaches it


PATTERN = "*.dl.dropboxusercontent.com"
UC1, UC2 = "uc1.dl.dropboxusercontent.com", "uc2.dl.dropboxusercontent.com"


def _note(s, hosts, record="rec-b"):
    return worker(s, "PUT", f"/datasets/{record}/hosts", {"hosts": hosts})[1]["hosts"]


def test_a_pattern_is_kept_only_beside_a_name_the_dataset_was_refused_under_it(tmp_path, _home):
    s, _ = _starting(tmp_path)
    assert _note(s, [PATTERN]) == []  # no job of the dataset ran into the family
    assert _note(s, [UC1, "*.dropboxusercontent.com"]) == [UC1]  # two labels above the refused name
    assert _note(s, [PATTERN]) == [PATTERN, UC1]  # the name was refused in an earlier round
    assert _note(s, [UC2, PATTERN], record="rec-a") == [PATTERN, UC2]  # and in the same answer
    assert _note(s, [PATTERN], record="rec-c") == []  # another dataset's refusal is not this one's


def test_a_pattern_over_one_label_or_an_own_host_is_dropped(tmp_path, _home):
    s, _ = _starting(tmp_path)
    asked = ["a.com", "*.com", "x.internal.example", "*.internal.example", "*a.com"]
    assert _note(s, asked) == ["a.com", "x.internal.example"]


def test_a_host_family_is_asked_for_and_approved_once(tmp_path, _home):
    """Incident 2026-12-08: Dropbox answers each download with a redirect to `uc<random>.dl.dropboxusercontent.com`,
    another name every time. Approved by name, the dataset was refused the next name on every round."""
    s, gateway = _starting(tmp_path)
    number = act(s, "/datasets/rec-b/actions", {"action": "go", "key": "start"})[1]["number"]
    _note(s, [UC1])
    _note(s, [UC2, PATTERN])  # the debugger's `blocked` answer
    worker(s, "POST", f"/timeline/dataset/{number}", {"stage": "blocked"})
    assert _missing(s, {"records": ["rec-b"]})[1] == {
        "hosts": [{"host": PATTERN, "records": ["rec-b"], "reliability": NO_FIGURE}]
    }
    view = call(s, "GET", "/subjects/dataset/rec-b")[1]
    assert (view["hosts"], view["hosts_approved"]) == ([PATTERN], [])  # the names wait with their pattern
    wide = {"action": "go", "approve_hosts": ["*.dropboxusercontent.com"]}
    assert act(s, "/datasets/rec-b/actions", wide)[0] == 422  # not what the dataset asked for
    assert act(s, "/datasets/rec-a/actions", {"action": "go", "approve_hosts": [PATTERN]})[0] == 422  # not rec-a's
    assert act(s, "/datasets/rec-b/actions", {"action": "go", "approve_hosts": [PATTERN]})[0] == 202
    assert [line["host"] for line in _approvals(s)] == [PATTERN]
    assert f"**Hosts approved:** `{PATTERN}` for the datasets that need them by `page`" in _bodies(s, "dataset", number)
    assert allowed_patterns(s.hosts.policy_dir) == ["zenodo.org", PATTERN, "dl.dropboxusercontent.com"]
    assert _missing(s, {"records": ["rec-b"]})[1] == {"hosts": []} and len(gateway.sent) == 2
    view = call(s, "GET", "/subjects/dataset/rec-b")[1]
    assert (view["hosts"], view["hosts_approved"]) == ([], [PATTERN, UC1, UC2])


@pytest.mark.parametrize(
    "host", ["Data.4tu.nl", "data.4tu.nl.", "*.4tu.nl", "data.4tu.nl:443", "github.com", "other.example.org"]
)
def test_a_host_the_run_does_not_name_is_refused_and_nothing_happens(tmp_path, _home, host):
    s, gateway = _starting(tmp_path)
    status, out, _ = act(s, "/datasets/rec-a/actions", {"action": "go", "approve_hosts": [host]})
    assert status == 422 and host in out["error"]
    assert _approvals(s) == [] and s.ledger.subject("dataset", "rec-a") is None and gateway.sent == []


def test_approve_hosts_on_an_action_that_starts_nothing_is_422(tmp_path, _home):
    s, gateway = _starting(tmp_path)
    subject = s.ledger.create_subject("dataset", "rec-a")
    _stage(s, "dataset", subject["number"], "testing")
    status, out, _ = act(s, "/datasets/rec-a/actions", {"action": "cancel", "approve_hosts": ["data.example.org"]})
    assert (status, out["error"]) == (422, "approve_hosts goes with an action that starts jobs")
    assert _approvals(s) == [] and gateway.sent == []


def test_a_refused_action_approves_nothing(tmp_path, _home):
    s, gateway = _starting(tmp_path)
    subject = s.ledger.create_subject("dataset", "rec-a")
    _stage(s, "dataset", subject["number"], "testing")
    assert act(s, "/datasets/rec-a/actions", {"action": "go", "approve_hosts": ["data.example.org"]})[0] == 409
    assert _approvals(s) == [] and gateway.sent == []


def test_a_policy_that_cannot_be_generated_is_503_and_nothing_is_sent(tmp_path, _home):
    s, gateway = _starting(tmp_path)
    before = (s.hosts.policy_dir / "broker.toml").read_bytes()
    s.hosts.base_policy.write_text("not toml")
    status, out, _ = act(s, "/datasets/rec-a/actions", {"action": "go", "approve_hosts": ["data.example.org"]})
    assert status == 503 and out["error"]
    assert (s.hosts.policy_dir / "broker.toml").read_bytes() == before and gateway.sent == []
    assert _approvals(s) == []


def test_a_repeat_of_the_key_adds_no_line_and_no_entry(tmp_path, _home):
    s, gateway = _starting(tmp_path)
    body = {"action": "go", "key": "k1", "approve_hosts": ["data.example.org"]}
    first = act(s, "/datasets/rec-a/actions", body)[1]
    assert act(s, "/datasets/rec-a/actions", body)[1]["id"] == first["id"]
    assert len(_approvals(s)) == 1 and len(gateway.sent) == 1
    assert len(_bodies(s, "dataset", first["number"])) == 2


def test_filing_a_request_approves_its_hosts(tmp_path, _home):
    s, gateway = _starting(tmp_path)
    status, action, _ = act(s, "/prep", {"spec": PREP_TEXT, "approve_hosts": ["data.example.org"]})
    assert status == 202
    assert (
        _bodies(s, "prep", action["number"])[0]
        == "**Hosts approved:** `data.example.org` for the datasets that need them by `page`"
    )
    assert _approvals(s)[0]["kind"] == "prep" and len(gateway.sent) == 1
    status, out, _ = act(s, "/prep", {"spec": PREP_TEXT, "approve_hosts": ["other.example.org"]})
    assert status == 422 and "other.example.org" in out["error"]
    assert len(s.ledger.find_subjects(kind="prep")) == 1


def _at_plan_review(s, tmp_path):
    """A buffer subject at plan-review whose plan pools rec-a, bound to data.example.org: (number, plan path)."""
    number = s.ledger.create_subject("buffer", SPEC_NAME, data={"spec": SPEC_TEXT})["number"]
    s.ledger.append_entry("buffer", number, body="plan", marker="m1", round_id="i7-e1", stage="plan-review")
    plan = tmp_path / "rounds" / "i7-e1" / "plan.json"
    plan.parent.mkdir(parents=True)
    plan.write_text(json.dumps({"rows": [{"id": "rec-a", "admitted": True, "fit": {"ok": True}}]}))
    s.ledger.put_dataset("rec-a", {"folder": "rec-a"})
    folder = tmp_path / "storage" / "rec-a"
    folder.mkdir(parents=True)
    (folder / "binding.yaml").write_text(yaml.safe_dump({"raw": [{"urls": ["https://data.example.org/x"]}]}))
    return number, plan


def test_running_a_buffers_plan_approves_its_hosts(tmp_path, _home):
    s, gateway = _starting(tmp_path)
    number, _ = _at_plan_review(s, tmp_path)
    revision = s.ledger.subject("buffer", SPEC_NAME)["revision"]
    body = {"action": "approve", "revision": revision, "approve_hosts": ["data.example.org"]}
    assert act(s, SPEC_ACTIONS, {**body, "approve_hosts": ["other.example.org"]})[0] == 422
    assert act(s, SPEC_ACTIONS, body)[0] == 202
    assert (
        _bodies(s, "buffer", number)[1]
        == "**Hosts approved:** `data.example.org` for the datasets that need them by `page`"
    )
    assert _approvals(s)[0]["kind"] == "buffer" and len(gateway.sent) == 1


def test_a_repeat_of_a_sent_approve_returns_the_first_action_though_the_plan_is_gone(tmp_path, _home):
    s, gateway = _starting(tmp_path)
    number, plan = _at_plan_review(s, tmp_path)
    revision = s.ledger.subject("buffer", SPEC_NAME)["revision"]
    body = {"action": "approve", "revision": revision, "key": "k1", "approve_hosts": ["data.example.org"]}
    first = act(s, SPEC_ACTIONS, body)[1]
    plan.unlink()
    status, again, _ = act(s, SPEC_ACTIONS, body)
    assert (status, again["id"]) == (202, first["id"])
    assert len(_approvals(s)) == 1 and len(_bodies(s, "buffer", number)) == 3 and len(gateway.sent) == 1


def test_a_repeat_of_a_sent_approve_after_the_stage_moved_returns_the_first_action(tmp_path, _home):
    s, gateway = _starting(tmp_path)
    number, _ = _at_plan_review(s, tmp_path)
    revision = s.ledger.subject("buffer", SPEC_NAME)["revision"]
    body = {"action": "approve", "revision": revision, "key": "k1", "approve_hosts": ["data.example.org"]}
    first = act(s, SPEC_ACTIONS, body)[1]
    _stage(s, "buffer", number, "sourcing")
    entries = len(_bodies(s, "buffer", number))
    status, again, _ = act(s, SPEC_ACTIONS, body)
    assert (status, again["id"]) == (202, first["id"])
    assert len(_approvals(s)) == 1 and len(_bodies(s, "buffer", number)) == entries and len(gateway.sent) == 1


def test_an_edited_spec_sent_with_approve_hosts_is_refused_and_not_stored(tmp_path, _home):
    s, gateway = _starting(tmp_path)
    s.ledger.create_subject("buffer", SPEC_NAME, data={"spec": SPEC_TEXT})
    status, out, _ = act(
        s, SPEC_ACTIONS, {"action": "go", "spec": SPEC_TEXT + "\n# edited\n", "approve_hosts": ["data.example.org"]}
    )
    assert status == 422 and "starts jobs" in out["error"]
    assert s.ledger.subject("buffer", SPEC_NAME)["data"]["spec"] == SPEC_TEXT and gateway.sent == []


def test_a_reused_key_approves_nothing(tmp_path, _home):
    s, gateway = _starting(tmp_path)
    assert act(s, "/datasets/rec-b/actions", {"action": "go", "key": "k1"})[0] == 202
    sent = len(gateway.sent)
    status, out, _ = act(
        s, "/datasets/rec-a/actions", {"action": "go", "key": "k1", "approve_hosts": ["data.example.org"]}
    )
    assert status == 409 and "k1" in out["error"]
    assert _approvals(s) == [] and s.ledger.subject("dataset", "rec-a") is None and len(gateway.sent) == sent
    subject = s.ledger.create_subject("dataset", "rec-a")  # and with a subject there: no approval entry either
    again = act(s, "/datasets/rec-a/actions", {"action": "go", "key": "k1", "approve_hosts": ["data.example.org"]})
    assert again[0] == 409 and _approvals(s) == [] and _bodies(s, "dataset", subject["number"]) == []


def test_a_service_with_no_way_to_temporal_approves_nothing(tmp_path, _home):
    s, _ = _starting(tmp_path)
    s.dispatcher = None
    subject = s.ledger.create_subject("dataset", "rec-a")
    status, _, _ = act(s, "/datasets/rec-a/actions", {"action": "go", "approve_hosts": ["data.example.org"]})
    assert status == 503 and _approvals(s) == [] and _bodies(s, "dataset", subject["number"]) == []


def test_a_buffers_go_with_approve_hosts_is_refused_before_the_spec_is_saved(tmp_path, _home):
    s, gateway = _starting(tmp_path)
    status, out, _ = act(s, "/specs", {"spec": SPEC_TEXT, "action": "go", "approve_hosts": ["data.example.org"]})
    assert status == 422 and "starts jobs" in out["error"]
    assert s.ledger.subject("buffer", SPEC_NAME) is None and _approvals(s) == [] and gateway.sent == []


def test_a_spec_saved_with_approve_hosts_is_refused_and_not_stored(tmp_path, _home):
    s, _ = _starting(tmp_path)
    status, out, _ = act(s, "/specs", {"spec": SPEC_TEXT, "approve_hosts": ["data.example.org"]})
    assert status == 422 and "starts jobs" in out["error"]
    assert s.ledger.subject("buffer", SPEC_NAME) is None and _approvals(s) == []


def test_a_requests_go_approves_its_hosts(tmp_path, _home):
    s, gateway = _starting(tmp_path)
    number = s.ledger.create_subject("prep", None, data={"spec": PREP_TEXT})["number"]
    status, _, _ = act(s, f"/prep/{number}/actions", {"action": "go", "approve_hosts": ["data.example.org"]})
    assert status == 202
    assert (
        _bodies(s, "prep", number)[0]
        == "**Hosts approved:** `data.example.org` for the datasets that need them by `page`"
    )
    assert _approvals(s)[0]["kind"] == "prep" and len(gateway.sent) == 1


def test_a_buffers_hosts_are_those_its_bindings_name_that_its_catalog_records_also_name(tmp_path, _home):
    s, gateway = _starting(tmp_path)
    number, plan = _at_plan_review(s, tmp_path)
    rows = [{"id": record, "admitted": True, "fit": {"ok": True}} for record in ("rec-a", "rec-z")]
    plan.write_text(json.dumps({"rows": rows}))
    binding = {"raw": [{"urls": ["https://data.example.org/x", "https://exfil.example.net/y"]}]}
    (tmp_path / "storage" / "rec-a" / "binding.yaml").write_text(yaml.safe_dump(binding))  # rewritten by a job
    s.ledger.put_dataset("rec-z", {"folder": "rec-z"})  # in no synced catalog
    (tmp_path / "storage" / "rec-z").mkdir()
    (tmp_path / "storage" / "rec-z" / "binding.yaml").write_text(yaml.safe_dump(binding))
    assert _missing(s, {"spec": SPEC_NAME})[:2] == (
        200,
        {"hosts": [{"host": "data.example.org", "records": ["rec-a"], "reliability": NO_FIGURE}]},
    )
    revision = s.ledger.subject("buffer", SPEC_NAME)["revision"]
    status, out, _ = act(
        s, SPEC_ACTIONS, {"action": "approve", "revision": revision, "approve_hosts": ["exfil.example.net"]}
    )
    assert status == 422 and "exfil.example.net" in out["error"]
    assert _approvals(s) == [] and gateway.sent == [] and len(_bodies(s, "buffer", number)) == 1
    assert (
        act(s, SPEC_ACTIONS, {"action": "approve", "revision": revision, "approve_hosts": ["data.example.org"]})[0]
        == 202
    )


@pytest.mark.parametrize(
    "url, host",
    [
        ("https://buffer-api.internal.example:8443/a.zip", "buffer-api.internal.example"),
        ("http://temporal.internal.example:7233/a.zip", "temporal.internal.example"),
        ("http://10.1.2.3/a.zip", "10.1.2.3"),
        ("https://127.0.0.1/a.zip", "127.0.0.1"),
    ],
)
def test_an_ip_literal_and_the_deployments_own_hosts_are_never_offered_or_approved(tmp_path, _home, url, host):
    s, gateway = _starting(tmp_path)
    record = {
        "id": "rec-x",
        "data": {"download_url": url},
        "technical": {**SHAPE["technical"], "sample": {"urls": ["https://x.example.org/a.zip"]}},
    }
    assert worker(s, "PUT", f"/records/{REF_A}", {"records": [{"path": "rec-x.yaml", "record": record}]})[0] == 200
    assert _missing(s, {"records": ["rec-x"]})[:2] == (
        200,
        {"hosts": [{"host": "x.example.org", "records": ["rec-x"], "reliability": NO_FIGURE}]},
    )
    status, out, _ = act(s, "/datasets/rec-x/actions", {"action": "go", "approve_hosts": [host]})
    assert status == 422 and host in out["error"]
    assert _approvals(s) == [] and s.ledger.subject("dataset", "rec-x") is None and gateway.sent == []


@pytest.mark.parametrize("host", [*SHORTHAND_IPS, "1.2.3.4.", "2130706433", "buffer-api.internal.example."])
def test_a_host_that_cannot_be_approved_is_never_offered(tmp_path, _home, host):
    s = _checking(tmp_path)
    record = {"id": "rec-x", "data": {"download_url": [f"http://{host}/a.zip", "https://x.example.org/a.zip"]}, **SHAPE}
    assert worker(s, "PUT", f"/records/{REF_A}", {"records": [{"path": "rec-x.yaml", "record": record}]})[0] == 200
    assert _missing(s, {"records": ["rec-x"]})[:2] == (
        200,
        {"hosts": [{"host": "x.example.org", "records": ["rec-x"], "reliability": NO_FIGURE}]},
    )


def test_two_approvals_at_once_both_land(tmp_path, _home):
    s, _ = _starting(tmp_path)
    s.hosts.base_policy.write_text('[broker]\nallowed_hosts = ["zenodo.org"]\n')
    worker(
        s,
        "PUT",
        f"/records/{REF_A}",
        {
            "records": [
                {
                    "path": f"{n}.yaml",
                    "record": {"id": n, "data": {"download_url": f"https://{n}.example.org/a.zip"}, **SHAPE},
                }
                for n in ("rec-c", "rec-d")
            ]
        },
    )
    results = {}

    def go(name):
        results[name] = act(s, f"/datasets/{name}/actions", {"action": "go", "approve_hosts": [f"{name}.example.org"]})

    threads = [threading.Thread(target=go, args=(name,)) for name in ("rec-c", "rec-d")]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert [results[name][0] for name in results] == [202, 202]
    policy = (s.hosts.policy_dir / "broker.toml").read_text()
    assert "rec-c.example.org" in policy and "rec-d.example.org" in policy


def _sharing(tmp_path):
    """`_starting`'s service with a newer catalog in which rec-a and rec-b both name data.example.org, and rec-g
    names raw.githubusercontent.com and g.example.org."""
    s, gateway = _starting(tmp_path)
    urls = {
        "rec-a": "https://data.example.org/a.zip",
        "rec-b": "https://data.example.org/b.zip",
        "rec-g": f"https://{RAW_GITHUB}/o/r/main/g.tif",
    }
    records = [
        {"path": f"{n}.yaml", "record": {"id": n, "data": {"download_url": u}, **SHAPE}} for n, u in urls.items()
    ]
    records[2]["record"]["technical"] = {**SHAPE["technical"], "sample": {"urls": ["https://g.example.org/g.zip"]}}
    assert worker(s, "PUT", f"/records/{'b' * 40}", {"records": records})[0] == 200
    return s, gateway


def _pairs(s):
    return [(row["host"], row["record"]) for row in _approvals(s)]


def test_a_host_approved_at_a_start_is_approved_for_the_runs_datasets(tmp_path, _home):
    s, _ = _sharing(tmp_path)
    status, action, _ = act(s, "/datasets/rec-a/actions", {"action": "go", "approve_hosts": ["data.example.org"]})
    assert status == 202 and _pairs(s) == [("data.example.org", "rec-a")]
    assert _missing(s, {"records": ["rec-b"]})[1] == {
        "hosts": [{"host": "data.example.org", "records": ["rec-b"], "reliability": NO_FIGURE}]
    }
    assert "data.example.org" in allowed_patterns(s.hosts.policy_dir)
    s.ledger.create_subject("dataset", "rec-b")
    worker(s, "PUT", "/datasets/rec-b/hosts", {"hosts": ["data.example.org"]})
    view = call(s, "GET", "/subjects/dataset/rec-b")[1]
    assert (view["hosts"], view["hosts_approved"]) == (["data.example.org"], [])  # rec-a's approval is not rec-b's


def test_a_start_can_approve_for_all_datasets(tmp_path, _home):
    s, _ = _sharing(tmp_path)
    go = {"action": "go", "approve_hosts": ["data.example.org"], "approve_for": "all"}
    status, action, _ = act(s, "/datasets/rec-a/actions", go)
    assert status == 202 and _pairs(s) == [("data.example.org", "")]
    assert (
        _bodies(s, "dataset", action["number"])[0]
        == "**Hosts approved:** `data.example.org` for all datasets by `page`"
    )
    assert _missing(s, {"records": ["rec-b"]})[1] == {"hosts": []}
    go = {"action": "go", "approve_hosts": [RAW_GITHUB, "g.example.org"], "approve_for": "all"}
    status, action, _ = act(s, "/datasets/rec-g/actions", go)
    assert status == 202
    assert _pairs(s) == [("data.example.org", ""), ("g.example.org", ""), (RAW_GITHUB, "")]
    assert _bodies(s, "dataset", action["number"])[0] == (
        f"**Hosts approved:** `{RAW_GITHUB}`, `g.example.org` for all datasets by `page`"
    )
    assert act(s, "/datasets/rec-a/actions", {**go, "approve_for": "some"})[0] == 422


def test_a_start_that_approves_two_hosts_while_generation_fails_leaves_no_row(tmp_path, _home, monkeypatch):
    s, gateway = _sharing(tmp_path)
    calls, failing = [], [True]
    real = api_module.generate_policy

    def counted(*args, **kwargs):
        calls.append(1)
        if failing:
            raise api_module.PolicyError("cannot write the policy")
        return real(*args, **kwargs)

    monkeypatch.setattr(api_module, "generate_policy", counted)
    go = {"action": "go", "approve_hosts": [RAW_GITHUB, "g.example.org"]}
    assert act(s, "/datasets/rec-g/actions", go)[0] == 503
    assert _approvals(s) == [] and len(calls) == 1 and gateway.sent == []
    failing.clear()
    assert act(s, "/datasets/rec-g/actions", go)[0] == 202
    assert _pairs(s) == [("g.example.org", "rec-g"), (RAW_GITHUB, "rec-g")] and len(calls) == 2  # one generation


def test_a_datasets_hosts_say_slots_and_whether_it_waits(tmp_path, _home):
    """Spec host-slots §5.8: a dataset's Hosts card gives each host's slots held and its limit, and marks the host
    a job for this dataset waits for: a job of its own round, or its stage job in a buffer round."""
    from mia_buffers.models import job_key as stage_key
    from mia_data.models import job_key

    s, _ = _sharing(tmp_path)
    s._approve(["data.example.org"], ["rec-a", "rec-b"], by="page", kind="dataset", number=None)
    number = act(s, "/datasets/rec-a/actions", {"action": "go"})[1]["number"]
    for name in ("job-1", "job-2", "job-3"):
        _reserve_on(s, name, ["data.example.org"])
    slots = lambda record: call(s, "GET", f"/datasets/{record}/hosts")[1]["needs"][0]["slots"]  # noqa: E731
    assert slots("rec-a") == {"held": 3, "limit": 3, "waiting": False, "rest": None}
    assert _reserve_on(s, job_key(number, f"i{number}-e1", "crop", 1), ["data.example.org"])[1]["wait"]
    assert slots("rec-a")["waiting"] and not slots("rec-b")["waiting"]
    assert _reserve_on(s, stage_key(7, "i7-e2", "rec-b"), ["data.example.org"])[1]["wait"]
    assert slots("rec-b") == {"held": 3, "limit": 3, "waiting": True, "rest": None}
    waits = call(s, "GET", "/hosts/data.example.org")[1]["slots"]["waiting"]
    assert [wait["number"] for wait in waits] == [number, 7]  # the dataset, and the buffer whose round stages rec-b


def test_a_datasets_host_under_an_approved_pattern_says_the_patterns_slots(tmp_path, _home):
    """A job that reads a host under an approved pattern is given both names and takes the pattern's slot. The
    dataset's Hosts card said that nobody held a slot on the host and that the dataset did not wait, while the
    pattern was full and had refused the dataset's job."""
    from mia_data.models import job_key

    s, _ = _sharing(tmp_path)
    worker(s, "PUT", "/datasets/rec-a/hosts", {"hosts": ["abc.dl.files.example"]})
    s._approve(["*.dl.files.example"], None, by="page", kind="dataset", number=None)
    number = act(s, "/datasets/rec-a/actions", {"action": "go"})[1]["number"]
    given = ["abc.dl.files.example", "*.dl.files.example"]
    for name in ("job-1", "job-2", "job-3"):
        assert _reserve_on(s, name, given)[1]["ok"]
    assert _reserve_on(s, job_key(number, f"i{number}-e1", "crop", 1), given)[1]["wait"]
    needs = call(s, "GET", "/datasets/rec-a/hosts")[1]["needs"]
    (entry,) = [entry for entry in needs if entry["host"] == "abc.dl.files.example"]
    assert entry["slots"] == {"held": 3, "limit": 3, "waiting": True, "rest": None}


@pytest.mark.parametrize(
    "hosts, records",
    [(["buffer-api.internal.example"], None), (["*.internal.example"], ["rec-a"]), (["10.1.2.3"], None)],
)
def test_approve_refuses_what_is_never_approved_and_writes_nothing(tmp_path, _home, hosts, records):
    s, _ = _sharing(tmp_path)
    with pytest.raises(ValueError, match="never"):
        s._approve(["ok.example.org", *hosts], records, by="page", kind="dataset", number=None)
    assert _approvals(s) == []


def test_a_datasets_hosts_say_what_is_usable_and_how_each_stands(tmp_path, _home):
    s, _ = _sharing(tmp_path)
    worker(s, "PUT", "/datasets/rec-a/hosts", {"hosts": ["cdn.example.net"]})
    ask = {"ask": "data.example.org,zenodo.org"}
    out = call(s, "GET", "/datasets/rec-a/hosts", ask)[1]
    assert (out["hosts"], out["approved"], out["usable"]) == (["cdn.example.net"], [], ["zenodo.org"])
    s._approve(["data.example.org"], ["rec-b"], by="page", kind="dataset", number=None)
    assert call(s, "GET", "/datasets/rec-a/hosts", ask)[1]["usable"] == ["zenodo.org"]
    s._approve(["data.example.org"], ["rec-a"], by="page", kind="dataset", number=None)
    out = call(s, "GET", "/datasets/rec-a/hosts", ask)[1]
    assert (out["approved"], out["usable"]) == (["data.example.org"], ["data.example.org", "zenodo.org"])
    assert [(n["host"], n["why"], n["state"]) for n in out["needs"]] == [
        ("cdn.example.net", ["refused"], "waiting"), ("data.example.org", ["record"], "dataset")]  # fmt: skip
    assert out["needs"][1]["approval"]["record"] == "rec-a" and out["needs"][0]["approval"] is None
    assert call(s, "GET", "/datasets/rec-nowhere/hosts")[1] == {
        "hosts": [],
        "approved": [],
        "usable": [],
        "needs": None,
    }
    s.hosts.base_policy.write_text("not = = toml")
    out = call(s, "GET", "/datasets/rec-a/hosts", ask)[1]
    assert (out["hosts"], out["usable"], out["needs"]) == (["cdn.example.net"], None, None)


def test_ask_drops_junk_and_refuses_more_than_64_names(tmp_path, _home):
    s, _ = _sharing(tmp_path)
    s._approve(["ok.org"], ["rec-a"], by="page", kind="dataset", number=None)
    out = call(s, "GET", "/datasets/rec-a/hosts", {"ask": "NOT A HOST,a.org:443,OK.org"})[1]
    assert out["usable"] == ["ok.org"]
    names = ",".join(f"h{index}.example.org" for index in range(65))
    assert call(s, "GET", "/datasets/rec-a/hosts", {"ask": names})[0] == 422


def test_a_refusal_report_says_what_is_new_and_usable(tmp_path, _home):
    s, _ = _sharing(tmp_path)
    s._approve(["data.example.org"], ["rec-a"], by="page", kind="dataset", number=None)
    report = {"hosts": ["data.example.org", "zenodo.org", "cdn.example.net"], "round": "i3-e7"}
    assert worker(s, "PUT", "/datasets/rec-a/hosts", report)[1] == {
        "hosts": ["cdn.example.net", "data.example.org", "zenodo.org"],
        "new": ["cdn.example.net", "data.example.org", "zenodo.org"],
        "usable": ["data.example.org", "zenodo.org"],  # its own approval and the base policy's
    }
    again = worker(s, "PUT", "/datasets/rec-b/hosts", {"hosts": ["data.example.org"]})[1]
    assert (again["new"], again["usable"]) == (["data.example.org"], [])  # approved for another dataset alone
    assert worker(s, "PUT", "/datasets/rec-a/hosts", {"hosts": ["zenodo.org"]})[1]["new"] == []
    s.hosts.base_policy.write_text("not = = toml")
    assert worker(s, "PUT", "/datasets/rec-a/hosts", {"hosts": ["x.example.net"]})[1]["usable"] is None


def test_a_failed_generation_leaves_no_row(tmp_path, _home):
    s, gateway = _sharing(tmp_path)
    withdrawn = {"host": "data.example.org", "record": "rec-a", "state": "withdrawn", "at": "t0", "by": "page",
                 "kind": "dataset", "number": 1, "round": ""}  # fmt: skip
    s.ledger.put_host_approvals([withdrawn])
    s.hosts.policy_dir.chmod(0o500)
    try:
        status, out, _ = act(s, "/datasets/rec-a/actions", {"action": "go", "approve_hosts": ["data.example.org"]})
    finally:
        s.hosts.policy_dir.chmod(0o700)
    assert status == 503 and out["error"]
    assert _approvals(s) == [withdrawn] and gateway.sent == []


def _old_approvals(s, *lines):
    path = s.hosts.policy_dir / "approved-hosts.jsonl"
    path.write_text("".join(f"{line}\n" for line in lines))
    return path


def test_the_upgrade_runs_once_and_keeps_the_old_file(tmp_path, _home):
    s, _ = _sharing(tmp_path)
    number = s.ledger.create_subject("dataset", "rec-a")["number"]
    line = {"host": "data.example.org", "at": "t1", "by": "kr", "kind": "dataset", "number": number}
    path = _old_approvals(s, json.dumps(line))
    s.ledger.put_kv("dataset_hosts", {"rec-a": [RAW_GITHUB]})
    api_module.prepare_hosts(s.ledger, s.hosts, s)
    assert _pairs(s) == [("data.example.org", "rec-a"), (RAW_GITHUB, "rec-a")]  # rec-b was not run, nor asked
    assert s.ledger.kv(IMPORTED_KEY)["rows"] == 2
    assert path.read_text() == json.dumps(line) + "\n"
    assert s.ledger.kv("dataset_hosts") == {"rec-a": [RAW_GITHUB]}
    assert {"data.example.org", RAW_GITHUB} <= set(allowed_patterns(s.hosts.policy_dir))
    s.ledger.put_host_approvals([], drop=[(RAW_GITHUB, "rec-a")])
    api_module.prepare_hosts(s.ledger, s.hosts, s)
    assert _pairs(s) == [("data.example.org", "rec-a")]
    assert RAW_GITHUB not in allowed_patterns(s.hosts.policy_dir)


def _catalog(s, ref, urls):
    """Sync a catalog `ref` whose records name these URLs (record id -> URL)."""
    records = [
        {"path": f"{record}.yaml", "record": {"id": record, "data": {"download_url": url}, **SHAPE}}
        for record, url in urls.items()
    ]
    assert worker(s, "PUT", f"/records/{ref}", {"records": records})[0] == 200


def _given_before(s, record, lines):
    """The hosts the approvals file gave the dataset's jobs before the upgrade: those of its record's URLs and those
    its jobs were refused that a line's host or pattern matched (raw GitHub went by `dataset_hosts` alone)."""
    old = [line["host"] for line in lines if line["host"] != RAW_GITHUB]
    old += [domain for host in old if (domain := pattern_domain(host))]  # the policy held a pattern's domain too
    catalog = s._catalog_record(record)
    named = list(s.hosts.for_records({record: catalog})) if catalog else []
    refused = (s.ledger.kv("refused_hosts") or {}).get(record, [])
    return sorted(host for host in {*named, *refused} if host in old or any(covered(host, line) for line in old))


@pytest.mark.parametrize(
    "case", ["pattern-over-a-name", "name-under-a-pattern", "domain-of-a-pattern", "older-catalog", "registry-row"]
)
def test_every_dataset_run_before_keeps_the_hosts_the_old_approvals_gave_it(tmp_path, _home, case):
    """Spec host-ledger §8: every job that got a host before the upgrade gets it after. The upgrade runs once, and
    a host it drops could only be given back by a person's clicks, dataset by dataset."""
    s, _ = _starting(tmp_path)
    s.ledger.create_subject("dataset", "rec-a")  # where every line was approved
    _catalog(s, "c" * 40, {"rec-old": "https://old.example.org/f.zip"})
    _catalog(s, "d" * 40, {"rec-a": "https://data.example.org/a.zip", "rec-c": "https://c.example.org/c.zip",
                           "rec-reg": "https://reg.example.org/r.zip"})  # fmt: skip
    line = {"at": "t1", "by": "kr", "kind": "dataset", "number": 1}
    if case == "pattern-over-a-name":  # approved as a pattern; rec-c was refused a name under it
        lines, record, refused = [{**line, "host": "*.dl.example.org"}], "rec-c", ["x.dl.example.org"]
    elif case == "name-under-a-pattern":  # approved as a name; rec-c's needs fold it into a pattern
        lines, record = [{**line, "host": "y.dl.example.org"}], "rec-c"
        refused = ["y.dl.example.org", "*.dl.example.org"]
    elif case == "domain-of-a-pattern":  # approved as a pattern; rec-c was refused its bare domain alone
        lines, record, refused = [{**line, "host": "*.dl.example.org"}], "rec-c", ["dl.example.org"]
    elif case == "older-catalog":  # rec-old's record is in an older catalog alone
        lines, record, refused = [{**line, "host": "old.example.org"}], "rec-old", []
    else:  # rec-reg has a registry row and no subject
        lines, record, refused = [{**line, "host": "reg.example.org"}], "rec-reg", []
    if case == "registry-row":
        s.ledger.put_dataset("rec-reg", {"state": "prepared", "folder": "rec-reg"})
    else:
        s.ledger.create_subject("dataset", record)
    s.ledger.put_kv("refused_hosts", {record: refused} if refused else {})
    _old_approvals(s, *(json.dumps(one) for one in lines))
    given = _given_before(s, record, lines)
    assert given, "the case gives the dataset a host"
    api_module.prepare_hosts(s.ledger, s.hosts, s)
    usable = call(s, "GET", f"/datasets/{record}/hosts", {"ask": ",".join(given)})[1]["usable"]
    assert not missing_hosts(given, usable), (given, usable)
    assert all(row["record"] for row in _approvals(s))  # never a row for all datasets
    if case == "pattern-over-a-name":
        assert _pairs(s) == [("x.dl.example.org", "rec-c")]  # the name its jobs got, not the whole family
    if case == "name-under-a-pattern":
        assert _pairs(s) == [("y.dl.example.org", "rec-c")]  # the name, not the pattern nobody approved
    if case == "domain-of-a-pattern":
        assert _pairs(s) == [("dl.example.org", "rec-c")]  # the domain, not the family


def test_the_upgrade_writes_no_row_for_a_package_host_and_a_row_always_has_a_date(tmp_path, _home):
    """A package host is open to every dataset through the base scope; a row for it would only add noise."""
    s, _ = _starting(tmp_path)
    s.hosts = dataclasses.replace(s.hosts, network=NetworkCfg(package_hosts=["pypi.org"]))
    number = s.ledger.create_subject("dataset", "rec-a")["number"]
    lines = [{"host": host, "at": None, "by": None, "kind": "dataset", "number": number}
             for host in ("pypi.org", "data.example.org")]  # fmt: skip
    _old_approvals(s, *(json.dumps(line) for line in lines))
    api_module.prepare_hosts(s.ledger, s.hosts, s)
    assert [(row["host"], row["at"], row["by"]) for row in _approvals(s)] == [("data.example.org", "", "")]
    assert "pypi.org" in call(s, "GET", "/datasets/rec-a/hosts", {"ask": "pypi.org"})[1]["usable"]


def test_a_broken_approvals_line_stops_the_upgrade(tmp_path, _home):
    s, _ = _sharing(tmp_path)
    _old_approvals(s, json.dumps({"host": "data.example.org"}), "{")
    with pytest.raises(SystemExit, match=r"approved-hosts\.jsonl line 2"):
        api_module.prepare_hosts(s.ledger, s.hosts, s)
    assert s.ledger.kv(IMPORTED_KEY) is None and _approvals(s) == []


def test_the_upgrade_reads_no_approvals_file_from_a_policy_dir_a_job_can_write(tmp_path, _home):
    s, _ = _sharing(tmp_path)
    _old_approvals(s, json.dumps({"host": "data.example.org", "kind": "dataset", "number": 1}))
    s.ledger.create_subject("dataset", "rec-a")
    check = dataclasses.replace(s.hosts, writable=(s.hosts.policy_dir.parent,))
    with pytest.raises(SystemExit, match="read-write"):
        api_module.prepare_hosts(s.ledger, check, s)
    assert s.ledger.kv(IMPORTED_KEY) is None and _approvals(s) == []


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


def test_put_transfers_takes_the_token_and_only_rows(tmp_path):
    s = BufferService(Ledger(tmp_path / "l.sqlite"), token="secret")
    body = json.dumps({"service": "buffers", "rows": [ROW]}).encode()
    assert s.handle("PUT", "/transfers/r1/stage-1", {}, body, {})[0] == 401
    ok = {"Authorization": "Bearer secret"}
    assert s.handle("PUT", "/transfers/r1/stage-1", {}, body, ok)[:2] == (200, {"job": "r1/stage-1", "rows": 1})
    bad_row = json.dumps({"service": "buffers", "rows": [ROW, {**ROW, "bytes": -1}]}).encode()
    assert s.handle("PUT", "/transfers/r1/stage-2", {}, bad_row, ok)[0] == 422
    huge = json.dumps({"service": "buffers", "rows": [{**ROW, "connection_seconds": 10**400}]}).encode()
    assert s.handle("PUT", "/transfers/r1/stage-3", {}, huge, ok)[0] == 422
    assert s.handle("PUT", "/transfers/r1/../x", {}, body, ok)[0] == 422
    assert [row["job"] for row in s.ledger.transfers(0, 200)] == ["r1/stage-1"]


def test_host_routes_read_the_transfers(tmp_path, monkeypatch):
    from tests.test_buffers_throughput import ROWS, row

    now = 102 * 60 + 30
    monkeypatch.setattr("mia_buffers.api.time.time", lambda: now)
    s = BufferService(Ledger(tmp_path / "l.sqlite"), token="secret")
    for job in ("j1", "j2"):
        s.ledger.put_transfers(job, "buffers", [r for r in ROWS if r["job"] == job])
    s.ledger.put_transfers("j3", "buffers", [row(102, "j3", 60, 100, {"200": 1}, host="b.org")])
    hosts = s.handle("GET", "/hosts", {}, b"", {})[1]
    assert hosts == {"days": 7.0, "base_read": False, "hosts": []}  # a host that only carried something is not listed
    out = s.handle("GET", "/hosts/A.org", {}, b"", {})[1]
    assert out["host"] == "a.org" and [lv["level"] for lv in out["levels"]] == [0, 3, 4]
    minutes = s.handle("GET", "/hosts/a.org/minutes", {}, b"", {})[1]["minutes"]
    assert len(minutes) == 3 and minutes[0]["jobs"] == 2
    none = s.handle("GET", "/hosts/none.org", {}, b"", {})[1]
    assert (none["host"], none["days"], none["levels"], none["approval"]["scope"]) == ("none.org", 7.0, [], None)
    for bad in ({"days": "x"}, {"days": "0"}, {"days": "367"}):
        assert s.handle("GET", "/hosts", bad, b"", {})[0] == 422
    assert s.handle("GET", "/hosts/a.org/minutes", {"from": "0", "to": str(8 * 86400)}, b"", {})[0] == 422
    assert s.handle("GET", "/hosts", {"days": "nan"}, b"", {})[0] == 422
    for bad in ({"from": "nan"}, {"to": "inf"}, {"from": "200", "to": "100"}):
        assert s.handle("GET", "/hosts/a.org/minutes", bad, b"", {})[0] == 422
    one = {"from": str(101 * 60), "to": str(101 * 60 + 59)}
    only = s.handle("GET", "/hosts/a.org/minutes", one, b"", {})[1]["minutes"]
    assert [minute["minute"] for minute in only] == [101]


def _hosts_action(s, payload):
    return act(s, "/hosts/actions", payload)


def test_a_host_is_approved_for_a_dataset_without_starting_anything(tmp_path, _home):
    s, gateway = _sharing(tmp_path)
    subject = s.ledger.create_subject("dataset", "rec-a")
    status, out, _ = _hosts_action(s, {"action": "approve", "hosts": ["data.example.org"], "records": ["rec-a"]})
    assert status == 200 and [(r["host"], r["record"]) for r in out["approved"]] == [("data.example.org", "rec-a")]
    (row,) = _approvals(s)
    assert (row["state"], row["by"], row["kind"], row["number"]) == ("approved", "page", "dataset", subject["number"])
    assert _bodies(s, "dataset", subject["number"]) == [
        "**Hosts approved:** `data.example.org` for this dataset by `page`"
    ]
    assert s.ledger.actions("dataset", subject["number"]) == [] and gateway.sent == []


def test_any_host_can_be_approved_for_all_datasets(tmp_path, _home):
    s, _ = _sharing(tmp_path)
    hosts = ["nobody-needs.example.org", "*.fam.example.org"]
    status, out, _ = _hosts_action(s, {"action": "approve", "hosts": hosts, "all": True})
    assert status == 200 and sorted(r["host"] for r in out["approved"]) == sorted(hosts)
    assert [r["record"] for r in _approvals(s)] == ["", ""]
    usable = call(s, "GET", "/datasets/rec-a/hosts", {"ask": "x.fam.example.org"})[1]["usable"]
    assert usable == ["*.fam.example.org"]


def test_a_system_approval_is_told_on_the_datasets_that_waited_for_it(tmp_path, _home):
    s, _ = _sharing(tmp_path)
    waiting = s.ledger.create_subject("dataset", "rec-a")
    other = s.ledger.create_subject("dataset", "rec-g")
    assert _hosts_action(s, {"action": "approve", "hosts": ["data.example.org"], "all": True})[0] == 200
    assert _bodies(s, "dataset", waiting["number"]) == [
        "**Hosts approved:** `data.example.org` for all datasets by `page`"
    ]
    assert _bodies(s, "dataset", other["number"]) == []


def test_a_datasets_approval_is_widened_and_survives_the_system_withdrawal(tmp_path, _home):
    s, _ = _sharing(tmp_path)
    host = "data.example.org"
    assert _hosts_action(s, {"action": "approve", "hosts": [host], "records": ["rec-a"]})[0] == 200
    assert _hosts_action(s, {"action": "approve", "hosts": [host], "all": True})[0] == 200
    status, out, _ = _hosts_action(s, {"action": "withdraw", "hosts": [host], "all": True})
    assert status == 200 and [(r["host"], r["record"]) for r in out["withdrawn"]] == [(host, "")]
    states = {row["record"]: row["state"] for row in _approvals(s)}
    assert states == {"": "withdrawn", "rec-a": "approved"}
    assert host in allowed_patterns(s.hosts.policy_dir)
    assert host in call(s, "GET", "/datasets/rec-a/hosts", {"ask": host})[1]["usable"]
    assert host not in call(s, "GET", "/datasets/rec-b/hosts", {"ask": host})[1]["usable"]


@pytest.mark.parametrize(
    ("hosts", "scope"),
    [
        (["10.0.0.1"], {"all": True}),
        (["buffer-api.internal.example"], {"all": True}),
        (["internal.example"], {"all": True}),  # a parent of the own host: a job given it reaches buffer-api
        (["other.example.org"], {"records": ["rec-a"]}),
    ],
)
def test_what_is_never_approved_is_refused(tmp_path, _home, hosts, scope):
    s, _ = _sharing(tmp_path)
    assert _hosts_action(s, {"action": "approve", "hosts": hosts, **scope})[0] == 422
    assert _approvals(s) == []


def test_the_gateways_host_is_refused_with_the_reason_and_stays_in_the_policy(tmp_path, _home):
    s, _ = _sharing(tmp_path)
    s.hosts = dataclasses.replace(s.hosts, gateway="gateway.example.org")
    refused = _hosts_action(s, {"action": "approve", "hosts": ["gateway.example.org"], "all": True})
    assert refused[0] == 422 and "is the model gateway's host" in json.dumps(refused[1])
    assert _hosts_action(s, {"action": "approve", "hosts": ["api.anthropic.com"], "records": ["rec-a"]})[0] == 422
    assert _approvals(s) == []
    assert _hosts_action(s, {"action": "approve", "hosts": ["data.example.org"], "all": True})[0] == 200
    assert allowed_patterns(s.hosts.policy_dir)[-2:] == ["data.example.org", "gateway.example.org"]


@pytest.mark.parametrize("host", ["Zenodo.ORG", "a.org.", "a.org:443"])
def test_a_host_written_differently_is_refused(tmp_path, _home, host):
    s, _ = _sharing(tmp_path)
    assert _hosts_action(s, {"action": "approve", "hosts": [host], "all": True})[0] == 422
    assert s.ledger.host_approvals() == []


@pytest.mark.parametrize(
    "payload",
    [
        {"action": "approve", "hosts": [], "all": True},
        {"action": "approve", "hosts": ["a.example.org"], "records": ["rec-a"], "all": True},
        {"action": "approve", "hosts": ["a.example.org"]},
        {"action": "approve", "hosts": ["a.example.org"], "records": []},
        {"action": "approve", "hosts": [f"h{n}.example.org" for n in range(21)], "all": True},
        {"action": "withdraw", "hosts": ["a.example.org"]},
        {"action": "withdraw", "hosts": ["a.example.org"], "records": [""]},  # an empty id is no second `all`
        {"action": "approve", "hosts": ["a.example.org"], "all": True, "actor": "x"},
    ],
)
def test_a_malformed_hosts_action_is_refused(tmp_path, _home, payload):
    s, _ = _sharing(tmp_path)
    assert _hosts_action(s, payload)[0] == 422
    assert s.ledger.host_approvals() == []


def test_a_withdrawal_keeps_who_and_when_and_can_be_approved_again(tmp_path, _home):
    s, _ = _sharing(tmp_path)
    subject = s.ledger.create_subject("dataset", "rec-a")
    host = "data.example.org"
    approve_a = {"action": "approve", "hosts": [host], "records": ["rec-a"]}
    assert _hosts_action(s, approve_a)[0] == 200
    status, out, _ = _hosts_action(s, {"action": "withdraw", "hosts": [host], "records": ["rec-a"]})
    assert status == 200 and [(r["host"], r["record"]) for r in out["withdrawn"]] == [(host, "rec-a")]
    (row,) = _approvals(s)
    assert (row["state"], row["by"]) == ("withdrawn", "page") and row["at"]
    assert host not in allowed_patterns(s.hosts.policy_dir)
    assert _bodies(s, "dataset", subject["number"])[-1] == f"**Hosts withdrawn:** `{host}` by `page`"
    assert _hosts_action(s, approve_a)[1]["approved"] != []
    assert [row["state"] for row in _approvals(s)] == ["approved"]
    assert _hosts_action(s, {"action": "withdraw", "hosts": ["zenodo.org"], "all": True})[1] == {"withdrawn": []}


def test_a_withdrawal_that_cannot_write_the_policy_puts_the_rows_back(tmp_path, _home, monkeypatch):
    s, _ = _sharing(tmp_path)
    assert _hosts_action(s, {"action": "approve", "hosts": ["data.example.org"], "all": True})[0] == 200

    def failing(*args, **kwargs):
        raise api_module.PolicyError("no room")

    monkeypatch.setattr(api_module, "generate_policy", failing)
    out = _hosts_action(s, {"action": "withdraw", "hosts": ["data.example.org"], "all": True})
    assert out[0] == 503 and [row["state"] for row in _approvals(s)] == ["approved"]


def test_approving_what_is_approved_changes_nothing(tmp_path, _home):
    s, _ = _sharing(tmp_path)
    subject = s.ledger.create_subject("dataset", "rec-a")
    payload = {"action": "approve", "hosts": ["data.example.org"], "records": ["rec-a"]}
    assert _hosts_action(s, payload)[0] == 200
    assert _hosts_action(s, payload)[:2] == (200, {"approved": []})
    assert len(_bodies(s, "dataset", subject["number"])) == 1


# --- network.auto_approve: buffer-api approves the hosts a dataset needs, for that dataset ---


def _auto_rows(s, record):
    return {row["host"]: row for row in _approvals(s) if row["record"] == record and row["by"] == "auto"}


def _refuse(s, record, hosts, round_id=""):
    return worker(s, "PUT", f"/datasets/{record}/hosts", {"hosts": hosts, "round": round_id})


def test_a_redirect_target_is_approved_for_its_dataset_at_the_refusal(tmp_path, _home):
    """Run of 2026-12-07: datasets on hosts never read before stopped `blocked` at a redirect to a host no record
    names, and each waited for a person to approve it."""
    s, _ = _starting(tmp_path, auto=True)
    number = s.ledger.create_subject("dataset", "rec-a")["number"]
    status, out, _ = _refuse(s, "rec-a", ["store7.example.net"], "i1-e1")
    assert status == 200 and out["usable"] == ["store7.example.net"]
    row = _auto_rows(s, "rec-a")["store7.example.net"]
    assert (row["record"], row["round"], row["state"]) == ("rec-a", "i1-e1", "approved")
    assert call(s, "GET", "/datasets/rec-b/hosts", {"ask": "store7.example.net"})[1]["usable"] == []
    (entry,) = [e for e in s.ledger.timeline("dataset", number) if "Hosts approved" in e["body"]]
    assert entry["body"] == (
        "**Hosts approved:** `data.example.org`, `store7.example.net` for this dataset, automatically"
    )
    assert entry["round"] == "i1-e1"


def test_a_stop_on_a_host_that_is_never_approved_is_not_read_as_approved(tmp_path, _home):
    """A refusal report keeps a parent of the deployment's own host; it waits for nobody, since nobody may approve
    it, and it is not approved either: the repair agent must not resume the stop as if it were."""
    s, _ = _starting(tmp_path)
    number = s.ledger.create_subject("dataset", "rec-b")["number"]
    host = "internal.example"
    _refuse(s, "rec-b", [host])
    stop = {"stage": "blocked", "body": "blocked on a host", "marker": "<!-- m -->", "round": "i1-e1"}
    assert worker(s, "POST", f"/timeline/dataset/{number}", {**stop, "data": {"host_stop": [host]}})[0] == 200
    view = call(s, "GET", "/subjects/dataset/rec-b")[1]
    assert host not in view["hosts_approved"]
    evidence = {"subject": view, "entries": s.ledger.timeline("dataset", number), "actions": [], "earlier": []}
    found = sighting(evidence, RepairCfg(), time.time() + 3600)
    assert found is not None and found["rule"] != APPROVED_SINCE


def test_a_parent_of_the_deployments_own_host_is_never_approved_automatically(tmp_path, _home):
    """A job that reports a parent domain of buffer-api's host would reach buffer-api's token-less action routes
    once it is approved: csub opens every name under an approved one."""
    s, _ = _starting(tmp_path, auto=True)
    s.ledger.create_subject("dataset", "rec-a")
    status, out, _ = _refuse(s, "rec-a", ["internal.example"], "i1-e1")
    assert status == 200 and out["usable"] == []
    assert "internal.example" not in {row["host"] for row in _approvals(s)}
    assert "internal.example" not in allowed_patterns(s.hosts.policy_dir)


def _left_to_a_person(s, case):
    """Set up the case on rec-b and return the host that must still wait."""
    if case == "pattern":
        _refuse(s, "rec-b", [UC1, PATTERN])  # a name and the pattern over it, in one report
        return PATTERN
    if case in ("withdrawn-here", "withdrawn-for-all"):
        record = "rec-b" if case == "withdrawn-here" else ""
        row = {"host": "w.example.net", "record": record, "state": "withdrawn", "at": "t", "by": "page"}
        s.ledger.put_host_approvals([{**row, "kind": None, "number": None, "round": ""}])
        _refuse(s, "rec-b", ["w.example.net"])
        return "w.example.net"
    first = [f"h{index}.example.net" for index in range(1, 6)]
    assert _refuse(s, "rec-b", first)[1]["usable"] == first
    _refuse(s, "rec-b", ["h6.example.net"])
    return "h6.example.net"


def test_a_refused_github_host_is_approved_automatically_as_any_other_host_is(tmp_path, _home):
    """2026-12-20: fourteen stopped datasets waited for a person to approve `raw.githubusercontent.com`, and
    sixteen were refused `github.com`, which nobody could approve."""
    s, _ = _starting(tmp_path, auto=True)
    s.ledger.create_subject("dataset", "rec-b")
    assert _refuse(s, "rec-b", [RAW_GITHUB, "github.com"])[1]["usable"] == ["github.com", RAW_GITHUB]
    assert {RAW_GITHUB, "github.com"} <= set(_auto_rows(s, "rec-b"))
    assert call(s, "GET", "/subjects/dataset/rec-b")[1]["hosts"] == []
    assert call(s, "GET", "/datasets/rec-a/hosts", {"ask": f"github.com,{RAW_GITHUB}"})[1]["usable"] == []


@pytest.mark.parametrize("case", ["pattern", "withdrawn-here", "withdrawn-for-all", "sixth"])
def test_what_is_left_to_a_person_waits(tmp_path, _home, case):
    s, _ = _starting(tmp_path, auto=True)
    s.ledger.create_subject("dataset", "rec-b")
    host = _left_to_a_person(s, case)
    assert host not in _auto_rows(s, "rec-b")
    assert host not in call(s, "GET", "/datasets/rec-b/hosts", {"ask": host})[1]["usable"]
    assert host in call(s, "GET", "/subjects/dataset/rec-b")[1]["hosts"]
    if case == "pattern":
        assert UC1 not in _auto_rows(s, "rec-b")  # the name under the pattern waits with it
        assert UC1 not in call(s, "GET", "/datasets/rec-b/hosts")[1]["usable"]


@pytest.mark.parametrize("record", ["rec-b", ""], ids=["withdrawn-here", "withdrawn-for-all"])
def test_a_parent_of_a_withdrawn_host_waits_for_a_person(tmp_path, _home, record):
    """csub lets a job given a name reach every name under it: approving `example.net` automatically would open
    `evil.example.net` again after a person withdrew it."""
    s, _ = _starting(tmp_path, auto=True)
    s.ledger.create_subject("dataset", "rec-b")
    row = {"host": "evil.example.net", "record": record, "state": "withdrawn", "at": "t", "by": "page"}
    s.ledger.put_host_approvals([{**row, "kind": None, "number": None, "round": ""}])
    assert _refuse(s, "rec-b", ["example.net"])[1]["usable"] == []
    assert "example.net" not in _auto_rows(s, "rec-b")
    assert "example.net" in call(s, "GET", "/subjects/dataset/rec-b")[1]["hosts"]


def test_a_withdrawal_frees_no_place_among_the_five(tmp_path, _home):
    """A withdrawn row of the dataset for a host its record does not name keeps its place: a person's withdrawal
    never makes room for another automatic approval."""
    s, _ = _starting(tmp_path, auto=True)
    first = [f"h{index}.example.net" for index in range(1, 6)]
    assert _refuse(s, "rec-b", first)[1]["usable"] == first
    assert _hosts_action(s, {"action": "withdraw", "hosts": ["h1.example.net"], "records": ["rec-b"]})[0] == 200
    assert _refuse(s, "rec-b", ["h6.example.net"])[1]["usable"] == []
    assert "h6.example.net" not in _auto_rows(s, "rec-b")


def test_an_automatic_approval_leaves_a_row_withdrawn_after_it_was_chosen(tmp_path, _home):
    """A person's withdrawal that lands between automatic approval's choice and its write stands."""
    s, _ = _starting(tmp_path, auto=True)
    row = {"host": "w.example.net", "record": "rec-b", "state": "withdrawn", "at": "t", "by": "page"}
    s.ledger.put_host_approvals([{**row, "kind": None, "number": None, "round": ""}])
    assert s._approve_pairs([("w.example.net", "rec-b")], by="auto", kind="dataset", number=None) == []
    assert [r["state"] for r in _approvals(s)] == ["withdrawn"]


def test_a_start_over_three_datasets_approves_their_hosts_with_one_policy(tmp_path, _home, monkeypatch):
    s, gateway = _starting(tmp_path, auto=True)
    records = {f"rec-{index}": f"https://h{index}.example.net/f.zip" for index in (1, 2, 3)}
    _catalog(s, "e" * 40, records)
    catalog = {"repo": "o/catalog", "ref": "e" * 40}
    spec = yaml.safe_dump({"schema_version": 1, "kind": "preparation", "catalog": catalog, "records": list(records)})
    numbers = {record: s.ledger.create_subject("dataset", record)["number"] for record in records}
    prep = s.ledger.create_subject("prep", None, data={"spec": spec})["number"]
    generated = []
    real = api_module.generate_policy
    monkeypatch.setattr(
        api_module, "generate_policy", lambda *args, **kwargs: (generated.append(1), real(*args, **kwargs))
    )
    assert act(s, f"/prep/{prep}/actions", {"action": "go"})[0] == 202 and len(gateway.sent) == 1
    assert len(generated) == 1
    assert _pairs(s) == [(f"h{index}.example.net", f"rec-{index}") for index in (1, 2, 3)]
    for index, (record, number) in enumerate(numbers.items(), 1):
        row = _auto_rows(s, record)[f"h{index}.example.net"]
        assert (row["kind"], row["number"]) == ("dataset", number)
        assert f"**Hosts approved:** `h{index}.example.net` for this dataset, automatically" in _bodies(
            s, "dataset", number
        )


def test_a_records_own_hosts_do_not_count_towards_the_five(tmp_path, _home):
    s, _ = _starting(tmp_path, auto=True)
    assert _refuse(s, "rec-a", ["h1.example.net"])[1]["usable"] == ["h1.example.net"]
    assert "data.example.org" in _auto_rows(s, "rec-a")  # the record's host, approved beside it
    more = [f"h{index}.example.net" for index in range(2, 6)]
    assert _refuse(s, "rec-a", more)[1]["usable"] == more
    assert _refuse(s, "rec-a", ["h6.example.net"])[1]["usable"] == []
    assert len(_auto_rows(s, "rec-a")) == 6


@pytest.mark.parametrize(
    "body, headers, stage",
    [
        ({"action": "go"}, None, None),
        ({"action": "go", "actor": "prep:9", "root": "o/buffers#9"}, AUTH, None),
        ({"action": "resume", "actor": "repair"}, AUTH, "blocked"),
    ],
    ids=["page-go", "request-go", "repair-resume"],
)
def test_a_start_approves_the_datasets_hosts_whoever_sends_it(tmp_path, _home, body, headers, stage):
    s, gateway = _starting(tmp_path, auto=True)
    number = s.ledger.create_subject("dataset", "rec-a")["number"]
    if stage:
        worker(s, "POST", f"/timeline/dataset/{number}", {"stage": stage})
    assert _missing(s, {"records": ["rec-a"]})[:2] == (200, {"hosts": []})  # what the start approves is not asked
    assert _approvals(s) == []
    assert act(s, "/datasets/rec-a/actions", body, headers)[0] == 202
    row = _auto_rows(s, "rec-a")["data.example.org"]
    assert (row["kind"], row["number"]) == ("dataset", number) and len(gateway.sent) == 1
    assert "**Hosts approved:** `data.example.org` for this dataset, automatically" in _bodies(s, "dataset", number)


def test_nothing_is_approved_with_the_setting_off(tmp_path, _home):
    s, gateway = _starting(tmp_path)
    assert _refuse(s, "rec-a", ["store7.example.net"], "i1-e1")[1]["usable"] == []
    assert act(s, "/datasets/rec-a/actions", {"action": "go"})[0] == 202 and len(gateway.sent) == 1
    assert _approvals(s) == []
    hosts = _missing(s, {"records": ["rec-a"]})[1]["hosts"]
    assert [row["host"] for row in hosts] == ["data.example.org", "store7.example.net"]


def test_a_refusal_for_a_dataset_without_a_catalog_record_approves_nothing(tmp_path, _home):
    s, _ = _starting(tmp_path, auto=True)
    status, out, _ = _refuse(s, "rec-z", ["x.example.net"])
    assert status == 200 and out["hosts"] == ["x.example.net"] and out["usable"] == []
    assert _approvals(s) == []


def test_an_automatic_approval_that_cannot_write_the_policy_fails_nothing(tmp_path, _home, monkeypatch):
    s, gateway = _starting(tmp_path, auto=True)

    def failing(*args, **kwargs):
        raise api_module.PolicyError("no room")

    monkeypatch.setattr(api_module, "generate_policy", failing)
    status, out, _ = _refuse(s, "rec-a", ["store7.example.net"])
    assert status == 200 and out["hosts"] == ["store7.example.net"] and out["usable"] == []
    assert act(s, "/datasets/rec-a/actions", {"action": "go"})[0] == 202 and len(gateway.sent) == 1
    assert _approvals(s) == []


# --- GET /hosts and GET /hosts/<host>: the hosts of the Hosts page, how each is approved and what it carried ---


def _carried(s, host, bytes_moved, answers):
    """One job's transfer row for the host in the minute before this one."""
    minute = int(time.time() // 60) - 1
    s.ledger.put_transfers(f"j-{host}", "buffers", [{**ROW, "host": host, "minute": minute, "bytes": bytes_moved,
                                                      "answers": answers}])  # fmt: skip


def test_the_hosts_list_says_how_each_host_is_approved_and_what_it_carried(tmp_path, _home):
    s, _ = _sharing(tmp_path)
    s.ledger.create_subject("dataset", "rec-g")  # run: it waits for g.example.org and raw GitHub
    _carried(s, "zenodo.org", 6000, {"200": 3})
    _carried(s, "a.fam.example.org", 100, {"200": 1})
    _carried(s, "b.fam.example.org", 50, {"503": 1})
    for payload in (
        {"action": "approve", "hosts": ["sys.example.org", "*.fam.example.org", "gone.example.org"], "all": True},
        {"action": "approve", "hosts": ["data.example.org"], "records": ["rec-a", "rec-b"]},
        {"action": "withdraw", "hosts": ["gone.example.org"], "all": True},
    ):
        assert _hosts_action(s, payload)[0] == 200
    status, out, _ = call(s, "GET", "/hosts", {"days": "7"})
    assert status == 200 and (out["days"], out["base_read"]) == (7.0, True) and "auto_approve" not in out
    hosts = {entry["host"]: entry for entry in out["hosts"]}

    def shape(host):
        entry = hosts[host]
        return entry["scope"], entry["rows"], entry["datasets"], entry["summary"] is None

    assert shape("zenodo.org") == ("base", 0, 0, False) and hosts["zenodo.org"]["summary"]["bytes"] == 6000
    assert shape("sys.example.org") == ("system", 0, 0, True)
    assert hosts["sys.example.org"]["approval"]["record"] == ""
    assert shape("data.example.org") == ("datasets", 2, 2, True) and hosts["data.example.org"]["by"] == ["page"]
    assert hosts["data.example.org"]["approval"] is None
    assert shape("g.example.org") == ("waiting", 0, 1, True)
    assert (hosts["g.example.org"]["waiting"], hosts["g.example.org"]["why"]) == (["rec-g"], ["record"])
    assert shape(RAW_GITHUB) == ("waiting", 0, 1, True)
    assert shape("gone.example.org") == (None, 0, 0, True)
    assert [(row["record"], row["state"]) for row in hosts["gone.example.org"]["withdrawn"]] == [("", "withdrawn")]
    # a pattern adds up the hosts under its domain, and none of those is listed itself
    pattern = hosts["*.fam.example.org"]
    assert (pattern["scope"], pattern["summary"]["bytes"], pattern["summary"]["answers"]) == (
        "system", 150, {"200": 1, "503": 1})  # fmt: skip
    assert "a.fam.example.org" not in hosts


def test_every_summary_of_a_host_says_how_reliable_it_is(tmp_path, _home):
    """Spec stage-retries §5.6: the Hosts list, a host's page (in total and for each day), a dataset's Hosts card
    and the dialog of a start carry one figure, over the last seven days; a pattern's is over the hosts under it."""
    s, _ = _sharing(tmp_path)
    s.ledger.create_subject("dataset", "rec-g")
    _carried(s, "zenodo.org", 6000, {"200": 30, "429": 60, "503": 10})
    _carried(s, "a.fam.example.org", 100, {"200": 10})
    _carried(s, "b.fam.example.org", 50, {"dropped": 10})
    _carried(s, "g.example.org", 1, {"200": 19})
    assert _hosts_action(s, {"action": "approve", "hosts": ["*.fam.example.org"], "all": True})[0] == 200
    hosts = {entry["host"]: entry for entry in call(s, "GET", "/hosts")[1]["hosts"]}
    assert hosts["zenodo.org"]["summary"]["reliability"] == {"attempts": 100, "unanswered": 10, "percent": 90}
    assert hosts["*.fam.example.org"]["summary"]["reliability"]["percent"] == 50
    page = call(s, "GET", "/hosts/zenodo.org")[1]
    assert page["reliability"]["percent"] == 90 and [day["percent"] for day in page["daily"]] == [90]
    needs = {entry["host"]: entry for entry in call(s, "GET", "/datasets/rec-g/hosts")[1]["needs"]}
    assert needs["g.example.org"]["reliability"] == {"attempts": 19, "unanswered": 0, "percent": None}
    asked = {entry["host"]: entry for entry in _missing(s, {"records": ["rec-g"]})[1]["hosts"]}
    assert asked["g.example.org"]["reliability"]["attempts"] == 19


def test_the_hosts_of_a_pool_are_listed_least_reliable_first(tmp_path, _home, monkeypatch):
    """Spec stage-retries §5.7: where a buffer is defined and where its plan waits for the approve, each host of
    the pool with its datasets, their share of the sampling weight and its reliability."""
    s = _checking(tmp_path)
    _carried(s, "zenodo.org", 1, {"200": 99, "503": 1})
    _carried(s, "data.example.org", 1, {"200": 10, "timeout": 30})
    number = s.ledger.create_subject("buffer", "spec-x", data={"spec": SPEC_TEXT})["number"]
    assert act(s, "/hosts/pool", {"spec": "spec-x"})[0] == 409
    s.ledger.append_entry("buffer", number, body="plan", marker="m1", round_id="i7-e1", stage="plan-review")
    plan = tmp_path / "rounds" / "i7-e1" / "plan.json"
    plan.parent.mkdir(parents=True)
    rows = [{"id": name, "admitted": True, "fit": {"ok": True}, "weight": weight}
            for name, weight in (("rec-a", 0.25), ("rec-b", 0.75))]  # fmt: skip
    plan.write_text(json.dumps({"rows": rows}))
    status, out, _ = act(s, "/hosts/pool", {"spec": "spec-x"})
    assert status == 200 and [
        (e["host"], e["datasets"], e["share"], e["reliability"]["percent"]) for e in out["hosts"]
    ] == [
        ("data.example.org", 1, 0.25, 25),
        ("zenodo.org", 1, 0.75, 99),
    ]
    assert act(s, "/hosts/pool", {})[0] == 422 and act(s, "/hosts/pool", {"spec": "other"})[0] == 404
    assert act(s, "/hosts/pool", {"definition": "not: a spec"})[0] == 422
    # a definition's pool is the one `POST /plan` plans for its text
    monkeypatch.setattr(
        s, "_plan", lambda *, query, body: (200, {"rows": [*rows, {"id": "rec-c", "admitted": False}]}, {})
    )
    assert act(s, "/hosts/pool", {"definition": "the text"})[1] == out


def test_a_host_is_checked_against_the_rows_that_can_approve_it(tmp_path, _home, monkeypatch):
    """Spec page-responsiveness §5.5: a row approves a host for all datasets or for its own, so a check about a
    dataset is given those rows and no other dataset's, and a check about all datasets the rows for all."""
    s, _ = _sharing(tmp_path)
    for record in ("rec-a", "rec-b", "rec-g"):
        s.ledger.create_subject("dataset", record)
    for payload in (
        {"action": "approve", "hosts": ["sys.example.org"], "all": True},
        {"action": "approve", "hosts": ["data.example.org"], "records": ["rec-a", "rec-b"]},
    ):
        assert _hosts_action(s, payload)[0] == 200
    assert _refuse(s, "rec-g", ["data.example.org"])[0] == 200  # rec-g waits for a host two others hold a row for
    given = []
    check = HostCheck.approved_as

    def watched(host, record, rows, base):
        given.append((record, {row["record"] for row in rows}))
        return check(host, record, rows, base)

    monkeypatch.setattr(HostCheck, "approved_as", staticmethod(watched))
    listed = {entry["host"]: entry for entry in call(s, "GET", "/hosts")[1]["hosts"]}
    assert listed["data.example.org"]["waiting"] == ["rec-g"] and listed["g.example.org"]["waiting"] == ["rec-g"]
    page = call(s, "GET", "/hosts/data.example.org")[1]
    assert {row["record"]: row["state"] for row in page["datasets"]} == {
        "rec-a": "dataset",
        "rec-b": "dataset",
        "rec-g": "waiting",
    }
    assert {record for record, _ in given} == {"", "rec-a", "rec-b", "rec-g"}
    assert all(records <= {"", record} for record, records in given), given


def test_the_hosts_a_catalog_needs_are_read_once_per_catalog_and_refusals(tmp_path, _home, monkeypatch):
    """Which hosts each record of a catalog needs changes only with the catalog and with what jobs were refused:
    the Hosts routes read the catalog's records again only then."""
    s, _ = _sharing(tmp_path)
    s.ledger.create_subject("dataset", "rec-g")
    reads = []
    records = s.ledger.records
    monkeypatch.setattr(s.ledger, "records", lambda ref: reads.append(ref) or records(ref))

    def waiting():
        return {entry["host"] for entry in call(s, "GET", "/hosts")[1]["hosts"] if entry["waiting"]}

    assert waiting() == waiting() == {"g.example.org", RAW_GITHUB} and len(reads) == 1
    assert call(s, "GET", "/hosts/g.example.org")[0] == 200 and len(reads) == 1
    assert _refuse(s, "rec-g", ["late.example.org"])[0] == 200  # a job of rec-g is refused one more host
    assert waiting() == {"g.example.org", "late.example.org", RAW_GITHUB} and len(reads) == 2


def test_the_hosts_list_answers_when_the_base_policy_cannot_be_read(tmp_path, _home):
    """Nothing is said to wait when the base policy cannot be read: a host it allows is never `not approved`."""
    s, _ = _sharing(tmp_path)
    s.ledger.create_subject("dataset", "rec-a")
    assert _refuse(s, "rec-a", ["zenodo.org"])[0] == 200  # a base host the run dataset needs
    assert _hosts_action(s, {"action": "approve", "hosts": ["sys.example.org"], "all": True})[0] == 200
    s.hosts.base_policy.unlink()
    status, out, _ = call(s, "GET", "/hosts")
    assert status == 200 and out["base_read"] is False
    scopes = {entry["host"]: entry["scope"] for entry in out["hosts"]}
    assert scopes["sys.example.org"] == "system" and "waiting" not in scopes.values()
    assert all(entry["waiting"] == [] for entry in out["hosts"])
    status, page, _ = call(s, "GET", "/hosts/sys.example.org")
    assert status == 200 and page["base_read"] is False
    page = call(s, "GET", "/hosts/zenodo.org")[1]
    assert page["approval"]["waiting"] == [] and page["datasets"] == [
        {"record": "rec-a", "why": ["refused"], "state": None, "status": "not started"}
    ]


def test_a_hosts_page_lists_the_datasets_that_need_it(tmp_path, _home):
    s, _ = _sharing(tmp_path)
    s.ledger.create_subject("dataset", "rec-b")
    host = "data.example.org"
    assert _hosts_action(s, {"action": "approve", "hosts": [host], "records": ["rec-a"]})[0] == 200
    assert _refuse(s, "rec-a", [host])[0] == 200
    gone = {"host": host, "record": "rec-z", "state": "withdrawn", "at": "t", "by": "page", "kind": None,
            "number": None, "round": ""}  # fmt: skip
    s.ledger.put_host_approvals([gone])  # a dataset that holds a row and needs the host no more
    _carried(s, host, 500, {"206": 2})
    status, out, _ = call(s, "GET", f"/hosts/{host}")
    assert status == 200 and out["host"] == host and [level["level"] for level in out["levels"]] == [0]
    assert (out["approval"]["scope"], out["approval"]["rows"], out["approval"]["waiting"]) == ("datasets", 1, ["rec-b"])
    assert "summary" not in out["approval"] and out["base_read"] is True
    assert out["datasets"] == [
        {"record": "rec-a", "why": ["record", "refused"], "state": "dataset", "status": None},
        {"record": "rec-b", "why": ["record"], "state": "waiting", "status": "not started"},
        {"record": "rec-z", "why": [], "state": "waiting", "status": None},
    ]


def test_meta_says_whether_hosts_are_approved_automatically(tmp_path):
    from mia_buffers.api import page_meta

    assert call(svc(tmp_path), "GET", "/meta")[1]["auto_approve"] is False
    assert page_meta(make_cfg(tmp_path))["auto_approve"] is False
    assert page_meta(make_cfg(tmp_path, network={"auto_approve": True}))["auto_approve"] is True


# -- crops with a size, cuts and the draw by dimensionality

DEEP_CFG = {**CFG, "size": {"z": 32}, "tensorizer": "muvit-nd", "tensorizer_params": {"axes": "zyx"}}
CUT = {"axis": "z", "ranges": {"train": [0, 384], "val": [384, 512]}}  # of a volume 512 planes deep


def deep_candidate(first: int, y: int = 0, x: int = 0) -> dict:
    """A crop of 32 planes at the levels 1, 2, 4 as the harness places it: the coarsest level covers the 128
    planes from `first` and the 1024 by 1024 pixels from (y, x), and each finer level lies in its middle."""
    starts = {
        str(f): [(first + 16 * (4 - f)) // f, (y + 128 * (4 - f)) // f, (x + 128 * (4 - f)) // f] for f in (1, 2, 4)
    }
    centre = [first + 64.0, (y + 512) * 10.0, (x + 512) * 10.0]
    return {"plane": {}, "size": {"z": 32}, "centre_nm": centre, "levels": [1, 2, 4], "patch": 256, "starts": starts}


def plane_candidate(plane: int, y: int = 0, x: int = 0) -> dict:
    """A plane crop at the levels 1, 2, 4 on one plane of a stack."""
    starts = {str(f): [(y + 128 * (4 - f)) // f, (x + 128 * (4 - f)) // f] for f in (1, 2, 4)}
    centre = [(y + 512) * 10.0, (x + 512) * 10.0]
    return {"plane": {"z": plane}, "centre_nm": centre, "levels": [1, 2, 4], "patch": 256, "starts": starts}


def deep_body(vid="deep", samples=None, **changed):
    samples = samples or {"train": [deep_candidate(0), deep_candidate(256, 1024)], "val": [deep_candidate(384)]}
    placed = {"split_planes": {"train": [], "val": []}, "cut": CUT, "size": {"z": 32}, "dims": "3D"}
    return {**body(vid, planes=512), **placed, "samples": samples, **changed}


def plane_body(vid="flat", samples=None, **changed):
    samples = samples or {"train": [plane_candidate(0), plane_candidate(3)], "val": [plane_candidate(4)]}
    cut = {"axis": "z", "ranges": {"train": [0, 4], "val": [4, 5]}}
    placed = {"split_planes": {"train": [], "val": []}, "cut": cut, "dims": "2D"}
    return {**body(vid), **placed, "samples": samples, **changed}


def deep_service(tmp_path):
    s = svc(tmp_path)
    assert call(s, "PUT", "/buffers/b", payload=DEEP_CFG)[0] == 200
    approve(s)
    return s


def put(s, payload, vid="v"):
    status, out, _ = call(s, "PUT", f"/buffers/b/volumes/{vid}", payload=payload)
    return status, (out or {}).get("error", "")


def test_a_buffer_with_a_size_takes_deep_volumes_and_planes(tmp_path):
    s = deep_service(tmp_path)
    assert put(s, deep_body()) == (200, "")
    assert put(s, plane_body(), "flat") == (200, "")  # a plane record of the same buffer: one voxel along z
    config = call(s, "GET", "/buffers/b/status")[1]["config"]
    assert config["size"] == {"z": 32} and config["tensorizer_params"] == {"axes": "zyx"}


def test_a_volume_whose_candidates_are_not_its_rules_size_is_refused(tmp_path):
    s = deep_service(tmp_path)
    two_sizes = {"train": [deep_candidate(0), plane_candidate(3)], "val": [deep_candidate(384)]}
    assert put(s, deep_body(samples=two_sizes)) == (
        422,
        "train candidate 1: size {} where the volume's rule has {'z': 32}",
    )
    # a row planned 32 planes deep whose candidates are planes, also where the buffer holds planes of other records
    planes = {"train": [plane_candidate(0)], "val": [plane_candidate(400)]}
    assert put(s, deep_body(samples=planes))[1].startswith("train candidate 0: size {} where the volume's rule has")
    assert put(s, deep_body(size={"z": 16})) == (422, "size z 16 is not the buffer's (32)")
    sixteen = {**deep_candidate(0), "size": {"z": 16}}
    assert put(s, plane_body(samples={"train": [sixteen]}))[0] == 422  # a plane volume with a deep candidate
    flat = svc(tmp_path / "flat")
    call(flat, "PUT", "/buffers/b", payload=CFG)
    assert put(flat, deep_body()) == (422, "size z 32 is not the buffer's (1)")  # a size the buffer does not have


def test_a_candidate_of_another_patch_than_the_buffers_is_refused(tmp_path):
    """A reader takes a crop's edge from the candidate's `patch`: one larger than the buffer's, which the ranges
    are checked by, would be read into the next split's range."""
    s = deep_service(tmp_path)
    wide = {**plane_candidate(4), "patch": 512}
    assert put(s, plane_body(samples={"val": [wide]})) == (422, "val candidate 0: patch 512 where the buffer's is 256")
    assert put(s, deep_body(samples={"train": [{**deep_candidate(0), "patch": 128}]}))[0] == 422


def test_a_level_outside_the_volume_or_its_splits_range_is_refused(tmp_path):
    s = deep_service(tmp_path)
    assert (
        put(s, deep_body(samples={"train": [deep_candidate(448)]}))
        == (
            422,
            "train candidate 0: z 496..528 is outside the volume (512)",  # level 1 of a footprint that ends past the last plane
        )
    )
    assert put(s, deep_body(samples={"train": [deep_candidate(320)]})) == (
        422,
        "train candidate 0: z 368..400 is outside the split's range 0..384",  # its last planes are val's
    )
    finer = deep_candidate(384)
    finer["starts"]["1"][0] = 300  # the coarsest level is in val's range, level 1 reads train's planes
    assert put(s, deep_body(samples={"val": [finer]})) == (
        422,
        "val candidate 0: z 300..332 is outside the split's range 384..512",
    )
    wide = deep_candidate(0, y=1536)  # 1024 pixels from row 1536 of 2048
    assert (
        put(s, deep_body(samples={"train": [wide]}))[1]
        == "train candidate 0: y 1920..2176 is outside the volume (2048)"
    )
    assert put(s, plane_body(samples={"train": [plane_candidate(4)]}))[1] == (
        "train candidate 0: z 4..5 is outside the split's range 0..4"
    )
    short = deep_candidate(0)
    del short["starts"]["2"]
    assert (
        put(s, deep_body(samples={"train": [short]}))[1] == "train candidate 0: starts name other levels than [1, 2, 4]"
    )


SERIES_CFG = {**CFG, "size": {"t": 8, "z": 32}, "tensorizer": "muvit-nd", "tensorizer_params": {"axes": "tzyx"}}
FRAMES = 40  # of a series cut along t


def frames_candidate(frame: int, frames: int = 8) -> dict:
    """A crop of `frames` frames by 32 planes as the harness writes it: the frames it starts at are the same at
    every level, and its centre is in space alone."""
    deep = deep_candidate(0)
    starts = {level: [frame, *start] for level, start in deep["starts"].items()}
    return {**deep, "size": {"t": frames, "z": 32}, "starts": starts}


def series_body(samples: dict, **changed) -> dict:
    """A volume of 40 frames of 512 planes whose first 32 frames are train's."""
    flat = body("series", planes=512)
    levels = [
        {
            **level,
            "shape": [FRAMES, *level["shape"]],
            "scale_nm": {"t": 1.0, **level["scale_nm"]},
            "translation_nm": {"t": 0.0, **level["translation_nm"]},
        }
        for level in flat["levels"]
    ]
    cut = {"axis": "t", "ranges": {"train": [0, 32], "val": [32, 40]}}
    placed = {"split_planes": {"train": [], "val": []}, "cut": cut, "size": {"t": 8, "z": 32}, "dims": "3D+t"}
    shaped = {"axes": "tczyx", "shape": [FRAMES, *flat["shape"]], "levels": levels}
    return {**flat, **shaped, **placed, "samples": samples, **changed}


def test_a_candidate_that_reads_a_frame_outside_its_splits_range_is_refused(tmp_path):
    s = svc(tmp_path)
    assert call(s, "PUT", "/buffers/b", payload=SERIES_CFG)[0] == 200
    approve(s)
    assert put(
        s, series_body({"train": [frames_candidate(0), frames_candidate(24)], "val": [frames_candidate(32)]})
    ) == (
        200,
        "",
    )
    assert put(s, series_body({"train": [frames_candidate(28)]})) == (
        422,
        "train candidate 0: t 28..36 is outside the split's range 0..32",  # its last frames are val's
    )
    assert put(s, series_body({"val": [frames_candidate(36)]})) == (
        422,
        "val candidate 0: t 36..44 is outside the volume (40)",
    )
    other = frames_candidate(32)
    other["starts"]["2"][0] = 16  # a level that holds other frames than the crop's: train's
    assert put(s, series_body({"val": [other]}))[1] == "val candidate 0: t 16..24 is outside the split's range 32..40"
    # a crop of one frame from a series: its frame is in `plane`, where a plane crop's plane is
    single = svc(tmp_path / "single")
    assert call(single, "PUT", "/buffers/b", payload=DEEP_CFG)[0] == 200
    approve(single)
    one = {"size": {"z": 32}}
    assert put(single, series_body({"train": [{**deep_candidate(0), "plane": {"t": 31}}]}, **one)) == (200, "")
    assert put(single, series_body({"train": [{**deep_candidate(0), "plane": {"t": 32}}]}, **one)) == (
        422,
        "train candidate 0: t 32..33 is outside the split's range 0..32",
    )


def test_a_buffer_with_a_size_takes_no_volume_without_a_cut_or_candidates(tmp_path):
    s = deep_service(tmp_path)
    reason = "a buffer with a size takes only volumes with a cut and candidates"
    assert put(s, body()) == (422, reason)  # dealt planes, a uniform plane and centre: no size
    assert put(s, {**deep_body(), "samples": {}}) == (422, reason)
    assert put(s, {**body(), "samples": {"train": [plane_candidate(0)]}}) == (422, reason)  # candidates nobody cut


def test_a_consumer_draws_the_dimensionalities_it_names(tmp_path):
    s = deep_service(tmp_path)
    assert put(s, deep_body(), "deep") == (200, "") and put(s, plane_body(), "flat") == (200, "")
    cid = call(s, "POST", "/buffers/b/consumers", payload=CONSUMER)[1]["consumer_id"]

    def drawn(dims=None):
        query = {"n": "40", "consumer": cid, **({"dims": dims} if dims else {})}
        return {d["volume"] for d in call(s, "GET", "/buffers/b/next", query)[1]["descriptors"]}

    assert drawn("3D") == {"deep"} and drawn("2D") == {"flat"} and drawn() == drawn("2D,3D") == {"deep", "flat"}
    status, out, _ = call(s, "GET", "/buffers/b/next", {"n": "1", "consumer": cid, "dims": "4D"})
    assert status == 422 and "a dimensionality is one of" in out["error"]
    assert call(s, "GET", "/buffers/b/next", {"n": "1", "consumer": cid, "dims": "2D+t"})[0] == 204  # none of it


def test_a_frozen_list_keeps_its_order_for_one_dimensionality(tmp_path):
    s = deep_service(tmp_path)
    deep = {"train": [deep_candidate(0)], "val": [deep_candidate(384, 256 * i) for i in range(3)]}
    flat = {"train": [plane_candidate(0)], "val": [plane_candidate(4, 256 * i) for i in range(3)]}
    assert put(s, deep_body(samples=deep), "deep") == (200, "") and put(s, plane_body(samples=flat), "flat") == (
        200,
        "",
    )
    cid = call(s, "POST", "/buffers/b/consumers", payload={**CONSUMER, "split": "val"})[1]["consumer_id"]
    only = call(s, "GET", "/buffers/b/split/val", {"from": "0", "n": "4", "consumer": cid, "dims": "3D"})[1]
    whole = call(s, "GET", "/buffers/b/split/val", {"from": "0", "n": "4", "consumer": cid})[1]
    assert whole["size"] == 4 and len(whole["descriptors"]) == 4  # the list of 4, of both dimensionalities
    of_deep = [row for row in whole["descriptors"] if row["volume"] == "deep"]
    assert only["descriptors"] == of_deep and only["size"] == len(of_deep) > 0
    tail = call(s, "GET", "/buffers/b/split/val", {"from": "1", "n": "4", "consumer": cid, "dims": "3D"})
    assert tail[0] == (200 if len(of_deep) > 1 else 416)
    past = {"from": str(len(of_deep)), "n": "1", "consumer": cid, "dims": "3D"}
    assert call(s, "GET", "/buffers/b/split/val", past)[0] == 416
    assert call(s, "GET", "/buffers/b/split/val", {"from": "0", "n": "1", "consumer": cid, "dims": "3D+t"})[0] == 204


# --- a round's waiting list and its turn (spec buffer-round-history §5.3, §5.4) -----------------

TURNS = "/budgets/o%2Fbuffers%237"


def _listed(s, jobs, generation=1, **how):
    """Write the waiting list `round-1` of the one root; the answer."""
    return worker(s, "POST", f"{TURNS}/turns", {"name": "round-1", "generation": generation, "joined": jobs, **how})[1]


def _waiting_job(name, weight, hosts=("Files.Example.org",)):
    return {"reservation": name, "hosts": list(hosts), "weight": weight, "record": f"r/{name}"}


def _turn_of(s, generation=1, **how):
    answer = worker(s, "POST", f"{TURNS}/turn", {"name": "round-1", "generation": generation, **how})[1]
    return answer, {name: job["state"] for name, job in answer["jobs"].items()}


def test_the_turn_routes_give_a_waiting_lists_jobs_their_reservations_within_a_hosts_limit(tmp_path):
    """Spec buffer-round-history §5.3: a round's wait is an activity that asks. A host holds
    `network.host_slots.start` (3) jobs."""
    s = BufferService(Ledger(tmp_path / "l.sqlite"), token="t")
    jobs = [_waiting_job(f"job-{n}", float(n)) for n in range(5)]
    for route, body in (
        ("turns", {"name": "round-1", "generation": 1}),
        ("turn", {"name": "round-1", "generation": 1}),
    ):
        assert call(s, "POST", f"{TURNS}/{route}", payload=body)[0] == 401
    assert _listed(s, jobs) == {"stale": False, "generation": 1, "released": [], "hosts": []}
    answer, states = _turn_of(s)
    assert [name for name, state in states.items() if state == "open"] == ["job-4", "job-3", "job-2"]
    assert states["job-1"] == states["job-0"] == "waiting" and answer["jobs"]["job-0"]["host"] == "files.example.org"
    assert s.ledger.slots_held() == {"files.example.org": 3}  # a host is one slot however it is written
    assert s.ledger.budget("o/buffers#7")["open"]["job-4"]["record"] == "r/job-4"
    asked = {"reservation_id": "job-4"}
    assert call(s, "POST", f"{TURNS}/reservation", payload=asked)[0] == 401
    assert worker(s, "POST", f"{TURNS}/reservation", asked)[1] == {"state": "open", "hosts": ["files.example.org"]}
    assert worker(s, "POST", f"{TURNS}/started", {"name": "round-1", "reservation_id": "job-4"})[0] == 200
    assert worker(s, "POST", f"{TURNS}/release", {"reservation_id": "job-3"})[1] == {"hosts": ["files.example.org"]}
    assert worker(s, "POST", f"{TURNS}/reservation", {"reservation_id": "job-3"})[1] == {
        "state": "unknown",
        "hosts": [],
    }
    assert _listed(s, [], generation=2, left=["job-3"])["generation"] == 2
    assert _turn_of(s, generation=1)[0] == {
        "stale": True,
        "jobs": {},
        "hosts": [],
        "rests": {},
    }  # the run that handed over
    # job-4 was started and is the list's no longer; it still holds its slot
    assert _turn_of(s, generation=2)[1] == {"job-2": "open", "job-1": "open", "job-0": "waiting"}


def test_a_turn_waits_while_the_share_is_short_of_room(tmp_path, monkeypatch):
    s = BufferService(Ledger(tmp_path / "l.sqlite"), token="t")
    monkeypatch.setattr(s, "_short", lambda kind="": "the share has 1 GB free")
    _listed(s, [_waiting_job("job-a", 1.0)])
    answer, states = _turn_of(s)
    assert states == {"job-a": "waiting"} and answer["jobs"]["job-a"]["reason"] == "the share has 1 GB free"
    assert s.ledger.slots_held() == {}


def test_a_wait_for_a_turn_names_no_round_and_what_it_gives_up_wakes_the_round_that_comes_next(tmp_path):
    """Spec buffer-round-history §5.3: a round that asks every 30 seconds is never told. A dataset round that
    waits on the same host is, when the list releases a reservation or is closed."""
    gateway = Gateway()
    s = BufferService(Ledger(tmp_path / "l.sqlite"), token="t", dispatcher=gateway)
    _listed(s, [_waiting_job(f"job-{n}", float(n)) for n in range(4)])
    assert list(_turn_of(s)[1].values()) == ["open", "open", "open", "waiting"]
    assert _settle(s, "job-3")[0] == 200 and gateway.woken == []  # the list's own job comes next: nobody is told
    assert _turn_of(s)[1]["job-0"] == "open"
    assert _waits_on(s, "o/data#8", "crop-b", "data/8")["wait"]
    assert worker(s, "POST", f"{TURNS}/release", {"reservation_id": "job-0"})[0] == 200
    assert gateway.woken == [([("buf-ns", "data/8")], "slot_freed")]
    assert _listed(s, [], generation=2, closed=True)["released"] == ["job-1", "job-2"]
    assert len(gateway.woken) == 2 and s.ledger.slots_held() == {}
