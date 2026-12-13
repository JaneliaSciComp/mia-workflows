"""BufferClient and the local-mode BufferDataset against a real buffer-api in a thread; tensorize is faked."""

import pickle
import threading
from pathlib import Path

import httpx
import pytest

from mia_buffers import client as client_module
from mia_buffers.api import BufferService, make_server
from mia_buffers.client import BufferClient, BufferDataset, BufferEmpty, BufferNotApproved
from mia_buffers.ledger import Ledger
from tests.test_buffers_api import CFG, DEEP_CFG, body, deep_body, plane_body

SNAP = Path("/snap")


def fake_tensorize(pyramid_dir, descriptor, snapshot, name, params):
    import array

    assert snapshot == SNAP and name == "muvit-2d" and params["channels"] == {"op": "channel", "index": 0}
    assert params["normalize"] == "percentile" and params["scope"] == "volume"
    assert params["stats"] == {"lo": [0], "hi": [9]}
    patch, levels = descriptor["patch"], len(descriptor["levels"])
    return {
        "img": _Arr((levels, 1, patch, patch)),
        "bbox": _Arr((levels, 2, 2)),
        "label/gt": _Arr((levels, patch, patch)),
        "pixel_size": _Arr((levels, 2)),
        "meta": {"pyramid": str(pyramid_dir), "descriptor": descriptor, "array": array.array("b")},
    }


class _Arr:
    """Stands in for a numpy array: shape and ndim are all the dataset and the sanity check look at."""

    def __init__(self, shape):
        self.shape, self.ndim = shape, len(shape)


@pytest.fixture
def buffer_server(tmp_path, monkeypatch):
    monkeypatch.setattr(client_module, "tensorize", fake_tensorize)
    monkeypatch.setattr(client_module, "torch", None)
    srv = make_server(BufferService(Ledger(tmp_path / "l.sqlite")), "127.0.0.1", 0)
    threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True).start()
    base = f"http://127.0.0.1:{srv.server_address[1]}"
    cfg = {**CFG, "tensorizer_params": {"normalize": "percentile", "scope": "volume"}}
    assert httpx.put(f"{base}/buffers/b", json=cfg).status_code == 200
    assert httpx.post(f"{base}/buffers/b/events", json={"kind": "serving"}).status_code == 200  # may serve
    volume = {**body(), "normalize": {"lo": [0], "hi": [9]}}
    assert httpx.put(f"{base}/buffers/b/volumes/a", json=volume).status_code == 200
    yield base
    srv.shutdown()


def consumers(base):
    return httpx.get(f"{base}/buffers/b/status").json()["consumers"]


def test_client_names_the_reason_a_buffer_refuses_consumers(buffer_server, tmp_path):
    """A 409 carries the service's reason (not approved, needs a human, no approved event): the client raises an
    error that repeats it, not a bare HTTP error, since each reason has a different remedy."""
    ledger = Ledger(tmp_path / "l.sqlite")
    ledger.add_event("b", "staged", issue=None, event_id=None, detail="")
    c = BufferClient(buffer_server, "b")
    with pytest.raises(BufferNotApproved, match=r"buffer b refused consumers \(409 buffer not approved\)"):
        c.register("train")
    with pytest.raises(BufferNotApproved, match="buffer not approved"):
        c.next("nobody", 1)
    ledger.add_event("b", "stopped", issue=None, event_id=None, detail="degraded")
    with pytest.raises(BufferNotApproved, match=r"buffer b refused consumers \(409 buffer stopped\)"):
        c.register("train")


def test_client_calls(buffer_server):
    c = BufferClient(buffer_server, "b")
    assert c.status()["volumes"] == 1
    cid = c.register("train")
    assert len(c.next(cid, 3)) == 3
    descriptors, size = c.split(cid, "val", 0, 2)
    assert size == 4 and len(descriptors) == 2
    with pytest.raises(BufferEmpty, match="split test"):
        c.split(cid, "test", 0, 1)
    with pytest.raises(httpx.HTTPStatusError):
        c.next("nope", 1)


def test_train_dataset_streams_and_val_is_frozen(buffer_server):
    train = BufferDataset(buffer_server, "b", "train", n_samples=10, tensorizers=SNAP, prefetch=4)
    assert len(train) == 10 and train.levels == (1, 2, 4) and train.n_channels == 1 and train.ndim == 2
    s = train[0]
    assert s["img"].shape == (3, 1, 256, 256) and s["bbox"].shape == (3, 2, 2)
    assert s["meta"]["descriptor"]["plane"]["z"] in range(4) and s["meta"]["descriptor"]["path"] == "/staged/a/v0.zarr"
    seqs = [train[i]["meta"]["descriptor"]["seq"] for i in range(10)]
    assert len(set(seqs)) == 10 and "array" not in s["meta"]  # a stream of distinct draws; meta is JSON-safe
    with pytest.raises(IndexError):  # so a plain `for` over the dataset (no sampler) ends at its length
        train[10]
    assert sum(1 for _ in train) == 10
    val = BufferDataset(buffer_server, "b", "val", tensorizers=SNAP, prefetch=2)
    assert len(val) == 4
    first = [val[i]["meta"]["descriptor"]["seq"] for i in range(4)]
    assert first == [0, 1, 2, 3] and first == [val[i]["meta"]["descriptor"]["seq"] for i in range(4)]
    assert all(val[i]["meta"]["descriptor"]["plane"]["z"] == 4 for i in range(4))
    assert [c["split"] for c in consumers(buffer_server)] == ["train", "val"]
    with pytest.raises(IndexError):
        val[4]


def test_two_consumers_share_one_ledger(buffer_server):
    one = BufferDataset(buffer_server, "b", "train", n_samples=20, tensorizers=SNAP, prefetch=8)
    two = BufferDataset(buffer_server, "b", "train", n_samples=20, tensorizers=SNAP, prefetch=8)
    seen = {d[i]["meta"]["descriptor"]["seq"] for d in (one, two) for i in range(20)}
    assert len(seen) == 40  # every draw distinct across the two consumers
    status = httpx.get(f"{buffer_server}/buffers/b/status").json()
    assert status["draws"]["a"] >= 40 and len(status["consumers"]) == 2


def test_empty_split_and_unreachable_server(buffer_server):
    with pytest.raises(RuntimeError, match="buffer b has nothing servable for split test"):
        BufferDataset(buffer_server, "b", "test", tensorizers=SNAP)
    with pytest.raises(httpx.ConnectError, match="127.0.0.1:9"):
        BufferDataset("http://127.0.0.1:9", "b", "train", n_samples=1, tensorizers=SNAP, timeout=0.5)
    with pytest.raises(ValueError, match="tensorizers"):
        BufferDataset(buffer_server, "b", "train", n_samples=1, tensorizers=None)


def test_worker_reregisters_on_pid_change(buffer_server, monkeypatch):
    ds = BufferDataset(buffer_server, "b", "train", n_samples=5, tensorizers=SNAP, prefetch=2)
    ds[0]
    assert len(consumers(buffer_server)) == 1
    monkeypatch.setattr(client_module.os, "getpid", lambda: 999_999)
    ds[1]
    assert [c["pid"] for c in consumers(buffer_server)][-1] == 999_999 and len(consumers(buffer_server)) == 2


def test_a_spawned_worker_gets_the_dataset_and_its_own_connections(buffer_server, monkeypatch):
    ds = BufferDataset(buffer_server, "b", "train", n_samples=5, tensorizers=SNAP, prefetch=2)
    ds[0]
    copy = pickle.loads(pickle.dumps(ds))  # what a DataLoader with the spawn start method sends each worker
    assert copy.client._pool is None and copy[1]["img"].shape == ds[1]["img"].shape
    parent = ds.client._http
    monkeypatch.setattr(client_module.os, "getpid", lambda: 999_999)  # a forked worker
    assert ds.client._http is not parent


def test_meta_has_no_none_values(buffer_server, monkeypatch):
    def with_nones(pyramid_dir, descriptor, snapshot, name, params):
        out = fake_tensorize(pyramid_dir, descriptor, snapshot, name, params)
        out["meta"] = {**out["meta"], "record": None, "descriptor": {**descriptor, "channels": None}}
        return out

    monkeypatch.setattr(client_module, "tensorize", with_nones)
    meta = BufferDataset(buffer_server, "b", "train", n_samples=1, tensorizers=SNAP)[0]["meta"]

    def has_none(value):
        if isinstance(value, dict):
            return any(v is None or has_none(v) for v in value.values())
        return isinstance(value, list) and any(v is None or has_none(v) for v in value)

    assert "record" not in meta and "channels" not in meta["descriptor"] and not has_none(meta)


def test_collate_stacks_the_shared_keys_and_keeps_meta_as_a_list(monkeypatch):
    """A buffer mixes datasets whose label layers (and meta keys) differ; torch's default_collate needs identical
    dicts, so BufferDataset.collate stacks what every sample has and leaves the rest out."""
    from mia_buffers.client import collate

    monkeypatch.setattr(client_module, "_stack", lambda values: ("stacked", *values))  # torch/numpy stack stand-in
    a = {
        "img": "ia",
        "bbox": "ba",
        "label/nuclei": "na",
        "label/edu": "ea",
        "meta": {"plane": {"z": 1}, "normalize": 1},
    }
    b = {"img": "ib", "bbox": "bb", "label/nuclei": "nb", "meta": {"plane": {"z": 0}}}
    out = collate([a, b])
    assert out == {
        "img": ("stacked", "ia", "ib"),
        "bbox": ("stacked", "ba", "bb"),
        "label/nuclei": ("stacked", "na", "nb"),
        "meta": [a["meta"], b["meta"]],
    }
    assert BufferDataset.collate is collate


def _pinned(buffer_server, commit):
    cfg = {**CFG, "tensorizer_params": {"normalize": "percentile", "scope": "volume"}}
    cfg["recipe"] = {"tensorizer": "muvit-2d", "params": {}, "harness_commit": commit, "env_digest": "d"}
    assert httpx.put(f"{buffer_server}/buffers/b", json=cfg).status_code == 200


def test_dataset_refuses_a_checkout_at_another_commit(buffer_server, monkeypatch):
    _pinned(buffer_server, "a" * 40)
    monkeypatch.setenv("MIA_HARNESS_COMMIT", "b" * 40)
    with pytest.raises(RuntimeError, match="staged with harness aaaaaaaaaaaa, this checkout is bbbbbbbbbbbb"):
        BufferDataset(buffer_server, "b", n_samples=2, tensorizers=SNAP)
    with pytest.warns(RuntimeWarning) as caught:
        dataset = BufferDataset(buffer_server, "b", n_samples=2, tensorizers=SNAP, allow_recipe_mismatch=True)
    assert len(caught) == 1
    assert dataset[0]["meta"]["harness_commit"] == "b" * 40


def test_a_release_reads_with_the_tensorizers_it_came_with(buffer_server, tmp_path, monkeypatch):
    """With no `tensorizers`, the dataset takes those of the installed harness, compares no commit, and names
    a tensorizer that harness does not hold."""
    _pinned(buffer_server, "a" * 40)
    monkeypatch.setenv("MIA_HARNESS_COMMIT", "b" * 40)  # a release is at no commit: nothing is compared
    monkeypatch.delenv(client_module.TENSORIZERS_ENV, raising=False)
    monkeypatch.setattr(client_module, "bundled_tensorizers", lambda: tmp_path)
    with pytest.raises(RuntimeError, match="tensorizer muvit-2d, which the installed mia-harness does not hold"):
        BufferDataset(buffer_server, "b", n_samples=2)
    (tmp_path / "tensorizers" / "muvit-2d").mkdir(parents=True)
    read_from = []
    monkeypatch.setattr(
        client_module,
        "tensorize",
        lambda pyramid, descriptor, snapshot, name, params: (
            read_from.append(snapshot) or fake_tensorize(pyramid, descriptor, SNAP, name, params)
        ),
    )
    assert "harness_commit" not in BufferDataset(buffer_server, "b", n_samples=2)[0]["meta"]
    assert set(read_from) == {tmp_path}


def test_the_package_on_pypi_stands_alone():
    """mia-buffers on PyPI holds the modules `client/pyproject.toml` names and nothing else of this repository:
    each imports only the standard library, what the package depends on and what a consumer may bring."""
    import ast
    import re
    import sys
    import tomllib

    client = Path(__file__).parent.parent / "client"
    project = tomllib.loads((client / "pyproject.toml").read_text())
    depends = {re.split(r"[<>=!~ ]", line)[0].replace("-", "_") for line in project["project"]["dependencies"]}
    allowed = set(sys.stdlib_module_names) | depends | {"numpy", "torch", "muvit"}  # numpy comes with the harness
    sources = project["tool"]["hatch"]["build"]["targets"]["wheel"]["force-include"]
    assert sorted(sources.values()) == ["mia_buffers/__init__.py", "mia_buffers/client.py"]
    for source in sources:
        for node in ast.walk(ast.parse((client / source).read_text())):
            if isinstance(node, ast.ImportFrom):
                assert not node.level, f"{source} has a relative import"
            names = [alias.name for alias in node.names] if isinstance(node, ast.Import) else []
            names += [node.module or ""] if isinstance(node, ast.ImportFrom) else []
            assert {name.split(".")[0] for name in names} <= allowed, f"{source} imports {names}"


def test_dataset_without_a_recipe_is_accepted(buffer_server, monkeypatch):
    monkeypatch.setenv("MIA_HARNESS_COMMIT", "b" * 40)
    assert "harness_commit" not in BufferDataset(buffer_server, "b", n_samples=2, tensorizers=SNAP)[0]["meta"]


def test_not_staged_propagates(buffer_server, monkeypatch):
    """A tensorizer's NotStaged (a LookupError) reaches the training loop; the dataset does not swallow it."""

    class NotStaged(LookupError): ...

    def refuse(*args, **kwargs):
        raise NotStaged("c/0/0/0")

    dataset = BufferDataset(buffer_server, "b", "train", n_samples=1, tensorizers=SNAP, prefetch=1)
    monkeypatch.setattr(client_module, "tensorize", refuse)  # after construction: its sanity check draws sample 0
    with pytest.raises(LookupError, match="c/0/0/0"):
        dataset[0]


def deep_tensorize(pyramid_dir, descriptor, snapshot, name, params):
    """What `muvit-nd` gives on the axes z, y, x: every sample has all three, a plane one voxel along z."""
    assert name == "muvit-nd" and params["axes"] == "zyx"
    patch, levels = descriptor["patch"], len(descriptor["levels"])
    depth = (descriptor.get("size") or {}).get("z", 1)
    return {"img": _Arr((levels, 1, depth, patch, patch)), "bbox": _Arr((levels, 2, 3)), "meta": {}}


@pytest.fixture
def deep_server(tmp_path, monkeypatch):
    monkeypatch.setattr(client_module, "tensorize", deep_tensorize)
    monkeypatch.setattr(client_module, "torch", None)
    srv = make_server(BufferService(Ledger(tmp_path / "l.sqlite")), "127.0.0.1", 0)
    threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True).start()
    base = f"http://127.0.0.1:{srv.server_address[1]}"
    assert httpx.put(f"{base}/buffers/b", json=DEEP_CFG).status_code == 200
    assert httpx.post(f"{base}/buffers/b/events", json={"kind": "serving"}).status_code == 200
    for name, volume in (("deep", deep_body()), ("flat", plane_body())):
        assert httpx.put(f"{base}/buffers/b/volumes/{name}", json=volume).status_code == 200
    yield base
    srv.shutdown()


def test_a_dataset_of_a_buffer_with_three_axes_draws_one_dimensionality(deep_server):
    deep = BufferDataset(deep_server, "b", "train", n_samples=6, tensorizers=SNAP, dims=["3D"])
    flat = BufferDataset(deep_server, "b", "train", n_samples=6, tensorizers=SNAP, dims=["2D"])
    assert deep.ndim == flat.ndim == 3  # the buffer's axes, whatever the dataset draws; the sanity check passed
    assert {deep[i]["img"].shape for i in range(6)} == {(3, 1, 32, 256, 256)}
    assert {flat[i]["img"].shape for i in range(6)} == {(3, 1, 1, 256, 256)}
    val = BufferDataset(deep_server, "b", "val", tensorizers=SNAP, dims=["3D"])
    assert len(val) == 1 and val[0]["meta"] == {} and val[0]["img"].shape == (3, 1, 32, 256, 256)
    with pytest.raises(ValueError, match=r'open one BufferDataset for each \(dims=\["3D"\]\)'):
        BufferDataset.collate([deep[0], flat[0]])
