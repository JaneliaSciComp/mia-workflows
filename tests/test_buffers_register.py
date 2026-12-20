"""`mia-buffers register`: plan rows + stage.json files → buffer-api registrations."""

import json
import threading

import httpx
import pytest

from mia_buffers.api import BufferService, make_server
from mia_buffers.ledger import Ledger
from mia_buffers.register import (
    _cut,
    _planes,
    _split_planes,
    _split_ranges,
    buffer_config,
    check_volume,
    normalize_bounds,
    recipe_for,
    register,
    scales_read,
    shortfall,
    staged_share,
    volume_bodies,
)
from mia_core.registry import RegistryError
from tests.test_buffers_plan import spec, spec_2d, spec_2d_mixed, spec_with  # noqa: F401  (fixtures)


def write_stage_json(staged, *, planes=25, extent=2048, labels=None, channels=3, artifact_id=None):
    """A harness-shaped stage.json in a new directory; with `artifact_id`, the `artifact` block the harness writes."""
    staged.mkdir(parents=True)
    levels = [
        {
            "path": f"s{i}",
            "factor": f,
            "shape": [channels, planes, extent // f, extent // f],
            "scale_nm": {"z": 1.0, "y": 45.0 * f, "x": 45.0 * f},
            "translation_nm": {"z": 0.0, "y": 22.5 * (f - 1), "x": 22.5 * (f - 1)},
        }
        for i, f in enumerate((1, 2, 4))
    ]
    volume = {
        "path": "v0.zarr",
        "axes": "czyx",
        "shape": [channels, planes, extent, extent],
        "dtype": "uint16",
        "access": "plane",
        "voxel_size_nm": {"z": 1.0, "y": 45.0, "x": 45.0},
        "labels": labels or {},
        "levels": levels,
    }
    report: dict = {"ok": True, "volumes": [volume], "errors": [], "verification": {"ok": True}}
    if artifact_id is not None:
        report["artifact"] = {
            "id": artifact_id,
            "levels_key": "p256-l1-2-4",
            "binding_hash": "b" * 64,
            "plan_digest": "p" * 64,
            "harness_commit": "h" * 40,
            "env_digest": "d" * 64,
            "snippets_commit": "s" * 40,
            "record": staged.parent.name,
            "record_commit": "c" * 40,
        }
    (staged / "stage.json").write_text(json.dumps(report))
    return staged


PINNED = {"recipe": {"tensorizer": "muvit-2d"}, "plan_hash": "ph"}  # buffer_config requires both
ROW = {
    "id": "u937",
    "weight": 0.5,
    "channel_recipe": {"op": "mean"},
    "splits": {"train": 20, "val": 3, "test": 2},
    "split": {"policy": "fractions", "fractions": {"train": 0.8, "val": 0.1, "test": 0.1}, "seed": 0},
    "n_items": 25,
    "admitted": True,
    "fit": {"ok": True},
}


RECIPE = {"tensorizer": "muvit-2d", "params": {}, "harness_commit": "a" * 40, "env_digest": "d"}


def test_volume_bodies_split_planes_by_fraction(tmp_path, spec_2d):  # noqa: F811
    staged = write_stage_json(tmp_path / "u937", labels={"nuclei": "labels/nuclei"})
    [(vid, vb)] = volume_bodies(ROW, staged, spec_2d)
    assert vid == "u937/v0.zarr" and vb["path"] == str(staged / "v0.zarr") and vb["weight"] == 0.5
    assert vb["recipe"] == {"op": "mean"} and vb["labels"] == {"nuclei": "labels/nuclei"} and vb["channels_stored"] == 3
    assert {k: len(v) for k, v in vb["split_planes"].items()} == {"train": 20, "val": 3, "test": 2}
    assert sorted(p for ps in vb["split_planes"].values() for p in ps) == list(range(25))
    assert vb["split_planes"]["train"] != list(range(20))  # shuffled, not the first twenty
    assert volume_bodies(ROW, staged, spec_2d) == [(vid, vb)]  # deterministic
    one = write_stage_json(tmp_path / "one", planes=1)
    [(_, single)] = volume_bodies({**ROW, "id": "one"}, one, spec_2d)
    assert sum(len(v) for v in single["split_planes"].values()) == 1


def test_volume_bodies_carry_the_artifact(tmp_path, spec_2d):  # noqa: F811
    staged = write_stage_json(tmp_path / "u937")
    [(_, plain)] = volume_bodies(ROW, staged, spec_2d)
    [(_, keyed)] = volume_bodies(ROW, staged, spec_2d, artifact="0123456789abcdef")
    assert plain["artifact"] == "u937" and keyed["artifact"] == "0123456789abcdef"


def test_volume_bodies_carry_samples(tmp_path, spec_2d):  # noqa: F811
    staged = write_stage_json(tmp_path / "u937")
    report = json.loads((staged / "stage.json").read_text())
    planned = {"plane": {"z": 3}, "centre_nm": [5000.0, 6000.0], "levels": [1, 2, 4], "patch": 256, "starts": {}}
    report["volumes"][0]["samples"] = {"train": [planned]}
    [(_, vb)] = volume_bodies(ROW, staged, spec_2d, report)
    assert vb["samples"] == {"train": [planned]}
    assert volume_bodies(ROW, staged, spec_2d)[0][1]["samples"] == {}  # a 0.5 artifact: none, drawn uniformly


@pytest.mark.parametrize("samples", [None, {}, {"train": [], "val": []}])
def test_sparse_volume_without_samples_is_refused(tmp_path, spec_2d, samples):  # noqa: F811
    staged = write_stage_json(tmp_path / "u937")
    report = json.loads((staged / "stage.json").read_text())
    for level in report["volumes"][0]["levels"]:  # the 0.6 marker: the staged box of each level
        level.update(origin=[0, 0, 0, 0], extent=level["shape"])
    if samples is not None:
        report["volumes"][0]["samples"] = samples
    refused: dict[str, str] = {}
    assert volume_bodies(ROW, staged, spec_2d, report, refused) == []
    assert refused == {"u937/v0.zarr": "0.6 volume without samples"}
    report["volumes"][0]["samples"] = {"train": [], "val": [GOOD_CANDIDATE]}  # one candidate anywhere is enough
    assert [vid for vid, _ in volume_bodies(ROW, staged, spec_2d, report)] == ["u937/v0.zarr"]


GOOD_CANDIDATE = {"plane": {"z": 0}, "centre_nm": [1.0, 2.0], "levels": [1, 2, 4], "patch": 256, "starts": {}}
BAD_SAMPLES = [
    [],
    {"train": {}},
    {"train": [1]},
    {"train": ["x"]},
    *({"train": [{k: v for k, v in GOOD_CANDIDATE.items() if k != key}]} for key in GOOD_CANDIDATE),  # a key missing
    {"train": [{**GOOD_CANDIDATE, "centre_nm": [1.0]}]},
    {"train": [{**GOOD_CANDIDATE, "centre_nm": [1.0, float("nan")]}]},
    {"train": [{**GOOD_CANDIDATE, "patch": "256"}]},
]


@pytest.mark.parametrize("samples", BAD_SAMPLES)
def test_malformed_samples_are_refused(tmp_path, spec_2d, samples):  # noqa: F811
    staged = write_stage_json(tmp_path / "u937")
    report = json.loads((staged / "stage.json").read_text())
    report["volumes"][0]["samples"] = samples
    assert check_volume(report["volumes"][0]) == "samples is not {split: [descriptor]}"
    refused: dict[str, str] = {}
    assert volume_bodies(ROW, staged, spec_2d, report, refused) == []
    assert refused == {"u937/v0.zarr": "samples is not {split: [descriptor]}"}


def test_a_candidate_of_several_frames_has_a_centre_in_space_alone(tmp_path):
    """Along t a crop has a start and no centre (the harness's `select_samples`): the frames are in `starts`."""
    staged = write_stage_json(tmp_path / "u937")
    report = json.loads((staged / "stage.json").read_text())
    frames = {**GOOD_CANDIDATE, "plane": {}, "size": {"t": 8}, "starts": {"1": [17, 0, 0]}}
    deep = {**frames, "size": {"t": 8, "z": 32}, "centre_nm": [1.0, 2.0, 3.0], "starts": {"1": [17, 0, 0, 0]}}
    single = {**GOOD_CANDIDATE, "plane": {"t": 17, "z": 3}}  # one frame of a series: its frame beside its plane
    for candidate in (frames, deep, single):
        report["volumes"][0]["samples"] = {"train": [candidate]}
        assert check_volume(report["volumes"][0]) is None
    for centre in ([1.0, 2.0, 3.0], [1.0, 2.0, 3.0, 4.0]):  # one per axis of `starts`
        report["volumes"][0]["samples"] = {"train": [{**frames, "centre_nm": centre}]}
        assert check_volume(report["volumes"][0]) == "samples is not {split: [descriptor]}"
    report["volumes"][0]["samples"] = {"train": [{**deep, "centre_nm": [1.0, 2.0, 3.0, 4.0]}]}
    assert check_volume(report["volumes"][0]) == "samples is not {split: [descriptor]}"


def test_split_planes_golden():
    """The planes a volume staged under the staging version 1 was dealt, as that harness dealt them."""
    split = {"policy": "fractions", "fractions": {"train": 0.6, "val": 0.2, "test": 0.2}, "seed": 0}
    assert _split_planes("r/v0.zarr", 10, split) == {"train": [0, 1, 4, 5, 7, 8], "val": [3, 6], "test": [2, 9]}


def test_buffer_config_from_plan(spec_2d):  # noqa: F811
    plan = {"spec_name": "s", "spec_hash": "abc", "catalog_ref": "r", "rows": []}
    cfg = buffer_config(plan, spec_2d, tensorizer="muvit-2d", **PINNED)
    assert cfg["levels"] == [1, 2, 4] and cfg["patch"] == 256 and cfg["channels"] == "all" and cfg["seed"] == 0
    assert cfg["splits"] == {"train": 0.8, "val": 0.1, "test": 0.1} and cfg["split_sizes"] == {"val": 20, "test": 20}
    assert cfg["tensorizer_params"] == {"normalize": "percentile", "range": [1, 99], "clip": True, "scope": "patch"}


@pytest.fixture
def server(tmp_path):
    srv = make_server(BufferService(Ledger(tmp_path / "l.sqlite")), "127.0.0.1", 0)
    threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True).start()
    yield f"http://127.0.0.1:{srv.server_address[1]}"
    srv.shutdown()
    srv.server_close()


class SentActions:
    """Stands in for buffer-api's Temporal gateway: records the actions sent to workflows."""

    def __init__(self):
        self.sent = []

    def kick_mirror(self, kind, number):
        pass

    def send(self, kind, number, signal, event):
        self.sent.append((kind, number, signal, event))

    def signal_running(self, kind, number, signal, *args):
        self.sent.append((kind, number, signal, *args))
        return True


class ServerUrl(str):
    """The service's URL, carrying the stand-in for its Temporal gateway (`.gateway.sent`) and the service."""

    gateway: SentActions
    service: BufferService


@pytest.fixture
def token_server(tmp_path):
    """A buffer-api that wants the worker token `t` on its worker routes; what it sends to Temporal is recorded
    on the URL it yields (`token_server.gateway.sent`)."""
    stand_in = SentActions()
    service = BufferService(Ledger(tmp_path / "l.sqlite"), token="t", dispatcher=stand_in)
    srv = make_server(service, "127.0.0.1", 0)
    threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True).start()
    url = ServerUrl(f"http://127.0.0.1:{srv.server_address[1]}")
    url.gateway, url.service = stand_in, service
    yield url
    srv.shutdown()
    srv.server_close()


def test_register_end_to_end(tmp_path, spec_2d, token_server):  # noqa: F811
    root = tmp_path / "staged"
    write_stage_json(root / "u937")
    write_stage_json(root / "tiny", extent=512)
    plan = {
        "spec_name": "s",
        "spec_hash": "abc",
        "catalog_ref": None,
        "rows": [
            ROW,
            {**ROW, "id": "bcss"},
            {**ROW, "id": "tiny"},
            {**ROW, "id": "out", "admitted": False},
            {**ROW, "id": "unfit", "fit": {"ok": False}},
        ],
    }
    with pytest.raises(RegistryError) as refused:  # worker routes need the token
        register(
            token_server,
            "demo",
            plan,
            spec_2d,
            root,
            tensorizer="muvit-2d",
            recipe=RECIPE,
            plan_hash="h",
        )
    assert refused.value.status == 401
    out = register(
        token_server,
        "demo",
        plan,
        spec_2d,
        root,
        tensorizer="muvit-2d",
        recipe=RECIPE,
        plan_hash="h",
        token="t",
    )
    assert out["registered"] == ["u937/v0.zarr"] and out["skipped"] == {"bcss": "not staged"}
    assert out["refused"] == {"tiny/v0.zarr": "footprint 1024 exceeds 512×512"}
    status = httpx.get(f"{token_server}/buffers/demo/status").json()
    assert status["servable"] == {"test": 1, "train": 1, "val": 1} and status["config"]["split_sizes"] == {
        "val": 20,
        "test": 20,
    }
    events = httpx.get(f"{token_server}/buffers/demo/events").json()["events"]
    assert [event["kind"] for event in events] == ["serving"] and out["events"] == ["serving"]
    consumer = httpx.post(
        f"{token_server}/buffers/demo/consumers", json={"name": "n", "host": "h", "pid": 1, "split": "train"}
    )
    assert consumer.status_code == 201  # a hand-registered buffer serves because register authorized it


def test_single_plane_volumes_split_by_fraction_across_a_dataset(tmp_path, spec_2d):  # noqa: F811
    seen = {"train": 0, "val": 0, "test": 0}
    for i in range(40):
        staged = write_stage_json(tmp_path / f"one{i}", planes=1)
        [(_, vb)] = volume_bodies({**ROW, "id": f"one{i}"}, staged, spec_2d)
        for split, planes in vb["split_planes"].items():
            seen[split] += len(planes)
    assert sum(seen.values()) == 40 and seen["val"] > 0 and seen["test"] > 0 and seen["train"] > 20


def test_volume_bodies_accepts_a_report(tmp_path, spec_2d):  # noqa: F811
    staged = write_stage_json(tmp_path / "staged" / "rec")
    row = {**ROW, "id": "rec", "weight": 1.0, "channel_recipe": None}
    from_file = volume_bodies(row, staged, spec_2d)
    report = json.loads((staged / "stage.json").read_text())
    (staged / "stage.json").unlink()
    assert volume_bodies(row, staged, spec_2d, report=report) == from_file


# --- normalisation statistics ---------------------------------------------------

SAMPLE_V0 = [[float(v) for v in range(0, 1010, 10)]]  # one channel, 101 values 0..1000
SAMPLE_V1 = [[float(v) for v in range(500, 1510, 10)]]


def write_two_volumes(staged, samples):
    """stage.json with v0.zarr and v1.zarr (one channel, 25 planes); `samples` maps path -> intensity_sample
    (omitted when None)."""
    report = json.loads((write_stage_json(staged, channels=1) / "stage.json").read_text())
    base = report["volumes"][0]
    report["volumes"] = []
    for path, sample in samples.items():
        volume = {**base, "path": path}
        if sample is not None:
            volume["intensity_sample"] = sample
        report["volumes"].append(volume)
    (staged / "stage.json").write_text(json.dumps(report))
    return staged


def scoped(spec_2d, scope):  # noqa: F811
    return spec_with(spec_2d, **{"sampling.normalize.scope": scope})


def test_normalize_bounds_nearest_rank():
    assert normalize_bounds([[0, 10, 20, 30, 40, 50, 60, 70, 80, 90, 100]], (10, 90)) == {"lo": [10], "hi": [90]}
    assert normalize_bounds([[5, 5, 5], [1, 2, 3]], (0, 100)) == {"lo": [5, 1], "hi": [5, 3]}


def test_volume_scope_bounds_from_sample(tmp_path, spec_2d):  # noqa: F811
    staged = write_two_volumes(tmp_path / "u937", {"v0.zarr": SAMPLE_V0, "v1.zarr": SAMPLE_V1})
    bodies = dict(volume_bodies(ROW, staged, scoped(spec_2d, "volume")))
    assert bodies["u937/v0.zarr"]["normalize"] == normalize_bounds(SAMPLE_V0, (1, 99)) == {"lo": [10.0], "hi": [990.0]}
    assert bodies["u937/v1.zarr"]["normalize"] == normalize_bounds(SAMPLE_V1, (1, 99))


def test_dataset_scope_pools_volumes(tmp_path, spec_2d):  # noqa: F811
    staged = write_two_volumes(tmp_path / "u937", {"v0.zarr": SAMPLE_V0, "v1.zarr": SAMPLE_V1})
    bodies = dict(volume_bodies(ROW, staged, scoped(spec_2d, "dataset")))
    pooled = normalize_bounds([sorted(SAMPLE_V0[0] + SAMPLE_V1[0])], (1, 99))
    assert pooled != normalize_bounds(SAMPLE_V0, (1, 99))
    assert all(body["normalize"] == pooled for body in bodies.values()) and len(bodies) == 2


def test_patch_scope_has_no_bounds(tmp_path, spec_2d):  # noqa: F811
    staged = write_two_volumes(tmp_path / "u937", {"v0.zarr": SAMPLE_V0, "v1.zarr": None})
    bodies = dict(volume_bodies(ROW, staged, spec_2d))
    assert len(bodies) == 2 and all(body["normalize"] is None for body in bodies.values())


def test_scope_without_sample_is_refused(tmp_path, spec_2d):  # noqa: F811
    staged = write_two_volumes(tmp_path / "u937", {"v0.zarr": None, "v1.zarr": SAMPLE_V1})
    refused = {}
    bodies = dict(volume_bodies(ROW, staged, scoped(spec_2d, "volume"), refused=refused))
    assert list(bodies) == ["u937/v1.zarr"] and "re-stage" in refused["u937/v0.zarr"]
    with pytest.raises(ValueError, match="re-stage"):
        volume_bodies(ROW, staged, scoped(spec_2d, "volume"))


@pytest.mark.parametrize("sample", [[["a", "b"]], [[1, 2], [3]], [[]], "nope", [[1, None]]])
def test_malformed_sample_is_refused(tmp_path, spec_2d, sample):  # noqa: F811
    staged = write_two_volumes(tmp_path / "u937", {"v0.zarr": sample})
    refused = {}
    assert volume_bodies(ROW, staged, scoped(spec_2d, "dataset"), refused=refused) == []
    assert "re-stage" in refused["u937/v0.zarr"]


def test_buffer_config_carries_scope(spec_2d):  # noqa: F811
    plan = {"spec_name": "s", "spec_hash": "h", "catalog_ref": None}
    params = buffer_config(plan, scoped(spec_2d, "dataset"), tensorizer="muvit-2d", **PINNED)
    assert params["tensorizer_params"]["scope"] == "dataset"
    patch_params = buffer_config(plan, spec_2d, tensorizer="muvit-2d", **PINNED)
    assert patch_params["tensorizer_params"]["scope"] == "patch"


def test_dataset_scope_refuses_volumes_with_other_channel_counts(tmp_path, spec_2d):  # noqa: F811
    """pooling across volumes needs one channel count; a volume with another count is refused
    with a reason, not an IndexError that fails the activity."""
    staged = write_two_volumes(tmp_path / "u937", {"v0.zarr": SAMPLE_V0, "v1.zarr": SAMPLE_V1})
    report = json.loads((staged / "stage.json").read_text())
    rgb = report["volumes"][1]
    rgb["shape"], rgb["intensity_sample"] = [3, *rgb["shape"][1:]], SAMPLE_V1 * 3
    for level in rgb["levels"]:
        level["shape"] = [3, *level["shape"][1:]]
    (staged / "stage.json").write_text(json.dumps(report))
    refused = {}
    bodies = dict(volume_bodies(ROW, staged, scoped(spec_2d, "dataset"), refused=refused))
    assert list(bodies) == ["u937/v0.zarr"] and bodies["u937/v0.zarr"]["normalize"] == normalize_bounds(
        SAMPLE_V0, (1, 99)
    )
    assert "channel" in refused["u937/v1.zarr"]


def test_holdout_volume_registers_all_test(tmp_path, spec_2d):  # noqa: F811
    staged = write_stage_json(tmp_path / "u937")
    row = {**ROW, "split": {**ROW["split"], "policy": "holdout"}}
    [(_, vb)] = volume_bodies(row, staged, spec_2d)
    assert vb["split_planes"] == {"train": [], "val": [], "test": list(range(25))}


def test_split_seed_comes_from_the_row_not_the_spec(tmp_path, spec_2d):  # noqa: F811
    staged = write_stage_json(tmp_path / "u937")

    def planes(row, spec_):
        return volume_bodies(row, staged, spec_)[0][1]["split_planes"]

    other = {**ROW, "split": {**ROW["split"], "seed": 7}}
    assert planes(ROW, spec_2d) != planes(other, spec_2d)
    assert planes(ROW, spec_2d) == planes(ROW, spec_with(spec_2d, **{"sampling.seed": 99}))


def test_a_row_without_a_split_policy_falls_back_to_the_spec_fractions(tmp_path, spec_2d, caplog):  # noqa: F811
    """A plan.json whose rows have no `split`: registration uses the spec's fractions
    and seed, and says so once, rather than failing a live round."""
    staged = write_stage_json(tmp_path / "u937")
    fallback = {"policy": "fractions", "fractions": dict(spec_2d.splits.fractions), "seed": spec_2d.splits.seed}
    with caplog.at_level("WARNING", logger="mia_buffers.register"):
        [(_, old)] = volume_bodies({**ROW, "split": None}, staged, spec_2d)
    [(_, new)] = volume_bodies({**ROW, "split": fallback}, staged, spec_2d)
    assert old["split_planes"] == new["split_planes"]
    assert [record.getMessage() for record in caplog.records] == [
        "u937: plan row has no split policy: using the spec's fractions"
    ]


def test_buffer_config_carries_recipe_plan_hash_and_lifecycle(spec_2d):  # noqa: F811
    plan = {"spec_name": "s", "spec_hash": "abc", "catalog_ref": "r", "rows": []}
    recipe = recipe_for(spec_2d, tensorizer="muvit-2d", harness_commit="a" * 40, env_digest="d")
    cfg = buffer_config(plan, spec_2d, tensorizer="muvit-2d", recipe=recipe, plan_hash="ph")
    assert recipe["params"] == cfg["tensorizer_params"] and cfg["recipe"] == recipe and cfg["plan_hash"] == "ph"
    assert (cfg["idle_hours"], cfg["retire_after_days"], cfg["auto_approve"]) == (72, 365, False)
    assert cfg["max_empty_fraction"] == 0.05
    strict = spec_with(spec_2d, **{"health.max_empty_fraction": 0.2})
    again = buffer_config(plan, strict, tensorizer="muvit-2d", recipe=recipe, plan_hash="ph")
    assert again["max_empty_fraction"] == 0.2


def selection(wanted: int, staged: int, **rejected: int) -> dict:
    return {"wanted": wanted, "staged": staged, "draws": staged + sum(rejected.values()), "rejected": rejected}


def test_a_short_volume_weighs_less(tmp_path, spec_2d):  # noqa: F811
    staged = write_stage_json(tmp_path / "u937")
    report = json.loads((staged / "stage.json").read_text())
    assert staged_share(report["volumes"][0]) == 1.0  # a rule without filters: no selection
    report["volumes"][0]["selection"] = {"train": selection(120, 30, labelled=2000), "val": selection(8, 2)}
    assert staged_share(report["volumes"][0]) == 0.25
    [(_, vb)] = volume_bodies(ROW, staged, spec_2d, report)
    assert vb["weight"] == 0.5 * 0.25
    report["volumes"][0]["selection"] = {"train": selection(120, 120), "val": selection(0, 0)}
    assert volume_bodies(ROW, staged, spec_2d, report)[0][1]["weight"] == 0.5
    # a rule without filters: a volume with fewer places than crops says so, and one gathered on planes says how many
    report["volumes"][0]["selection"] = {"train": selection(40, 10, repeat=30) | {"units": 3}}
    assert staged_share(report["volumes"][0]) == 0.25
    assert volume_bodies(ROW, staged, spec_2d, report)[0][1]["weight"] == 0.5 * 0.25
    assert shortfall(report) == " Short of its plan: v0.zarr train 10 of 40 (repeat 30)."


@pytest.mark.parametrize(
    "bad",
    [
        "all",
        {"train": "most"},
        {"train": {"wanted": 4}},
        {"train": {"wanted": 4, "staged": 9, "rejected": {}}},
        {"train": {"wanted": -4, "staged": -1, "rejected": {}}},
        {"train": {"wanted": True, "staged": True, "rejected": {}}},
        {"train": {"wanted": 4, "staged": 1, "rejected": {"labelled": "many"}}},
        {"train": {"wanted": 0, "staged": 0, "rejected": {}}},
    ],
)
def test_a_malformed_selection_scales_nothing(tmp_path, spec_2d, bad):  # noqa: F811
    staged = write_stage_json(tmp_path / "u937")
    report = json.loads((staged / "stage.json").read_text())
    report["volumes"][0]["selection"] = bad
    assert volume_bodies(ROW, staged, spec_2d, report)[0][1]["weight"] == 0.5
    assert shortfall({**report, "unstaged": [{"volume": "v1.zarr", "selection": bad}, "v2", {"volume": 3}]}) == ""


def test_the_servable_line_names_the_levels_read_from_the_sources_scales():
    halved, quartered = {"z": 2, "y": 2, "x": 2}, {"z": 4, "y": 4, "x": 4}
    levels = [
        {"factor": 1},
        {"factor": 2, "read_from": {"factors": halved, "params": {"scale": 1}}},
        {"factor": 4, "read_from": {"factors": quartered, "params": {"scale": 2}}},
        {"factor": 8},
    ]
    report = {"volumes": [{"path": "v0.zarr", "levels": levels}, {"path": "v1.zarr", "levels": levels}]}
    assert scales_read(report) == " Read from the source's own scales: level 2 from 2×2×2; level 4 from 4×4×4."
    assert scales_read({"volumes": [{"levels": [{"factor": 1}, {"factor": 2}]}]}) == ""
    assert scales_read({**report, "scales_dropped": ["raw 0: scale …", "label gt: scale …"]}).endswith(
        " The harness dropped 2 of the reader's scales (stage.json `scales_dropped`)."
    )
    plane = {"factor": 2, "read_from": {"factors": {"y": 2, "x": 2}}}
    assert scales_read({"volumes": [{"levels": [plane]}]}) == " Read from the source's own scales: level 2 from 2×2."
    for odd in (  # a job's file: what is not whole numbers along z, y, x says nothing
        {"factor": 2, "read_from": {"factors": {"y": "<b>", "x": 2}}},
        {"factor": 2, "read_from": {"factors": {"w": 2}}},
        {"factor": "2", "read_from": {"factors": halved}},
        {"factor": 2, "read_from": "the source"},
        "level",
    ):
        assert scales_read({"volumes": [{"levels": [odd]}, "volume"], "scales_dropped": "many"}) == ""
    assert scales_read({}) == "" and scales_read({"volumes": 3}) == ""


def test_shortfall_names_short_and_unstaged_volumes():
    full = {"path": "v2.zarr", "selection": {"train": selection(8, 8, repeat=1)}}
    assert shortfall({"volumes": [full]}) == "" and shortfall({"volumes": [{"path": "v0.zarr"}]}) == ""
    assert shortfall({}) == "" and shortfall({"volumes": "none", "unstaged": 3}) == ""
    report = {
        "volumes": [
            full,
            {
                "path": "v1.zarr",
                "selection": {"train": selection(128, 96, labelled=1490, content=3), "val": selection(0, 0)},
            },
        ],
        "unstaged": [{"volume": "v0.zarr", "selection": {"val": selection(4, 0, labelled=2000)}}],
    }
    assert shortfall(report) == (
        " Short of its plan: v0.zarr val 0 of 4 (labelled 2000); v1.zarr train 96 of 128 (labelled 1490, content 3)."
    )
    cut = {
        "path": "v3.zarr",
        "selection": {
            "train": {**selection(1024, 300, labelled=400), "ended": "byte_cap"},
            "val": {**selection(128, 0), "ended": "byte_cap"},
        },
    }
    assert shortfall({"volumes": [cut]}) == (
        " Short of its plan: v3.zarr train 300 of 1024 (labelled 400, ended at the job's byte cap); "
        "v3.zarr val 0 of 128 (ended at the job's byte cap)."
    )
    odd = {"path": "v3.zarr", "selection": {"train": {**selection(4, 1), "ended": "<b>"}}}
    assert shortfall({"volumes": [odd]}) == ""  # an `ended` that is not a word says nothing
    again = {"path": "v1.zarr", "selection": {"val": selection(4, 1, content=9)}}  # one name, said twice
    assert shortfall({"volumes": [again, report["volumes"][1]]}).count("v1.zarr") == 2
    hostile = {"path": "v1.zarr](http://x)", "selection": {"<b>": selection(4, 1, **{"[x](y)": 3})}}
    assert shortfall({"volumes": [hostile]}) == ""  # names that are not a volume, a split and a reason say nothing


def test_a_volume_that_kept_nothing_hands_its_weight_to_no_other(tmp_path, spec_2d):  # noqa: F811
    staged = write_stage_json(tmp_path / "u937")  # one written volume of 25 planes
    report = json.loads((staged / "stage.json").read_text())
    kept_nothing = {"volume": "v1.zarr", "planes": 75, "selection": {"train": selection(8, 0, content=2000)}}
    report["unstaged"] = [kept_nothing]
    assert volume_bodies(ROW, staged, spec_2d, report)[0][1]["weight"] == 0.5 * 25 / 100
    for planes in (None, "75", 0, -5, True, 7.5):  # not a plane count: the entry adds nothing
        report["unstaged"] = [{**kept_nothing, "planes": planes}, "v2.zarr"]
        assert volume_bodies(ROW, staged, spec_2d, report)[0][1]["weight"] == 0.5
    report["unstaged"] = "all of them"
    assert volume_bodies(ROW, staged, spec_2d, report)[0][1]["weight"] == 0.5


def test_shortfall_is_bounded_whatever_the_report_says():
    wide = {"path": "v" + "9" * 100000 + ".zarr", "selection": {"train": selection(4, 1, content=9)}}
    many_reasons = {f"r{n}": 1 for n in range(20000)}
    noisy = {"path": "v0.zarr", "selection": {"train": {"wanted": 4, "staged": 1, "rejected": many_reasons}}}
    negative = {"path": "v1.zarr", "selection": {"train": selection(4, 1, content=-9)}}
    assert shortfall({"volumes": [wide, noisy, negative]}) == ""  # none is what the harness writes
    crowd = [{"path": f"v{n}.zarr", "selection": {"train": selection(4, 1, content=9)}} for n in range(60)]
    text = shortfall({"volumes": crowd})
    assert text.count("train 1 of 4") == 20 and text.endswith("; and 40 more.") and len(text) < 2000


SIXTY = {"policy": "fractions", "fractions": {"train": 0.6, "val": 0.2, "test": 0.2}, "seed": 0}
EIGHTY = {"policy": "fractions", "fractions": {"train": 0.8, "val": 0.1, "test": 0.1}, "seed": 0}
STACK = ({"z": 10, "y": 600, "x": 700}, {"z": 1, "y": 256, "x": 256})
THIN = ({"z": 100, "y": 2048, "x": 2048}, {"z": 64, "y": 512, "x": 512})
IMAGE = ({"y": 2100, "x": 2048}, {"y": 256, "x": 256})
SMALL = ({"y": 600, "x": 600}, {"y": 256, "x": 256})


def test_split_ranges_golden():
    """The harness's `tests/test_plan.py` pins the same numbers for the same volume ids (`test_split_ranges_golden`
    and the two tests after it): a stage job and a registration cut every volume alike."""
    assert _split_ranges("r/v0.zarr", *STACK, SIXTY) == ("z", {"test": (6, 8), "train": (0, 6), "val": (8, 10)})
    thin = _split_ranges("r/v0.zarr", *THIN, EIGHTY)
    assert thin == ("y", {"test": (1024, 1536), "train": (0, 1024), "val": (1536, 2048)})  # 4 footprints: 2, 1, 1
    image = _split_ranges("r/v0.zarr", *IMAGE, EIGHTY)
    assert image == ("y", {"test": (1536, 1792), "train": (0, 1536), "val": (1792, 2100)})  # 8: 6, 1, 1, the tail
    assert _split_ranges("r/v0.zarr", *SMALL, SIXTY) == ("y", {"test": (0, 0), "train": (0, 600), "val": (0, 0)})
    assert _split_ranges("r/v1.zarr", *SMALL, SIXTY) == ("y", {"test": (0, 600), "train": (0, 0), "val": (0, 0)})
    none = _split_ranges("r/v0.zarr", {"y": 200, "x": 200}, {"y": 256, "x": 256}, SIXTY)
    assert none == ("y", {"test": (0, 0), "train": (0, 0), "val": (0, 0)})
    held = _split_ranges("r/v0.zarr", *STACK, {**SIXTY, "policy": "holdout"})
    assert held == ("z", {"test": (0, 10), "train": (0, 0), "val": (0, 0)})


def test_the_cut_of_a_series_golden():
    """The harness's `tests/test_time.py` pins the same numbers (`test_the_cut_of_a_series_golden`): a series of
    450 volumes under a crop of one frame is cut into runs of 360, 45 and 45 frames."""
    volumes = ({"t": 450, "z": 100, "y": 2048, "x": 2048}, {"t": 1, "z": 64, "y": 512, "x": 512})
    assert _split_ranges("r/v0.zarr", *volumes, EIGHTY) == (
        "t",
        {"test": (360, 405), "train": (0, 360), "val": (405, 450)},
    )
    movie = _split_ranges("r/v0.zarr", {"t": 450, "y": 2048, "x": 2048}, {"t": 8, "y": 512, "x": 512}, EIGHTY)
    assert movie == ("t", {"test": (360, 408), "train": (0, 360), "val": (408, 450)})  # 56 footprints: 45, 6, 5
    short = ({"t": 4, "z": 100, "y": 2048, "x": 2048}, {"t": 1, "z": 64, "y": 512, "x": 512})
    assert _split_ranges("r/v0.zarr", *short, EIGHTY) == ("t", {"test": (2, 3), "train": (0, 2), "val": (3, 4)})


def test_the_cut_of_a_series_counts_its_crops_frames_and_never_scales_them():
    volume = {"axes": "tczyx", "shape": [450, 1, 100, 2048, 2048]}
    deep = {**RULE, "levels": [1, 2], "size": {"z": 32}}  # one frame of 64 planes by 512 by 512
    assert _cut("r/v0.zarr", volume, deep, EIGHTY) == {
        "axis": "t",
        "ranges": {"test": [360, 405], "train": [0, 360], "val": [405, 450]},
    }
    movie = {"axes": "tcyx", "shape": [450, 1, 2048, 2048]}
    eight = {**RULE, "levels": [1, 2], "size": {"t": 8}}  # eight frames at both levels: 56 footprints along t
    assert _cut("r/v0.zarr", movie, eight, EIGHTY) == {
        "axis": "t",
        "ranges": {"test": [360, 408], "train": [0, 360], "val": [408, 450]},
    }
    assert _planes(volume) == 45000 and _planes(movie) == 450 and _planes({"axes": "cyx", "shape": [1, 9, 9]}) == 1


def test_the_order_a_definition_writes_its_fractions_in_changes_no_cut():
    for shape in (STACK, THIN, IMAGE, SMALL):
        for split in (SIXTY, EIGHTY):
            first = _split_ranges("r/v0.zarr", *shape, split)
            for order in (("val", "test", "train"), ("test", "train", "val")):
                again = {**split, "fractions": {name: split["fractions"][name] for name in order}}
                assert _split_ranges("r/v0.zarr", *shape, again) == first


RULE = {"seed": 0, "patch": 256, "levels": [1, 2, 4], "samples": {"train": 8, "val": 1, "test": 1}, "split": EIGHTY}
RULED = {**ROW, "dims": "2D", "plan_rule": RULE}


def test_a_volume_names_its_cut_and_a_volume_of_a_plane_round_its_planes(tmp_path, spec_2d):  # noqa: F811
    staged = write_stage_json(tmp_path / "u937")  # 25 planes of 2048²: 25 footprints along z, 2 along y and x
    [(volume_id, cut)] = volume_bodies(RULED, staged, spec_2d)
    assert cut["cut"]["axis"] == "z" and cut["size"] == {} and cut["dims"] == "2D"
    ranges = sorted(cut["cut"]["ranges"].values())
    assert sorted(high - low for low, high in ranges) == [2, 3, 20]  # runs of planes, by largest remainder
    assert (
        ranges[0][0] == 0
        and ranges[-1][1] == 25
        and all(a[1] == b[0] for a, b in zip(ranges, ranges[1:], strict=False))
    )
    assert cut["split_planes"] == {"train": [], "val": [], "test": []}  # the splits, with no plane dealt
    [(_, dealt)] = volume_bodies(RULED, staged, spec_2d, planes=True)
    assert "cut" not in dealt and dealt["split_planes"] == _split_planes(volume_id, 25, EIGHTY)


def test_the_cut_of_a_deep_rule_counts_its_footprint_along_z():
    volume = {"axes": "czyx", "shape": [1, 100, 2048, 2048]}
    deep = {**RULE, "levels": [1, 2], "size": {"z": 32}}  # 64 planes by 512 by 512: one footprint deep, four across
    assert _cut("r/v0.zarr", volume, deep, EIGHTY) == {
        "axis": "y",
        "ranges": {"test": [1024, 1536], "train": [0, 1024], "val": [1536, 2048]},
    }
    assert _cut("r/v0.zarr", volume, {**RULE, "levels": [1, 2]}, EIGHTY)["axis"] == "z"  # planes: 100 along z


def test_buffer_config_takes_its_shape_from_the_plan(spec_2d):  # noqa: F811
    plan = {"spec_name": "s", "spec_hash": "abc", "rows": [], "axes": "zyx", "size": {"z": 32}}
    cfg = buffer_config(plan, spec_2d, tensorizer="muvit-nd", **PINNED)
    assert cfg["size"] == {"z": 32} and cfg["tensorizer_params"]["axes"] == "zyx"
    plain = buffer_config({**plan, "axes": "yx", "size": {}}, spec_2d, tensorizer="muvit-nd", **PINNED)
    assert plain["size"] == {} and "axes" not in plain["tensorizer_params"]  # a plan of planes, and one that names none
    assert (
        recipe_for(spec_2d, tensorizer="t", harness_commit="c", env_digest="d", axes="zyx")["params"]["axes"] == "zyx"
    )
