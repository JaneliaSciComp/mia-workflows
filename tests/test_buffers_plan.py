import copy
import dataclasses
import hashlib
from pathlib import Path

import pytest
import yaml

from mia_buffers.jobspec import parts_round, rule_levels_key
from mia_buffers.plan import (
    NO_LABELLED_FIT,
    NO_LABELS,
    NO_TIME,
    NOT_PREPARED,
    UNKNOWN_SHAPE_NOTE,
    Fit,
    Plan,
    bound_access,
    bound_labels,
    bound_scales,
    bound_shapes,
    build_plan,
    crops_for,
    fit,
    gathered,
    gathered_frames,
    plan_digest,
    positions,
    split_counts,
    weights,
)
from mia_buffers.spec import Spec, load_spec
from mia_buffers.specmap import Facts, facts

FIXTURES = Path(__file__).parent / "fixtures" / "buffers"
CATALOG = FIXTURES / "catalog"
BCSS = "github-bcss-breast-cancer-semantic-segmentation"
U937 = "zenodo-20797339-u937-edu-h2ax-dapi-confocal"
MITOLAB = "empiar-11037-cem-mitolab-mitochondria"
HEMIBRAIN = "janelia-hemibrain-v1-2-fib-sem-connectome"
ONE_CH, DUP = "synthetic-em-2d-1ch", "synthetic-em-2d-dup"


def records() -> list[tuple[str, dict]]:
    paths = sorted(CATALOG.glob("datasets/**/*.yaml"))
    return [(str(p.relative_to(CATALOG)), yaml.safe_load(p.read_text())) for p in paths]


F: dict[str, Facts] = {f.id: f for f in (facts(path, record) for path, record in records())}


def spec_with(base: Spec, **edits) -> Spec:
    """A copy of `base` with dotted-path edits applied to its dict form, revalidated."""
    data = base.model_dump(by_alias=True, exclude={"warnings"})
    data = copy.deepcopy(data)
    for dotted, value in edits.items():
        node = data
        *parents, leaf = dotted.split(".")
        for key in parents:
            node = node[key]
        node[leaf] = value
    return Spec.model_validate(data)


@pytest.fixture
def spec() -> Spec:
    return load_spec(FIXTURES / "spec.yaml")


@pytest.fixture
def spec_2d_mixed(spec) -> Spec:  # 2D only, any annotation source: BCSS, U937 and the 1-channel record admitted
    return spec_with(spec, **{"select.where.dims": {"in": ["2D"]}, "select.where.annotations.source": "any"})


@pytest.fixture
def spec_2d(spec_2d_mixed) -> Spec:
    return spec_with(
        spec_2d_mixed, **{"select.exclude.ids": [ONE_CH], "select.exclude.reasons": {ONE_CH: "one channel"}}
    )


def test_fit_rules(spec):
    assert fit(F[MITOLAB], spec).reason == "footprint 1024×1024 exceeds 224×224"
    assert fit(F[BCSS], spec) == Fit(
        True, "fits (shape varies: checked against the representative item)", (1024, 1024), True
    )
    assert fit(F[DUP], spec).reason == "no array shape"
    assert fit(F[U937], spec).reason == "fits"
    assert fit(F[HEMIBRAIN], spec).reason == "fits"


def test_fit_is_refused_when_no_bound_array_holds_the_footprint(spec, spec_2d):
    """The record lists a large array, but the binding reads smaller ones: no crop can be drawn from them."""
    small = [{"z": 27, "y": 355, "x": 389}, {"z": 73, "y": 817, "x": 686}]
    assert fit(F[U937], spec, small).reason == "footprint 1024×1024 exceeds every bound array (largest 817×686)"
    assert fit(F[U937], spec, [*small, {"c": 3, "y": 1024, "x": 2000}]).reason == "fits"  # one array is enough
    assert fit(F[U937], spec, [{"y": 2000, "x": 1023}]).ok is False
    assert fit(F[MITOLAB], spec, [{"y": 4096, "x": 4096}]).reason == "footprint 1024×1024 exceeds 224×224"
    plan = build_plan(spec_2d, "h", None, records(), prepared={U937, BCSS}, bound={U937: small})
    rows = plan.rows_by_id
    assert not rows[U937].in_pool and rows[U937].fit.reason.endswith("(largest 817×686)")
    assert rows[BCSS].in_pool and rows[BCSS].weight == 1.0  # no shapes on its row: the record's array decides


def test_a_record_with_no_array_shape_is_planned_from_the_arrays_its_binding_reads(spec_2d):
    """2026-12-07: nine of ninety datasets had no shape in their record, and one in six of the catalog. The crop
    job of a prepared dataset measured what the record does not say."""
    bare = [(path, {**record, "technical": {}} if record["id"] == U937 else record) for path, record in records()]
    assert build_plan(spec_2d, "h", None, bare).rows_by_id[U937].fit.reason == "no array shape"
    measured = {U937: [{"z": 5, "c": 2, "y": 2048, "x": 2048}, {"y": 64, "x": 64}]}
    row = build_plan(spec_2d, "h", None, bare, prepared={U937}, bound=measured).rows_by_id[U937]
    assert row.in_pool and row.fit.ok and row.positions > 0 and row.channels == 2
    whole = build_plan(spec_2d, "h", None, records(), prepared={U937}, bound=measured).rows_by_id[U937]
    assert whole.positions == 100  # a record that gives its shapes is planned from them


def test_a_labelled_filter_leaves_out_a_dataset_whose_binding_reads_no_label(spec_2d):
    """Buffer 28161271: 27 datasets whose bindings read no label array each ran a stage job that drew 2000 times
    per split and failed `no crop passed the filters`."""
    labelled = spec_with(spec_2d, **{"sampling.filters": [{"name": "labelled"}]})
    assert fit(F[U937], labelled, labels=[0, 0]).reason == NO_LABELS
    assert fit(F[U937], labelled, labels=[0, 1]).ok
    assert fit(F[U937], labelled).ok  # a row that does not say its labels is not refused
    assert fit(F[U937], spec_2d, labels=[0, 0]).ok  # no such filter: labels are not needed
    content = spec_with(spec_2d, **{"sampling.filters": [{"name": "content"}]})
    assert fit(F[U937], content, labels=[0, 0]).ok
    # the only labelled array is under the footprint, so no draw comes from it
    shapes = [{"y": 2000, "x": 2000}, {"y": 100, "x": 100}]
    assert fit(F[U937], labelled, shapes, [0, 1]).reason == NO_LABELLED_FIT
    assert fit(F[U937], labelled, shapes, [1, 0]).ok
    plan = build_plan(labelled, "h", None, records(), prepared={U937, BCSS}, labels={U937: [0], BCSS: [2]})
    rows = plan.rows_by_id
    assert not rows[U937].in_pool and NO_LABELS in plan.render_markdown()
    assert rows[BCSS].in_pool and rows[BCSS].weight == 1.0  # the crops are shared among those that can stage


def test_bound_shapes_and_labels_take_the_rows_that_have_them():
    rows = [{"id": "a", "raw_labels": [0, 0]}, {"id": "b", "raw_labels": None}, {"id": "c"}]
    assert bound_labels(rows) == {"a": [0, 0]}


def test_bound_access_takes_the_rows_that_have_it():
    rows = [{"id": "a", "raw_access": ["plane"]}, {"id": "b", "raw_access": None}, {"id": "c"}]
    assert bound_access(rows) == {"a": ["plane"]}


def test_the_arrays_to_gather_are_those_a_read_of_costs_a_plane_and_that_hold_several():
    stack, image, volume = {"z": 40, "y": 600, "x": 700}, {"y": 600, "x": 700}, {"z": 40, "c": 2, "y": 9, "x": 9}
    assert gathered([stack, image, volume], ["plane", "plane", "plane"]) == [0, 2]  # one plane: nothing to choose
    assert gathered([stack, stack, stack], ["chunk", "plane", "file"]) == [1]
    assert gathered([stack], None) == [] and gathered(None, ["plane"]) == []  # a row prepared before access was kept
    assert gathered([stack, stack], ["plane"]) == []  # not one per array: the row says nothing


def test_a_rule_names_the_arrays_to_gather_only_where_the_row_says_plane(spec_2d):
    """A dataset whose prepared row says a read costs a plane is staged from as few planes as hold its crops; a row
    without an access, and a round pinned to a harness that knows no such rule, give the rule there was before."""
    plain = build_plan(spec_2d, "h", None, records()).rows_by_id[U937]
    assert "gather" not in plain.plan_rule
    stack = {U937: [{"z": 4941, "c": 3, "y": 2240, "x": 2240}]}
    rows = build_plan(spec_2d, "h", None, records(), bound=stack, access={U937: ["plane"]}).rows_by_id
    assert rows[U937].plan_rule == {**plain.plan_rule, "gather": [0]} and rows[U937].plan_digest != plain.plan_digest
    assert "gather" not in rows[BCSS].plan_rule  # another dataset's row changes nothing here
    for same in (
        build_plan(spec_2d, "h", None, records(), bound=stack),  # no access on the row
        build_plan(spec_2d, "h", None, records(), bound=stack, access={U937: ["chunk"]}),
        build_plan(spec_2d, "h", None, records(), bound=stack, access={U937: ["plane"]}, parts=False),
        build_plan(spec_2d, "h", None, records(), access={U937: ["plane"]}),  # no shape: nothing says it is a stack
    ):
        assert same.rows_by_id[U937].plan_rule == plain.plan_rule
        assert same.rows_by_id[U937].plan_digest == plain.plan_digest


def test_bound_shapes_takes_the_rows_that_have_them():
    rows = [{"id": "a", "raw_shapes": [{"y": 8, "x": 8}]}, {"id": "b", "raw_shapes": None}, {"id": "c"}]
    assert bound_shapes(rows) == {"a": [{"y": 8, "x": 8}]}


def test_positions_and_weights(spec_2d):
    assert positions(F[U937], spec_2d) == 100 and positions(F[BCSS], spec_2d) == 906
    plan = build_plan(spec_2d, "h", None, records())
    rows = [plan.rows_by_id[U937], plan.rows_by_id[BCSS]]
    w = weights(rows, ["modality", "dataset"], 0.5)
    assert w == pytest.approx({U937: 10 / (10 + 906**0.5), BCSS: 906**0.5 / (10 + 906**0.5)}, rel=1e-3)
    assert weights(rows, ["dataset"], 0.0) == {U937: 0.5, BCSS: 0.5}
    assert weights(rows, ["dataset"], 1.0) == pytest.approx({U937: 100 / 1006, BCSS: 906 / 1006})


def test_split_counts():
    assert split_counts(25, {"train": 0.8, "val": 0.1, "test": 0.1}) == {"train": 20, "val": 3, "test": 2}
    assert split_counts(151, {"train": 0.8, "val": 0.1, "test": 0.1}) == {"train": 121, "val": 15, "test": 15}


MIXED = {"select.where.annotations.source": "any", "sampling.patch.c": 1}
# the blocks with time, as crops of one frame and of eight
ONE_FRAME = {"sampling.patch.2D+t": {"y": 256, "x": 256}, "sampling.patch.3D+t": {"z": 32, "y": 256, "x": 256}}
EIGHT = {
    "sampling.patch.2D+t": {"t": 8, "y": 256, "x": 256},
    "sampling.patch.3D+t": {"t": 8, "z": 32, "y": 256, "x": 256},
}
MOVIE, STILL = {"t": 450, "c": 3, "y": 2048, "x": 2048}, {"c": 3, "y": 2048, "x": 2048}  # a binding's array


def series(files: int = 450) -> list[tuple[str, dict]]:
    """The catalog with the confocal record as a time series of `files` files."""
    changed = records()
    for _, record in changed:
        if record["id"] == U937:
            record["imaging"]["dimensionality"] = "2D+t"
            record["data"]["n_items"] = files
    return changed


# every record's share of a split is above the cap, so a rule's samples do not depend on who else is in the pool
CAPPED = {"sampling.crops": {"train": 10**6, "val": 10**6, "test": 10**6}, "sampling.max_crops_per_dataset": 4}


def test_a_pool_of_planes_and_deep_crops_plans(spec):
    plan = build_plan(spec_with(spec, **MIXED), "h", None, records())
    assert plan.valid and {row.dims for row in plan.rows if row.in_pool} == {"2D", "3D"}
    assert (plan.axes, plan.size) == ("tzyx", {"t": 12, "z": 32})  # the blocks with time name twelve frames
    deep, plane = plan.rows_by_id[HEMIBRAIN], plan.rows_by_id[U937]
    assert deep.plan_rule["size"] == {"z": 32} and "size" not in plane.plan_rule  # a plane rule keeps its digest
    assert "crops 2D: 256 × 256 · 3D: 32 × 256 × 256; axes t, z, y, x" in plan.render_markdown()
    assert plan.to_dict()["axes"] == "tzyx" and plan.to_dict()["tensorizer"] == ""
    still = build_plan(spec_with(spec, **MIXED, **ONE_FRAME), "h", None, records())
    assert (still.axes, still.size) == ("zyx", {"z": 32})  # a definition of single frames has no t among its axes
    for record in (HEMIBRAIN, U937):  # and a record without time has one rule under both
        assert still.rows_by_id[record].plan_digest == plan.rows_by_id[record].plan_digest


def test_a_plane_record_has_the_rule_it_has_in_a_buffer_of_planes(spec, spec_2d_mixed):
    mixed = build_plan(spec_with(spec, **MIXED, **CAPPED), "h", None, records())
    planes = build_plan(spec_with(spec_2d_mixed, **{"sampling.patch.c": 1}, **CAPPED), "h", None, records())
    for record in (U937, BCSS, ONE_CH):
        assert mixed.rows_by_id[record].plan_digest == planes.rows_by_id[record].plan_digest
    assert (planes.axes, planes.size) == ("yx", {})


def test_the_axes_follow_the_selection_and_not_the_records_that_fit(spec):
    shallow = records()
    for _, record in shallow:
        if record["id"] == HEMIBRAIN:
            record["technical"]["arrays"] = [{**record["technical"]["arrays"][0], "shape": [96, 39725, 34427]}]
    plan = build_plan(spec_with(spec, **MIXED), "h", None, shallow)
    assert plan.rows_by_id[HEMIBRAIN].fit.reason == "footprint z 128 exceeds 96"
    assert {row.dims for row in plan.rows if row.in_pool} == {"2D"} and plan.axes == "tzyx"


def test_fit_along_t_asks_the_bound_arrays_for_the_crops_frames(spec):
    movie, eight = dataclasses.replace(F[U937], dims="2D+t"), spec_with(spec, **EIGHT)
    assert fit(movie, eight, [MOVIE]).ok and fit(movie, eight, [STILL, MOVIE]).ok  # one array holds the frames
    assert fit(movie, eight, [{**MOVIE, "t": 5}]).reason == "footprint t 8 exceeds 5"
    assert fit(movie, eight, [STILL]).reason == "footprint t 8 exceeds 1"  # bound to one time point
    assert fit(movie, eight, frames=False).ok  # not prepared: no binding says which frames it serves
    assert fit(F[U937], eight, [STILL]).ok and fit(F[HEMIBRAIN], eight).ok  # a record without time asks nothing of t
    # a round whose harness reads no time: a dataset bound as a series is out, the others are as they were
    assert fit(movie, eight, [MOVIE], time=False).reason == NO_TIME
    assert fit(movie, spec_with(spec, **ONE_FRAME), [MOVIE], time=False).reason == NO_TIME
    assert fit(movie, eight, [STILL], time=False).reason == "footprint t 8 exceeds 1"
    assert fit(movie, eight, time=False, frames=False).reason == "footprint t 8 exceeds 1"
    assert fit(movie, spec_with(spec, **ONE_FRAME), [STILL], time=False).ok


def test_a_series_weighs_the_frames_its_binding_reads_and_its_files_once(spec):
    """A record may say 450 frames while its binding reads one: bound to one time point it weighs one frame's
    positions, bound again as one array of 450 frames it weighs those of 450, the files counted once."""
    one = spec_with(spec, **MIXED, **ONE_FRAME)

    def weighed(bound: dict | None, files: int = 450) -> int:
        return build_plan(one, "h", None, series(files), bound=bound).rows_by_id[U937].positions

    assert weighed({U937: [STILL]}) == 4 == weighed({U937: [STILL]}, files=1)  # 2048 holds two footprints of 1024
    assert weighed({U937: [MOVIE]}) == 450 * 4 == weighed({U937: [MOVIE]}, files=1)
    assert weighed({U937: [MOVIE, STILL]}) == 451 * 4  # each bound array once
    eight = build_plan(spec_with(spec, **MIXED, **EIGHT), "h", None, series(), bound={U937: [MOVIE]})
    assert eight.rows_by_id[U937].positions == (450 // 8) * 4
    assert weighed(None) == weighed(None, files=450) > weighed(None, files=1)  # a row that holds no shapes: as it was
    still = build_plan(one, "h", None, records(), bound={U937: [STILL]}).rows_by_id[U937]
    assert still.positions == build_plan(one, "h", None, records()).rows_by_id[U937].positions  # no time: the record


def test_a_rule_carries_the_size_along_t_and_the_levels_key_names_it(spec):
    plan = build_plan(spec_with(spec, **MIXED, **EIGHT), "h", None, series(), bound={U937: [MOVIE]})
    rule = plan.rows_by_id[U937].plan_rule
    assert rule["size"] == {"t": 8} and rule_levels_key(rule) == "p256-t8-l1-2-4"
    assert (plan.axes, plan.size) == ("tzyx", {"t": 8, "z": 32})
    assert "2D+t: 8 × 256 × 256" in plan.render_markdown()
    frame = build_plan(spec_with(spec, **MIXED, **ONE_FRAME), "h", None, series(), bound={U937: [MOVIE]})
    assert "size" not in frame.rows_by_id[U937].plan_rule  # a crop of one frame is a plane rule, from any frame
    assert plan.rows_by_id[HEMIBRAIN].plan_rule["size"] == {"z": 32}


def test_a_round_whose_harness_reads_no_time_plans_no_series_and_no_frames(spec):
    eight = spec_with(spec, **MIXED, **EIGHT)
    plan = build_plan(eight, "h", None, series(), bound={U937: [MOVIE]}, access={U937: ["frame"]}, time=False)
    assert plan.rows_by_id[U937].fit.reason == NO_TIME and not plan.rows_by_id[U937].in_pool
    assert (plan.axes, plan.size) == ("zyx", {"z": 32})
    rules = [row.plan_rule for row in plan.rows if row.in_pool]
    assert rules and not any("t" in rule.get("size", {}) or "gather_frames" in rule for rule in rules)
    # bound to one time point it is the dataset it is to that harness: in under a block of one frame, with the
    # rule of a plane and the weight its record gives it
    one = spec_with(spec, **MIXED, **ONE_FRAME)
    still = build_plan(one, "h", None, series(), bound={U937: [STILL]}, time=False).rows_by_id[U937]
    assert still.in_pool and "size" not in still.plan_rule
    assert still.positions == build_plan(one, "h", None, series()).rows_by_id[U937].positions


def test_the_estimates_multiply_by_the_frames(spec):
    bound = {U937: [MOVIE]}
    one = build_plan(spec_with(spec, **MIXED, **ONE_FRAME, **CAPPED), "h", None, series(), bound=bound)
    eight = build_plan(spec_with(spec, **MIXED, **EIGHT, **CAPPED), "h", None, series(), bound=bound)
    frame, frames = one.rows_by_id[U937], eight.rows_by_id[U937]
    assert frames.planned == frame.planned and sum(frame.planned.values())
    assert frames.planned_bytes == 8 * frame.planned_bytes


def test_the_arrays_gathered_by_frame_are_those_a_read_of_costs_a_frame(spec):
    volumes, volume, movie = (
        {"t": 40, "z": 30, "y": 600, "x": 700},
        {"z": 30, "y": 600, "x": 700},
        {"t": 40, "y": 9, "x": 9},
    )
    assert gathered_frames([volumes, volume, volumes], ["frame", "frame", "plane"]) == [0]  # one frame: no choice
    assert gathered([volumes, volume, movie, {"y": 9, "x": 9}], ["plane"] * 4) == [0, 1, 2]  # a frame is a unit too
    assert gathered_frames([volumes], None) == [] and gathered_frames(None, ["frame"]) == []
    one = spec_with(spec, **MIXED, **ONE_FRAME)
    plain = build_plan(one, "h", None, series(), bound={U937: [MOVIE]}).rows_by_id[U937]
    row = build_plan(one, "h", None, series(), bound={U937: [MOVIE]}, access={U937: ["frame"]}).rows_by_id[U937]
    assert row.plan_rule == {**plain.plan_rule, "gather_frames": [0]} and row.plan_digest != plain.plan_digest
    whole = build_plan(one, "h", None, series(), bound={U937: [MOVIE]}, access={U937: ["frame"]}, parts=False)
    assert whole.rows_by_id[U937].plan_rule == plain.plan_rule  # a harness that reads whole chunks gathers nothing


def test_a_round_whose_harness_stages_planes_plans_planes(spec):
    plan = build_plan(spec_with(spec, **MIXED), "h", None, records(), planes=True)
    assert (plan.axes, plan.size) == ("yx", {})
    assert all("size" not in row.plan_rule for row in plan.rows if row.in_pool)
    assert plan.rows_by_id[HEMIBRAIN].in_pool


def test_fit_under_a_size(spec):
    hemibrain = F[HEMIBRAIN]
    assert fit(hemibrain, spec).ok
    # a binding may read shallower arrays than the record lists: one of them must hold the footprint
    shallow = [{"z": 100, "y": 4096, "x": 4096}]
    reason = "footprint 128×1024×1024 exceeds every bound array (largest 100×4096×4096)"
    assert fit(hemibrain, spec, shallow).reason == reason
    assert fit(hemibrain, spec, [*shallow, {"z": 128, "y": 1024, "x": 1024}]).ok
    assert fit(F[U937], spec, [{"y": 2048, "x": 2048}]).ok  # a plane crop asks nothing of z
    plane_deep = spec_with(spec, **{"sampling.patch.3D": {"z": 1, "y": 256, "x": 256}})
    assert plane_deep.crop_size("3D") == {} and fit(hemibrain, plane_deep, shallow).ok


def test_a_time_series_is_out_under_several_frames_and_in_under_one(spec):
    series = dataclasses.replace(F[U937], dims="2D+t")
    assert fit(series, spec).reason == "footprint t 12 exceeds 1"  # a row that holds no shapes serves one frame
    assert fit(series, spec_with(spec, **{"sampling.patch.2D+t": {"y": 256, "x": 256}})).ok
    assert fit(series, spec_with(spec, **{"sampling.patch.2D+t": {"t": 1, "y": 256, "x": 256}})).ok
    assert fit(series, spec, planes=True).ok  # a plane round takes single frames, whatever the block says


def test_the_bytes_estimate_counts_the_planes_of_a_crop(spec):
    deep = build_plan(spec_with(spec, **MIXED), "h", None, records()).rows_by_id[HEMIBRAIN]
    flat = build_plan(spec_with(spec, **MIXED), "h", None, records(), planes=True).rows_by_id[HEMIBRAIN]
    crops = sum(deep.planned.values())
    assert deep.planned == flat.planned and crops == sum(deep.plan_rule["samples"].values())
    voxel = 1 + 8 + 8  # the raw's uint8 and the record's two uint64 label arrays
    assert deep.planned_bytes == 3 * crops * 256**2 * 32 * voxel == 32 * flat.planned_bytes  # levels, depth
    # a round whose harness writes whole chunks stages the up to four chunks a crop lies in per plane
    whole = build_plan(spec_with(spec, **MIXED), "h", None, records(), parts=False).rows_by_id[HEMIBRAIN]
    assert whole.planned_bytes == 4 * deep.planned_bytes


def test_a_stage_of_parts_is_estimated_to_write_a_crops_own_voxels(spec):
    """A stage writes the box of each crop at each level: a quarter of the four chunks around it."""
    for planes in (False, True):  # a deep rule and a plane one
        row = build_plan(spec_with(spec, **MIXED), "h", None, records(), planes=planes).rows_by_id[HEMIBRAIN]
        old = build_plan(spec_with(spec, **MIXED), "h", None, records(), planes=planes, parts=False)
        assert 4 * row.planned_bytes == old.rows_by_id[HEMIBRAIN].planned_bytes
    assert parts_round("4") and not any(parts_round(version) for version in ("", "1", "2", "3"))


def test_a_rule_says_use_source_multiscales_only_where_it_is_asked_and_the_row_holds_scales(spec):
    """Under a definition that asks for the source's levels, the rule of a dataset whose prepared row holds scales
    says so, and its artifact is apart from the others'."""
    halved, quartered = ({"z": n, "y": n, "x": n} for n in (2, 4))
    assert bound_scales([{"id": "a", "raw_scales": [[halved]]}, {"id": "b", "raw_scales": None}, {"id": "c"}]) == {
        "a": [[halved]]
    }
    scales = {HEMIBRAIN: [[halved, quartered]]}
    finest = build_plan(spec_with(spec, **MIXED), "h", None, records()).rows_by_id[HEMIBRAIN]
    # a definition that does not ask: the row's scales do not change the rule
    unasked = build_plan(spec_with(spec, **MIXED), "h", None, records(), scales=scales).rows_by_id[HEMIBRAIN]
    assert "use_source_multiscales" not in unasked.plan_rule and unasked.plan_digest == finest.plan_digest
    asking = spec_with(spec, **MIXED, **{"sampling.use_source_multiscales": True})
    asked = build_plan(asking, "h", None, records(), scales=scales)
    scaled = asked.rows_by_id[HEMIBRAIN]
    assert scaled.plan_rule["use_source_multiscales"] is True and scaled.plan_digest != finest.plan_digest
    assert scaled.planned_bytes == finest.planned_bytes
    # a dataset whose row holds no scales keeps its rule, and so its artifact, under a definition that asks; so
    # does every dataset of a round whose harness reads no scales (`scales` None)
    others = [row for row in asked.rows if row.plan_rule and row.id != HEMIBRAIN]
    assert others and not any("use_source_multiscales" in row.plan_rule for row in others)
    assert build_plan(asking, "h", None, records()).rows_by_id[HEMIBRAIN].plan_digest == finest.plan_digest


def test_the_bytes_estimate_counts_the_label_arrays(spec):
    """Stage jobs of 2026-12-14 refused five records as over the cap that the plan had put under it: hemibrain
    at 485 GB against an estimate of 29 GB, which counted its uint8 raw and neither of its uint64 labels."""

    def planned(labels: dict[str, list[int]] | None) -> tuple[int, int]:
        row = build_plan(spec_with(spec, **MIXED), "h", None, records(), labels=labels).rows_by_id[HEMIBRAIN]
        return row.planned_bytes, 3 * sum(row.planned.values()) * 256**2 * 32

    by_record, boxes = planned(None)  # no binding known: every label array the record lists
    assert by_record == boxes * (1 + 8 + 8)
    assert planned({HEMIBRAIN: [1]})[0] == boxes * (1 + 8)  # the binding pairs one label with its raw
    assert planned({HEMIBRAIN: [3]})[0] == boxes * (1 + 8 + 8 + 8)  # one more than the record lists: its widest


def test_valid_2d_plan(spec_2d):
    plan = build_plan(spec_2d, "h", None, records())
    assert plan.valid and plan.errors == []
    assert {r.id for r in plan.rows if r.admitted and r.fit is not None and r.fit.ok} == {BCSS, U937}
    assert ONE_CH not in plan.rows_by_id and plan.excluded["excluded by id: one channel"] == 1
    assert plan.n_seen == len(records()) and set(plan.rows_by_id) == {BCSS, U937}
    assert plan.rows_by_id[BCSS].notes == []
    assert plan.rows_by_id[U937].splits == {"train": 20, "val": 3, "test": 2}
    assert plan.rows_by_id[U937].weight == pytest.approx(10 / (10 + 906**0.5), rel=1e-3)
    assert DUP not in plan.rows_by_id and MITOLAB not in plan.rows_by_id
    assert any(rule.startswith("largest raw array under min_size_voxels") for rule in plan.excluded)
    assert plan.warnings == [
        "sampling.label_axis is ignored: labels are a separate tensor (spec v0.4 §8.5)",
        "set and without effect (nothing reads them): sampling.emit, cache",
        "dedup.by content_hash is not available; doi used",
    ]


def test_channel_policy(spec_2d_mixed):
    plan = build_plan(spec_2d_mixed, "h", None, records())
    assert f"patch.c: all needs one channel count; pool has {{1: ['{ONE_CH}'], 3: ['{BCSS}', '{U937}']}}" in plan.errors
    assert build_plan(spec_with(spec_2d_mixed, **{"sampling.patch.c": 1}), "h", None, records()).valid


def test_holdout_goes_to_test(spec_2d):
    plan = build_plan(spec_with(spec_2d, **{"splits.holdout_ids": [U937]}), "h", None, records())
    assert plan.rows_by_id[U937].splits == {"train": 0, "val": 0, "test": 25}


def test_no_dataset_admitted(spec):
    plan = build_plan(spec_with(spec, **{"select.paths": ["nowhere/**"]}), "h", None, records())
    assert plan.errors == ["no dataset admitted"]


def test_a_pool_over_the_limit_is_refused_with_the_number(spec_2d, monkeypatch):
    """A round's state holds every dataset's row and is one Temporal payload: a pool it could not hold is
    refused where it is planned, before a round exists."""
    monkeypatch.setattr("mia_buffers.plan.MAX_POOL", 1)
    plan = build_plan(spec_2d, "h", None, records())
    assert plan.errors == ["the pool holds 2 datasets and a round holds at most 1: narrow the selection"]
    monkeypatch.setattr("mia_buffers.plan.MAX_POOL", 2)
    assert build_plan(spec_2d, "h", None, records()).valid


async def test_the_state_of_the_largest_pool_is_under_half_of_what_temporal_takes_as_one_payload():
    """Temporal refuses a payload over 2 MB, and a round's state is one. A row says what comes next and holds
    no text and no history, so the state's size follows the number of datasets, never the jobs, tries,
    rebuilds, handovers or days of a round. `MAX_POOL` rows with every field a round in steps sets at its
    longest (a row no phase holds whole: a job, a wait and a rebuild at once), in a state that also hands
    over a rebuild and queued signals naming every record, stay under half of that. A field added to a row
    fails here until the limit is lowered. That no round puts more into a row is looked at with every stage
    write of the workflow tests (`fat` in `test_buffers_workflows.py`)."""
    from temporalio.converter import DataConverter

    from mia_buffers.models import BufferState, DatasetStatus, DegradedSignal, Queued
    from mia_buffers.plan import MAX_POOL
    from mia_data.models import LabelEvent

    rows = [
        DatasetStatus(
            record=f"{number:05d}".ljust(80, "r"),
            group=f"{number % 50:02d}".ljust(40, "g"),
            manual=False,
            status="waiting-dataset",
            volumes=99,
            weight=1 / MAX_POOL,
            rebuilds=52,
            jobs=["/".ljust(180, "w")],
            step="start",
            tries=100,
            job_id="123456789012",
            why="waiting-dataset",
            in_pass=True,
        )
        for number in range(MAX_POOL)
    ]
    records = [row.record for row in rows]
    words = "🙂" * 500  # the longest text the state takes from outside: the keeper's reason, 12 bytes a character
    events = [
        LabelEvent("approve", str(number) * 12, "human:" + "a" * 39, "2026-12-24T00:00:00Z") for number in range(5)
    ]
    state = BufferState(
        7,
        round_id="i12345678-e1234567890123456",
        buffer_id="i12345678-e1234567890123456",
        stage="serving",
        steps=True,
        datasets=rows,
        handled=["1234567890123456"] * 50,
        superseded=["i12345678-e1234567890123456"] * 50,
        accepted={row.group: 0.123456789 for row in rows},
        passes={"sourcing": 9, "staged": 9, "plan-review": 9},
        pass_stage="staged",
        result=words,
        turns="i12345678-e1234567890123456-turns-99",
        rebuilding=records,
        rebuild_reason=words,
        queued_gos=events,
        queued_approves=events,
        queued_cancels=events,
        queued_retires=events,
        queued_lifecycle=[Queued("degraded", "i12345678-e1234567890123456", degraded=DegradedSignal(records, words))],
        queued_drops=records,
    )
    (payload,) = await DataConverter.default.encode([state])
    assert len(payload.data) < 2 * 1024 * 1024 / 2


def test_markdown_has_one_row_per_admitted_record_and_errors_first(spec, spec_2d):
    plan = build_plan(spec_with(spec, **{"select.where.annotations.source": "any"}), "h", "abc", records())
    text = plan.render_markdown()
    assert text.index("## Errors") < text.index("| id |")
    for record_id in F:
        assert text.count(f"| {record_id} |") == (1 if record_id in plan.rows_by_id else 0)
    assert f"## Excluded by selection ({sum(plan.excluded.values())})" in text
    for rule, count in plan.excluded.items():
        assert f"| {rule} | {count} |" in text
    assert f"({len([r for r in plan.rows if r.in_pool])} in the pool, {len(F)} seen)" in text
    valid = build_plan(spec_2d, "h", None, records())
    assert "## Errors" not in valid.render_markdown() and isinstance(valid, Plan)
    assert [row["id"] for row in valid.to_dict()["rows"]] == [
        row.id for row in sorted(valid.rows, key=lambda r: r.path)
    ]


def test_record_without_technical_is_a_row_not_a_crash(spec_2d):
    row = build_plan(
        spec_with(spec_2d, **{"select.where.license.allow_unknown": True}), "h", None, records()
    ).rows_by_id[DUP]
    assert (
        row.rule == "admitted" and row.fit == Fit(False, "no array shape", (1024, 1024), False) and row.positions == 0
    )


def _record(**overrides) -> dict:
    base = yaml.safe_load((CATALOG / "datasets/2D/TEM/synthetic-em-2d-1ch.yaml").read_text())
    base.update(overrides)
    return base


def test_markdown_escapes_record_text(spec_2d_mixed):
    evil = _record(id="evil | pool | admitted", doi=None, license={"spdx": "x\ny|z", "url": None})
    text = build_plan(spec_2d_mixed, "h", None, [*records(), ("datasets/2D/TEM/zz-evil.yaml", evil)]).render_markdown()
    assert "| license x y\\|z not in allowed | 1 |" in text  # the excluded-rule table escapes the record's text too
    assert "\n| pool |" not in text


def test_malformed_record_is_a_row_not_a_crash(spec_2d_mixed):
    bad = _record(id="bad-arrays", doi=None, technical={"arrays": ["nope"]})
    unreadable = {"id": "bad-yaml", "_unreadable": "ParserError: while parsing"}
    plan = build_plan(
        spec_2d_mixed,
        "h",
        None,
        [*records(), ("datasets/2D/TEM/zz-bad.yaml", bad), ("datasets/2D/TEM/zz-yaml.yaml", unreadable)],
    )
    assert plan.rows_by_id["bad-arrays"].rule.startswith("record unreadable: AttributeError")
    assert plan.rows_by_id["bad-yaml"].rule == "record unreadable: ParserError: while parsing"
    assert plan.valid is False or plan.valid is True  # the plan was built either way
    assert plan.n_seen == len(records()) + 2 and plan.to_dict()["n_seen"] == plan.n_seen


def test_positions_counts_footprints_along_every_axis(spec):
    assert positions(F[HEMIBRAIN], spec) == 1 * (41394 // (32 * 4)) * (39725 // 1024) * (34427 // 1024)
    planes = spec_with(spec, **{"sampling.patch.3D": {"y": 256, "x": 256}})  # plane crops of a 3D record
    assert positions(F[HEMIBRAIN], planes) == 41394 * (39725 // 1024) * (34427 // 1024)


def test_assumed_voxel_size_admits_mitolab_unless_disabled(spec):
    small = spec_with(spec, **{"sampling.patch.2D": {"y": 64, "x": 64}, "sampling.levels": [1, 2]})
    assert fit(F[MITOLAB], small).reason == (
        "fits (shape varies: checked against the representative item; voxel size assumed for x, y)"
    )
    strict = spec_with(small, **{"sampling.assume_voxel_size": False})
    assert fit(F[MITOLAB], strict).reason == "voxel size unknown"


def test_plan_rows_carry_voxel_size_and_recipe(spec_2d_mixed):
    one = spec_with(spec_2d_mixed, **{"sampling.patch.c": 1})
    plan = build_plan(one, "h", None, records())
    assert plan.valid
    assert plan.rows_by_id[U937].voxel_size_nm == {"x": 45.0718, "y": 45.0718} and plan.rows_by_id[U937].assumed == []
    assert plan.rows_by_id[U937].channel_recipe == {"op": "mean"}
    assert plan.rows_by_id[U937].bytes == 1153470226  # the record's size_bytes, for the raw quota
    assert plan.rows_by_id[ONE_CH].channel_recipe == {"op": "channel", "index": 0}
    three = build_plan(spec_with(spec_2d_mixed, **{"sampling.patch.c": 3}), "h", None, records())
    assert three.valid and three.rows_by_id[ONE_CH].channel_recipe == {"op": "replicate"}
    assert three.rows_by_id[BCSS].channel_recipe == {"op": "rgb"}
    two = build_plan(spec_with(spec_2d_mixed, **{"sampling.patch.c": 2}), "h", None, records())
    assert two.errors == [f"patch.c: 2 needs at least 2 channels; ['{ONE_CH}'] have fewer"]
    assert "| 45.0718×45.0718 |" in plan.render_markdown()
    placeable = records()  # the fixture lists two modalities; this row is planned as one organism's FIB-SEM
    for _, record in placeable:
        if record["id"] == MITOLAB:
            record["imaging"].update(organism=["Mus musculus"], modality=["FIB-SEM"])
    mito = build_plan(
        spec_with(
            one,
            **{"sampling.patch.2D": {"y": 64, "x": 64}, "sampling.levels": [1, 2], "select.where.min_size_voxels": 0},
        ),
        "h",
        None,
        placeable,
    )
    assert "| 8×8 (assumed) |" in mito.render_markdown() and mito.rows_by_id[MITOLAB].assumed == ["x", "y"]


def test_policy_error_lists_are_capped(spec_2d_mixed):
    from mia_buffers.plan import _some

    assert _some(["a", "b"]) == ["a", "b"] and _some([str(i) for i in range(8)]) == [
        "0",
        "1",
        "2",
        "3",
        "4",
        "… 3 more",
    ]


def test_not_prepared_rows_are_out_with_their_rule(spec_2d):
    plan = build_plan(spec_2d, "h", None, records(), prepared={U937})
    rows = plan.rows_by_id
    assert rows[U937].in_pool and rows[BCSS].rule == NOT_PREPARED and not rows[BCSS].in_pool
    assert rows[BCSS].fit is not None and rows[BCSS].fit.ok and rows[BCSS].weight == 0.0 and rows[BCSS].splits == {}
    assert plan.valid and rows[U937].weight == 1.0
    assert "## Not prepared (1)" in plan.render_markdown()
    assert build_plan(spec_2d, "h", None, records()).rows_by_id[BCSS].in_pool  # None: rule not applied
    by_id = {row["id"]: row for row in plan.to_dict({U937: "prepared"})["rows"]}
    assert by_id[U937]["prepared"] == "prepared" and by_id[BCSS]["prepared"] == "unprepared"
    assert "prepared" not in plan.to_dict()["rows"][0]


def test_rows_carry_the_split_policy(spec_2d):
    plan = build_plan(spec_with(spec_2d, **{"splits.holdout_ids": [U937]}), "h", None, records())
    fractions = {"train": 0.8, "val": 0.1, "test": 0.1}
    assert plan.rows_by_id[U937].split == {"policy": "holdout", "fractions": fractions, "seed": 0}
    assert plan.rows_by_id[BCSS].split["policy"] == "fractions" and plan.to_dict()["rows"][0]["split"]


def test_stratify_by_is_a_plan_error(spec_2d):
    plan = build_plan(spec_with(spec_2d, **{"splits.stratify_by": ["modality"]}), "h", None, records())
    assert "splits.stratify_by is not implemented; remove it" in plan.errors


@pytest.fixture
def plan_2d(spec_2d) -> Plan:
    return build_plan(spec_2d, "h", None, records())


@pytest.fixture
def records_single_plane() -> list[tuple[str, dict]]:
    """The catalog with every record cut to one item and every raw array to one plane (t and z of 1): one plane
    lands in one split, so the expectation of val and test is under one sample."""
    single = records()
    for _, record in single:
        record.setdefault("data", {})["n_items"] = 1
        for array in (record.get("technical") or {}).get("arrays") or []:
            if array.get("role") == "raw" and array.get("axes") and array.get("shape"):
                sizes = zip(array["axes"], array["shape"], strict=True)
                array["shape"] = [1 if axis in "tz" else size for axis, size in sizes]
    return single


def _share(row, spec: Spec) -> dict[str, int]:
    """What `plan_rule` gives the row: its weight's share of each split's crops."""
    sampling = spec.sampling
    return {
        name: crops_for(row.weight, total, sampling.max_crops_per_dataset) for name, total in sampling.crops.items()
    }


def test_crops_for_is_the_share_rounded_up_to_a_power_of_two():
    assert crops_for(0.004, 1_000_000, 1 << 20) == 4096
    assert crops_for(0.0038, 1_000_000, 1 << 20) == 4096  # a pool that grew a little: the same count
    assert crops_for(0.003, 1000, 4096) == 4
    assert crops_for(0.0, 1000, 4096) == 1  # every dataset gets at least one
    assert crops_for(0.5, 1_000_000, 4096) == 4096  # the cap
    assert crops_for(0.5, 1_000_000, 3000) == 3000


def test_rows_carry_their_share_as_a_rule_and_digest(plan_2d, spec_2d):
    row = next(r for r in plan_2d.rows if r.in_pool)
    assert row.plan_rule is not None
    assert set(row.plan_rule) == {"seed", "patch", "levels", "samples", "split", "channel_recipe"}
    assert row.plan_rule["samples"] == _share(row, spec_2d) and "weight" not in row.plan_rule
    assert row.plan_digest == plan_digest(row.plan_rule) and len(row.plan_digest) == 64
    other = next(r for r in plan_2d.rows if r.in_pool and r.id != row.id)
    assert (row.plan_digest == other.plan_digest) == (row.plan_rule == other.plan_rule)
    assert row.rule == "admitted"  # the selection rule stays a string beside the sample rule


def test_rule_json_matches_the_harness_dump(plan_2d):
    row = plan_2d.rows_by_id[U937]
    counts = row.plan_rule["samples"]
    assert (
        row.plan_digest
        == hashlib.sha256(
            b'{"channel_recipe":null,"levels":[1,2,4],"patch":256,'
            + f'"samples":{{"test":{counts["test"]},"train":{counts["train"]},"val":{counts["val"]}}},'.encode()
            + b'"seed":0,"split":{"fractions":{"test":0.1,"train":0.8,"val":0.1},"policy":"fractions","seed":0}}'
        ).hexdigest()
    )


def test_planned_is_the_share_a_record_can_supply(plan_2d, spec_2d):
    fractions = spec_2d.splits.fractions
    bcss, u937 = plan_2d.rows_by_id[BCSS], plan_2d.rows_by_id[U937]
    # BCSS: 151 one-plane images, each whole in one split: every split all but surely holds one of them
    assert bcss.planned == bcss.plan_rule["samples"]
    # U937: 25 one-plane items (n_items and t count the same fields): a split holds none with (1 - fraction) ** 25
    assert u937.planned == {
        name: round(count * (1 - (1 - fractions[name]) ** 25)) for name, count in u937.plan_rule["samples"].items()
    }
    # a crop's own voxels per level, never more than the record's whole pyramids (25 planes of 2048², 3 channels)
    crops = sum(u937.planned.values())
    voxel = 3 * 2 + 2 + 2 + 1  # three uint16 channels and the record's label arrays: two uint16, one uint8
    whole = int(25 * 2048 * 2048 * voxel * (1 + 1 / 4 + 1 / 16))
    assert u937.planned_bytes == min(3 * crops * 256 * 256 * voxel, whole)
    assert plan_2d.valid


def test_split_unsupplied_by_every_record_is_an_error(spec_2d, records_single_plane):
    # one record of one plane: it lands whole in one split, so 1 val crop is expected 0.1 times
    one = [(path, record) for path, record in records_single_plane if record["id"] == U937]
    spec = spec_with(spec_2d, **{"sampling.crops": {"train": 8, "val": 1, "test": 1}})
    plan = build_plan(spec, "h", None, one)
    assert any(e.startswith("split 'test': no record can supply it") for e in plan.errors)
    assert any(e.startswith("split 'val': no record can supply it") for e in plan.errors)
    assert not any(e.startswith("split 'train'") for e in plan.errors)


def test_a_pool_of_single_images_supplies_every_split(spec_2d_mixed, records_single_plane):
    # 4 val crops each (the cap). The 2048² images hold two footprints across and go whole to one split: 25 of them
    # make a split all but certain, and the two 2467 × 3394 images of BCSS expect 0.76, which rounds to 1. The
    # 4096² images hold four footprints and are cut into a range for every split.
    edits = {"sampling.crops": {"train": 1000, "val": 100, "test": 100}, "sampling.max_crops_per_dataset": 4}
    plan = build_plan(spec_with(spec_2d_mixed, **edits), "h", None, records_single_plane)
    pool = {row.id: row for row in plan.rows if row.in_pool}
    assert len(pool) == 3 and pool[ONE_CH].planned == pool[ONE_CH].plan_rule["samples"]
    assert not any(e.startswith("split ") for e in plan.errors)


def test_a_volume_too_small_to_cut_goes_whole_to_one_split(spec_2d, records_single_plane):
    # one image of two footprints across: 4 val crops are expected 0.4 times, which rounds to none
    one = [(path, record) for path, record in records_single_plane if record["id"] == U937]
    edits = {"sampling.crops": {"train": 1000, "val": 100, "test": 100}, "sampling.max_crops_per_dataset": 4}
    row = build_plan(spec_with(spec_2d, **edits), "h", None, one).rows_by_id[U937]
    assert row.planned == {"train": 3, "val": 0, "test": 0}


def test_a_volume_of_as_many_footprints_as_splits_supplies_every_split(spec_2d):
    # one 5-plane volume: the harness cuts it along z and a split left with no plane takes one from the largest
    five_planes = [(path, record) for path, record in records() if record["id"] == U937]
    record = five_planes[0][1]
    record["data"]["n_items"] = 1
    record["technical"]["arrays"] = [{**record["technical"]["arrays"][0], "shape": [5, 3, 4096, 4096]}]
    plan = build_plan(spec_2d, "h", None, five_planes)
    row = plan.rows_by_id[U937]
    assert row.planned == row.plan_rule["samples"]
    assert not any(e.startswith("split ") for e in plan.errors)


def test_plan_digest_golden():
    """The cross-repo pin: the harness's PlanRule.digest() of the same rule must give this hex."""
    rule = {
        "seed": 0,
        "patch": 256,
        "levels": [1, 2, 4],
        "samples": {"train": 1000, "val": 20, "test": 20},
        "split": {"policy": "fractions", "fractions": {"train": 0.8, "val": 0.1, "test": 0.1}, "seed": 0},
        "channel_recipe": None,
    }
    assert plan_digest(rule) == "2827e3d249deb0a8bb8ecc10cb579ce0f37c9a4d2667f04af2914388bc04ae74"


def test_raw_array_without_extents_counts_the_full_request(spec_2d):
    with_odd_array = records()
    for _, record in with_odd_array:
        if record["id"] == U937:
            record["technical"]["arrays"].append({"role": "raw", "axes": "t", "shape": [5]})
    row = build_plan(spec_2d, "h", None, with_odd_array).rows_by_id[U937]
    assert row.planned == row.plan_rule["samples"]  # an array with no shape may hold planes of every split
    assert UNKNOWN_SHAPE_NOTE in row.notes


def test_holdout_only_pool_cannot_supply_train(spec_2d):
    plan = build_plan(spec_with(spec_2d, **{"splits.holdout_ids": [U937, BCSS]}), "h", None, records())
    row = plan.rows_by_id[U937]
    assert row.planned == {"train": 0, "val": 0, "test": row.plan_rule["samples"]["test"]}
    assert any(e.startswith("split 'train': no record can supply it") for e in plan.errors)


def test_a_heavy_dataset_stops_at_the_cap(spec_2d, plan_2d):
    capped = build_plan(spec_with(spec_2d, **{"sampling.max_crops_per_dataset": 8}), "h", None, records())
    pool = [row for row in capped.rows if row.in_pool]
    assert pool and all(max(row.plan_rule["samples"].values()) <= 8 for row in pool)
    assert any(row.plan_rule["samples"]["train"] == 8 for row in pool)
    # the cap leaves the weights alone: a capped dataset's crops are drawn more often
    assert {row.id: row.weight for row in pool} == {row.id: row.weight for row in plan_2d.rows if row.in_pool}


def test_a_pool_the_cap_keeps_short_of_the_crops_asked_for_is_a_warning(spec_2d, plan_2d):
    def short(plan: Plan) -> list[str]:
        return [warning for warning in plan.warnings if "crops asked for" in warning]

    assert short(plan_2d) == []  # uncapped, the rounding up plans at least what was asked
    crops = {"train": 1000000, "val": 2000, "test": 2000}
    capped = build_plan(
        spec_with(spec_2d, **{"sampling.max_crops_per_dataset": 1, "sampling.crops": crops}), "h", None, records()
    )
    pool = [row for row in capped.rows if row.in_pool]
    planned = sum(row.planned["train"] for row in pool)
    assert planned <= len(pool)
    assert short(capped)[0] == (
        f"split 'train': the pool is planned to supply {planned} of the 1000000 crops asked for; "
        f"{len(pool)} of its {len(pool)} datasets have a larger share than sampling.max_crops_per_dataset (1) allows"
    )
    assert [warning.split(":")[0] for warning in short(capped)] == ["split 'train'", "split 'val'", "split 'test'"]


def test_the_plan_table_shows_each_datasets_crops_and_coverage(plan_2d, spec_2d):
    row = plan_2d.rows_by_id[U937]
    md = plan_2d.render_markdown()
    cell = " · ".join(f"{name} {row.planned[name]}" for name in spec_2d.sampling.crops)
    coverage = sum(row.planned.values()) / row.positions
    assert f"| {cell} | {coverage:.2g}× |" in md
    assert "| split preview | crops | coverage | est. bytes |" in md and "est. read" not in md
    assert " uncompressed (planned is an expectation" in md and "read from the sources" not in md
    planned = sum(sum(r.planned.values()) for r in plan_2d.rows if r.in_pool)
    assert f"planned {planned} of requested {sum(spec_2d.sampling.crops.values())} crops; ~" in md
    assert "expectation over each record's items" in md
    assert plan_2d.crops == spec_2d.sampling.crops


FILTERS = [{"name": "content"}, {"name": "labelled"}]


def test_plan_digest_with_filters_golden():
    """The cross-repo pin: the harness's PlanRule.digest() of the same rule with these filters gives this hex."""
    rule = {
        "seed": 0,
        "patch": 256,
        "levels": [1, 2, 4],
        "samples": {"train": 1000, "val": 20, "test": 20},
        "split": {"policy": "fractions", "fractions": {"train": 0.8, "val": 0.1, "test": 0.1}, "seed": 0},
        "channel_recipe": None,
        "filters": FILTERS,
    }
    assert plan_digest(rule) == "543be40667f56b2ed78ee2da2472d6bf56a12649a3711589d3db493e1d5dbc5d"


def test_plan_digest_with_gather_golden():
    """The cross-repo pin: the harness's PlanRule.digest() of the same rule that gathers its first raw gives this hex."""
    rule = {
        "seed": 0,
        "patch": 256,
        "levels": [1, 2, 4],
        "samples": {"train": 1000, "val": 20, "test": 20},
        "split": {"policy": "fractions", "fractions": {"train": 0.8, "val": 0.1, "test": 0.1}, "seed": 0},
        "channel_recipe": None,
        "gather": [0],
    }
    assert plan_digest(rule) == "830dd7d1617b56c48cfce4b6a0f64088d75641919256389ca766deaddbd83433"
    # and of a rule of eight frames by 32 planes whose first raw is gathered by frame (its `tests/test_time.py`)
    frames = {key: value for key, value in rule.items() if key != "gather"}
    frames |= {"size": {"t": 8, "z": 32}, "gather_frames": [0]}
    assert plan_digest(frames) == "c8220f5e1ee89757997d9192c1c61e1deab19c33b57c524e199ac2d564994401"


def test_a_rule_has_filters_only_when_the_definition_does(spec_2d):
    plain = build_plan(spec_2d, "h", None, records()).rows_by_id[U937]
    assert "filters" not in plain.plan_rule
    filtered = build_plan(spec_with(spec_2d, **{"sampling.filters": FILTERS[::-1]}), "h", None, records())
    row = filtered.rows_by_id[U937]
    assert row.plan_rule["filters"] == FILTERS  # name order, whatever the definition's
    assert {**row.plan_rule, "filters": None} == {**plain.plan_rule, "filters": None}
    assert row.plan_digest != plain.plan_digest and row.planned == plain.planned


def test_planned_reads_up_to_with_filters(spec_2d):
    plain = build_plan(spec_2d, "h", None, records()).render_markdown()
    assert "up to" not in plain
    text = build_plan(spec_with(spec_2d, **{"sampling.filters": FILTERS}), "h", None, records()).render_markdown()
    assert "| up to train " in text and "\nplanned up to " in text
