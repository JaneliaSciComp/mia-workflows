import copy
import hashlib
from pathlib import Path

import pytest
import yaml

from mia_buffers.spec import (
    Spec,
    SpecError,
    load_prep_text,
    load_spec,
    load_spec_text,
    shape_errors,
    spec_hash,
    spec_text_hash,
)

FIXTURES = Path(__file__).parent / "fixtures" / "buffers"


def test_example_spec_loads():
    spec = load_spec(FIXTURES / "spec.yaml")
    assert spec.name == "microscopy-foundation-pretrain" and spec.sampling.levels == [1, 2, 4]
    assert spec.patch_for("2D") == {"y": 256, "x": 256} and spec.sampling.patch.c == "all"
    assert (
        Spec.model_validate(
            {**spec.model_dump(by_alias=True, exclude={"warnings"}), "sampling": {"patch": {"2D": {"y": 8, "x": 8}}}}
        ).sampling.patch.c
        == 1
    )
    assert spec.select.where.license.in_ == ["CC0-1.0", "CC-BY-3.0", "CC-BY-4.0", "MIT", "BSD-3-Clause"]
    assert spec.sampling.weighting.temperature == 0.5
    assert spec.splits.fractions == {"train": 0.8, "val": 0.1, "test": 0.1}
    assert spec.warnings == [
        "sampling.label_axis is ignored: labels are a separate tensor (spec v0.4 §8.5)",
        "set and without effect (nothing reads them): sampling.emit, cache",
    ]
    quiet = spec.model_dump(by_alias=True, exclude={"warnings", "cache"})
    quiet["sampling"] = {"patch": quiet["sampling"]["patch"], "dtype": "float32"}  # the default, said aloud
    assert Spec.model_validate(quiet).warnings == []
    quiet["sampling"] |= {"dtype": "uint8", "resample": {"target_voxel_size": {"x": 8}}}
    assert Spec.model_validate(quiet).warnings == [
        "set and without effect (nothing reads them): sampling.resample, sampling.dtype"
    ]


def _merge(base: dict, edit: dict) -> dict:
    out = copy.deepcopy(base)
    for key, value in edit.items():
        out[key] = _merge(out[key], value) if isinstance(value, dict) and isinstance(out.get(key), dict) else value
    return out


@pytest.mark.parametrize(
    "edit,needle",
    [
        ({"sampling": {"weigthing": {}}}, "weigthing"),
        ({"sampling": {"levels": [2, 4]}}, "levels"),
        ({"sampling": {"levels": [1, 1]}}, "levels"),
        ({"splits": {"fractions": {"train": 0.8, "val": 0.1, "test": 0.3}}}, "fractions"),
        ({"catalog": {"ref": "main"}}, "ref"),
        ({"select": {"where": {"sample_type": {"in": ["tissue"]}}}}, "sample_type"),
        ({"sampling": {"patch": {"2D": {"y": 256, "xx": 256}}}}, "xx"),
        ({"sampling": {"patch": {"2D": {"y": 0, "x": 256}}}}, "y"),
        ({"sampling": {"patch": {"2D": {"y": 128, "x": 256}}}}, r"patch must be square \(y == x\)"),
    ],
)
def test_refused(tmp_path, edit, needle):
    data = _merge(yaml.safe_load((FIXTURES / "spec.yaml").read_text()), edit)
    path = tmp_path / "spec.yaml"
    path.write_text(yaml.safe_dump(data))
    with pytest.raises(SpecError, match=needle):
        load_spec(path)


def test_spec_hash_is_file_sha256():
    path = FIXTURES / "spec.yaml"
    assert spec_hash(path) == hashlib.sha256(path.read_bytes()).hexdigest()


def test_ready_and_sourcing_defaults():
    spec = load_spec(FIXTURES / "spec.yaml")
    assert spec.ready.min_fraction == 1.0 and spec.sourcing.dataset_timeout_days == 14
    assert spec.ready.finished_weight == 0.9  # spec finished-weight §5.4: a definition that says nothing gets 0.9


@pytest.mark.parametrize("name", ["min_fraction", "finished_weight"])
@pytest.mark.parametrize("value", [0, 1.5])
def test_ready_fraction_bounds(tmp_path, name, value):
    path = tmp_path / "spec.yaml"
    edit = {"ready": {name: value}}
    path.write_text(yaml.safe_dump(_merge(yaml.safe_load((FIXTURES / "spec.yaml").read_text()), edit)))
    with pytest.raises(SpecError, match=name):
        load_spec(path)


def test_load_spec_text_matches_load_spec():
    path = FIXTURES / "spec.yaml"
    assert load_spec_text(path.read_text()) == load_spec(path)
    assert spec_text_hash(path.read_text()) == spec_hash(path)


def test_lifecycle_fields_and_defaults(tmp_path):
    spec = load_spec(FIXTURES / "spec.yaml")
    assert spec.plan.auto_approve is False and spec.sourcing.unprepared == "skip"
    assert spec.idle.hours == 72 and spec.retire_after_days == 365 and spec.health.max_empty_fraction == 0.05
    path = tmp_path / "spec.yaml"
    path.write_text(
        yaml.safe_dump(
            _merge(yaml.safe_load((FIXTURES / "spec.yaml").read_text()), {"sourcing": {"unprepared": "request"}})
        )
    )
    with pytest.raises(SpecError, match="unprepared"):
        load_spec(path)


# -- the preparation request

PREP_SELECT = {"paths": ["datasets/**"], "where": {"license": {"in": ["CC0-1.0"]}}}


@pytest.mark.parametrize(
    "body",
    [{"records": ["a", "b"]}, {"select": PREP_SELECT}],
)
def test_prep_spec_takes_records_or_select(body):
    text = yaml.safe_dump(
        {"schema_version": 1, "kind": "preparation", "catalog": {"repo": "o/c", "ref": "c" * 40}, **body}
    )
    spec = load_prep_text(text)
    assert spec.timeout_days == 14 and spec.max_records == 25 and (spec.records == ["a", "b"]) == ("records" in body)
    assert (spec.select is not None) == ("select" in body)


@pytest.mark.parametrize(
    "body,needle",
    [
        ({"records": ["a"], "select": PREP_SELECT}, "exactly one"),
        ({}, "exactly one"),
        ({"records": []}, "exactly one"),
        ({"records": ["a"], "kind": "buffer"}, "kind"),
        ({"records": ["a"], "timeout_days": 0}, "timeout_days"),
        ({"records": ["a"], "max_records": 0}, "max_records"),
        ({"records": ["a"], "max_records": 201}, "max_records"),
        ({"records": ["a"], "name": "x"}, "name"),
    ],
)
def test_prep_spec_refused(body, needle):
    data = {"schema_version": 1, "kind": "preparation", "catalog": {"repo": "o/c", "ref": "c" * 40}, **body}
    with pytest.raises(SpecError, match=needle):
        load_prep_text(yaml.safe_dump(data))


def test_buffer_spec_refuses_a_prep_request_by_name():
    data = {"schema_version": 1, "kind": "preparation", "catalog": {"repo": "o/c", "ref": "c" * 40}, "records": ["a"]}
    with pytest.raises(SpecError, match="file it with Prepare"):
        load_spec_text(yaml.safe_dump(data))


def test_crops_default_and_must_match_splits():
    data = yaml.safe_load((FIXTURES / "spec.yaml").read_text())
    data["sampling"].pop("crops", None)
    spec = load_spec_text(yaml.safe_dump(data))
    assert spec.sampling.crops == {"train": 100000, "val": 2000, "test": 2000}
    assert spec.sampling.max_crops_per_dataset == 1024
    data["splits"]["fractions"] = {"train": 0.8, "val": 0.1, "test": 0.0, "extra": 0.1}
    with pytest.raises(SpecError, match="sampling.crops must name exactly the splits"):
        load_spec_text(yaml.safe_dump(data))


def test_a_stored_spec_with_a_sample_plan_loads_with_a_warning():
    data = yaml.safe_load((FIXTURES / "spec.yaml").read_text())
    data["sampling"]["plan"] = {"samples": {"train": 1000, "val": 20, "test": 20}}
    spec = load_spec_text(yaml.safe_dump(data))
    assert spec.sampling.crops == data["sampling"]["crops"]
    assert any(w.startswith("sampling.plan is ignored") for w in spec.warnings)


def test_a_prep_request_can_ask_for_prepared_datasets_again():
    base = {"schema_version": 1, "kind": "preparation", "catalog": {"repo": "o/c", "ref": "a" * 40}, "records": ["r"]}
    assert load_prep_text(yaml.safe_dump(base)).again is False
    assert load_prep_text(yaml.safe_dump({**base, "again": True})).again is True


def test_a_prep_request_says_restart_and_a_stored_one_that_says_again_reads_the_same():
    base = {"schema_version": 1, "kind": "preparation", "catalog": {"repo": "o/c", "ref": "a" * 40}, "records": ["r"]}
    assert load_prep_text(yaml.safe_dump(base)).restart is False
    assert load_prep_text(yaml.safe_dump({**base, "restart": True})).restart is True
    assert load_prep_text(yaml.safe_dump({**base, "again": True})).restart is True
    assert load_prep_text(yaml.safe_dump({**base, "restart": True})).again is True  # what the round's pins carry


BOTH_FILTERS = [{"name": "labelled"}, {"name": "content"}]


def _with_filters(filters) -> str:
    data = yaml.safe_load((FIXTURES / "spec.yaml").read_text())
    data["sampling"]["filters"] = filters
    return yaml.safe_dump(data)


def test_filters_default_to_none_and_are_kept_in_name_order():
    assert load_spec(FIXTURES / "spec.yaml").sampling.filters == []
    filters = load_spec_text(_with_filters(BOTH_FILTERS)).sampling.filters
    assert [entry.model_dump() for entry in filters] == [{"name": "content"}, {"name": "labelled"}]


def test_a_min_fraction_on_labelled_is_read_and_ignored():
    """A definition written for a share of annotated pixels still loads (a round may be pinned to one): the
    filter it gets is the one every definition gets, and the spec says so."""
    spec = load_spec_text(_with_filters([{"name": "labelled", "min_fraction": 0.05}]))
    assert [entry.model_dump() for entry in spec.sampling.filters] == [{"name": "labelled"}]
    assert "min_fraction" not in str(spec.model_dump(mode="json", by_alias=True)["sampling"]["filters"])
    assert "sampling.filters: labelled's min_fraction is ignored: any annotation in a crop passes" in spec.warnings
    assert not any("min_fraction" in warning for warning in load_spec_text(_with_filters(BOTH_FILTERS)).warnings)


@pytest.mark.parametrize(
    "filters,needle",
    [
        ([{"name": "sharp"}], "sharp"),
        ([{"name": "content"}, {"name": "content"}], "a filter is named once: content"),
        ([{"name": "content", "min_fraction": 0.5}], "min_fraction"),
        ([{"name": "labelled", "min_fraction": "some"}], "min_fraction"),
        ([{"name": "labelled", "share": 0.5}], "share"),
        (["content"], "filters"),
    ],
)
def test_filters_refused(filters, needle):
    with pytest.raises(SpecError, match=needle):
        load_spec_text(_with_filters(filters))


def _sized(**blocks):
    """The fixture definition with these patch blocks (and every dimensionality selected, as it has)."""
    data = yaml.safe_load((FIXTURES / "spec.yaml").read_text())
    data["sampling"]["patch"] = {"c": "all", "2D": {"y": 256, "x": 256}, **blocks}
    return load_spec_text(yaml.safe_dump(data))


def test_a_buffer_has_one_size_per_axis_and_a_record_its_blocks():
    spec = _sized(**{"3D": {"z": 32, "y": 256, "x": 256}, "2D+t": {"y": 256, "x": 256}})
    assert (spec.size(), spec.axes(), shape_errors(spec)) == ({"z": 32}, "zyx", [])
    assert spec.crop_size("3D") == {"z": 32} and spec.crop_size("2D") == spec.crop_size("2D+t") == {}
    assert spec.crop_size("3D+t") == {}  # no block for it: no crop
    planes = _sized(**{"3D": {"z": 1, "y": 256, "x": 256}})
    assert (planes.size(), planes.axes()) == ({}, "yx")  # a size of 1 is a plane
    assert _sized().axes() == "yx"


def test_a_block_that_names_t_gives_crops_of_that_many_frames_and_the_buffer_a_t_axis():
    movie = _sized(**{"2D+t": {"t": 8, "y": 256, "x": 256}})
    assert (movie.size(), movie.axes(), shape_errors(movie)) == ({"t": 8}, "tyx", [])
    assert movie.crop_size("2D+t") == {"t": 8} and movie.crop_size("2D") == {}
    both = _sized(**{"3D": {"z": 32, "y": 256, "x": 256}, "3D+t": {"t": 8, "z": 32, "y": 256, "x": 256}})
    assert (both.size(), both.axes(), shape_errors(both)) == ({"t": 8, "z": 32}, "tzyx", [])  # t first
    assert both.crop_size("3D+t") == {"t": 8, "z": 32} and both.crop_size("3D") == {"z": 32}
    # a block with time that names no t, or one frame, gives single frames and the buffer no t axis
    frames = _sized(**{"2D+t": {"y": 256, "x": 256}, "3D+t": {"t": 1, "z": 32, "y": 256, "x": 256}})
    assert (frames.size(), frames.axes()) == ({"z": 32}, "zyx")
    assert frames.crop_size("2D+t") == {} and frames.crop_size("3D+t") == {"z": 32}
    uneven = _sized(**{"2D+t": {"t": 8, "y": 256, "x": 256}, "3D+t": {"t": 4, "z": 32, "y": 256, "x": 256}})
    assert shape_errors(uneven) == ["sampling.patch: one size per axis; t is 2D+t 8, 3D+t 4"]


def test_blocks_that_name_one_axis_name_one_number_and_a_stored_definition_still_loads():
    spec = _sized(**{"3D": {"z": 32, "y": 256, "x": 256}, "3D+t": {"z": 16, "y": 128, "x": 128}})  # it loads
    assert shape_errors(spec) == [
        "sampling.patch: one size per axis; z is 3D 32, 3D+t 16",
        "sampling.patch: one size per axis; y is 2D 256, 3D 256, 3D+t 128",
        "sampling.patch: one size per axis; x is 2D 256, 3D 256, 3D+t 128",
    ]


def test_only_the_selected_dimensionalities_count():
    data = yaml.safe_load((FIXTURES / "spec.yaml").read_text())
    data["sampling"]["patch"]["3D+t"] = {"z": 16, "y": 256, "x": 256}
    assert shape_errors(load_spec_text(yaml.safe_dump(data)))
    data["select"]["where"]["dims"] = {"in": ["2D", "3D"]}
    spec = load_spec_text(yaml.safe_dump(data))
    assert shape_errors(spec) == [] and spec.size() == {"z": 32} and list(spec.selected_blocks()) == ["2D", "3D"]
    data["select"]["where"]["dims"] = {"in": ["2D"]}
    assert load_spec_text(yaml.safe_dump(data)).axes() == "yx"
