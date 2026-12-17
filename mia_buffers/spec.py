"""The buffer spec: the YAML a buffer issue carries, validated strictly (unknown keys refused).

The grammar is the catalog's examples/spec-microscopy-pretrain.yaml plus `sampling.levels`, `ready` and `sourcing`. Decisions the
architecture spec leaves open are fixed in docs/plans/2026-10-23-mia-buffers-milestone-0.md. The spec is untrusted
text: safe-loaded, every field typed, and refused with the validator's own message.
"""

from __future__ import annotations

import hashlib
import math
from pathlib import Path
from typing import Annotated, Literal

import yaml
from pydantic import (
    AliasChoices,
    BaseModel,
    ConfigDict,
    Field,
    PositiveInt,
    ValidationError,
    field_validator,
    model_validator,
)


class SpecError(ValueError):
    """The spec file is not a valid buffer spec; the message is the validator's."""


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", populate_by_name=True)


class InFilter(_Strict):
    in_: list[str] = Field(alias="in")


class ContainsFilter(_Strict):
    contains: str


class RangeFilter(_Strict):
    range: tuple[float, float]


Filter = Literal["any"] | InFilter | ContainsFilter | RangeFilter


class CatalogRef(_Strict):
    repo: str
    ref: str = Field(pattern=r"^[0-9a-f]{40}$")  # a commit, never a branch


class LicenseFilter(_Strict):
    in_: list[str] = Field(alias="in")
    allow_unknown: bool = False


class AnnotationsFilter(_Strict):
    required: bool = False
    types: Filter = "any"
    encoding: Filter = "any"
    source: Filter = "any"

    @field_validator("encoding")
    @classmethod
    def _encoding_unsupported(cls, value: Filter) -> Filter:
        if value != "any":
            raise ValueError("annotations.encoding is not in the catalog record schema yet (spec v0.4 §8.1)")
        return value


class Where(_Strict):
    dims: Filter = "any"
    modality: Filter = "any"
    organism: Filter = "any"
    sample_type: Filter = "any"
    license: LicenseFilter
    annotations: AnnotationsFilter = AnnotationsFilter()
    min_size_voxels: float = 0

    @field_validator("sample_type")
    @classmethod
    def _sample_type_unsupported(cls, value: Filter) -> Filter:
        if value != "any":
            raise ValueError("sample_type is not in the catalog record schema yet (spec v0.4 §8.1)")
        return value


class Exclude(_Strict):
    paths: list[str] = []
    ids: list[str] = []
    reasons: dict[str, str] = {}


class Dedup(_Strict):
    by: list[Literal["content_hash", "doi"]] = ["doi"]
    keep: Literal["first"] = "first"


class Select(_Strict):
    paths: list[str] = ["datasets/**"]
    where: Where
    exclude: Exclude = Exclude()
    dedup: Dedup = Dedup()


class PatchSize(_Strict):
    """A crop's size per axis in voxels; z and t only for the dimensionalities that have them, and a block may
    leave either out: the crop is then one voxel along it."""

    y: PositiveInt
    x: PositiveInt
    z: PositiveInt | None = None
    t: PositiveInt | None = None

    @model_validator(mode="after")
    def _square(self) -> PatchSize:
        if self.y != self.x:
            raise ValueError("patch must be square (y == x); the harness chunks by one edge")
        return self


class Patch(_Strict):
    """Patch sizes per dimensionality; `c` is the channel policy (a channel count per crop, default 1, or all)."""

    two_d: PatchSize = Field(alias="2D")
    two_d_t: PatchSize | None = Field(default=None, alias="2D+t")
    three_d: PatchSize | None = Field(default=None, alias="3D")
    three_d_t: PatchSize | None = Field(default=None, alias="3D+t")
    c: Literal["all"] | int = 1  # one channel per crop (the lead's initial experiments); 3 = RGB; all = as stored

    @field_validator("c")
    @classmethod
    def _positive_channels(cls, value: Literal["all"] | int) -> Literal["all"] | int:
        if isinstance(value, int) and value < 1:
            raise ValueError("patch.c must be 'all' or a positive channel count")
        return value


class Resample(_Strict):
    target_voxel_size: dict[str, float] | None = None
    unit: Literal["nm", "um"] = "nm"
    image_interp: Literal["linear", "nearest", "cubic"] = "linear"
    label_interp: Literal["nearest"] = "nearest"


class Weighting(_Strict):
    scheme: Literal["uniform_over", "proportional", "temperature"] = "temperature"
    over: list[Literal["patch", "dataset", "organism", "modality", "dims"]] = ["dataset"]
    temperature: float = Field(default=1.0, ge=0, le=1)


class Bbox(_Strict):
    enabled: bool = True
    unit: Literal["nm", "um", "mm"] = "nm"


class Emit(_Strict):
    bbox: Bbox = Bbox()
    voxel_size: bool = True
    metadata: list[str] = []


class Normalize(_Strict):
    method: Literal["percentile", "zscore", "minmax", "none"] = "percentile"
    range: tuple[float, float] = (1, 99)
    scope: Literal["patch", "volume", "dataset"] = "patch"
    clip: bool = True


class SamplePlan(_Strict):
    """A per-volume sample count a spec may carry: read so that spec loads, never used (see Spec.warnings)."""

    samples: dict[str, PositiveInt] = {}


class ContentFilter(_Strict):
    """A crop must hold an image: not blank, not one value (the crop job's content test)."""

    name: Literal["content"]


class LabelledFilter(_Strict):
    """A crop must hold annotation: a nonzero pixel, a single point being enough, in a label paired with its raw,
    anywhere in the crop's footprint (its coarsest level's box). A raw without a paired label holds none, so a
    dataset whose binding reads no label is out of the plan."""

    name: Literal["labelled"]
    min_fraction: float | None = Field(default=None, exclude=True)  # accepted and ignored, see Spec.warnings


SampleFilter = Annotated[ContentFilter | LabelledFilter, Field(discriminator="name")]


class Sampling(_Strict):
    patch: Patch
    # distinct crops in the whole buffer per split; a dataset stages its weight's share (mia_buffers.plan.crops_for)
    # and the val and test numbers are the lengths of the frozen lists
    crops: dict[str, PositiveInt] = {"train": 100000, "val": 2000, "test": 2000}
    max_crops_per_dataset: PositiveInt = 1024  # in one split; one artifact must stay under limits.stage_bytes
    # what a crop must hold to be staged, tested by the stage job on each draw; kept in name order
    filters: list[SampleFilter] = []
    plan: SamplePlan | None = None  # ignored, see Spec.warnings
    levels: list[int] = [1]
    # a coarse level is taken from the source's own pyramid where it stores a scale of exactly the level's factors,
    # with the voxels as the source made them; off, the harness reduces every coarse level from the finest itself
    use_source_multiscales: bool = False
    assume_voxel_size: bool = True  # fill missing voxel sizes from mia_buffers.assume (spec v0.5 §2)
    output_axes: str = "tczyx"
    missing_axes: Literal["singleton", "drop"] = "singleton"
    label_axis: str | None = None  # accepted and ignored, see Spec.warnings
    resample: Resample = Resample()
    weighting: Weighting = Weighting()
    emit: Emit = Emit()
    dtype: Literal["uint8", "uint16", "bfloat16", "float16", "float32"] = "float32"
    normalize: Normalize = Normalize()
    seed: int = 0

    @field_validator("filters")
    @classmethod
    def _filters_named_once_in_name_order(cls, value: list[SampleFilter]) -> list[SampleFilter]:
        names = [entry.name for entry in value]
        if repeated := sorted({name for name in names if names.count(name) > 1}):
            raise ValueError(f"a filter is named once: {', '.join(repeated)}")
        return sorted(value, key=lambda entry: entry.name)

    @field_validator("levels")
    @classmethod
    def _levels_ascending_from_one(cls, value: list[int]) -> list[int]:
        if not value or value[0] != 1 or any(b <= a for a, b in zip(value, value[1:], strict=False)):
            raise ValueError(f"levels must be strictly ascending and start at 1, got {value}")
        return value


# Sampling fields the grammar accepts and nothing reads: a spec that changes one is told so (Spec.warnings).
UNUSED_SAMPLING = ("output_axes", "missing_axes", "resample", "emit", "dtype")


class Splits(_Strict):
    fractions: dict[str, float]
    stratify_by: list[str] = []
    holdout_ids: list[str] = []
    seed: int = 0

    @field_validator("fractions")
    @classmethod
    def _fractions_sum_to_one(cls, value: dict[str, float]) -> dict[str, float]:
        if not math.isclose(sum(value.values()), 1.0, abs_tol=1e-6):
            raise ValueError(f"fractions must sum to 1, got {sum(value.values())}")
        return value


class Cache(_Strict):
    dir: str
    format: str = "zarr"
    disk_gb: float = 100
    prefetch_patches: int = 128
    num_workers: int = 16


class Ready(_Strict):
    """When a round may serve: `finished_weight`, the share of the sampling weight in play that must have finished
    (servable, failed or dropped) before the round is offered at `staged`, 1 meaning that no job is left; and
    `min_fraction`, the servable share each weighting group must reach for a buffer to approve itself."""

    min_fraction: float = Field(default=1.0, gt=0, le=1)
    finished_weight: float = Field(default=0.9, gt=0, le=1)


class Sourcing(_Strict):
    """How long a weighting group may stay without a servable dataset before the issue needs a human (spec §1)."""

    dataset_timeout_days: float = Field(default=14, gt=0)
    unprepared: Literal["skip"] = "skip"  # what to do with a record nobody prepared; only skipping exists


class PlanOptions(_Strict):
    """Whether the buffer waits for a human: `auto_approve` skips both gates (the plan's and the staged one) when
    every weighting group meets ready.min_fraction at the staged point; a short group waits for a human even so."""

    auto_approve: bool = False


class Idle(_Strict):
    """A buffer nobody draws from for this many hours is idle."""

    hours: float = Field(default=72, gt=0)


class Health(_Strict):
    """When a buffer counts as degraded."""

    max_empty_fraction: float = Field(default=0.05, ge=0, le=1)


class Spec(_Strict):
    schema_version: Literal[1]
    name: str
    catalog: CatalogRef
    select: Select
    sampling: Sampling
    splits: Splits
    cache: Cache | None = None
    ready: Ready = Ready()
    sourcing: Sourcing = Sourcing()
    plan: PlanOptions = PlanOptions()
    idle: Idle = Idle()
    retire_after_days: float = Field(default=365, gt=0)  # an idle buffer is retired after this many more days
    health: Health = Health()
    warnings: list[str] = []  # filled by the validator, not by the file

    @model_validator(mode="after")
    def _collect_warnings(self) -> Spec:
        if self.sampling.label_axis is not None:
            self.warnings.append("sampling.label_axis is ignored: labels are a separate tensor (spec v0.4 §8.5)")
        if self.sampling.plan is not None:
            self.warnings.append("sampling.plan is ignored: sampling.crops sets the buffer's size")
        if any(isinstance(entry, LabelledFilter) and entry.min_fraction is not None for entry in self.sampling.filters):
            self.warnings.append(
                "sampling.filters: labelled's min_fraction is ignored: any annotation in a crop passes"
            )
        unused = [
            f"sampling.{name}"
            for name in UNUSED_SAMPLING
            if getattr(self.sampling, name) != Sampling.model_fields[name].default
        ]
        if unused := [*unused, *(["cache"] if self.cache is not None else [])]:
            self.warnings.append(f"set and without effect (nothing reads them): {', '.join(unused)}")
        return self

    @model_validator(mode="after")
    def _crops_name_the_splits(self) -> Spec:
        if set(self.sampling.crops) != set(self.splits.fractions):
            raise ValueError(f"sampling.crops must name exactly the splits {sorted(self.splits.fractions)}")
        return self

    def patch_for(self, dims: str) -> dict[str, int] | None:
        """The patch edges for a dimensionality as {axis: pixels}, or None when the spec has none for it."""
        patch = self.sampling.patch
        block = {"2D": patch.two_d, "2D+t": patch.two_d_t, "3D": patch.three_d, "3D+t": patch.three_d_t}.get(dims)
        return None if block is None else block.model_dump(exclude_none=True)

    def selected_blocks(self) -> dict[str, dict[str, int]]:
        """Dimensionality -> its patch block, for those the definition selects: the ones `select.where.dims`
        admits and the patch has a block for."""
        blocks = {dims: self.patch_for(dims) for dims in DIMS if _admits(self.select.where.dims, dims)}
        return {dims: block for dims, block in blocks.items() if block is not None}

    def crop_size(self, dims: str) -> dict[str, int]:
        """A record's crop beyond y and x: {axis: voxels} for the axes its dimensionality's block names with more
        than one; empty for a plane crop."""
        block = self.patch_for(dims) or {}
        return {axis: block[axis] for axis in DEEP_AXES if block.get(axis, 1) > 1}

    def size(self) -> dict[str, int]:
        """The buffer's size along the axes beyond y and x: {axis: voxels} for each axis a selected block names
        with more than one. A definition whose blocks disagree has `shape_errors`; this takes the largest."""
        sizes = [self.crop_size(dims) for dims in self.selected_blocks()]
        return {axis: max(found) for axis in DEEP_AXES if (found := [size[axis] for size in sizes if axis in size])}

    def axes(self) -> str:
        """The buffer's axes, of its tensor: y and x, with z and t before them where the buffer's size is above 1.
        They follow the selection, never the records that fit."""
        return "".join(axis for axis in DEEP_AXES if axis in self.size()) + "yx"


DIMS = ("2D", "2D+t", "3D", "3D+t")
# the axes a crop may be more than one voxel along beyond y and x, in tensor order
# ponytail: z alone while no reader presents a time axis; "t" goes first here when the harness stages frames, and
# until then a record whose block asks for several frames is out of the plan (`mia_buffers.plan.fit`)
DEEP_AXES = ("z",)


def _admits(filter_: Filter, dims: str) -> bool:
    """Whether `select.where.dims` admits a dimensionality (`mia_buffers.select.matches` for one value)."""
    if isinstance(filter_, InFilter):
        return dims in filter_.in_
    if isinstance(filter_, ContainsFilter):
        return filter_.contains in dims
    return filter_ == "any"


def shape_errors(spec: Spec) -> list[str]:
    """What is wrong with a definition's crop sizes, asked where a definition is saved and where it is planned and
    never by the loader, so the copy a round keeps always loads: the selected blocks that name the same axis must
    name the same number."""
    errors = []
    blocks = spec.selected_blocks()
    for axis in ("t", "z", "y", "x"):
        named = {dims: block[axis] for dims, block in blocks.items() if axis in block}
        if len(set(named.values())) > 1:
            said = ", ".join(f"{dims} {size}" for dims, size in named.items())
            errors.append(f"sampling.patch: one size per axis; {axis} is {said}")
    return errors


def load_spec_text(text: str) -> Spec:
    """Validate spec YAML text (a file's, or a `POST /plan` body's)."""
    try:
        data = yaml.safe_load(text)
        if isinstance(data, dict) and "warnings" in data:
            raise SpecError("warnings is not a spec field")
        if isinstance(data, dict) and data.get("kind") == "preparation":
            raise SpecError("this is a preparation request, not a buffer spec: file it with Prepare, not Create buffer")
        return Spec.model_validate(data)
    except (yaml.YAMLError, ValidationError) as error:
        raise SpecError(str(error)) from error


MAX_PREP_RECORDS = 200  # records one preparation request may name or select (ponytail: split a larger one)


class PrepSpec(_Strict):
    """A preparation request's YAML: the records to hand to mia-data, named or chosen by a buffer spec's `select`."""

    schema_version: Literal[1]
    kind: Literal["preparation"]
    catalog: CatalogRef
    records: list[str] = []
    select: Select | None = None
    # how the request runs its datasets (spec resume-restart §5): without it each is resumed (one that never ran
    # starts, one that stopped runs what is left, a prepared one is left alone); with it every one starts over
    # from scratch, also a prepared one and one at review. A stored request that says `again` reads the same.
    restart: bool = Field(default=False, validation_alias=AliasChoices("restart", "again"))
    timeout_days: float = Field(default=14, gt=0)  # after this long, the request needs a human
    # each record costs an agent run: more than this many need the number written into the request
    max_records: int = Field(default=25, ge=1, le=MAX_PREP_RECORDS)

    @property
    def again(self) -> bool:
        """`restart`, under the name the round's pins carry it by (`PrepPins.again`)."""
        return self.restart

    @model_validator(mode="after")
    def _records_or_select(self) -> PrepSpec:
        if bool(self.records) == (self.select is not None):
            raise ValueError("give exactly one of `records` (a non-empty list of record ids) or `select`")
        return self


def load_prep_text(text: str) -> PrepSpec:
    """Validate a preparation request's YAML text."""
    try:
        return PrepSpec.model_validate(yaml.safe_load(text))
    except (yaml.YAMLError, ValidationError) as error:
        raise SpecError(str(error)) from error


def load_spec(path: Path) -> Spec:
    return load_spec_text(path.read_text())


def spec_text_hash(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


def spec_hash(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()
