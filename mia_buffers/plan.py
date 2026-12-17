"""The plan: fit, channel and dimensionality policy, weights and a split preview over the data pool, rendered as
JSON (plan.json) and markdown (the plan comment). Pure functions over Spec and Facts; the CLI, the
`plan` activity and buffer-api's `POST /plan` call `build_plan`.
"""

from __future__ import annotations

import dataclasses
import hashlib
import json
import math
from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass, field
from pathlib import Path

import yaml

from mia_data.catalog import organism_of

from .assume import channel_recipes, voxel_size
from .select import Decision, decide_all
from .spec import Spec, Weighting, shape_errors
from .specmap import ArrayFacts, Facts, array_facts, facts

UNREADABLE = "_unreadable"  # set by load_records on a file that is not a YAML mapping
NOT_PREPARED = "not prepared"  # the rule of a fitting row whose dataset is not prepared (server-side plans only)
# why a dataset is out of a plan whose definition has the `labelled` filter: no draw of it could pass
NO_LABELS = "filter labelled: its binding reads no label array"
NO_LABELLED_FIT = "filter labelled: no bound array that holds the footprint has a label"
NO_TIME = "the round's harness reads no time axis"  # why a dataset bound as a series is out of such a round's plan


def _cell(text: object) -> str:
    """Record and spec text is untrusted: no cell may add a column or a row to the table."""
    return str(text).replace("|", "\\|").replace("\r", " ").replace("\n", " ")


CONTENT_HASH_WARNING = "dedup.by content_hash is not available; doi used"
UNKNOWN_SHAPE_NOTE = "unknown shape: planned counts assume the full request"
ITEMSIZE = {"uint8": 1, "int8": 1, "uint16": 2, "int16": 2, "float16": 2, "bfloat16": 2, "uint32": 4, "int32": 4}
ITEMSIZE |= {"float32": 4, "uint64": 8, "int64": 8, "float64": 8}
DEFAULT_ITEMSIZE = 2
LABEL_ITEMSIZE = 8  # of a label array whose type the record does not say: the widest a stage job writes


@dataclass(frozen=True)
class Fit:
    ok: bool
    reason: str
    footprint: tuple[int, int]  # (y, x) pixels at level 0 covered by the coarsest level
    approximate: bool


@dataclass
class Row:
    id: str
    path: str
    dims: str | None
    modality_group: str | None
    family: str | None
    organism: str | None
    channels: int | None
    n_items: int
    admitted: bool
    rule: str
    fit: Fit | None = None
    positions: int = 0
    weight: float = 0.0
    splits: dict[str, int] = field(default_factory=dict)
    split: dict | None = None  # the policy a volume is cut by: {policy, fractions, seed}; pool rows only
    notes: list[str] = field(default_factory=list)
    voxel_size_nm: dict[str, float | None] = field(default_factory=dict)
    assumed: list[str] = field(default_factory=list)  # axes whose voxel size is a guess (mia_buffers.assume)
    channel_recipe: dict | None = None  # how a crop gets the spec's channel count; None for `all`/first-c
    bytes: int | None = None  # the record's size_bytes: its size upstream; nothing decides by it
    # The rule the harness derives this record's samples from (its crops per split), and its sha256; pool rows only.
    # Named plan_rule because `rule` is the selection rule above.
    plan_rule: dict | None = None
    plan_digest: str = ""
    planned: dict[str, int] = field(default_factory=dict)  # expected crops per split, rounded
    planned_bytes: int = 0  # upper bound on the bytes the planned crops hold once staged, uncompressed
    source_bytes: int = 0  # upper bound on the uncompressed source bytes staging the planned crops reads
    volumes: int = 0  # items × raw arrays: the volumes the record's crops are shared among; pool rows only

    @property
    def in_pool(self) -> bool:
        return self.admitted and self.fit is not None and self.fit.ok


@dataclass
class Plan:
    spec_name: str
    spec_hash: str
    catalog_ref: str | None
    rows: list[Row]  # the records selection admitted (in the pool or not) and the unreadable ones
    errors: list[str]
    warnings: list[str]
    excluded: dict[str, int] = field(default_factory=dict)  # selection rule -> how many records it threw out
    crops: dict[str, int] = field(default_factory=dict)  # the spec's crops per split for the whole buffer
    # the buffer's shape, read from here by everything after the plan: the axes of its tensor, its size along
    # those beyond y and x, and the tensorizer (set by the round that plans; "" in a plan nobody runs)
    axes: str = "yx"
    size: dict[str, int] = field(default_factory=dict)
    tensorizer: str = ""

    @property
    def valid(self) -> bool:
        return not self.errors

    @property
    def n_seen(self) -> int:
        return len(self.rows) + sum(self.excluded.values())

    @property
    def rows_by_id(self) -> dict[str, Row]:
        return {row.id: row for row in self.rows}

    def to_dict(self, states: dict[str, str] | None = None) -> dict:
        """The plan as JSON; with `states` (record id → dataset state) each row also carries `prepared`."""
        data = dataclasses.asdict(self)
        data["n_seen"] = self.n_seen
        if states is not None:
            for row in data["rows"]:
                row["prepared"] = states.get(row["id"], "unprepared")
        return data

    def render_markdown(self) -> str:
        lines = [
            f"# Plan for `{self.spec_name}`",
            "",
            f"spec `{self.spec_hash[:12]}` · catalog `{self.catalog_ref or 'unpinned'}`",
            "",
        ]
        if self.errors:
            lines += ["## Errors", "", *(f"- {_cell(error)}" for error in self.errors), ""]
        if self.warnings:
            lines += ["## Warnings", "", *(f"- {_cell(warning)}" for warning in self.warnings), ""]
        pool = [row for row in self.rows if row.in_pool]
        if pool:
            crops = sorted({(row.dims or "", crop_text(row.plan_rule or {})) for row in pool})
            lines += [f"crops {' · '.join(f'{dims}: {crop}' for dims, crop in crops)}; axes {', '.join(self.axes)}", ""]
        lines += [f"## Records ({len(pool)} in the pool, {self.n_seen} seen)", ""]
        lines += [
            "| id | decision | rule | dims | modality | channels | voxel nm | positions | weight | split preview "
            "| crops | coverage | est. bytes | est. read |",
            "|---|---|---|---|---|---|---|---|---|---|---|---|---|---|",
        ]
        for row in self.rows:
            rule = row.rule if row.fit is None else f"{row.rule}; {row.fit.reason}"
            if row.notes:
                rule += "; " + "; ".join(row.notes)
            splits = " / ".join(f"{name} {count}" for name, count in row.splits.items()) if row.in_pool else ""
            weight = f"{row.weight:.5f}" if row.in_pool else ""
            cells: list[object] = [
                row.id,
                "pool" if row.in_pool else "out",
                rule,
                row.dims or "",
                row.modality_group or "",
            ]
            cells += [
                row.channels if row.channels is not None else "",
                _voxel_cell(row),
                row.positions or "",
                weight,
                splits,
                _planned_cell(row),
                _coverage_cell(row),
                human_bytes(row.planned_bytes) if row.in_pool else "",
                human_bytes(row.source_bytes) if row.in_pool else "",
            ]
            lines.append("| " + " | ".join(_cell(cell) for cell in cells) + " |")
        if pool:
            planned = sum(sum(row.planned.values()) for row in pool)
            requested = sum(self.crops.values())
            total_bytes = human_bytes(sum(row.planned_bytes for row in pool))
            total_read = human_bytes(sum(row.source_bytes for row in pool))
            lines += [
                "",
                f"planned {_up_to(pool[0].plan_rule)}{planned} of requested {requested} crops; "
                f"~{total_bytes} uncompressed, at most ~{total_read} read from the sources "
                "(planned is an expectation over each record's items)",
            ]
        if self.excluded:
            lines += [
                "",
                f"## Excluded by selection ({sum(self.excluded.values())})",
                "",
                "| rule | records |",
                "|---|---|",
            ]
            lines += [f"| {_cell(rule)} | {count} |" for rule, count in self.excluded.items()]
        not_prepared = [row.id for row in self.rows if row.rule == NOT_PREPARED]
        if not_prepared:
            lines += [
                "",
                f"## Not prepared ({len(not_prepared)})",
                "",
                *(f"- {_cell(row_id)}" for row_id in not_prepared),
            ]
        return "\n".join(lines) + "\n"


def crop_text(rule: dict) -> str:
    """`32 × 256 × 256`: the voxels of a rule's crop along the axes it has, t and z before y and x."""
    size = rule.get("size") or {}
    return " × ".join(
        str(edge) for edge in [*(size[axis] for axis in "tz" if axis in size), rule["patch"], rule["patch"]]
    )


def _voxel_cell(row: Row) -> str:
    if not row.voxel_size_nm:
        return ""
    sizes = "×".join(f"{row.voxel_size_nm[a]:g}" for a in ("z", "y", "x") if row.voxel_size_nm.get(a) is not None)
    return f"{sizes} (assumed)" if row.assumed else sizes


def _planned_cell(row: Row) -> str:
    """`train 4096 · val 64 · …`: the crops the record is expected to stage per split; `up to` those when the rule
    has filters, which only the stage job can apply."""
    if not row.in_pool or row.plan_rule is None:
        return ""
    return _up_to(row.plan_rule) + " · ".join(f"{name} {row.planned.get(name, 0)}" for name in row.plan_rule["samples"])


def _up_to(rule: dict | None) -> str:
    """`up to ` before a count of planned crops when the rule has filters, else nothing."""
    return "up to " if rule and rule.get("filters") else ""


def _coverage_cell(row: Row) -> str:
    """The record's crops over the crops it holds side by side: above 1× they overlap, far above they repeat."""
    if not row.in_pool or not row.positions:
        return ""
    return f"{sum(row.planned.values()) / row.positions:.2g}×"


def human_bytes(size: int) -> str:
    value = float(size)
    for unit in ("B", "KB", "MB", "GB"):
        if value < 1000:
            return f"{value:.0f} B" if unit == "B" else f"{value:.1f} {unit}"
        value /= 1000
    return f"{value:.1f} TB"


def lacks_shape(f: Facts) -> bool:
    """Whether the record's largest raw array has no extent along an axis a crop needs: no patch can be said to fit
    an array whose shape the record does not give."""
    largest = f.largest_raw
    three_d = (f.dims or "").startswith("3D")
    return (
        largest is None
        or largest.extent_y is None
        or largest.extent_x is None
        or (three_d and largest.extent_z is None)
    )


def with_measured(f: Facts, shapes: list[dict[str, int]] | None) -> Facts:
    """`f`, or, for a record that lacks the shape of its largest raw array, `f` with the arrays its binding reads
    as its raw arrays (`shapes`: axis -> extent of each, what the crop job of the prepared dataset measured).
    A record that gives its shapes keeps them: `shapes` then only refuses (`fit`)."""
    if not shapes or not lacks_shape(f):
        return f
    entries = [{"role": "raw", "axes": "".join(shape), "shape": list(shape.values())} for shape in shapes]
    arrays = [array for entry in entries if (array := array_facts(entry))]
    return dataclasses.replace(f, raw_arrays=arrays) if arrays else f


def bound_shapes(rows: list[dict]) -> dict[str, list[dict[str, int]]]:
    """Record id -> the shape (axis -> extent) of each array its binding reads, for the dataset rows that say them
    (`raw_shapes`, what mia-data's crop job measured)."""
    return {row["id"]: row["raw_shapes"] for row in rows if row.get("raw_shapes")}


def bound_access(rows: list[dict]) -> dict[str, list[str]]:
    """Record id -> what a read of each array its binding reads costs (`chunk`, `plane`, `frame`, `file`), for the
    dataset rows that say it (`raw_access`, what the opened arrays reported to mia-data's crop job)."""
    return {row["id"]: row["raw_access"] for row in rows if row.get("raw_access")}


def gathered(shapes: list[dict[str, int]] | None, access: list[str] | None) -> list[int]:
    """The arrays of a binding whose crops a stage gathers on planes chosen at random, by their place in the
    binding: those a read of costs the plane it lies in (`plane`) and that hold more than one plane, of one frame
    or of several. None for a dataset whose row says no access, which was prepared before a crop job reported one:
    its crops are placed each by itself."""
    if not shapes or not access or len(shapes) != len(access):
        return []
    held = zip(shapes, access, strict=True)
    return [
        index
        for index, (shape, word) in enumerate(held)
        if word == "plane" and shape.get("t", 1) * shape.get("z", 1) > 1
    ]


def gathered_frames(shapes: list[dict[str, int]] | None, access: list[str] | None) -> list[int]:
    """The arrays of a binding whose crops a stage gathers on frames chosen at random, by their place in the
    binding: those a read of costs the frame it lies in (`frame`) and that hold more than one frame."""
    if not shapes or not access or len(shapes) != len(access):
        return []
    held = zip(shapes, access, strict=True)
    return [index for index, (shape, word) in enumerate(held) if word == "frame" and shape.get("t", 1) > 1]


def bound_scales(rows: list[dict]) -> dict[str, list[list[dict[str, int]]]]:
    """Record id -> the coarser scales of each array its binding reads, each the factor per axis, for the dataset
    rows that say them (`raw_scales`, what mia-data's crop job checked against the arrays)."""
    return {row["id"]: row["raw_scales"] for row in rows if row.get("raw_scales")}


SCALE_VOXELS = 16  # voxels of a scale along y and x that the harness needs inside a crop to check it (`scales.py`)


def read_share(factor: int, deep: bool, edge: int, scales: list[list[dict[str, int]]] | None) -> int:
    """The part of a level's box at the finest scale that a stage reads, as what it is divided by: the voxels one voxel
    of the scale the level is taken from covers. Under a rule with `use_source_multiscales` the harness takes a level of
    `factor` from the scale that has exactly that factor on every axis the level scales (y and x, and z for a `deep`
    crop) and 1 on every other (its `Scales.source`); with none, it reduces the level from the array, and the share is
    1. It uses a scale only where a crop's box at the finest level, `edge` voxels along y and x, holds SCALE_VOXELS
    whole voxels of it wherever the box starts. A record's arrays are counted by the one that saves least."""

    def covered(of: dict[str, int]) -> int:
        z, y, x = (of.get(axis, 1) for axis in "zyx")
        fits = y == x == factor and z == (factor if deep else 1)
        return z * y * x if fits and (edge + 1) // y - 1 >= SCALE_VOXELS else 1

    return min((max((covered(of) for of in array), default=1) for array in scales), default=1) if scales else 1


def bound_labels(rows: list[dict]) -> dict[str, list[int]]:
    """Record id -> how many label arrays its binding pairs with each array it reads, for the dataset rows that
    say them (`raw_labels`, read from the binding)."""
    return {row["id"]: row["raw_labels"] for row in rows if row.get("raw_labels")}


def fit(
    f: Facts,
    spec: Spec,
    bound: list[dict[str, int]] | None = None,
    labels: list[int] | None = None,
    planes: bool = False,
    time: bool = True,
    frames: bool = True,
) -> Fit:
    """Whether the definition can stage a crop of this record: the footprint of its crop (its size times the
    coarsest level along y and x, and along z where it is deeper than a plane) fits the record's largest raw
    array, and its box is in nm. Along t the footprint is the crop's frames, with no factor, and it is asked of
    the arrays the dataset's binding reads, never of the record: a record may say 450 frames while its binding
    reads one, so a block that asks for several frames takes a dataset whose bound arrays hold them, and one
    whose row holds no shapes serves one frame. With `bound` (the shapes of the arrays the dataset's binding
    reads), one of them must hold the footprint too: a binding may read smaller arrays than the largest the record
    lists, and the harness draws no crop from an array under the footprint. With `labels` (the label arrays the
    binding pairs with each of them) and a `labelled` filter, one of those must have a label: the filter rejects
    every draw from an array without one. `bound` and `labels` only refuse: a record whose own array is too small
    stays out. With `planes` (a round whose harness stages plane crops only) every crop is a plane. Without `time`
    (a round whose harness reads no time axis, `jobspec.time_round`) a dataset bound as a series is out, and so is
    every record under a block of several frames. Without `frames` (a dataset that is not prepared: no binding
    says which frames it serves) the footprint along t is not asked."""
    patch = spec.patch_for(f.dims or "")
    if patch is None:
        return Fit(False, f"no patch for dims {f.dims}", (0, 0), False)
    scale = max(spec.sampling.levels)
    footprint = (patch["y"] * scale, patch["x"] * scale)
    size = {} if planes else spec.crop_size(f.dims or "")
    deep = size.get("z", 0) * scale  # the footprint along z; 0 for a plane
    along_t = size.get("t", 1)  # the footprint along t: the crop's frames
    if not time and any("t" in shape for shape in bound or []):
        return Fit(False, NO_TIME, footprint, False)
    held = max((shape.get("t", 1) for shape in bound or []), default=1) if time else 1
    if along_t > held and (frames or not time):
        return Fit(False, f"footprint t {along_t} exceeds {held}", footprint, False)
    largest = f.largest_raw
    if largest is None or lacks_shape(f):
        return Fit(False, "no array shape", footprint, False)
    assert largest.extent_y is not None and largest.extent_x is not None  # lacks_shape
    if footprint[0] > largest.extent_y or footprint[1] > largest.extent_x:
        return Fit(
            False,
            f"footprint {footprint[0]}×{footprint[1]} exceeds {largest.extent_y}×{largest.extent_x}",
            footprint,
            False,
        )
    if deep > (largest.extent_z or 1):
        return Fit(False, f"footprint z {deep} exceeds {largest.extent_z or 1}", footprint, False)
    extents = [(shape.get("z", 1), shape.get("y", 0), shape.get("x", 0)) for shape in bound or []]
    holds = [
        shape.get("t", 1) >= along_t and z >= deep and y >= footprint[0] and x >= footprint[1]
        for shape, (z, y, x) in zip(bound or [], extents, strict=True)
    ]
    if extents and not any(holds):
        z, y, x = max(extents, key=lambda extent: extent[0] * extent[1] * extent[2])
        along_z = (f"{deep}×", f"{z}×") if deep else ("", "")
        reason = (
            f"footprint {along_z[0]}{footprint[0]}×{footprint[1]} exceeds every bound array "
            f"(largest {along_z[1]}{y}×{x})"
        )
        return Fit(False, reason, footprint, False)
    if labels is not None and any(entry.name == "labelled" for entry in spec.sampling.filters):
        if not any(labels):
            return Fit(False, NO_LABELS, footprint, False)
        if len(holds) == len(labels) and not any(held and count for held, count in zip(holds, labels, strict=True)):
            return Fit(False, NO_LABELLED_FIT, footprint, False)
    _, assumed = voxel_size(f)
    if assumed and not spec.sampling.assume_voxel_size:
        return Fit(False, "voxel size unknown", footprint, False)
    notes = []
    if largest.shape_varies:
        notes.append("shape varies: checked against the representative item")
    if assumed:
        notes.append(f"voxel size assumed for {', '.join(assumed)}")
    return Fit(True, "fits" + (f" ({'; '.join(notes)})" if notes else ""), footprint, largest.shape_varies)


def positions(f: Facts, spec: Spec, bound: list[dict[str, int]] | None = None) -> int:
    """How many coarsest crops the dataset holds side by side along every axis: the weighting measure. A record
    with time whose prepared row holds the shapes of its bound arrays (`bound`) is counted on those, each once:
    frames by footprints deep by footprints across. The record's item count is no factor there, since it may be
    the same frames again: a series of 450 files is one array of 450 frames, and bound to one time point it
    weighs one frame."""
    patch = spec.patch_for(f.dims or "")
    if patch is None:
        return 0
    scale = max(spec.sampling.levels)
    size = spec.crop_size(f.dims or "")
    deep = size.get("z", 0) * scale  # the footprint along z; 0 for a plane crop
    total = 0
    if bound and (f.dims or "").endswith("+t"):
        for shape in bound:
            tiles = (shape.get("y", 0) // (patch["y"] * scale)) * (shape.get("x", 0) // (patch["x"] * scale))
            total += (shape.get("t", 1) // size.get("t", 1)) * (shape.get("z", 1) // (deep or 1)) * tiles
        return total
    for array in f.raw_arrays:
        if not (array.extent_y and array.extent_x):
            continue
        tiles = (array.extent_y // (patch["y"] * scale)) * (array.extent_x // (patch["x"] * scale))
        if "z" in patch:
            depth = (array.extent_z or 0) // (deep or 1)  # how many footprints deep the volume is; planes of a plane
        else:
            depth = _depth_2d(f, array)
        total += f.n_items * depth * tiles
    return total


def _depth_2d(f: Facts, array: ArrayFacts) -> int:
    """Planes per item of a 2D record's raw array."""
    # ponytail: a 2D record counts items or planes, whichever the enricher filled in (U937: 25 fields as
    # n_items and as t), never both; a record with both > 1 undercounts until the stage job reports planes.
    return max(f.n_items, array.planes) // f.n_items if array.planes > 1 else 1


def _group_key(row: Row, level: str) -> str:
    return {"modality": row.modality_group, "organism": row.organism, "dims": row.dims}.get(level, row.id) or "none"


def weights(rows: list[Row], over: Sequence[str], temperature: float) -> dict[str, float]:
    """Dataset id → weight: at each level of `over`, siblings share their parent's weight ∝ positions ** T."""
    levels = [level for level in over if level != "patch"]
    if not levels or levels[-1] != "dataset":
        levels.append("dataset")
    result: dict[str, float] = {}

    def share(group: list[Row], depth: int, parent_weight: float) -> None:
        if depth == len(levels):
            for row in group:
                result[row.id] = result.get(row.id, 0.0) + parent_weight / len(group)
            return
        buckets: dict[str, list[Row]] = {}
        for row in group:
            buckets.setdefault(_group_key(row, levels[depth]), []).append(row)
        measures = {key: sum(row.positions for row in members) ** temperature for key, members in buckets.items()}
        total = sum(measures.values())
        for key, members in buckets.items():
            fraction = measures[key] / total if total else 1 / len(buckets)
            share(members, depth + 1, parent_weight * fraction)

    share(rows, 0, 1.0)
    return result


def spec_weights(rows: list[Row], weighting: Weighting) -> dict[str, float]:
    """Dataset id → weight under a definition's weighting: `weights` at the temperature its scheme names."""
    temperature = {"uniform_over": 0.0, "proportional": 1.0}.get(weighting.scheme, weighting.temperature)
    return weights(rows, weighting.over, temperature)


def plan_hash(plan_json_text: str) -> str:
    """What a buffer's `plan_hash` is: the sha256 of the plan file's text."""
    return hashlib.sha256(plan_json_text.encode()).hexdigest()


def split_counts(n: int, fractions: dict[str, float]) -> dict[str, int]:
    """Largest-remainder apportionment of `n` keys; ties go to the earlier split in the order given."""
    exact = {name: n * fraction for name, fraction in fractions.items()}
    counts = {name: int(value) for name, value in exact.items()}
    remainders = sorted(fractions, key=lambda name: -(exact[name] - counts[name]))
    for name in remainders[: n - sum(counts.values())]:
        counts[name] += 1
    return counts


def crops_for(weight: float, total: int, cap: int) -> int:
    """A dataset's crops in one split: its share of the buffer's total, at least 1, rounded up to a power of two
    (so a pool that changes a little leaves the count, and the artifact id, alone), at most `cap`."""
    share = max(1, math.ceil(weight * total - 1e-9))
    return min(1 << (share - 1).bit_length(), cap)


def plan_rule(
    row: Row,
    spec: Spec,
    planes: bool = False,
    gather: Sequence[int] = (),
    gather_frames: Sequence[int] = (),
    time: bool = True,
    use_source_multiscales: bool = False,
) -> dict:
    """The rule the harness's `PlanRule` mirrors, same keys and value types: `samples` is the record's crops per
    split, its weight's share of the buffer's (`crops_for`). `filters` is there only when the definition has some,
    `size` (the crop's voxels along the axes beyond y and x) only for a crop deeper than a plane or of several
    frames, `gather` and `gather_frames` (`gathered`, `gathered_frames`: the arrays whose crops are taken from
    as few planes, or frames, as hold them) only when they name one, and `use_source_multiscales` (a coarse level
    is the scale the source stores at exactly its factors) only when it is asked for, so a rule without them keeps
    its digest. With `planes` (a round whose harness stages plane crops only) no rule has a size, and without
    `time` (one whose harness reads no time axis) none has a size along t."""
    patch = spec.patch_for("2D") or {}  # the served config.patch: the square edge every block shares
    sampling = spec.sampling
    filters = {"filters": [entry.model_dump() for entry in sampling.filters]} if sampling.filters else {}
    size = {} if planes else spec.crop_size(row.dims or "")
    size = {axis: voxels for axis, voxels in size.items() if time or axis != "t"}
    return {
        "seed": sampling.seed,
        "patch": int(patch.get("y", 0)),
        "levels": [int(level) for level in sampling.levels],
        "samples": {
            name: crops_for(row.weight, total, sampling.max_crops_per_dataset) for name, total in sampling.crops.items()
        },
        "split": row.split,
        "channel_recipe": row.channel_recipe,
        **filters,
        **({"size": size} if size else {}),
        **({"gather": [int(index) for index in gather]} if gather else {}),
        **({"gather_frames": [int(index) for index in gather_frames]} if gather_frames else {}),
        **({"use_source_multiscales": True} if use_source_multiscales else {}),
    }


def plan_digest(rule: dict) -> str:
    """sha256 of the rule's canonical JSON; the harness's `PlanRule.digest()` hashes the same text."""
    return hashlib.sha256(json.dumps(rule, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def _label_bytes(f: Facts, labels: list[int] | None) -> int:
    """The bytes the label arrays staged beside one raw array hold per voxel: as many arrays as the binding pairs
    with the raw array that has most (`labels`), or as the record lists when no binding says, taken from the
    record's widest label types down; an array beyond those the record lists counts as its widest."""
    sizes = sorted((ITEMSIZE.get(dtype or "", LABEL_ITEMSIZE) for dtype in f.label_dtypes), reverse=True)
    count = max(labels) if labels else len(sizes)
    return sum((sizes + [sizes[0] if sizes else LABEL_ITEMSIZE] * count)[:count])


def _planned(
    row: Row,
    f: Facts,
    rule: dict,
    labels: list[int] | None = None,
    parts: bool = True,
    bound: list[dict[str, int]] | None = None,
    scales: list[list[dict[str, int]]] | None = None,
) -> tuple[dict[str, float], int, int, bool]:
    """Expected crops per split, an estimate of their staged bytes, one of the source bytes staging them reads, and
    whether an array had no shape.

    The harness stages `samples[split]` crops when a volume of the record gives the split a range and none
    otherwise (its `split_ranges`), so the expectation is the count times the chance of that. On a holdout row it
    is certain for `test` and impossible for the rest. Otherwise it is certain when an array has no shape (the
    flag), or when an array holds at least as many footprints as there are splits along one of its axes: the
    volume is then cut into a range for each. Failing both, each volume that holds a footprint goes whole to one
    split, picked by fraction: a chance of `1 - (1 - fraction) ** volumes`. An array under the footprint holds no
    crop. Along t an array holds the frames the dataset's binding reads (`bound`, the shapes of its arrays; one
    frame without them), and a long series is cut there.

    The bytes: a crop's own voxels per level and frame, patch² per plane × the bytes of a voxel (the raw's
    channels × itemsize and its labels, `_label_bytes` of `labels`), uncompressed, and never more than the whole
    pyramids of the record when every array has a shape. The source bytes: the voxels the crop covers at each
    level, at level `factor` a box of (patch × factor)² raw pixels per raw plane and `factor` raw planes per plane
    of a deep crop, uncompressed; never more than the whole arrays. With `scales` (the coarser scales of each array
    the binding reads, under a rule with `use_source_multiscales`) a level's box is read from the scale
    `read_share` names and costs that share of it. Without `parts` (a round whose harness reads and writes whole
    chunks, `jobspec.parts_round`) both count the up to four chunks a crop lies in per plane, four times that. The
    stage job's reads count against `limits.job_bytes`."""
    samples: dict[str, int] = rule["samples"]
    coarsest = max(rule["levels"])
    depth = (rule.get("size") or {}).get("z", 1)  # planes of a crop; a deep crop's levels scale z too
    frames = (rule.get("size") or {}).get("t", 1)  # frames of a crop; no level scales them
    held = max((shape.get("t", 1) for shape in bound or []), default=1)  # frames the binding reads
    footprint = {"t": frames, "z": depth * coarsest if depth > 1 else 1, "y": rule["patch"] * coarsest}
    footprint["x"] = footprint["y"]
    split = row.split or {}
    fractions: dict[str, float] = split.get("fractions", {})
    live = [name for name, fraction in fractions.items() if fraction > 0]
    held_out = split.get("policy") == "holdout"
    certain: set[str] = set()  # splits a volume surely has a range for
    loose = 0  # volumes that go whole to one split
    whole, arrays_whole, itemsize, unknown = 0.0, 0.0, 0, False
    label_bytes = _label_bytes(f, labels)
    for array in f.raw_arrays:
        array_itemsize = ITEMSIZE.get(array.dtype or "", DEFAULT_ITEMSIZE)
        itemsize = max(itemsize, array_itemsize)
        if not (array.extent_y and array.extent_x):
            unknown = True
            continue
        planes = array.planes if (f.dims or "").startswith("3D") else _depth_2d(f, array)  # per item
        voxel = array.channels * array_itemsize + label_bytes
        pixels = f.n_items * planes * array.extent_y * array.extent_x * voxel
        whole += pixels * sum(1 / factor ** (3 if depth > 1 else 2) for factor in rule["levels"])
        arrays_whole += pixels
        extents = {"z": (array.extent_z or planes) if depth > 1 else planes, "y": array.extent_y, "x": array.extent_x}
        extents["t"] = held
        if any(extents[axis] < footprint[axis] for axis in footprint):
            continue
        if max(extents[axis] // footprint[axis] for axis in footprint) >= len(live):
            certain |= set(live)
        else:
            loose += f.n_items
    expected: dict[str, float] = {}
    for name, count in samples.items():
        if held_out:
            chance = 1.0 if name == "test" else 0.0
        elif unknown or name in certain:
            chance = 1.0
        else:
            chance = 1 - (1 - fractions.get(name, 0.0)) ** loose
        expected[name] = count * chance
    crops = sum(round(value) for value in expected.values())
    box = rule["patch"] ** 2 * depth * frames * ((row.channels or 1) * (itemsize or 1) + label_bytes)
    held = box if parts else 4 * box  # of a crop at a level: its own patch² per plane, or its four chunks whole
    planned_bytes = len(rule["levels"]) * crops * held
    deep = depth > 1
    edge = rule["patch"] * min(rule["levels"])  # of a crop's box at the finest level, along y and x
    source_bytes = (
        crops
        * held
        * sum(factor ** (3 if deep else 2) // read_share(factor, deep, edge, scales) for factor in rule["levels"])
    )
    if not unknown:
        planned_bytes, source_bytes = min(planned_bytes, int(whole)), min(source_bytes, int(arrays_whole))
    return expected, planned_bytes, source_bytes, unknown


def _some(ids: list[str], limit: int = 5) -> list[str]:
    """The first few ids with a count of the rest, so an error stays one readable line."""
    return ids if len(ids) <= limit else [*ids[:limit], f"… {len(ids) - limit} more"]


def _policy_errors(pool: list[Row], spec: Spec, expected: dict[str, float]) -> list[str]:
    """What makes the pool unservable under the spec; `expected` is the pool's summed expected crops per split."""
    errors: list[str] = []
    if not pool:
        return ["no dataset admitted"]
    channel_policy = spec.sampling.patch.c
    if channel_policy == "all":
        by_count: dict[int, list[str]] = {}
        for row in pool:
            by_count.setdefault(row.channels or 1, []).append(row.id)
        if len(by_count) > 1:
            shown = {count: _some(sorted(ids)) for count, ids in sorted(by_count.items())}
            errors.append(f"patch.c: all needs one channel count; pool has {shown}")
    elif channel_policy not in (1, 3):  # 1 and 3 always have a recipe (mia_buffers.assume)
        short = sorted(row.id for row in pool if (row.channels or 1) < channel_policy)
        if short:
            errors.append(
                f"patch.c: {channel_policy} needs at least {channel_policy} channels; {_some(short)} have fewer"
            )
    for name in spec.splits.fractions:
        if expected.get(name, 0.0) < 1 - 1e-9:  # small volumes land whole in one split: the pool's sum counts
            errors.append(f"split {name!r}: no record can supply it; the buffer would serve an empty {name} set")
    return errors


def _unreadable_row(path: str, record: dict, error: str) -> Row:
    raw_id = record.get("id")
    record_id = raw_id if isinstance(raw_id, str) else path.rsplit("/", 1)[-1].removesuffix(".yaml")
    return Row(record_id, path, None, None, None, None, None, 0, False, f"record unreadable: {error}")


# libyaml's safe loader where PyYAML is built with it: a catalog of two thousand records parses in 2 s, not 20
SAFE_LOADER = getattr(yaml, "CSafeLoader", yaml.SafeLoader)


def load_records(catalog_dir: Path) -> list[tuple[str, dict]]:
    """Every datasets/**/*.yaml under the checkout, path relative to it, sorted. Records are untrusted: a safe
    loader only."""
    records = []
    for path in sorted((catalog_dir / "datasets").rglob("*.yaml")):
        try:
            record = yaml.load(path.read_text(), Loader=SAFE_LOADER)
        except yaml.YAMLError as error:
            record = {UNREADABLE: f"{type(error).__name__}: {str(error).splitlines()[0]}"}
        if not isinstance(record, dict):
            record = {UNREADABLE: f"not a mapping: {type(record).__name__}"}
        record.setdefault("id", path.stem)
        records.append((str(path.relative_to(catalog_dir)), record))
    return records


def build_plan(
    spec: Spec,
    spec_hash: str,
    catalog_ref: str | None,
    records: list[tuple[str, dict]],
    prepared: set[str] | None = None,
    bound: dict[str, list[dict[str, int]]] | None = None,
    labels: dict[str, list[int]] | None = None,
    planes: bool = False,
    job_bytes: float | None = None,
    access: dict[str, list[str]] | None = None,
    parts: bool = True,
    time: bool = True,
    scales: dict[str, list[list[dict[str, int]]]] | None = None,
) -> Plan:
    """Fit, weigh and split the records the spec admits. With `planes` (a round whose pinned harness stages plane
    crops only) every crop is a plane and the buffer's axes are y, x, whatever the definition's sizes.
    With `prepared` (the ids of prepared datasets), a row
    that fits but is not prepared is out of the pool with the rule `not prepared`; None skips that rule. With
    `bound` (`bound_shapes` of the dataset rows), a record is also fitted against the arrays its binding reads,
    and one that gives no shape is planned from them (`with_measured`);
    with `labels` (`bound_labels` of them), against the labels a `labelled` filter needs, and its bytes count
    the labels its binding pairs with a raw array. With `access` (`bound_access` of them) a rule names the arrays
    whose crops are gathered (`gathered`). Without `parts` (a round whose pinned harness reads whole chunks,
    `jobspec.parts_round`) no rule gathers, and a stage is estimated to read the chunks around its crops. Without
    `time` (a round whose pinned harness reads no time axis, `jobspec.time_round`) a dataset bound as a series is
    out, no rule has a size along t and the buffer has no t among its axes. With `scales` (`bound_scales` of the
    rows, given where the round's harness reads a coarse level from a scale of the source,
    `jobspec.reads_scales`) and a definition that asks for the source's levels
    (`sampling.use_source_multiscales`), the rule of a dataset whose row holds scales says
    `use_source_multiscales`, and a level is estimated to read the scale it is taken from. Any other rule has no
    such key, and its dataset is staged from the arrays alone."""
    all_facts: list[Facts] = []
    rows: list[Row] = []
    for path, record in sorted(records, key=lambda item: item[0]):
        if UNREADABLE in record:
            rows.append(_unreadable_row(path, record, str(record[UNREADABLE])))
            continue
        try:
            found = facts(path, record)
            all_facts.append(with_measured(found, (bound or {}).get(found.id)))
        except Exception as error:  # one malformed record is a row with a reason, never a failed plan
            rows.append(_unreadable_row(path, record, f"{type(error).__name__}: {error}"))
    decisions: list[Decision] = decide_all(all_facts, spec.select)
    facts_by_id = {f.id: f for f in all_facts}
    excluded: Counter[str] = Counter()
    for f, decision in zip(all_facts, decisions, strict=True):
        if not decision.admitted:  # a catalog of thousands against a spec naming a few: a count per rule, not a row
            excluded[decision.rule] += 1
            continue
        largest = f.largest_raw
        row = Row(
            id=f.id,
            path=f.path,
            dims=f.dims,
            modality_group=f.modality_group,
            family=f.family,
            organism=organism_of(f.organisms),
            channels=largest.channels if largest else None,
            n_items=f.n_items,
            admitted=decision.admitted,
            rule=decision.rule,
            bytes=f.size_bytes,
        )
        if decision.admitted:
            # what frames a dataset serves is its binding's to say: one that is not prepared is not asked
            known = prepared is None or f.id in prepared
            row.fit = fit(f, spec, (bound or {}).get(f.id), (labels or {}).get(f.id), planes, time, known)
            row.voxel_size_nm, row.assumed = voxel_size(f)
            if largest is not None and spec.sampling.patch.c in (1, 3):
                recipes = channel_recipes(largest.channels, f.family, f.modality_group)
                row.channel_recipe = recipes["gray" if spec.sampling.patch.c == 1 else "rgb"]
            if row.fit.ok:
                row.positions = positions(f, spec, (bound or {}).get(f.id) if time else None)
                if prepared is not None and row.id not in prepared:
                    row.admitted, row.rule = False, NOT_PREPARED
        rows.append(row)
    rows.sort(key=lambda row: row.path)
    pool = [row for row in rows if row.in_pool]
    pool_expected: dict[str, float] = {}  # the pool's expected crops per split
    if pool:
        pool_by_id = {row.id: row for row in pool}
        for row_id, weight in spec_weights(pool, spec.sampling.weighting).items():
            pool_by_id[row_id].weight = weight
        for row in pool:
            held_out = row.id in spec.splits.holdout_ids
            row.split = {
                "policy": "holdout" if held_out else "fractions",
                "fractions": dict(spec.splits.fractions),
                "seed": spec.splits.seed,
            }
            if held_out:
                row.splits = {name: (row.n_items if name == "test" else 0) for name in spec.splits.fractions}
            else:
                row.splits = split_counts(row.n_items, spec.splits.fractions)
            shapes, costs = (bound or {}).get(row.id), (access or {}).get(row.id)
            gather = gathered(shapes, costs) if parts else []
            by_frame = gathered_frames(shapes, costs) if parts and time else []
            offered = (scales or {}).get(row.id) if spec.sampling.use_source_multiscales else None
            row.plan_rule = plan_rule(row, spec, planes, gather, by_frame, time, bool(offered))
            row.plan_digest = plan_digest(row.plan_rule)
            bound_to = (labels or {}).get(row.id)
            expected, row.planned_bytes, row.source_bytes, unknown = _planned(
                row, facts_by_id[row.id], row.plan_rule, bound_to, parts, shapes if time else None, offered
            )
            row.planned = {name: round(value) for name, value in expected.items()}
            for name, value in expected.items():
                pool_expected[name] = pool_expected.get(name, 0.0) + value
            row.volumes = row.n_items * len(facts_by_id[row.id].raw_arrays)
            if unknown:
                row.notes.append(UNKNOWN_SHAPE_NOTE)
    errors = [*shape_errors(spec), *_policy_errors(pool, spec, pool_expected)]
    if spec.splits.stratify_by:
        errors.append("splits.stratify_by is not implemented; remove it")
    warnings = list(spec.warnings)
    if "content_hash" in spec.select.dedup.by:
        warnings.append(CONTENT_HASH_WARNING)
    reads = sorted(row.id for row in pool if job_bytes is not None and row.source_bytes > job_bytes)
    if reads and job_bytes is not None:
        # uncompressed: a source's compression decides, and a stage job over the cap keeps the crops it drew
        warnings.append(
            f"{len(reads)} dataset{'s are' if len(reads) > 1 else ' is'} estimated to read more than "
            f"limits.job_bytes ({human_bytes(int(job_bytes))}) from the source, uncompressed, and may stage fewer "
            f"crops than planned: {_some(reads)}; lower sampling.max_crops_per_dataset or use fewer levels"
        )
    crops = dict(spec.sampling.crops)
    plan = Plan(spec.name, spec_hash, catalog_ref, rows, errors, warnings, dict(excluded.most_common()), crops)
    if not planes:
        plan.size = {axis: voxels for axis, voxels in spec.size().items() if time or axis != "t"}
        plan.axes = "".join(axis for axis in spec.axes() if time or axis != "t")
    return plan
