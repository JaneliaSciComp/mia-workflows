"""Pure crop sampling over registered volumes: which volume (by weight), then which crop, per split.

Spec v0.5 §2 serving-time rules. A volume staged sparse (an OME-Zarr 0.6 artifact) carries its planned samples, the
only crops whose chunks exist on disk: a crop is one of them, verbatim. A volume without samples (a 0.5 artifact,
the whole pyramid on disk) gets a uniform plane and centre. No I/O and no clock: the service owns the rng and the
ledger, this module only turns (volumes, split, rng) into one crop descriptor without its sequence number.
"""

from __future__ import annotations

import itertools
import random
from collections import Counter
from dataclasses import dataclass, field


@dataclass(frozen=True)
class Level:
    factor: int
    shape: tuple[int, ...]
    scale_nm: dict[str, float]
    translation_nm: dict[str, float]


@dataclass(frozen=True)
class Volume:
    """One staged pyramid as the service knows it: geometry, what of it belongs to which split, weight, recipe."""

    id: str
    path: str
    record: str
    axes: str
    shape: tuple[int, ...]
    levels: tuple[Level, ...]
    split_planes: dict[str, tuple[int, ...]]  # the planes dealt to each split; empty lists for a volume with a cut
    labels: dict[str, str]
    weight: float
    channels_stored: int
    recipe: dict | None
    voxel_size_nm: dict[str, float]
    normalize: dict | None = None  # per-channel lo/hi bounds the tensorizer applies (scope volume|dataset)
    artifact: str | None = None  # the staged artifact the volume lives in (its registry key); None before ids
    missing: bool = False  # its pyramid was not on disk at the last status check; never served while set
    # planned samples per split ({"plane", "centre_nm", "levels", "patch", "starts"}); empty for a 0.5 artifact,
    # whose levels describe the whole volume rather than the staged box
    samples: dict[str, tuple[dict, ...]] = field(default_factory=dict)
    dims: str = ""  # its record's dimensionality, what a consumer draws by; "" where registration named none
    size: dict[str, int] = field(default_factory=dict)  # its crops' voxels along the axes beyond y and x, above 1
    # the one cut of the volume: {"axis", "ranges": {split: [low, high)}} in source voxels; None for dealt planes
    cut: dict | None = None

    def extent(self, axis: str) -> int:
        return self.shape[self.axes.index(axis)] if axis in self.axes else 1

    def planes(self) -> int:
        return self.extent("z")


def footprint(patch: int, levels: list[int]) -> int:
    """Level-0 pixels the coarsest crop covers along one axis."""
    return patch * max(levels)


def fits(volume: Volume, patch: int, levels: list[int]) -> str | None:
    """None when the coarsest crop fits the volume's y and x, else the reason."""
    if "y" not in volume.axes or "x" not in volume.axes:
        return f"axes {volume.axes!r} lack y or x"
    size = footprint(patch, levels)
    extent_y, extent_x = volume.extent("y"), volume.extent("x")
    if size > extent_y or size > extent_x:
        return f"footprint {size} exceeds {extent_y}×{extent_x}"
    return None


def misplaced(volume: Volume, patch: int, sizes: dict[str, int]) -> str | None:
    """Why a volume with a cut cannot be served, or None: every candidate has the buffer's `patch` and exactly
    the volume's size, which along each axis is the buffer's (`sizes`), and every level of it, by the source
    voxels its start and size cover, lies inside the volume and, along the cut axis, inside the range of the
    split it is listed under. So no two splits share a voxel, with no pair of crops compared. A descriptor is
    served verbatim and a reader takes a crop's edge from the descriptor's own `patch`: what is wrong with one
    would otherwise fail at a consumer, and one of another patch would be read beyond what is checked here."""
    assert volume.cut is not None
    for axis, size in volume.size.items():
        if sizes.get(axis) != size:
            return f"size {axis} {size} is not the buffer's ({sizes.get(axis, 1)})"
    cut, ranges = volume.cut["axis"], volume.cut["ranges"]
    placed = [*(axis for axis in "tz" if axis in volume.size), "y", "x"]  # the axes of a candidate's starts
    voxels = {axis: volume.size.get(axis, patch) for axis in placed}
    for split, candidates in volume.samples.items():
        low, high = ranges.get(split, (0, 0))
        for index, candidate in enumerate(candidates):
            where = f"{split} candidate {index}"
            if candidate.get("patch") != patch:
                return f"{where}: patch {candidate.get('patch')} where the buffer's is {patch}"
            if (candidate.get("size") or {}) != volume.size:
                return f"{where}: size {candidate.get('size') or {}} where the volume's rule has {volume.size}"
            covered: list[tuple[str, int, int]] = []  # (axis, first source voxel, one past the last), per level
            plane = candidate["plane"]
            for axis, at in plane.items():
                if type(at) is not int:
                    return f"{where}: plane {axis} is not an index"
                covered.append((axis, at, at + 1))
            starts = candidate["starts"]
            if set(starts) != {str(level) for level in candidate["levels"]}:
                return f"{where}: starts name other levels than {candidate['levels']}"
            for level, start in starts.items():
                if not (isinstance(start, list) and len(start) == len(placed) and all(type(n) is int for n in start)):
                    return f"{where}: level {level} has no start along each of {''.join(placed)}"
                step = {axis: 1 if axis == "t" else int(level) for axis in placed}  # a level never scales time
                covered += [
                    (axis, n * step[axis], (n + voxels[axis]) * step[axis])
                    for axis, n in zip(placed, start, strict=True)
                ]
            for axis, first, end in covered:
                if axis not in volume.axes or first < 0 or end > volume.extent(axis):
                    return f"{where}: {axis} {first}..{end} is outside the volume ({volume.extent(axis)})"
                if axis == cut and not (low <= first and end <= high):
                    return f"{where}: {axis} {first}..{end} is outside the split's range {low}..{high}"
    return None


def of_dims(volumes: list[Volume], dims: list[str]) -> list[Volume]:
    """The volumes of records of the named dimensionalities; all of them when none is named."""
    return [volume for volume in volumes if volume.dims in dims] if dims else volumes


def servable(volumes: list[Volume], split: str) -> list[Volume]:
    """The volumes with something to serve in `split` (candidates when the volume has samples, else planes) whose
    pyramid is not missing."""
    return [
        volume
        for volume in volumes
        if not volume.missing and (volume.samples.get(split) if volume.samples else volume.split_planes.get(split))
    ]


def _drawable(volumes: list[Volume], split: str) -> list[Volume]:
    """The servable volumes a draw can pick: a weight of 0 or less is never drawn (`choices` would raise once
    only such volumes have candidates left)."""
    return [volume for volume in servable(volumes, split) if volume.weight > 0]


def capacity(volumes: list[Volume], split: str) -> int | None:
    """How many crops `FrozenDraws` yields for the split before it runs out: every candidate of a drawable volume, or
    None (no end) when a drawable volume without samples serves it."""
    drawable = _drawable(volumes, split)
    return None if any(not volume.samples for volume in drawable) else sum(len(v.samples[split]) for v in drawable)


class Draws:
    """The crops of one request, drawn one after another with replacement. The volumes that can be drawn and
    their summed weights are made once: `random.choices` picks from summed weights as it does from weights,
    so a seeded sequence does not depend on how many crops a request asks for."""

    def __init__(self, volumes: list[Volume], split: str, *, patch: int, levels: list[int], channels: int | str):
        self.split, self.patch, self.levels, self.channels = split, patch, levels, channels
        self.choices = _drawable(volumes, split)
        self.summed = list(itertools.accumulate(volume.weight for volume in self.choices))

    def draw(self, rng: random.Random) -> dict | None:
        """One crop descriptor (without seq), or None when no volume of a weight above 0 serves the split."""
        if not self.choices:
            return None
        volume = rng.choices(self.choices, cum_weights=self.summed)[0]
        return self._crop(rng, volume, self._candidate(rng, volume))

    def _candidate(self, rng: random.Random, volume: Volume) -> int | None:
        return rng.randrange(len(volume.samples[self.split])) if volume.samples else None

    def _crop(self, rng: random.Random, volume: Volume, index: int | None) -> dict:
        return _crop(rng, volume, self.split, index, patch=self.patch, levels=self.levels, channels=self.channels)


class FrozenDraws(Draws):
    """The crops of one frozen list, drawn one after another without replacement: a volume by weight among
    those with a candidate that is not used (a volume without samples always has one), then such a candidate
    uniformly. The caller says which candidates the list holds (`use`). A volume whose last one is used keeps
    its place with a weight of 0: the sums after it are those of a list made without it, so it is drawn no
    more and every other volume is drawn as from that list."""

    def __init__(self, volumes: list[Volume], split: str, *, patch: int, levels: list[int], channels: int | str):
        super().__init__(volumes, split, patch=patch, levels=levels, channels=channels)
        self.lengths = {volume.id: len(volume.samples[split]) for volume in self.choices if volume.samples}
        self.place = {volume.id: at for at, volume in enumerate(self.choices)}
        self.weights = [volume.weight for volume in self.choices]
        self.left = len(self.choices)  # the volumes with a candidate that is not used
        self.used: set[tuple[str, int]] = set()
        self.taken: Counter[str] = Counter()

    def draw(self, rng: random.Random) -> dict | None:
        """One crop descriptor (without seq) whose candidate is not used, or None when nothing is left.
        Whether it is None does not depend on `rng`."""
        if not self.left:
            return None
        at = self.place[rng.choices(self.choices, cum_weights=self.summed)[0].id]
        while not self.weights[at]:  # a pick at the very end of the sums is the last volume: the last one left
            at -= 1
        volume = self.choices[at]
        return self._crop(rng, volume, self._candidate(rng, volume))

    def _candidate(self, rng: random.Random, volume: Volume) -> int | None:
        if not volume.samples:
            return None
        return rng.choice([i for i in range(self.lengths[volume.id]) if (volume.id, i) not in self.used])

    def use(self, volume_id: str, index: int) -> None:
        """The candidate is in the list."""
        if (volume_id, index) in self.used:
            return
        self.used.add((volume_id, index))
        if not 0 <= index < self.lengths.get(volume_id, 0):
            return
        self.taken[volume_id] += 1
        if self.taken[volume_id] == self.lengths[volume_id]:
            at = self.place[volume_id]
            self.weights[at], self.left = 0.0, self.left - 1
            again = itertools.accumulate(self.weights[at:], initial=self.summed[at - 1] if at else 0.0)
            self.summed[at:] = itertools.islice(again, 1, None)  # the sum before it comes first


def draw(
    rng: random.Random, volumes: list[Volume], split: str, *, patch: int, levels: list[int], channels: int | str
) -> dict | None:
    """One crop descriptor (without seq) for the split, with replacement, or None when no volume of a weight
    above 0 serves it."""
    return Draws(volumes, split, patch=patch, levels=levels, channels=channels).draw(rng)


def _crop(
    rng: random.Random,
    volume: Volume,
    split: str,
    index: int | None,
    *,
    patch: int,
    levels: list[int],
    channels: int | str,
) -> dict:
    """The descriptor of the volume's candidate `index`, verbatim (its chunks are the only ones staged), or with
    None a uniform plane and centre over the whole volume (a 0.5 artifact)."""
    served = {
        "volume": volume.id,
        "path": volume.path,
        "channels": volume.recipe if channels != "all" else None,
        "normalize": volume.normalize,
    }
    if index is not None:
        return {**volume.samples[split][index], **served, "candidate": index}
    plane = rng.choice(volume.split_planes[split])
    half = footprint(patch, levels) // 2
    level0 = volume.levels[0]
    centre = [
        rng.randint(half, volume.extent(axis) - half) * level0.scale_nm[axis] + level0.translation_nm.get(axis, 0.0)
        for axis in ("y", "x")
    ]
    return {**served, "plane": {"z": plane}, "centre_nm": centre, "levels": list(levels), "patch": patch}
