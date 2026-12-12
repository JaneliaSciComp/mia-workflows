# MIA: a 3D definition gives 3D crops — Spec

**Status:** draft v0.2 · 2026-12-08 · not approved, nothing built. Asked for by the user (2026-12-08) after a
buffer defined with a 32-plane 3D patch staged single planes. v0.2 takes in a review of the same day: the
round's plan decides the shape (§5.2), the plane tensor contract is kept by name (§5.7), registration enforces
the shape and the split (§5.4), an empty evaluation split is a rollout check (§5.3, §8), and the byte figure is
an estimate (§6). What is marked *call* is the author's, and §9 lists the decisions that wait for the user.
Rests on the [training buffers](2026-10-21-training-buffers.md) spec (the definition's grammar), the [sparse
staging](2026-11-01-sparse-ome-zarr-0.6-staging.md) spec (plan, chunks, checks), the [sample
filters](2026-11-21-sample-filters.md) spec and the snippets repository's SPEC §0 (what belongs in the harness).

## 1. Intent

A definition can say `3D: {z: 32, y: 256, x: 256}`. A person who writes that expects crops 32 planes deep, and
gets crops one plane deep. Nothing says so: the definition validates, the plan counts 32-deep slabs for the
weights, the round stages, and the only place the truth shows is the crop boxes in a viewer.

The depth a definition names becomes the depth of its crops. A crop of such a buffer is `z` consecutive planes
at one position, staged, checked, served and tensorized as one sample. A definition that names no depth gives
plane crops, as every buffer does today, and nothing staged for one changes.

## 2. Today

- The definition's grammar has a patch block per dimensionality, and the `3D` block takes a `z`
  (`mia_buffers/spec.py`, `PatchSize`).
- The planner reads the `z` twice: a record whose largest array is shallower is out of the plan (`plan.fit`),
  and a record's weight counts the `z`-deep slabs it holds (`plan.positions`).
- The rule the stage job gets holds one number, the 2D block's edge (`plan.plan_rule`). The harness's
  `PlanRule` has no depth: a sample is a plane of its split and a y, x position (`select_samples`).
- So every crop is `1 × P × P`: on disk (chunks of one plane), in the crop boxes, in the served descriptor and
  in the tensor (`img (L, C, P, P)`, tensorizer `muvit-2d`).
- A volume's planes are dealt to the splits one by one (`split_planes`), so a train plane may lie between two
  val planes.

One stored definition names a depth above 1 (`3d-pre-training`: `dims: {in: [3D]}`, `z: 32`, `levels: [1]`).
Every other stored definition selects 2D records only and has no `3D` block.

## 3. Goals, non-goals, anti-goals

**Goals**

- A definition whose `3D` block names `z` above 1 gets crops `z` planes deep, end to end: plan, stage, checks,
  crop boxes, registration, serving, tensor, peek.
- No crop of one split shares a plane with a crop of another.
- A definition without a depth is untouched: the same rule, the same plan digest, the same artifact ids, the
  same bytes on disk. The harness's staging version stays what it is, and its guard test passes unchanged.
- The plan says what a 3D buffer costs before a round starts: bytes per dataset count the depth.
- A person sees on the page that a definition gives 3D crops, and how deep.

**Non-goals**

- Resampling to a common voxel size, or to isotropic voxels. A crop is `z × P × P` voxels of the source, and
  its voxel size travels with it.
- Downsampling along z, and so 3D crops at more than one level (§5.5).
- Time: the `2D+t` and `3D+t` blocks stay as they are. The harness has no t axis.
- 3D crops in dataset preparation. The crops a dataset's round saves for review, and the crop judge, stay 2D
  pictures; a prepared dataset is prepared for any depth.
- A chunk layout tuned for 3D reads (§5.6).

**Anti-goals**

- A second pipeline for 3D. Depth is one number on the rule, and 1 is today's behaviour through the same code.
- Format or dataset special cases in the harness. Depth is a promise to every dataset with a z axis: which
  pixels are needed and what is written.
- A buffer whose samples have two shapes.

## 4. Approaches

How a definition asks for 3D crops:

| Approach | Why not, or why |
| --- | --- |
| A new key (`sampling.crop_dims: 3D`) beside the patch blocks | Two places that must agree; the `3D` block's `z` would still be read for fit and weight and still mean nothing for the crop. |
| **The `3D` block's `z` is the depth** | Chosen (*call*). The grammar already says it and the planner already believes it; only the stage job does not. One stored definition changes meaning, the one that asked for it. |
| Depth per record: 2D records give planes and 3D records slabs in one buffer | A consumer cannot batch two shapes, and one buffer has one tensorizer. |

## 5. Design

### 5.1 The definition

- **Depth** is the `z` the definition's patch blocks name; with none, or 1, it gives plane crops. `Spec.depth`
  is the one place that reads it. Two blocks can name one, `3D` and `3D+t`, and the designer writes `3D+t`
  alone when only that is selected: its `z` is then the depth, and its records give slabs. *Call:* where both
  blocks are present they name the same `z`, and a block that names none beside one that names a depth is an
  error, never planes.
- Every patch block of a definition names the same y and x edge. The rule, the chunks and the levels key take
  one edge, and today the 2D block's is used for every record whatever its own block says. *Call:* a
  definition whose blocks differ is an error; no stored definition does.
- These errors, and the one of §5.5, come from one function of the definition (`shape_errors`), asked where a
  definition is saved and where it is planned. The loader does not ask it: the copy of a definition that a
  round keeps always loads, whatever it says.
- **One buffer, one crop shape.** Under a depth above 1 a record needs a z axis at least that deep. `plan.fit`
  refuses the others with the reason, before a round exists: a record without a z axis (`no z axis: crops are
  32 planes deep`), a record whose largest array is shallower (as today), and a record none of whose bound
  arrays holds the depth (as `bound` refuses for y and x today).
- A definition with a depth above 1 and levels other than `[1]` is an error (§5.5).

### 5.2 The rule, the plan and the levels key

- **The round's plan says the shape, not its definition.** A round keeps its plan (`plan.json`), and the stage
  job gets the rule saved there. The plan records its depth, and everything that needs the shape of a round
  reads it from the plan: the levels key and the artifact id (`_levels_key`, `_artifact`), the buffer's config
  and its tensorizer (`create_buffer`). A plan that records none has depth 1. So a round planned before this
  change, whose definition names `z: 32` and whose rules are plane rules, stays a plane round wherever it is
  picked up again: its planes are found under the plane levels key and served through `muvit-2d`.

- `plan_rule` adds `"depth": <z>` to the rule when it is above 1 and writes no key otherwise, as it does for
  `filters`. The harness's `PlanRule` gets `depth: int = 1` and leaves it out of `document()` at 1. So a plane
  rule's digest, and with it every existing artifact id, is what it is today.
- The levels key names the depth when it is above 1: `p256-z32-l1`. The staged tree then says what a directory
  holds, and the designer's "staged here" (a dataset's known levels keys) is not true of a plane artifact when
  the definition asks for slabs.
- The plan's figure for a dataset's staged bytes multiplies by the depth (`plan._planned`), so the existing
  warning about datasets over `limits.stage_bytes` speaks for 3D too. It is an estimate (§6). Its count of the
  planes a split surely holds becomes a count of blocks (§5.3), taken from the array's z extent: the planes it
  counts today include t.

### 5.3 Splits: blocks of planes

A crop that spans planes cannot be dealt to a split plane by plane. The unit that is dealt becomes a **block**
of `depth` consecutive planes:

- A volume of `Z` planes has `Z // depth` blocks; block `b` holds planes `[b·depth, (b+1)·depth)`, and the last
  block also holds the `Z % depth` planes after it. A volume shallower than the depth has none and gives no
  crop.
- The blocks are dealt exactly as planes are today: the same function, seed, shuffle and largest-remainder
  cut, over `Z // depth` items (`split_planes` in the harness, `_split_planes` in `mia_buffers/register.py`,
  which stay equal byte for byte). A volume with fewer blocks than splits lets each block pick its split by
  fraction, as a volume with fewer planes does.
- A split's planes are the planes of its blocks. A crop of the split starts at a plane `z0` such that all of
  `[z0, z0 + depth)` are planes of the split, drawn uniformly from those starts. Where blocks of one split are
  neighbours a crop may straddle them, so train crops, which hold most blocks, start almost anywhere.
- With a depth of 1 a block is a plane and the starts are the split's planes in order: the same list goes to
  the same `rng.choice`, so every draw of a plane rule is the draw of today.

A registered volume's `split_planes` lists the planes of each split's blocks. A record's crops are shared among
its volumes by the planes each holds in the split, as today.

**A shallow volume has no evaluation blocks.** Blocks are few where planes are many, and largest remainder
gives the small splits nothing until there are enough: at fractions .8/.1/.1 a volume of three blocks is all
train, val gets its first block at four and test at seven (128 and 224 planes at a depth of 32). A volume of
one or two blocks lands whole in whichever split each block draws. The plan's error for a split that no record
can supply holds, counted in blocks; but it works on the chance of a draw, so over a few small volumes it can
pass while the seeded draws leave val or test empty. The served buffer's capacity per split is what counts, and
the rollout looks at it (§8).

### 5.4 The sample

A planned sample of a deep rule is today's descriptor with one more key:

```
{"plane": {"z": 112}, "depth": 32, "centre_nm": [y, x], "levels": [1], "patch": 256, "starts": {"1": [y0, x0]}}
```

`plane.z` is the crop's first plane. A plane crop has no `depth` key, and its depth is 1.

The descriptor is served to a consumer verbatim, so a wrong one fails only there. buffer-api refuses it at
registration instead (`_put_volume`), for every buffer:

- A buffer's config holds its `depth` (1 when absent). Each candidate's depth equals it: a plane candidate in
  a deep buffer, or a deep one in a plane buffer, refuses the volume.
- All of a candidate's planes, `[z0, z0 + depth)`, lie inside the volume and are planes of the split the
  candidate is listed under (`split_planes`).
- A volume without candidates is refused by a deep buffer. The uniform plane and centre that such a volume is
  served by has no depth.

### 5.5 Levels

The pyramid's levels scale y and x only. A 3D crop at a coarser level would cover more of y and x and the same
planes, which suits anisotropic volumes and is wrong for isotropic ones; the other answer, downsampling z too,
needs a 3D block mean in the writer and a rule for which planes a coarse level reads. *Call:* neither is built
now. A definition with a depth above 1 takes `levels: [1]` only and is refused otherwise, with that sentence.
The first buffer that needs a 3D pyramid decides which of the two it wants.

### 5.6 What is staged

- **Chunks stay one plane of `P × P`** (*call*). A deep crop's chunks are those of its `depth` planes at its
  y, x position, so the writer, the box of a level (lowest to highest planned plane) and "a missing chunk was
  not planned" are untouched, and the source is asked for exactly the planes the crops hold.
- The cost of that choice is files: a crop touches up to `4 × depth` chunks per channel, 128 at a depth of 32,
  where a plane crop touches 4. A consumer opens each. The rollout measures it (§8); if a 3D buffer cannot feed
  a trainer, the answer is chunks several planes deep, set by a key of the rule so that only deep volumes are
  staged again. Marked `# ponytail:` at the chunk shape.
- `stage_plan` gives each sample `depth` chunk layers instead of one, and the box's z extent ends at the last
  plane of the deepest-reaching sample. `planned_bytes` counts chunks and needs no change.
- **Crop boxes.** A deep crop's box spans its planes: `[(z0 − ½)·v, (z0 + depth − ½)·v]` in z.
- **Filters** (`stage.keeper`) are given the whole crop: `content` the raw's `depth × P × P` box, `labelled`
  the labels over the same planes, which it reads plane by plane and stops at the first that holds annotation.
  A rejected draw then costs up to `depth` plane reads where it costs one today.
- **The geometry check** reads each of its eight samples whole, every plane, against a fresh read through the
  reader. `check-stage`'s coverage locates each sample with its depth, so a missing chunk of any of its planes
  fails the stage.
- The volume's intensity sample is drawn from written chunks as today.

### 5.7 The tensor

- **A plane descriptor reads what it reads today.** Without a `depth`, `read_stack` gives `(C, P, P)` per level
  and `(P, P)` per label, and `muvit-2d`, which cannot change, sees no difference. With one, `Pyramid.locate`
  returns `z` as a range and `read_stack` gives `(C, depth, P, P)` and `(depth, P, P)`. The `Stack` carries
  `depth`, and a level its z step and its first plane beside the y, x ones.
- The tensorizer contract gets the symbol `D`. A tensorizer whose `describe()` names `D` takes deep stacks; the
  harness refuses a deep descriptor to one that does not, and a plane descriptor to one that does.
- A new tensorizer, `muvit-3d`, beside `muvit-2d` (a merged tensorizer is immutable): `img (L, C, D, P, P)`
  float32, `bbox (L, 2, 3)` nm in z, y, x, `pixel_size (L, 3)`, `label/* (L, D, P, P)` int32. Normalisation and
  channel recipes as `muvit-2d`, the percentiles taken over the whole crop.
- `bbox` keeps MuViT's convention on every axis: the centre of the first voxel and the centre of the last. In
  z that is `z0 · v` and `(z0 + depth − 1) · v`, `z0` being the plane in the source volume, not the index in
  the staged array, whose box starts at the lowest planned plane. The viewer's crop box (§5.6) is half a voxel
  wider on each side.
- The installation names it: `sourcing.tensorizer_3d` (default `muvit-3d`) beside `sourcing.tensorizer`. A
  buffer with a depth above 1 is registered with it, and its served config gains `depth`.
- `BufferDataset` sets `ndim` from the config's depth (3 when it is above 1). MuViT's base class checks a
  sample against it; the base used without MuViT (`_Base._sanity_check`) expects `img` of four dimensions and
  comes to expect `2 + ndim`.
- **Peek** (`harness tensorize --png`) draws the middle plane of each level. *Call:* one picture, not a montage.

### 5.8 The page

- The designer's depth field writes `3D.z` and starts at 1; the plan step says `crops: 32 × 256 × 256` or
  `256 × 256`, and lists the records a depth refuses with their reason (`dom.js` gets the sentence for
  `no z axis`).
- A buffer's source step shows the depth beside the patch and the levels.

## 6. What changes and what does not

| | plane definitions | a definition with a depth |
| --- | --- | --- |
| rule and plan digest | unchanged | `depth` in the rule: new digests |
| artifact ids, staged directories | unchanged | new ids under `p<P>-z<depth>-l1` |
| staging version | unchanged | unchanged |
| split of a volume | by plane, as today | by block of `depth` planes |
| tensorizer | `muvit-2d` | `muvit-3d` |

No workflow issues other commands: the change is in the planner, the activities, registration, buffer-api and
the client, and the replay tests pass as they are.

**Versions.** A round is a version of its buffer. The next round of the one stored definition with a depth
makes a new version with deep artifacts. The version before it is not touched: it goes on serving its planes
and its frozen evaluation lists, and its artifacts stay referenced, until it is retired. Both are on disk
meanwhile.

**Cost.** One crop of `32 × 256 × 256` is 2.1 M voxels, against 65 k for a plane. With chunks touched on four
sides, a crop that overlaps no other stages up to 8.4 M voxels per channel: 17 MB at 16 bits, where a plane
crop costs 0.5 MB. What the stage job holds against `limits.stage_bytes` is the whole artifact: the crops of
every split, times the channels, plus every paired label, each in whole chunks. Crops of one volume overlap,
so an artifact never holds more than its volumes.

The plan's figure is an estimate of that, not a bound: it takes the expected crop counts and leaves the labels
out. One unlabelled 16-bit channel at 256 crops in each of three splits comes to 12.9 GB when no two crops
share a chunk, above a `limits.stage_bytes` of 10 GB; the stage job then refuses the plan before it writes a
voxel. What a job transfers is a limit of its own (`limits.job_bytes`), and can be more than it stages: a
reader may take whole planes, or a whole file.

Of the seven datasets `3d-pre-training` has staged, the 11,808 plane crops come to at most 5 GB; the same
crops at a depth of 32 come to at most 31 GB and 0.43 M chunk files, the volumes whole being 40 GB.

## 7. Tests

**Harness** (mia-snippets):

- The guard of the staging version passes unchanged.
- A rule with `depth: 1` in hand and a rule without the key give the same digest, samples and bytes.
- A plane descriptor through the unchanged `muvit-2d` gives the arrays it gives today, value for value.
- `muvit-3d`'s `bbox` on a volume whose staged box starts above plane 0: the z values are the first and last
  voxel centres in the source volume.
- `split_planes` over blocks: the tail planes join the last block; no start of one split reaches a plane of
  another; a volume shallower than the depth has no start.
- A deep stage of a synthetic volume: only the planned chunks exist; each sample reads back equal to the
  source over all its planes; the box ends at the last planned plane; a deleted chunk of a middle plane fails
  `check-stage`.
- Filters on a deep rule: `labelled` keeps a crop whose only annotation is on its last plane.
- Crop boxes of a deep sample span its planes.
- `muvit-3d` on a deep stack gives the described shapes; `muvit-2d` is refused a deep descriptor.

**Workflows:**

- `Spec.depth`, from a `3D` block, from a `3D+t` block alone, and from both; the errors of §5.1 (unequal
  edges, a depth with other levels, two depths, a block with no `z` beside a depth). A stored definition with
  such an error still loads.
- The designer's text for each selection of dims reads back to the same controls, `3D+t` alone included.
- The shared definition fixture names `z: 32` with levels `[1, 2, 4]`, which becomes an error. It is split in
  two: a plane fixture that keeps the three levels and every test that uses them, and a deep one with
  `levels: [1]`; the combination is a rejection case of its own.
- A round planned before the change and picked up after it: its definition names a depth, its plan none. Its
  levels key, artifact ids and buffer config are the plane ones, and its tensorizer `muvit-2d`.
- `plan_rule` writes no `depth` at 1, and the digest of every recorded plane rule is what it was.
- `plan.fit` under a depth: a 2D record, a shallow record and a record whose bound arrays are shallow are out
  with their reasons.
- `_split_planes` equals the harness's over a table of depths and plane counts (the pinned outputs both
  repositories hold).
- The levels key; the bytes estimate times the depth; blocks counted from the z extent of an array that also
  has t; `create_buffer` puts the plan's `depth` and the 3D tensorizer in the buffer's config.
- buffer-api refuses a volume: a candidate without `depth` in a deep buffer; a deep one in a plane buffer; a
  slab whose last plane is outside the volume; a slab whose last plane belongs to another split; a volume
  without candidates in a deep buffer.
- `BufferDataset` without MuViT on a deep buffer: `ndim` is 3 and the sanity check passes on
  `img (L, C, D, P, P)`.
- The page: the designer writes the depth, and the plan step names the crop's shape.

## 8. Rollout

The harness first: it is merged, taken to the installation's harness checkout, and a round pins it. Then this
repository's change, merged with a restart. Nothing existing restages at either step.

A round that was planned before the restart goes on as a plane round (§5.2). A buffer whose definition names
a depth gets its deep version with its next round, and the disk holds that version and the one before it until
the older is retired.

Live check, on the development installation: a definition with a depth of 32 over prepared 3D datasets, at
least one of them seven blocks deep (224 planes) so that every split can hold a block, and with
`limits.stage_bytes` as it is. Then:

- the crop boxes in a viewer are 32 planes deep, `check-stage` passes and a peek draws;
- the buffer's capacity is above zero for train, val and test, and a `BufferDataset` of each yields
  `img (1, C, 32, 256, 256)`. A split that is empty is reported with the volumes and their block counts, and
  the check is not passed on a train peek alone;
- samples per second of one process are written down beside the same number for a plane buffer. That number
  decides whether the chunk depth of §5.6 is built before a large 3D buffer is staged.

## 9. Decisions for the user (the author's recommendation in bold)

1. **How a definition asks.** **The `3D` block's `z` is the depth** / a new key.
2. **Mixed selections.** **One shape per buffer: under a depth, records without a deep enough z axis are out
   of the plan with the reason** / planes from 2D records and slabs from 3D ones in one buffer.
3. **Splits.** **Blocks of `depth` planes dealt as planes are today** / three contiguous ranges of z per volume
   (crops start anywhere in their range and splits touch at two planes only, but val and test always come from
   one end of a volume).
4. **Levels.** **`[1]` only for now** / y and x only at coarser levels / z too.
5. **Chunks.** **One plane, measured in the rollout** / chunks several planes deep from the start (fewer files
   for a consumer, more planes read from the source, a writer that fills whole chunks).
6. **The tensor.** **`muvit-3d` with `img (L, C, D, P, P)` and `bbox (L, 2, 3)`**, named per installation by
   `sourcing.tensorizer_3d`. Whether the model wants cubes (`z` equal to the edge) is the definition's choice,
   not the harness's.
7. **Sizing.** **Keep `limits.stage_bytes` and choose the definition's `max_crops_per_dataset` against the
   whole artifact** (all splits, channels and labels: 128 keeps three full splits of one unlabelled 16-bit
   channel at 6.4 GB) / raise the limit.
8. **The designer's depth field.** **Starts at 1** (planes, whatever dims are selected) / starts at 32 when
   only 3D is selected.
