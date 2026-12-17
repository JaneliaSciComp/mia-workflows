# MIA: crops of every dimensionality — Spec

**Status:** approved by the user 2026-12-12 · step 1 (z) built and on the development installation since
2026-12-12; its live check ran 2026-12-15 and deep crops stage, check and serve, with two points that do
not hold as worded and the crop boxes not looked at (§8, Run on 2026-12-15); step 2 (t) not built, and
specified anew in [crops along time](2026-12-15-crops-along-time.md) (approved 2026-12-17). The
chunk layout of §5.6 and decision 5
are amended by the [sharded staging](2026-12-15-sharded-staging.md) spec (a draft). Asked for by the user
(2026-12-08) after a
buffer defined with a 32-plane 3D patch staged single planes. The requirement, from the user (2026-12-12):

> 3D has multiscale, the same way 2D does. Everything works the same way in all dimensional cases, each higher
> one a generalization of the lower one: 2D+t is 2D generalized into time, 3D is 2D generalized into z. The
> tensor has all the dimensions chosen: with 2D, 2D+t and 3D chosen it has x, y, z and t, and a 2D dataset has
> empty z and t.

§9 lists what the user decided; what is marked *call* is the author's and was not asked. Rests on the
[training buffers](2026-10-21-training-buffers.md) spec (the definition's grammar), the [sparse
staging](2026-11-01-sparse-ome-zarr-0.6-staging.md) spec (plan, chunks, checks), the [sample
filters](2026-11-21-sample-filters.md) spec and the snippets repository's SPEC §0 (what belongs in the harness).

## 1. Intent

A definition can say `3D: {z: 32, y: 256, x: 256}`. A person who writes that expects crops 32 planes deep, and
gets crops one plane deep. Nothing says so: the definition validates, the plan counts 32-deep slabs for the
weights, the round stages, and the only place the truth shows is the crop boxes in a viewer.

A crop gets the size its definition names along every axis: frames along t, planes along z, pixels along y and
x. Plan, levels, splits, staging, checks, serving and the tensor treat the four axes by the same rules, so a 2D
crop is the case where z and t are one voxel. A definition may select several dimensionalities at once; its
buffer serves them all through one tensor that has every axis in use. The one rule for splits moves where a
2D record's crops lie, so every record is staged again (§5.4).

## 2. Today

- The definition's grammar has a patch block per dimensionality (`2D`, `2D+t`, `3D`, `3D+t`), and a block may
  name `z` and `t` beside `y` and `x` (`mia_buffers/spec.py`, `PatchSize`).
- The planner reads a block's `z` twice: a record whose largest array is shallower is out of the plan
  (`plan.fit`), and a record's weight counts the `z`-deep slabs it holds (`plan.positions`). Nothing reads `t`.
- The rule the stage job gets holds one number, the 2D block's edge, for every record (`plan.plan_rule`). The
  harness's `PlanRule` has no size along z or t: a sample is a plane of its split and a y, x position.
- So every crop is `1 × P × P`: on disk (chunks of one plane), in the crop boxes, in the served descriptor and
  in the tensor (`img (L, C, P, P)`, tensorizer `muvit-2d`). Levels scale y and x.
- A volume's planes are dealt to the splits one by one (`split_planes`). A volume of fewer planes than splits,
  a single image for one, goes whole to one split or scatters its planes by chance.
- A plan whose pool holds more than one dimensionality is an error (`one buffer serves one dimensionality`),
  though the designer lets a person select several.
- The harness has no time axis (`Array.axes` ⊆ `czyx`). A reader of a time series presents one time point,
  named by a parameter of its binding (`ome-zarr2-http-timepoint`, `tiff-zip-member-timepoint`).
- The designer has a `z patch` field (8 to 64, 32 at first) and writes it into the `3D` and `3D+t` blocks. It
  writes no `t`.

One stored definition names a size above 1 along z (`3d-pre-training`: `dims: {in: [3D]}`, `z: 32`,
`levels: [1]`). Every other stored definition selects 2D records only and has no `3D` block.

## 3. Goals, non-goals, anti-goals

**Goals**

- One model of a crop for every dimensionality: a size along each of t, z, y and x, 1 along an axis its record
  does not have. A plane crop is that model at 1 along z and t.
- Levels work along every axis of space a crop is more than one voxel along: along z as along y and x today.
- A definition may select records of several dimensionalities. Its buffer's tensor has every axis that some
  selected dimensionality is deep along; a record without the axis is one voxel there.
- A plane crop is the crop it is today: the same rule and digest, the same descriptor, the same pixels and
  levels, the same tensor values.
- One rule for splits, whatever the dimensionality: no crop of one split shares a voxel of the source with a
  crop of another, at any level, and a volume with room for three crops along any axis gives every split its
  crops. A single image does, and so does a volume too thin for a second crop along z.
- The plan says what a buffer costs before a round starts: bytes per dataset count the crop's whole size.
- A person sees on the page what size a definition's crops are, per dimensionality.

**Non-goals**

- Resampling to a common voxel size, or to isotropic voxels. A crop is voxels of the source, and its voxel size
  per axis and level travels with it.
- Padding. A record smaller than the crop's footprint along any axis is out of the plan, as it is along y and
  x today.
- Deep crops in dataset preparation. The crops a dataset's round saves for review, and the crop judge, stay 2D
  pictures; a prepared dataset is prepared for any size.
- A chunk layout tuned for deep reads (§5.6).
- Levels along time. A crop of several frames has the same frames at every level (§5.2); the user looks at
  it again later.

**Anti-goals**

- A rule that one axis has and another does not. What holds along z holds along t, and what holds along both
  is what holds along y and x today. The one exception is the user's: levels do not scale time (§5.2).
- A second pipeline, or a tensorizer per dimensionality.
- Format or dataset special cases in the harness. A size along an axis is a promise to every dataset that has
  the axis: which pixels are needed and what is written.

## 4. Approaches

| Question | Approach | Why not, or why |
| --- | --- | --- |
| How a definition asks | A new key beside the patch blocks | Two places that must agree; the blocks' `z` would still be read for fit and weight. |
| | **The patch block of a dimensionality is the size of its crops** | Chosen. The grammar already says it and the planner already believes it; only the stage job does not. |
| What the rule carries | One number, a depth along z | A special case for z; time would need another. |
| | **A size per axis** | Chosen. One rule for t and z, and 1 is today's behaviour through the same code. |
| Several dimensionalities | One crop shape per buffer, the other records out of the plan | A definition that selects several would serve one; the requirement is one tensor for all. |
| | Every crop padded to the buffer's full size | A plane would cost `T × D` times its bytes, and a consumer would need a mask to find it. |
| | **One set of axes per buffer; a record is one voxel along an axis it lacks** | Chosen, and confirmed by the user with the batches of §5.7. It is what the grammar's `missing_axes: singleton` already says. |
| Splits | Planes dealt for a plane crop, another rule for a deep one | Two rules, and a single image stays in one split. |
| | Blocks of the footprint along z, dealt as planes are | Many 3D volumes are thin: one that holds fewer than four crops along z would be all train. |
| | Place every split anywhere and reject a draw that overlaps another split's | Evaluation crops scattered at random leave train no room (§5.4). |
| | **One cut along the axis with the most room, a range per split, for every crop** | Chosen. Splits share planes where that gives more room, nothing is compared pair by pair, and it costs one staging of every record, which the user accepts. |

## 5. Design

### 5.1 A crop's size

- A patch block names the voxels of a crop along the axes of its dimensionality, in the order t, z, y, x:
  `2D: {y, x}`, `2D+t: {t, y, x}`, `3D: {z, y, x}`, `3D+t: {t, z, y, x}`.
- **A buffer has one size per axis**: `P` along y and x, `D` along z, `T` along t. Blocks that name the same
  axis name the same number; a definition whose blocks differ is an error (no stored definition's do).
  The blocks that count are those of the dimensionalities the definition selects: the ones its `select` admits
  and its patch has a block for. An axis none of them names has size 1.
- **A record's crop is its dimensionality's block**: the buffer's size along each axis the block names, and
  one voxel along the others. A block may leave out an axis its dimensionality has: `2D+t: {y, x}`, which the
  designer writes today, gives single frames, and `3D+t: {z, y, x}` gives 3D crops at one time point each.
- **A buffer's axes** are y and x, z when `D` is above 1 and t when `T` is above 1. They are the axes of its
  tensor (§5.7). A definition with only plane crops has the axes y, x, as every buffer has today.
- **The axes follow the selection, not the records that fit.** A definition that selects 2D and 3D has the axes
  z, y, x in a round where every 3D record is out of the plan, so a trainer's input keeps its rank when the
  catalog changes.
- The errors of a definition's sizes come from one function (`shape_errors`), asked where a definition is
  saved and where it is planned. The loader does not ask it: the copy of a definition that a round keeps always
  loads, whatever it says.

With 2D, 2D+t and 3D selected, `z: 32` and `t: 8`: a 2D record gives `1 × 1 × 256 × 256`, a 2D+t record
`8 × 1 × 256 × 256`, a 3D record `1 × 32 × 256 × 256`, and the buffer's axes are t, z, y, x.

### 5.2 Levels

Today a level of factor `f` is a crop of `P × P` pixels that covers `f` times as much of the source along y and
along x, about the same centre. The same holds along every axis of space:

- **A level of factor `f` has the crop's size in voxels and covers `f` times as much of the source along every
  axis of space (z, y, x) the crop is more than one voxel along.** A `32 × 256 × 256` crop at level 2 is 32 by
  256 by 256 voxels that cover 64 planes and 512 by 512 pixels. Along an axis where the crop is one voxel a
  level changes nothing, so the levels of a plane crop are today's, pixel for pixel.
- A raw level's voxel is the mean of the source voxels it covers and a label level's is the nearest one, as
  along y and x.
- A crop is placed as it is in y and x: its coarsest level lies inside the volume and starts on a multiple of
  the coarsest factor. Each finer level is placed by the function y and x have today (`start_index`) and then
  moved, by as little as it takes, to lie inside the coarsest one, along every axis it scales. A draw with a
  level whose grid has no place inside the coarsest gives no crop, and counts as a draw that gave none, as a
  repeated position does.
- **That is checked on the source voxels each level reads, not derived from the sizes.** `start_index` alone
  puts level 4 of a 2-plane crop at `[1, 4, 5]` on planes 8 to 15 when its coarsest level is on planes 10 to
  19: two planes outside it, and so possibly in another split. Moved, it is on planes 12 to 19.
- With factors that are powers of two no level is moved and no draw is lost, at any size, and a level's centre
  is the sample's to within half of one of its voxels: a crop of 3 planes at `[1, 2]` covers planes 0 to 5 at
  level 2 and planes 2 to 4 at level 1. With other factors the centre is within one voxel of the level.
- **The footprint** of a crop along an axis is its size times the coarsest factor there (its size alone along
  t, and where it is one voxel). A record whose array is smaller than the footprint along any axis is out of
  the plan with the reason (`plan.fit`: `footprint z 128 exceeds 96`), and so is one none of whose bound arrays
  holds it. A time series whose reader presents one time point is such a record under a size of 8 frames
  (`footprint t 8 exceeds 1`); it serves a definition that asks for one frame.
- A level scales z by the same factor as y and x whatever the voxel sizes are (no resampling, §3). Each
  level's voxel size per axis is in its metadata on disk and in the tensor's `pixel_size`.
- **Levels do not scale time** (the user's, for now). A crop of 8 frames is the same 8 frames at every level,
  each frame at that level's scale in space. So a series as long as the crop holds it whatever the levels.

### 5.3 The rule, the plan and the levels key

- **A record's rule carries its crop's size.** `plan_rule` takes the block of the record's dimensionality and
  adds `"size": {"z": 32}` (or `{"t": 8}`, or both) for the axes above 1; it writes no key when there are none,
  as it does for `filters`. The harness's `PlanRule` gets `size: dict` and leaves it out of `document()` when
  empty. So a plane rule's document and digest are what they are today.
- **The round's plan says the shape, not its definition and not the live configuration.** A round keeps its
  plan (`plan.json`), and the stage job gets the rule saved there. The plan names, at its top, the buffer's
  axes and sizes (from the definition's selection, §5.1) and its tensorizer. Everything that needs one reads
  the plan: a record's levels key and artifact id from its row's rule (`_levels_key`, `_artifact`), the
  buffer's config from the top (`create_buffer`, which today reads the tensorizer from the configuration as it
  is when it runs). A row whose rule has no `size` is a plane row, and a plan without the top fields has the
  axes y, x and `muvit-2d`.
- **The pinned harness says what a round can be asked.** A round pins its harness, and with it a staging
  version, when it is admitted, before it plans; a restart may fall between the two. A round pinned to the
  staging version of today is a plane round at every step: a plane rule for every row, planes dealt
  (`_split_planes`), the axes y, x, `muvit-2d`. One function reads the pin, and the planner, registration and
  `create_buffer` ask it. So no harness is handed a rule it cannot read (today's `PlanRule` refuses a key it
  does not know) or named a tensorizer it does not hold, whether the restart came before the plan or after.
- **What a round is follows its pin and its saved plan, never the time of a restart.** The pin says how its
  volumes are split and which rules its harness reads; the plan says each row's size, the axes and the
  tensorizer. A round pinned to a harness that cuts ranges, whose plan has no top fields, has plane rows, the
  axes y, x and `muvit-2d` from its plan and ranges from its pin.
- **The levels key is a record's, not a buffer's**, and names the sizes above 1: `p256-l1-2-4` for a plane
  record, `p256-z32-l1-2-4` for a deep one, `p256-t8-z32-l1` with frames. A 2D record in a buffer of several
  dimensionalities has the key and the artifact it has in a 2D buffer of the same rule, and the two share it.
- The plan accepts a pool of several dimensionalities: the error of §2 goes.
- A record's weight counts the coarsest crops that fit side by side along every axis (`plan.positions`): its
  z extent over the footprint along z, where today it is over `z` alone. A deep record holds far fewer of them
  than a stack of planes; a definition that should balance the two says `weighting.over: [dims, dataset]`,
  which the grammar has.
- The plan's figure for a dataset's staged bytes multiplies by `D` and `T` per level (`plan._planned`), so the
  existing warning about datasets over `limits.stage_bytes` speaks for deep crops too. It is an estimate (§6).

### 5.4 Splits

**No two crops of different splits share a voxel of the source, at any level.** One rule gives that for every
crop:

- **A volume is cut once, along one axis, into one range per split.** The axis is the one along which the
  volume holds the most whole footprints of the crop (of equal ones the first of t, z, y, x). Along an axis
  the crop is one voxel along, a footprint is one plane or one frame.
- **A crop of a split is placed with its whole footprint inside the split's range along that axis, and anywhere
  along the others.** Crops of one split overlap one another, as they do today.
- **A range is a run of whole footprints.** The footprints the axis holds are shared by largest remainder
  (`split_counts`), and a split left with none takes one from the largest. At fractions .8/.1/.1, 50
  footprints give 40, 5 and 5; 8 give 6, 1 and 1; 4 give 2, 1 and 1; 3 give 1 each. What is left after the last
  whole footprint joins the last range. The order of the ranges along the axis is shuffled by the volume's
  seed, so val and test are not always at the same end.
- **A volume that holds fewer footprints than there are splits along every axis** goes whole to one split,
  picked by fraction.
- Under the `holdout` policy the whole volume is test, as today.

What that gives, at a patch of 256:

| volume | crop, levels | footprints along z, y, x | cut |
| --- | --- | --- | --- |
| stack of 50 planes, 2048 × 2048 | plane, `[1]` | 50, 8, 8 | z: runs of 40, 5 and 5 planes |
| stack of 5 planes, 4096 × 4096 | plane, `[1]` | 5, 16, 16 | y: every split draws from all 5 planes |
| one image, 2048 × 2048 | plane, `[1]` | 1, 8, 8 | y: 1536, 256 and 256 rows |
| one image, 512 × 512 | plane, `[1]` | 1, 2, 2 | none: the image goes to one split |
| 100 × 2048 × 2048 | 32 planes, `[1, 2]` | 1, 4, 4 | y: 1024, 512 and 512 rows, the whole depth each |
| 490 × 2048 × 2048 | 32 planes, `[1, 2]` | 7, 4, 4 | z: 5, 1 and 1 footprints of 64 planes |

**What changes for a 2D record.** The planes of a stack go to the splits in three runs where they are dealt
one by one today. Neighbouring planes of a volume are near copies of each other, and a run keeps them in one
split; the price is that a split draws from one part of the volume. A single image, or a stack of few planes,
that is wide enough gives every split crops where today it is all one split.

**A small volume gives train less than its fraction.** With three to nine footprints along the axis, val and
test hold one each: train has half of a volume of four, three quarters of one of eight. The number of crops
per split does not change, only the room they are drawn from. The other answer (such a volume goes whole to
one split) keeps the fractions and gives a record of one small volume a single split; the user chose this one
(§9, 4).

**Why a cut, and not a draw that avoids the other splits.** A crop rules out every position within a footprint
of it. In a volume of 100 × 2048 × 2048 one evaluation crop of 32 × 256 × 256 rules out 7% of the positions a
train crop could take, 32 of them over 90%, and 128 all but one in ten thousand. So evaluation crops have to
lie together, and a range is the simplest region that holds them.

The cut comes from one function (`split_ranges`, in the harness and its twin in `mia_buffers/register.py`,
equal byte for byte and pinned by both repositories). A registered volume names its axis and each split's
range. A record's crops are shared among its volumes by the room each holds in the split: the footprints of
its range times the footprints across the other axes.

**Splits are taken in the order of their names** wherever order decides: the shares and their ties, the split
a footprint is taken for, the ranges before the shuffle, the pick of a whole volume. A rule's digest sorts its
keys, so two definitions that differ only in the order of their fractions have one artifact id, and they must
have one cut. Today the order written decides, under that same id.

For the same rule a plane crop now lies elsewhere, so the staging version changes (§5.6) and every record is
staged again by its buffer's next round (§6). A volume staged under the version of today keeps the planes it
was dealt: it is registered and served as it is (`_split_planes` stays for it).

The plan's error for a split that no record can supply holds: a record supplies every split when one of its
arrays holds three footprints along some axis. A pool of volumes smaller than that leaves the splits to chance,
so the served buffer's capacity per split is what counts, and the rollout looks at it (§8).

### 5.5 The sample

A plane crop's descriptor is today's, key for key. A deeper crop's names its size and has a centre and a start
along each axis it is deep along, before y and x:

```
{"plane": {}, "size": {"z": 32}, "centre_nm": [z, y, x], "levels": [1, 2], "patch": 256,
 "starts": {"1": [z0, y0, x0], "2": [z0, y0, x0]}}
```

`plane` holds the index along an axis the volume has and the crop is one voxel along: the plane of a stack, or
the time point of a 3D crop from a time series.

The descriptor is served to a consumer verbatim, so a wrong one fails only there. buffer-api refuses it at
registration instead (`_put_volume`), for every buffer:

- A buffer's config holds its sizes (`size`, empty for the axes y, x). A registered volume names the size of
  its row's rule in the round's plan, and its record's dimensionality. Every candidate of the volume has
  exactly that size, and along each axis the size is the buffer's or 1. So a volume planned 32 planes deep
  whose candidates are planes is refused, also in a buffer that holds planes of other records.
- Every level of a candidate, by the source voxels its start and size cover, lies inside the volume and,
  along the volume's cut axis, inside the range of the split the candidate is listed under. That is enough for
  no two splits to share a voxel, with no pair of crops compared.
- A buffer with a size above 1 refuses a volume without candidates. The uniform plane and centre that such a
  volume is served by has no size.

### 5.6 What is staged

- **Chunks stay one plane of `P × P`**, at every level. A level's array of a deep rule is `f` times
  shorter along z, and a chunk of it is one of its own planes. So "a missing chunk was not planned" is
  untouched, and the source is asked for exactly the planes the crops cover.
- The cost of that choice is files: a deep crop touches up to `4 × D` chunks per level and channel, 128 at 32
  planes, where a plane crop touches 4. A consumer opens each. The rollout measures it (§8); if a deep buffer
  cannot feed a trainer, the answer is chunks several planes deep, set by a key of the rule so that only deep
  volumes are staged again. Marked `# ponytail:` at the chunk shape.
- The writer still reads each source plane once. A plane of a coarse level of a deep rule is built from `f`
  source planes; a label's is cut from the nearest.
- **Crop boxes.** A level's box spans what the level covers: along z from half a voxel before its first source
  plane to half a voxel after its last. The layer stays spatial; a crop of several frames is drawn once.
- **Filters** (`stage.keeper`) are given the whole crop: `labelled` the labels over the coarsest level's
  footprint on every axis, read plane by plane until one holds annotation, then `content` the raw's
  full-resolution box. A rejected draw costs up to a footprint of plane reads where it costs one today.
- **The geometry check** reads each of its eight samples whole, every level, against a fresh read through the
  reader. `check-stage`'s coverage locates each sample with its size, so a missing chunk of any of its planes
  fails the stage.
- **The staging version changes.** Arrays, levels and layout are what they are, but for the same rule a plane
  crop lies elsewhere (§5.4), so the same inputs give other chunks. The guard test fails until the version
  does, and every volume is staged again.

### 5.7 The tensor

- **A plane descriptor reads what it reads today**: `(C, P, P)` per level and `(P, P)` per label. A deeper one
  reads `(C, [T,] [D,] P, P)` with the axes it is deep along. The contract gets the symbols `D` and `T`, the
  sample's own sizes, 1 where it has none.
- **One tensorizer, `muvit-nd`**, beside `muvit-2d` (a merged tensorizer is immutable). It is given the
  buffer's axes and gives every sample all of them, in the order t, z, y, x. For the axes z, y, x:
  `img (L, C, D, P, P)` float32, `bbox (L, 2, 3)`, `pixel_size (L, 3)`, `label/* (L, D, P, P)` int32; for t, z,
  y, x one more axis before z. Normalisation and channel recipes as `muvit-2d`, the percentiles taken over the
  whole crop.
- **A record without an axis is one voxel along it**: a plane in a buffer whose axes are
  z, y, x is `img (L, C, 1, P, P)`. Its `bbox` there is 0 to 0 and its `pixel_size` 0, so a consumer can tell
  an axis the record does not have from a crop that is thin.
- For the axes y, x `muvit-nd` gives what `muvit-2d` gives, value for value, and a test holds it to that. It
  is the tensorizer of every round pinned to a harness that holds it (`sourcing.tensorizer`, written into the
  round's plan, §5.3); a buffer that exists keeps the one its config names. The harness refuses a descriptor
  with a size, or axes beyond y, x, to a tensorizer whose `describe()` names neither `D` nor `T`.
- `bbox` keeps MuViT's convention on every axis: the centre of the first voxel and the centre of the last, in
  the source volume's coordinates, not the staged array's, whose box starts at the lowest planned plane. Space
  is in nm. *Call:* time is in frames; the harness holds no time unit.
- The served config gains `size`, and its tensorizer parameters the axes. `BufferDataset` sets `ndim` from the
  number of axes. MuViT's base class checks a sample against it; the base used without MuViT
  (`_Base._sanity_check`) expects `img` of four dimensions and comes to expect `2 + ndim`.
- **Batches.** The samples of one buffer have the same axes and, across dimensionalities, different sizes, so
  they do not stack. A consumer names the dimensionalities it draws
  (`BufferDataset(..., dims=["3D"])`). A registered volume names its record's dimensionality, buffer-api then
  draws by weight among the volumes of the named ones, and a frozen list is read in its order with the others
  left out. A trainer that wants all of them runs one dataset per dimensionality. `collate` says so when it is
  handed two sizes.
- **Peek** (`harness tensorize --png`) draws the middle plane and frame of each level. *Call:* one picture,
  not a montage.

### 5.8 The page

- The designer's `z patch` field stays as it is and gets a `t patch` beside it, shown with the dimensionalities
  that have the axis; each is written into the blocks of those dimensionalities. Both take 1.
- The plan step names the crop size of each dimensionality in the pool (`3D: 32 × 256 × 256`) and the buffer's
  axes, and lists the records a footprint refuses with their reason.
- A buffer's source step shows the sizes beside the patch and the levels.

## 6. What changes and what does not

| | a plane record | a record with a size above 1 |
| --- | --- | --- |
| rule and plan digest | unchanged | `size` in the rule: new digests |
| artifact ids, staged directories | new, by the staging version | new, under a levels key that names the size |
| staging version | changed | changed |
| levels | y and x, as today | every axis of space the crop is deep along, never time |
| split of a volume | one cut along the axis with the most room | the same |
| tensor of a given crop in a buffer whose axes are y, x | as today, value for value | — |
| tensor in a buffer with more axes | the same pixels, one voxel along the others | its size along each |

No workflow issues other commands: the change is in the planner, the activities, registration, buffer-api and
the client, and the replay tests pass as they are.

**Versions.** A round is a version of its buffer. The next round of any buffer stages its records again and
makes a new version, with evaluation lists frozen anew; a record that several buffers share under one rule is
staged once. The version before it is not touched: it goes on serving its crops and its frozen evaluation
lists, and its artifacts stay referenced, until it is retired. Both are on disk meanwhile, so a buffer's staged
bytes are held twice until then. A round that was started before the harness changed keeps the harness it
pinned and ends as it began.

**Cost.** One level of a `32 × 256 × 256` crop is 2.1 M voxels, against 65 k for a plane. With chunks touched
on four sides, a crop that overlaps no other stages up to 8.4 M voxels per level and channel: 17 MB at 16 bits,
where a plane crop costs 0.5 MB. Every level costs the same again. What the stage job holds against
`limits.stage_bytes` is the whole artifact: the crops of every split, times the levels and channels, plus every
paired label, each in whole chunks. Crops of one volume overlap, so an artifact never holds more than its
volumes.

The plan's figure is an estimate of that, not a bound: it takes the expected crop counts and leaves the labels
out. One unlabelled 16-bit channel at 128 crops in each of three splits comes to 6.4 GB at one level and
19.3 GB at three when no two crops share a chunk, the second above a `limits.stage_bytes` of 10 GB; the stage
job then refuses the plan before it writes a voxel.

What a job reads is a limit of its own (`limits.job_bytes`), and levels raise it far more than they raise what
is staged: the coarsest level of `[1, 2, 4]` covers 128 planes of 1024 by 1024 pixels, 268 MB of a 16-bit
source for a crop that stages 50 MB. That counts the source voxels a crop covers. A job may transfer some of
them more than once: a draw that a filter rejects is read and dropped, and the geometry check reads its samples
a second time.

Of the seven datasets `3d-pre-training` has staged, the 11,808 plane crops come to at most 5 GB; the same
crops at 32 planes and one level come to at most 31 GB and 0.43 M chunk files, the volumes whole being 40 GB.

## 7. Tests

**Harness** (mia-snippets):

- The guard of the staging version holds the new version and what a plane rule stages under it.
- A rule with an empty `size` in hand and a rule without the key give the same digest, samples and bytes.
- A plane descriptor through the unchanged `muvit-2d` gives the arrays it gives today, value for value, and
  `muvit-nd` with the axes y, x gives the same.
- `muvit-nd` with the axes z, y, x: a deep stack gives the described shapes; a plane descriptor gives one voxel
  along z, `bbox` 0 to 0 and `pixel_size` 0 there. `muvit-2d` is refused a descriptor with a size.
- `muvit-nd`'s `bbox` on a volume whose staged box starts above plane 0: the z values are the first and last
  voxel centres in the source volume, at every level.
- Ranges: the cut is along the axis with the most footprints; a split with none takes one from the largest;
  the tail joins the last range; no crop of one split shares a voxel with a crop of another, at any level; a
  volume of one footprint along z gives every split crops; one with fewer than three along every axis goes
  whole to one split; a range counts footprints, not sizes, under several levels.
- A deep stage of a synthetic volume at levels `[1, 2]`: only the planned chunks exist; each sample reads back
  equal to the source at level 1 and to its block mean at level 2, a label to its nearest voxel; the levels of
  a sample share a centre along z; a deleted chunk of a middle plane fails `check-stage`.
- A plane rule: a deep stack is cut along z into runs of planes, a wide stack of few planes and a single image
  along y, and a small image goes whole to one split; each staged crop reads back equal to the source.
- Filters on a deep rule: `labelled` keeps a crop whose only annotation is on the last plane of its footprint.
- Crop boxes of a deep sample span what each level covers.
- Placement: 3 planes at `[1, 2]` moves no level and keeps each centre within half a voxel; 2 planes at
  `[1, 4, 5]` with a coarsest level on planes 10 to 19 has level 4 on planes 12 to 19; over a table of sizes
  and factors, powers of two and not, no level of any sample reads a voxel outside its coarsest level or its
  split's range, and a draw that cannot fit gives no crop.
- A rule whose fractions are written in another order gives the same ranges and the same samples.
- A rule with a size along t (step 2): every level of a sample holds the same frames.

**Workflows:**

- A definition's sizes: from each block and from several; the errors of §5.1 (unequal edges, two blocks that
  name different `z` or `t`). A stored definition with such an error still loads.
- A record's crop: the buffer's size along the axes its block names, 1 along the others; `2D+t: {y, x}` gives
  single frames.
- The designer's text for each selection of dims reads back to the same controls.
- The shared definition fixture names `z: 32` with levels `[1, 2, 4]` and selects all four dimensionalities.
  It stays valid; a test that pins a 3D record's rule under it now pins a rule with a size, and one that needs
  a pool of planes takes a fixture without the `3D` blocks.
- A round planned before the change and picked up after it: its definition names a size, its plan none. Its
  levels keys, artifact ids and buffer config are the plane ones.
- `plan_rule` writes no `size` for a plane record, and the digest of every recorded plane rule is what it was.
- A pool of 2D and 3D records plans: each row has its own rule and levels key, the plan names the axes z, y, x,
  and the 2D rows' artifact ids are the ones a 2D definition of the same rule gives.
- `plan.fit` under a size: a record shallower than the footprint, and one whose bound arrays are, are out with
  their reasons; a 2D record is in. A time series bound to one time point is out under 8 frames and in under 1.
- A definition that selects 2D and 3D in a round where every 3D record is out: the plan's axes are z, y, x.
- Restarts: a round admitted before the change and planned after it has a plane rule for every row and a plan
  that names `muvit-2d` and the axes y, x; one planned before it and registered after it gets its tensorizer
  from the plan while the configuration names `muvit-nd`.
- `_split_ranges` equals the harness's over a table of shapes, sizes and levels, under every order of the
  fractions (the pinned outputs both repositories hold). A volume staged under the version of today is
  registered with the planes it was dealt.
- The bytes estimate times the size and the levels; `create_buffer` puts the plan's sizes and axes in the
  buffer's config.
- buffer-api refuses a volume: candidates of two sizes; a size the buffer does not have; a row planned 32
  planes deep whose candidates are planes; a finer level that reads outside its split's range; a footprint
  whose last plane is outside the volume; one whose last plane belongs to another split; a volume without
  candidates in a buffer with a size.
- buffer-api draws by dimensionality: only volumes of the named records, by their weights; a frozen list keeps
  its order.
- `BufferDataset` without MuViT on a buffer with the axes z, y, x: `ndim` is 3 and the sanity check passes on
  a deep sample and on a plane; `collate` on the two together names the remedy.
- The page: the designer writes the sizes, and the plan step names each dimensionality's crop.

## 8. Rollout

Two steps, z then t. The first needs no reader to change and unblocks the buffer that
waits; the second changes the contract every reader is written against.

**Step 1: z.** Everything above along z, written for a size per axis: the rule's `size`, the cut, levels along
z, `muvit-nd`, a record's own levels key, pools of several dimensionalities, registration, the draw by
dimensionality, the client, the page. The harness is merged first. The installation's harness checkout and
this repository's change then move in one stop of the workers: stop, pull the harness, merge, start. A worker
admits a round, so the code of today admits none on the new harness; its registration deals planes where that
harness cuts ranges. No serving version is touched; every record is staged again by the next round of a buffer
that holds it (§6). Until step 2 a buffer's axes are y, x and z: a block that asks for several frames puts its
records out of the plan (§5.2), so no sample has a time axis and none is counted among the axes. A round goes on as its pin and its plan say (§5.3): one pinned to the harness of today is a
plane round, planned or not.

Live check, on the development installation: a definition that selects 2D and 3D records, 32 planes,
`levels: [1, 2]`, with at least one 3D dataset under 128 planes deep, so that its splits share every plane,
and with `limits.stage_bytes` as it is. Then:

- the crop boxes in a viewer are 32 and 64 planes deep, `check-stage` passes and a peek draws;
- a 2D-only definition of the same rule, started after it, finds the 2D records' artifacts and stages nothing;
- a record of one wide image serves train, val and test, and so does the thin 3D dataset;
- the buffer's capacity is above zero for train, val and test, and a `BufferDataset` of each yields
  `img (2, C, 32, 256, 256)` for `dims=["3D"]` and `img (2, C, 1, 256, 256)` for `dims=["2D"]`. A split that
  is empty is reported with the volumes and their ranges, and the check is not passed on a train peek
  alone;
- samples per second of one process are written down beside the same number for a plane buffer, and the bytes
  the stage job transferred (its record's `transfers`) beside the bytes it staged. The two say whether the
  slow side is the source or the trainer's reads, and decide whether the chunk depth of §5.6 is built before a
  large deep buffer is staged.

Run on 2026-12-15, on the development installation: one buffer of three 2D and three 3D datasets at 32 planes
with `levels: [1, 2]`, one of a single 3D dataset at 256 planes with `levels: [1]`, and a 2D-only buffer of the
same three 2D datasets, started after the first.

- Every dataset staged and `check-stage` passed, with no sample missing from the coverage and no mismatch in
  the geometry check. A peek draws. The crop boxes were not opened in a viewer.
- A `BufferDataset` yields `img (2, 1, 32, 256, 256)` for `dims=["3D"]`, `img (2, 1, 1, 256, 256)` for
  `dims=["2D"]` with a `pixel_size` of 0 along z, and `img (1, 1, 256, 256, 256)` from the 256-plane buffer.
- The record of one wide image served train, val and test, and so did a volume 552 planes deep, cut along z.
  **The thin 3D datasets did not**: their volumes hold fewer than three footprints along every axis, so each
  volume went whole to one split, and of two such datasets one got train crops only and one no val.
- **The 2D-only buffer found one of the three 2D artifacts and staged the other two again.** Their share of
  the crops differs in the smaller pool, and the crop count is in the plan digest (§5.3 leaves that as it is).
  The one whose count was the same was found and no job ran for it.
- One process, first read: 6.7 samples a second from the 2D records, 3.3 at 32 planes, 0.28 at 256 planes,
  where the dataset has five label layers and a sample opens about 6,000 chunk files.
- The 256-plane stage job, for 12 crops: 477 s, 2 GB of memory, 1.8 GB transferred, 852 MB staged in 26,490
  chunk files. The slow side is the trainer's reads, which is what the
  [sharded staging](2026-12-15-sharded-staging.md) spec is for.

**Step 2: t.** What time adds to step 1, each an item of its own:

- The reader contract takes a t axis (`Array.axes` ⊆ `tczyx`, snippets SPEC §2). A reader that gives none is
  unchanged.
- A time series is prepared one time point at a time today. Crops of several frames need a reader that
  presents the series as one array: a new snippet that supersedes the time-point one, and the dataset prepared
  again. Until then such a record is out of a plan that asks for more than one frame, with the reason (§5.2).
- The staged arrays get a t axis, with a chunk per frame; t is an axis a volume may be cut along; the designer
  gets `t patch`.
- The live check of step 1 again, with a `2D+t` dataset and the axes t, z, y, x.

## 9. Decisions (the user's, 2026-12-12)

From the requirement: deep crops have levels as planes do; a buffer may hold several dimensionalities; one
tensor carries every axis in use.

1. **How a definition asks.** The patch block of a dimensionality is the size of its crops, and blocks that
   name the same axis name the same number. Not a new key.
2. **What "empty" means.** A record without an axis is one voxel along it, and nothing is padded.
3. **Levels and time.** For now, to be looked at again: levels scale space only, and a crop of several frames
   has the same frames at every level.
4. **Splits.** One rule for every dimensionality: a volume is cut once along the axis with the most room,
   splits may share planes and never a voxel, and 2D records are staged again for it. The ranges are one run
   each, not footprints dealt at random. A split gets one footprint from a volume that holds three, where the
   other answer sent a volume under ten footprints whole to one split.
5. **Chunks.** One plane, measured in the rollout. Chunks several planes deep are built if the measurement
   asks for them.
6. **The tensorizer.** `muvit-nd` for every new round, held to `muvit-2d`'s values on planes by a test.
7. **Batches.** A consumer names the dimensionalities it draws, and runs one dataset per size.
8. **Sizing.** `limits.stage_bytes` stays, and a definition's `max_crops_per_dataset` is chosen against the
   whole artifact (all splits, levels, channels and labels: at 32 planes, 128 keeps three full splits of one
   unlabelled 16-bit channel at 6.4 GB with one level, and 32 at 4.8 GB with three).
9. **Order.** z first, then t.
