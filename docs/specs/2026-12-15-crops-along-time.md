# MIA: crops along time — Spec

**Status:** draft v0.5 · 2026-12-15 · every decision taken (§9), reviewed against the code, ready for approval;
not approved, nothing built. Asked for by the user (2026-12-15): the
[crops of every dimensionality](2026-12-08-crop-dimensions.md) spec "is a bit old", and a new spec is to take
into account what has been done since. This spec is the whole of that spec's step 2 (time), written against the
system as it stands, and it replaces the four lines of step 2 there. Everything else in that spec stands: the
model of a crop, the levels, the one cut of a volume, the tensor. It also decides what the
[sharded staging](2026-12-15-sharded-staging.md) spec left to it, a shard's extent along time. It also says
where crops fall when a read brings in a whole plane, frame or file (§5.4), which the user asked for when the
draft was discussed. What is marked *call* is the author's, §9 lists what the user decided and §10 what the
design costs.

## 1. Intent

A time series is a stack of frames, as a volume is a stack of planes. The system treats the two differently
today: a volume is read whole and gives crops from any plane, and a time series is read at one time point,
chosen when the dataset was prepared, and gives crops from that time point only. A dataset of 450 volumes over
time serves one of them.

A time series is read as one array that has a time axis. Its crops come from any frame, and a definition that
names a size along time gets crops of that many frames. Time is then an axis like z in every part: the plan,
the cut into splits, what is staged, the checks, the served sample and the tensor. The one difference is the
user's from the crops spec: a level never scales time.

## 2. Today

What exists, with what was built since the crops spec was approved on 2026-12-12:

- **Crops along z are built and live** on the development installation (step 1). A record's crop is the patch
  block of its dimensionality, a rule carries the crop's `size`, a volume is cut once into one range per
  split, a buffer may hold several dimensionalities, and `muvit-nd` gives every sample the buffer's axes. The
  live check ran on 2026-12-15: crops of 32 and of 256 planes stage, pass their checks and serve.
- **Much of that was written for a size per axis and already names t.** The harness's plan (`crop_shape`,
  `footprint`, `split_ranges`: "of equal ones the first of t, z, y, x"), the rule's `size`, buffer-api's
  checks of a registered volume (`register.py` accepts a size along t or z), the sampler ("a level never
  scales time") and `muvit-nd` (`T` among its symbols) take t today. The grammar has the blocks `2D+t` and
  `3D+t` and a block may name `t`. Four places are known not to take it: the stage planner scales every axis
  a sample is placed on by the level's factor (`plan.stage_plan`); the pyramid's reader and the check of a
  registered candidate pair a centre with every such axis (`Pyramid`, `register._is_candidate`); `tensorize`
  checks a sample with one frame and reads its depth from the array's second axis; and the plan counts a
  record's own shape and items (`plan.positions`, `with_measured`), whatever its binding reads.
- **A missing pyramid is staged again under its id** while buffers hold it (the keeper's `degraded`), and a
  stage ends its draws at the byte cap, which counts what the job transfers. A job that finds its files in the
  raw cache keeps more crops than one that fetches them, so the second build of an artifact may hold other
  crops than the first. buffer-api clears the frozen rows of the buffer that registers it again
  (`Ledger.put_volume`), and of no other buffer that holds the artifact.
- **Nothing reads a time axis.** A reader's array has axes among c, z, y, x (`api.AXES`, snippets SPEC §2),
  the staged arrays and the pyramid's reader have the same four (`pyramid.CANON`), and the stage writer's
  chunk is a plane of one channel. The definition's deep axes are z alone (`spec.DEEP_AXES`), and a block
  that asks for several frames puts its records out of the plan (`plan.fit`: `footprint t 8 exceeds 1`).
- **A time series is prepared as one time point.** Of the 2,442 records of the catalog 155 are `2D+t` and 90
  `3D+t`. On the development installation 14 of them are prepared, of 978. Their bindings read one time
  point: four name it with a parameter (`t: 0` of `ome-zarr2-http-timepoint`, `tiff-zip-member-timepoint`, an
  N5 reader), the others bind one file or one archive member of the series. Two `2D+t` records are bound as
  a stack whose planes are the frames (axes z, y, x). No prompt of a dataset round says how to bind time.
- **The series are long.** Of the records that give a shape with a time axis, the median `2D+t` series has
  192 frames and the median `3D+t` series 450; 61 of 65 and 24 of 25 hold eight frames or more.
- **Staged chunks are kept in shards** (the sharded staging spec, approved and built on a branch of the
  snippets repository, on no installation yet): 64 planes by 4 × 4 chunks of one channel a file, written by
  appending, staging version 3. That spec left a shard's extent along time to this one.
- **A deep crop is read as boxes of planes** (`read_run`), and of a reader that reads whole planes the box its
  crops cover on each plane. A stage ends its draws at the job's byte cap and writes the crops it kept
  (`selection.ended`), and the plan estimates what staging each dataset reads from its source and warns over
  `limits.job_bytes`.
- **Every crop is placed by itself, at random along every axis** (`plan.select_samples`), so the plane crops
  of a stack come from about as many planes as there are crops. An array says what a read costs (`access`:
  `chunk`, `plane`, `file`), and a reader of a file per plane reports `plane`: any box costs its plane. The
  placement does not read it, so 64 plane crops of such a stack transfer about 64 files.
- **The designer** has a `z patch` field (1 to 256) and no field for time. The plan's table names each
  dataset's dimensionality and what it stages.
- **A trainer** installs `mia-buffers` from PyPI, which reads through `mia-harness`, and names the
  dimensionalities it draws (`BufferDataset(..., dims=["3D"])`).

What the live check of step 1 showed that bears on time: a 3D volume too thin for three footprints along any
axis goes whole to one split, so of two thin datasets one got train crops only. A series of such volumes is
long along time, where it can be cut.

## 3. Goals, non-goals, anti-goals

**Goals**

- A time series is one array with a time axis, and every frame of it can give a crop.
- A block that leaves time out gives crops of one frame, drawn from any frame of the series: `3D+t: {z, y,
  x}` gives 3D crops from 4D data, `2D+t: {y, x}` single frames of a movie.
- A block that names `t` gives crops of that many consecutive frames, the same frames at every level.
- What holds along z holds along t: the fit, the weight, the cut into splits, the coverage and geometry
  checks, the filters, the checks of a registered volume, the tensor's axis.
- What a stage transfers follows what its crops use. Where a read brings in a whole plane, frame or file,
  crops are drawn together until it is used, along z as along t (§5.4).
- A record without a time axis keeps its rule, its plan digest, its artifact id inputs and its tensor. Where
  its crops fall changes only for an array whose reads cost a plane.
- A time series that is prepared today keeps serving the time point it presents until it is prepared again.

**Non-goals**

- Levels along time. A crop's frames are the same at every level (decision 3 of the crops spec, the user's,
  "for now").
- Frames that are not consecutive: a step between the frames of a crop, or a crop resampled to a frame rate.
- The time between frames. Along t a voxel is one frame, on disk and in the tensor; the harness holds no unit
  of time (decision 5).
- A way to prepare many prepared datasets again at once. A prepared time series is restarted from its page
  (decision 6).
- Crops of several frames in dataset preparation. The crops a dataset's round saves for review, and the crop
  judge, stay 2D pictures, now drawn from any frame.
- The plan's estimate of what a stage transfers from a source whose reads cost a plane or a frame. The
  estimate counts chunks, as today: a prepared row does not hold its arrays' `access`.
- The size limits and the quota of a buffer of large crops. Frames multiply what the 256³ buffer already
  needs, and that is a separate change, as the sharded staging spec says.

**Anti-goals**

- A second kind of reader for time. A time series is an `Array` like any other, with one more axis.
- A reader asked for a range of frames. The harness asks for one frame at a time, so a reader of a series
  whose frames are files never has to join files (§5.1).
- Format or host special cases in the harness. How a format stores its frames is the snippet's (snippets
  SPEC §0).
- A conversion in the system. Nothing turns a volume staged from one time point into one of the series; the
  dataset is prepared again and staged from its source.

## 4. Approaches

| Question | Approach | Why not, or why |
| --- | --- | --- |
| How a series is presented | Every time point a raw of its own in the binding | A binding of 450 raws, 450 staged volumes, and no crop of two frames. It is what a binding of several files does today. |
| | **One array with a time axis** | Chosen. One volume, cut once, and frames are an axis like planes. |
| How the harness reads frames | Ranges of frames, as it reads ranges of planes | Every reader of one file per frame would have to stack files; a box of planes is one request to a host, a range of frames often is not. |
| | **One frame per read, a box of planes within it** | Chosen. A crop of T frames is T reads of what a 3D crop reads once. |
| Shards along time | A shard holds frames and planes, 8 × 64 × 4 × 4 chunks | A 128 KB index, which every sample's check and every read of a chunk pays. |
| | One frame a shard everywhere | A 2D movie would be a file per frame again. |
| | **64 chunks along the axis before y: z where the array has one, else t** | Chosen. A shard stays 1,024 chunks, and a movie is laid out as a stack is. |
| Where crops fall when a read costs a whole plane, frame or file | Every crop by itself, as today | 64 crops of a series stored a file per frame transfer about 60 files. |
| | A fixed number of frames or planes | Refused by the user: the number has to follow how much a file holds. Eight frames are too many where a frame holds 64 crops and too few where it holds one. |
| | **To a density: a unit is drawn from until it gave as many crops as it holds footprints** | Chosen. One rule for a file per plane and a file per frame, read from what the array already says a read costs. |
| What the pin says | A second file in the harness that names the axes it reads | Two things a round reads from its pin where the staging version already says what a harness can stage. |
| | **Staging version 4** | Chosen, with the cost that ids change; the rollout puts it out with version 3 so a record is staged again once (§8, decision 4). |

## 5. Design

### 5.1 The reader

- **`Array.axes` are letters from `tczyx`** (snippets SPEC §2, `api.AXES`, `check_array`). A reader that
  gives no t is unchanged, and so is every snippet merged today.
- **A time series is one array.** A reader of a record that has time presents the whole series with a t
  axis, whatever the files are: one file that holds every frame, a file per frame, an archive member per
  frame. Several files stacked along t are the reader's `urls`, as a file per plane is today.
- **A region names one frame.** The harness passes `t` as an index, never a slice, and a box of planes, rows
  and columns within that frame. A reader's `access` says what a read costs within a frame, as today.
- **`access` has one value more, `frame`**: any box costs its frame, every plane of one time point. A reader
  that takes a volume file per time point whole says so; a reader of a file per frame of a movie says
  `plane`, as a reader of a file per plane does. On an array without t, `frame` reads as `file`.
- **`access` says what the source is, and is the same in every job** (snippets SPEC §2): a reader takes a
  file whole because the file cannot be read in part, a deflated member, never because the cache holds it.
- **The reader gives the frames in the order they were taken**, and frame i of a label is frame i of its
  raw. Names sorted as text are not that order (`frame1`, `frame10`, `frame2`), and `urls` and a glob's
  matches come sorted by name. The reader takes the order, and which label frame belongs to which raw frame,
  from what the source says (an index in the file, a number in the name, the record's documents), and its
  README says from what. A reader that cannot establish either does not present the series: the match ends
  on the question, as for any binding it cannot make. The harness sorts nothing and guesses nothing.
- `smoke` refuses a label whose extent differs from its raw's along any axis but c, t included. That two
  arrays are equally long does not say their frames are the same ones: only the reader's contract does.
- `voxel_size_nm` stays a size per axis of space. Time has no entry and is not asked for one.
- `harness smoke`, `crop`, `verify` and `describe --binding` take such an array. The crops a round saves
  stay 2D pictures: `crop` names a frame beside the plane (`plane: {"t": 17, "z": 3}`) and draws frames as
  it draws planes.

### 5.2 Preparing a time series

- **The match agent binds a series whole.** Its prompt and the debugger's (`prompts/match.md`,
  `prompts/advise.md`) say: a
  record with time is bound to a reader that presents every frame as one array with a t axis, never to one
  time point, one file of a series, or a stack whose planes are frames. Where no merged snippet reads the
  format that way the round asks for one, as it does for any reader it lacks.
- **A reader that presents one time point is superseded**, not changed: a new snippet, named after its issue,
  with `supersedes` naming the old one. Bindings that point at the old one keep working.
- **A prepared time series stays prepared.** Its binding presents one time point and its row says so: the
  shapes it holds (`raw_shapes`) have no t. It serves crops of that time point, as today.
- **It is prepared again by a Restart** (`go`) of the dataset: the debugger reads the timeline and briefs the
  match agent, which binds the series. The new binding has a new hash, so the record's volumes are staged
  from the source by the next round of a buffer that holds it.
- **The plan counts the frames a binding serves, never the record's.** A record may say 450 frames while
  its binding reads one, and the plan keeps a record's own shape where it gives one (`plan.with_measured`).
  Along t the plan therefore reads the prepared row's shapes (`raw_shapes`, what the crop job measured of the
  bound arrays): the extent along t of each bound array, and one frame for a bound array without t and for a
  row that holds no shapes. So the plan knows a series from a time point without opening anything.

### 5.3 The crop, the plan and the cut

Nothing here is new in kind: each line is the crops spec's rule with t let in.

- **The definition's deep axes are t and z** (`spec.DEEP_AXES`), in that order. `crop_size`, `size` and
  `axes` then answer for both, and `shape_errors` already compares `t` between blocks. A buffer's axes are
  y and x, z when its size along z is above 1 and t when its size along t is above 1, t first.
- **The fit reads t** (`plan.fit`): the footprint along t is the crop's size there, with no factor. A record
  whose bound arrays are all shorter than it, or have no t, is out of the plan with the reason (`footprint t 8
  exceeds 1`), whatever the record's own shape says. The refusal for every block that asks for frames goes.
- **A rule carries the size along t** as it carries z (`"size": {"t": 8, "z": 32}`), and the levels key names
  it (`p256-t8-z32-l1`). A rule without t is the rule it is today, and so is its digest.
- **The weight counts frames.** A record's positions are the footprints it holds along every axis
  (`plan.positions`), so a series of 450 frames weighs 450 times its one time point under a block of one
  frame. A definition that should balance series against volumes says `weighting.over: [dims, dataset]`.
  A record with time is counted on its bound arrays, each once: frames by footprints deep by footprints
  across. The record's item count is no factor there (`n_items`, `planes`), since it may be the same frames
  again: a series of 450 files is one array of 450 frames, and bound to one time point it weighs one frame. A
  row that holds no shapes is counted as it is today.
- **The cut may be along t**, and for a long series it is: the axis is the one that holds the most whole
  footprints, of equal ones the first of t, z, y, x. A series of 450 volumes of 100 planes, under a crop of
  32 planes and one frame at `[1, 2]`, holds 450 footprints along t and one along z: it is cut into runs of
  360, 45 and 45 frames, and every split draws from the whole depth. Neighbouring frames are near copies of
  each other, as neighbouring planes are, and a run keeps them in one split.
- **The estimates multiply by the frames**: the staged bytes of a dataset (`plan._planned`) and the bytes
  its stage job reads from the source both take the crop's size along t. A reader that takes a file per
  frame transfers a file for every frame its crops lie in, which §5.4 keeps few; the job's byte cap ends the
  draws there, as built.
- **The pin says whether a round reads time** (`jobspec`, beside `plane_round`): a round pinned to a harness
  of a staging version below 4 treats every record as it is treated today. A record whose row has a t is
  out of its plan (`the round's harness reads no time axis`), and no rule of it has a size along t.
- **The round asks again when it copies the binding.** A plan may wait for its approval while a dataset is
  prepared again, and the round copies the binding that is saved when it stages (`Activities.read_binding`).
  That activity reads the row beside the binding: for a round whose harness reads no time it refuses a row
  with a t, with the same reason, so no such harness is handed a reader of a series. A round whose harness
  reads time stages the new binding under the rule it planned: crops of one frame, from any frame.

### 5.4 Where the crops fall

The rule is about what a read costs. It names no dimension, and it holds along z as along t.

- **An array says the unit a read brings in** (`access`):

  | `access` | a read of any box costs | who says so |
  | --- | --- | --- |
  | `chunk` | about the box | a chunked store, a file read by range |
  | `plane` | the plane the box lies in | a file per plane, a file per frame of a movie, a page that is compressed whole |
  | `frame` | the frame the box lies in | a volume file per time point, taken whole |
  | `file` | the array | one file, taken whole |

- **A unit's density** is the crops drawn from it divided by the footprints it holds side by side inside its
  split's range. It is the measure the weight counts (`positions`), taken of one unit.
- **The draws fill a unit to a density of 1 before they open another.** A unit is one index along some
  axes: t and z for a plane, t for a frame. Along those a start is drawn and kept, and the draws go on along
  the other axes as today, until the unit gave as many crops as it holds footprints. Then the next start is drawn. A crop
  that is deeper than one unit along such an axis, 32 planes of a file per plane, lies on a run of units,
  and the run is filled as one.
- **An array of `chunk` or `file` access is drawn from as today**, every crop by itself along every axis: a
  read costs what it asks for, or there is one unit and nothing to choose.

  | array | crop, at levels 1 and 2 | a unit holds | 64 crops read |
  | --- | --- | --- | --- |
  | a movie, a file per frame of 2,048 × 2,048 | one frame of 256 × 256 | 16 | 4 frames, where a frame per crop reads about 60 |
  | a series, a volume file of 100 × 2,048 × 2,048 per time point | 32 planes | 16 | 4 files |
  | a stack, a file per plane of 2,048 × 2,048 | one plane | 16 | 4 planes, where a plane per crop reads about 47 of 100 |
  | the same stack | 32 planes | 16 in a run of 64 planes | 4 runs |
  | a movie, a file per frame of 512 × 512 | one frame | 1 | 64 frames, each used whole |

- **A volume's starts come in one order**, drawn from the seed, the record and the volume, and neither from
  the split nor from the count. A split takes the starts of that order that lie in its range. So splits cut
  along another axis read the same units, and a larger count reads the units of a smaller one and then more:
  what one round left in the raw cache serves the next.
- **Under a filter a unit is left when it gave its crops, or when it gives none.** *Call:* it gives none
  after a run of rejected draws eight times the footprints it holds. A frame that holds 16 and where 3 in 100
  placements pass is then left by mistake once in fifty times; a draw in a unit that is already fetched
  transfers nothing. The run goes on into the next unit, and the volume's draws end as today: at the count,
  at 2,000 rejections in a row (15 such frames with nothing in them), at the byte cap, and now also when no
  start is left.
- **The stage job places the crops, as today**, and reads `access` from the array it opened. `stage.json`
  records the access the placement used. The plan and buffer-api's checks of a registered volume are not
  changed by it: a crop still lies inside its volume and its split's range.
- **An artifact has one list of candidates, in every buffer.** The placement is the same in every job of
  one binding (the rule, the shape, the access: §5.1). Where the draws end is not: at the byte cap a job
  that fetches its files keeps fewer crops than one that finds them in the raw cache, and a series stored
  a file per frame meets the cap a whole frame at a time. A pyramid that is staged again may therefore hold other
  crops under the same id. When a volume is registered with candidates other than those another buffer holds
  for the same artifact, buffer-api gives that buffer's volume the registered one's facts of the artifact
  (candidates, levels and their staged boxes), scales its weight to the new count and clears that buffer's
  frozen rows, in the transaction of the registration (`Ledger.put_volume`). No buffer then draws a crop that
  is not staged. *Call:* this, and not a rebuild that stages the candidates the ledger holds, which needs a
  second way into `harness stage` and fails where a cold cache passes the cap the first build stayed under.

### 5.5 The sample

A crop of one frame from a series names its frame where a plane crop names its plane, and a crop of several
frames has a centre and a start along t before the other axes:

```
{"plane": {"t": 17}, "size": {"z": 32}, "centre_nm": [z, y, x], "levels": [1, 2], "patch": 256,
 "starts": {"1": [z0, y0, x0], "2": [z0, y0, x0]}}

{"plane": {}, "size": {"t": 8, "z": 32}, "centre_nm": [z, y, x], "levels": [1, 2], "patch": 256,
 "starts": {"1": [t0, z0, y0, x0], "2": [t0, z0, y0, x0]}}
```

- The start along t is the same at every level.
- **Along t a crop has a start and no centre.** `centre_nm` holds the axes of space, as `voxel_size_nm`
  does, and nothing in it is a count of frames. The start along t says where the crop lies. What pairs a
  centre with the axes of `starts` changes with it: the pyramid's reader (`Pyramid`), the tensor's `Stack`
  and `muvit-nd`, and the check of a registered candidate, which takes two values and one more for a size
  along z, none for a size along t (`register._is_candidate`).
- buffer-api's checks of a registered volume hold for t as written: every candidate has its row's size, and
  every level of it lies inside the volume and inside its split's range along the cut axis.

### 5.6 What is staged

- **The staged arrays have the axes t, c, z, y, x**, those the source has, in that order. The time axis is
  `{"name": "t", "type": "time"}` with no unit, a scale of 1 and, as translation, the first frame the level
  holds. The OME-Zarr 0.6 schema the harness checks against accepts that (tried 2026-12-15, strict).
- **A level's box holds the same frames at every level.** The stage planner scales the origin and the
  extent of a level's box by its factor along the axes a level scales (`scaled_axes`), never along t
  (`plan.stage_plan`).
- **A chunk is one plane of one channel of one frame**: `(1, 1, 1, patch, patch)` for t, c, z, y, x. A chunk
  that was not planned is told apart as today, by its shard's index.
- **A shard holds 4 × 4 chunks across and 64 chunks along the axis before y**: 64 planes of one frame where
  the array has z, 64 frames where it has none. Along t an array with z has one frame a shard. So a movie is
  laid out as a stack is, a 3D crop from a series is the files of a 3D crop, and a crop of T frames by 256
  planes is T times those. An index stays 16 KB.
- **The writer reads a frame at a time**, and within a frame as it reads today: a column of chunks along z
  as boxes of planes, a plane-access array by the box its chunks cover.
- **Filters are given the whole crop**, every frame of it as every plane of it: `labelled` the labels over
  the footprint, read until one plane of one frame holds annotation, then `content`.
- **The checks need no new rule.** Coverage locates each sample with its size, frames included; the
  geometry check reads its eight samples whole against the source; the intensity sample reads written
  level-0 chunks.
- **Crop boxes have a position in time.** The layer of a volume with frames has the dimensions t, z, y, x,
  t counted in frames with no unit, as the staged arrays have it. A box spans the frames its crop holds: one
  frame for a crop of one, eight for a crop of eight. A viewer then shows a box at its frames only, and going
  to a box from the layer's list goes to its place and its frame (the user tried it in Neuroglancer on a
  mockup, 2026-12-15: the boxes work). The layer of a volume without time is the
  one of today.
- **The staging version is 4.** For a record without time the stage job writes what version 3 writes. The
  version changes because it is what a round's pin says about its harness (§5.3), and the guard test gains a
  case with a time axis.

### 5.7 The tensor and the client

- `read_stack` reads `(C, [T,] [D,] P, P)` per level with the axes the sample is deep along, and `muvit-nd`
  gives it the buffer's axes: `img (L, C, T, D, P, P)` for t, z, y, x, `bbox (L, 2, 4)`, `pixel_size (L, 4)`,
  `label/* (L, T, D, P, P)`. Both name `T` today; nothing has run them with it. `tensorize` gives the check of a sample its frames
  and its depth by the name of the axis, where it gives no frames and the array's second axis today.
- Along t, `bbox` is the first and the last frame and `pixel_size` is 1, both in frames. A record without
  time is one voxel there, with `bbox` 0 to 0 and `pixel_size` 0, as a plane is along z.
- A crop of one frame from a series has no t axis of its own. Its frame is in the sample's metadata
  (`plane`), where a plane crop's plane is, and in a buffer whose axes include t it is one voxel along t, as a
  plane is along z.
- `BufferDataset` takes `ndim` from the buffer's axes and draws by dimensionality, as built. Peek and the
  picture of a sample show the middle frame.
- `mia-harness` and `mia-buffers` get a release each, and the client names that harness as its lowest: an
  older harness refuses an array with a t axis.

### 5.8 The page

- The designer gets a `t patch` field beside `z patch` (1, 2, 4, 8, 16, 32; 1 at first), shown when `2D+t`
  or `3D+t` is selected, and writes it into those blocks. At 1 it writes no `t`, so the definitions it
  writes today read back as they are.
- The plan step names each dimensionality's crop with its frames (`3D+t: 8 × 32 × 256 × 256`) and lists a
  series bound to one time point among the records a footprint refuses, with the reason.

## 6. What changes and what does not

| | a record without time | a time series, prepared as today | a time series, prepared again |
| --- | --- | --- | --- |
| binding and its hash | unchanged | unchanged | new: one array with t |
| rule and plan digest | unchanged | unchanged | new where the block names `t`; else the rule of today |
| crops | as today | from its one time point | from any frame; of several frames where the block says so |
| where its crops fall | gathered by unit where a read costs a plane (§5.4); else as today | the same | gathered by unit where a read costs a plane or a frame |
| under a block that names `t` | as today | out of the plan, with the reason | in, where the series is long enough |
| staged volumes | staged again once, by the staging version | the same | staged from the source, the series as one volume |
| tensor | as today | as today | a t axis where the buffer has one |

| where | changes | stays |
| --- | --- | --- |
| harness `api.py`, snippets `SPEC.md` §2 | axes from `tczyx`; a region names one frame; the access `frame` | every merged snippet |
| harness `run.py`, `verify.py`, `describe.py` | a frame beside the plane in a saved crop | the 2D pictures, the judge's input |
| harness `pyramid.py`, `shard.py` | a t axis in the staged arrays and the reader; the shard's rule of §5.6; the writer reads by frame | the layout of an array without t |
| harness `stage.py`, `boxes.py`, `png.py` | frames in the filters' reads; a box's extent along t; the middle frame of a picture | the plan, the checks |
| harness `plan.py` | the draws by unit (§5.4); no scaling of a level's box along t | the cut, the footprint, the levels |
| harness `tensorize.py`, `tensor_api.py`, `muvit-nd` | the frames and the depth of a sample's check by axis name; a centre of space | the tensor's keys |
| harness `STAGE_VERSION` and its guard | 4; a case with time | |
| new snippets | one per format a series is read from, written by the developer agent as rounds ask | |
| `mia_buffers/spec.py`, `plan.py`, `jobspec.py` | `DEEP_AXES`; the fit, the weight and the estimates along t, from the bound shapes; what the pin says | the grammar, the levels, the cut |
| `mia_buffers/activities.py` | `read_binding` refuses a series for a round whose harness reads no time | |
| `mia_buffers/register.py`, `ledger.py` | a candidate's centre of space; one list of candidates per artifact | the checks of a volume's cut |
| `mia_buffers` sampler, buffer-api, client | nothing but what the tests find | written for t |
| `mia_data` prompts | how a series is bound, and that its frames are in the order they were taken | the round, its stages, its checks |
| the page | `t patch`; the crop's text | |

No workflow issues other commands.

## 7. Tests

**Harness:**

- A reader with the axes t, z, y, x passes `check_array`; `smoke` refuses a label whose frames differ from
  its raw's; `crop` saves 2D pictures from several frames and names each frame.
- A stage of a synthetic series under a block of one frame: crops come from several frames, the volume is
  cut along t, each sample reads back equal to its frame of the source at every level, and no reader was
  asked for a range of frames.
- A stage under a size along t: every level of a sample holds the same frames (the test the crops spec
  names), a label its nearest voxels, and a missing chunk of a middle frame fails `check-stage`.
- Shards: an array with t and z has one frame a shard and 64 planes; an array with t and no z has 64 frames
  a shard; zarr reads both value for value.
- Splits: a series longer along t than along any other axis is cut along t; no crop of one split shares a
  voxel of a frame with a crop of another, at any level.
- `labelled` keeps a crop whose only annotation is in its last frame.
- Crop boxes: the layer of a series has the dimensions t, z, y, x, the box of a crop of one frame spans that
  frame and the box of a crop of eight spans its eight; the layer of a volume without time is byte for byte
  the one of today.
- Where crops fall: the plane crops of a `plane`-access stack lie on as many planes as the count divided by
  the footprints of a plane, rounded up, and the crops of a `frame`-access series on that many frames; a crop
  of 32 planes of such a stack lies on runs of planes. The samples of a `chunk`-access and of a `file`-access
  array are the ones drawn today (the pinned outputs).
- A larger count reads the units of a smaller one and then more; two splits cut along y read the same planes.
- A sample of several frames has a start along t at every level, the same one, and a `centre_nm` of space
  alone.
- Under `labelled`, a unit without annotation is left and the next one gives the crops; a volume with none
  ends at 2,000 rejections in a row.
- The reader was asked for no unit that holds no kept crop, a filter's tests aside (counted in the reads).
- A crop of eight frames that ends at the last frame of a series, at levels 1 and 2: it stages, passes
  `check-stage`, and reads back the same eight frames at both levels.
- `tensorize`, called as the client calls it, on a sample of 8 frames by 32 planes: it passes its check with
  the described shapes; with the frames and the depth exchanged it fails.
- `muvit-nd` on the axes t, z, y, x: a crop of several frames gives the described shapes, with its first and
  last frame in `bbox`; a 3D crop of one frame is one voxel along t with its frame in the sample's metadata;
  a record without time has `bbox` 0 to 0 and `pixel_size` 0 there. On the axes z, y, x and y, x it gives what it gives today, value for value.
- The guard of the staging version: 4, with the cases of today unchanged in what they hold and a case with a
  time axis.

**Workflows:**

- A definition's sizes and axes with `t`: from each block and from several; `2D+t: {y, x}` gives single
  frames and no t among the axes.
- The same record before and after it is bound again: bound to one time point it weighs the positions of
  one frame, whatever frames its record says; bound as a series of 450 files it weighs those of 450 frames,
  the files counted once.
- A round pinned to a harness of staging version 3 whose dataset is bound again between its plan and its
  stage: `read_binding` refuses it with the reason, and no stage job starts.
- Two buffers that hold one artifact, and a second build of it that keeps other crops: after one of them
  registers it, both hold the new candidates, neither holds a frozen row of the old ones, and a draw from
  either reads staged chunks.
- A candidate of several frames, as the harness writes it, is accepted by the registration; one with a
  centre per axis of `starts` is refused.
- `plan.fit` along t: a series long enough is in; one shorter than the crop, and one bound to a time point,
  are out with their reasons; a record without time is in under any block of its own dimensionality.
- A round pinned to a harness of staging version 3: a record whose row has a t is out with the reason, and
  no row's rule has a size along t.
- `plan_rule` writes the size along t; the levels key names it; the digest of every recorded rule without t
  is what it was.
- The estimates multiply by the frames. `_split_ranges` equals the harness's over shapes with t (the pinned
  outputs both repositories hold).
- buffer-api refuses a volume whose candidate reads a frame outside its split's range.
- The designer writes `t` into the blocks that have time, and its text at `t patch` 1 is today's.

## 8. Rollout

1. **The harness**, on a branch of the snippets repository that starts from the sharded staging branch, so
   that staging version 4 holds the shards and time together.
2. **This repository**, on a branch of its own.
3. **Onto the development installation in one stop of the workers**, as step 1 of the crops spec went: stop,
   pull the harness, merge, start. A worker admits a round, so the code of today admits none on the new
   harness. Every record is staged again by the next round of a buffer that holds it, once for the shards and
   time together.
4. **The packages:** `mia-harness` and `mia-buffers` released before a trainer reads a version 4 volume.
5. **Live check.** One `2D+t` and one `3D+t` dataset of the 14 prepared ones are restarted and prepared
   again; one of them a format with no reader for a series yet, so that the developer agent writes one. Then
   a definition `3D+t: {z: 32, y: 256, x: 256}` with `3D` beside it, and one with `t: 8`. Written down:
   - the new bindings present one array with t, and their rounds saved 2D crops from several frames;
   - the series is cut along t, and train, val and test each draw from it;
   - `check-stage` passes, a peek draws, and the files of a staged series beside its planned chunks;
   - a `BufferDataset` yields `img (2, C, 32, 256, 256)` from the first definition for `dims=["3D+t"]`, with
     frames other than the first among the samples, and `img (2, C, 8, 32, 256, 256)` from the second;
   - the 12 series that were not restarted serve their one time point under the first definition and are
     out of the plan under the second, with the reason;
   - the bytes the stage job transferred beside the bytes it staged, for a series whose frames are files, and
     the files it fetched beside its crops divided by the footprints of a frame;
   - the same for a stack stored a file per plane under a plane block, beside what its last stage fetched;
   - Neuroglancer opens a staged series and steps through its frames, shows each box at its frames only,
     and goes to a box's frame from the layer's list.
6. It reaches prod as every harness change does, before a release of this repository that needs it.

## 9. Decisions

Carried from the crops spec (the user's, 2026-12-12) and not reopened: a patch block is the size of its
dimensionality's crops; a record without an axis is one voxel along it; levels never scale time; one cut of a
volume along the axis with the most room; a consumer names the dimensionalities it draws.

The user's, from the discussion of this draft (2026-12-15): crops are gathered where a read costs a file;
how many files are read follows a density and never a fixed count; a stack stored a file per plane has the
rule a series has, because the rule is about files and not about dimensions. A unit is filled to a density
of 1, and the rule holds by what a read costs (the array's `access`), so it also holds for one file whose
pages are compressed whole. Crop boxes have a position in time, so that a viewer shows a box at its frames
and can go to them.

The user's (2026-12-15, "the defaults are fine"), each with what it was chosen over:

1. **What is built:** crops of one frame from any frame of a series and crops of several frames, in one
   build. Not single frames first.
2. **How a reader presents time:** one array with a t axis, read one frame at a time. The harness asks no
   reader for a range of frames.
3. **A shard along time:** 64 frames in an array with no z, one frame in an array with z. Not 8 frames by 64
   planes with an index of 128 KB.
4. **The staging version:** 4, put out together with version 3's shards, so each record is staged again
   once. Not a second file that names the axes a harness reads.
5. **The time between frames:** not carried. A voxel along t is a frame, on disk and in `pixel_size`.
6. **The series that are prepared:** the rollout restarts none by itself. A person restarts each from its
   page, or names them in a preparation request that restarts its datasets, which a request does today
   (`PrepPins.again`).

## 10. Costs

What the design costs, as far as it is known:

- **Fewer frames and planes.** Under §5.4 a series stored a file per frame gives its crops from few frames,
  and the crops of one frame overlap. A series whose content changes over time is covered less evenly than
  one read by range.
- **A unit without content costs its transfer.** A filter learns that a frame holds no annotation after the
  frame was fetched.
- **Frames read one at a time.** A source whose chunks span several frames is fetched and decoded once per
  frame of a crop, unless its reader keeps what it decoded.
- **A series outweighs a volume.** Under a block of one frame a series of 450 frames weighs 450 times its
  one time point, and its frames are near copies. A definition balances that with `weighting.over`; the
  default does not.
- **Splits cut along time share a scene.** Validation frames show the field of view the training frames
  show, later.
- **Nothing checks that a reader's t is time.** The crops a round saves and the crop judge stay 2D, so a
  reader that presents planes as frames passes, as two bindings of today do the reverse.
- **The shards wait for time** (decision 4): what is built and checked of them reaches no installation before
  time is built.
- **Every prepared series takes a round, and most a new reader**, each a job of the developer agent.
- **Every buffer loses its frozen evaluation lists** when its volumes are staged again, as with any change
  of the staging version.
- **The code that names t has not run with it.** A review against the code found four places that do not
  take it (§2), after the first draft had counted on the tests finding little. There may be more.
- **A buffer may lose its frozen evaluation lists when another buffer registers a second build** of an
  artifact they share (§5.4).
