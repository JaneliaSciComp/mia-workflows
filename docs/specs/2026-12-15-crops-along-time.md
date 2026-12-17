# MIA: crops along time — Spec

**Status:** v0.6 · approved by the user on 2026-12-17 ("build the crops along time spec") · built, merged onto `dev`
of this repository and of mia-snippets and live on the development installation since 2026-12-17 (§8, steps 1
to 3); the live check ran the same day (§12); the packages are not released (§8, step 4). What the build added
to the text below is in §11. v0.6 takes no staging version (§5.6, decision 4, the user's of 2026-12-15): a record
without time is staged as it is and a series bound with a time axis is a new binding. Where crops fall is now
the [crop placement](2026-12-15-crop-placement.md) spec's, and §5.4 holds what time adds to it. Asked for by the
user (2026-12-15): the
[crops of every dimensionality](2026-12-08-crop-dimensions.md) spec "is a bit old", and a new spec is to take
into account what has been done since. This spec is the whole of that spec's step 2 (time), written against the
system as it stands, and it replaces the four lines of step 2 there. Everything else in that spec stands: the
model of a crop, the levels, the one cut of a volume, the tensor. It also decides what the
[sharded staging](2026-12-15-sharded-staging.md) spec left to it, a shard's extent along time. What is marked
*call* is the author's, §9 lists what the user decided and §10 what the design costs.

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
- **Staged chunks are kept in shards** (the sharded staging spec, built and checked on the development
  installation, not released): 64 planes by 4 × 4 chunks of one channel a file, written by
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
- What a stage transfers follows what its crops use. Where a read brings in a whole frame, crops are drawn
  together until it is used, by the rule that holds for a plane (§5.4).
- A record without a time axis is staged as it is: its rule, its plan digest, its artifact id, its crops and
  its tensor.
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
| What says that a round's harness reads time | Staging version 4 | The staging version names what a stage writes for a binding and a rule, and for every binding of today that stays. A new value would stage every volume again to say something else. |
| | **The harness names the axes its readers may present** | Chosen. A file beside `api.py`, read by `api.py` and from the round's snapshot, as the staging version is kept beside `stage.py`. |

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
- **The pin says whether a round reads time** (`jobspec`, beside `plane_round`). The harness keeps the axes
  its readers may present in a file beside `api.py`, which `api.AXES` is read from, and a round reads that
  file from its snapshot as it reads the staging version; a snapshot without the file reads c, z, y and x
  (*call*). A round pinned to a harness that reads no time treats every record as it is treated today: a
  record whose row has a t is out of its plan (`the round's harness reads no time axis`), and no rule of it
  has a size along t.
- **The round asks again when it copies the binding.** A plan may wait for its approval while a dataset is
  prepared again, and the round copies the binding that is saved when it stages (`Activities.read_binding`).
  That activity reads the row beside the binding: for a round whose harness reads no time it refuses a row
  with a t, with the same reason, so no such harness is handed a reader of a series. A round whose harness
  reads time stages the new binding under the rule it planned: crops of one frame, from any frame.

### 5.4 Where the crops fall

Where crops fall is the [crop placement](2026-12-15-crop-placement.md) spec's: of an array whose reads cost a
plane, as many units are chosen at random as the crops need, each giving as many crops as it holds footprints,
and the crops are placed at random inside them. That rule names no dimension. Along time it reads as follows.

- **A frame is a unit as a plane is.** `access` has the value `frame` (§5.1), beside the three of today:

  | `access` | a read of any box costs | who says so |
  | --- | --- | --- |
  | `plane` | the plane the box lies in | a file per plane, a file per frame of a movie, a page that is compressed whole |
  | `frame` | the frame the box lies in | a volume file per time point, taken whole |

- **A unit is one index along some axes: t and z for a plane, t for a frame.** Along those a start is drawn
  and kept, in the volume's one order of starts, and the crops of that unit are placed at random along the
  other axes. A crop of several frames, or one deeper than a unit, lies on a run of units, and the run is
  filled as one.
- **An array of `chunk` or `file` access is drawn from every frame**, each crop by itself, as it is drawn from
  every plane.

  | array | crop, at levels 1 and 2 | a unit holds | 64 crops read |
  | --- | --- | --- | --- |
  | a movie, a file per frame of 2,048 × 2,048 | one frame of 256 × 256 | 16 | 4 frames, where a frame per crop reads about 60 |
  | a series, a volume file of 100 × 2,048 × 2,048 per time point | 32 planes | 16 | 4 files |
  | a movie, a file per frame of 512 × 512 | one frame | 1 | 64 frames, each used whole |

- **Under a filter a frame is given up as a plane is**, after the run of rejected draws that spec names, and
  the volume's draws end as it says.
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
- **No staging version changes.** For a record without time the stage job writes what it writes without
  this spec, and a series presented with a time axis is a new binding, whose hash names new artifacts by
  itself. The guard test keeps its value and its digest, and a case with a time axis is pinned beside it.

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
| where its crops fall | as the crop placement spec says | the same | the same, a frame being a unit as a plane is (§5.4) |
| under a block that names `t` | as today | out of the plan, with the reason | in, where the series is long enough |
| staged volumes | unchanged | unchanged | staged from the source, the series as one volume |
| tensor | as today | as today | a t axis where the buffer has one |

| where | changes | stays |
| --- | --- | --- |
| harness `api.py`, snippets `SPEC.md` §2 | axes from `tczyx`; a region names one frame; the access `frame` | every merged snippet |
| harness `run.py`, `verify.py`, `describe.py` | a frame beside the plane in a saved crop | the 2D pictures, the judge's input |
| harness `pyramid.py`, `shard.py` | a t axis in the staged arrays and the reader; the shard's rule of §5.6; the writer reads by frame | the layout of an array without t |
| harness `stage.py`, `boxes.py`, `png.py` | frames in the filters' reads; a box's extent along t; the middle frame of a picture | the plan, the checks |
| harness `plan.py` | units along t in the draws (§5.4); no scaling of a level's box along t | the cut, the footprint, the levels, the draws of an array without t |
| harness `tensorize.py`, `tensor_api.py`, `muvit-nd` | the frames and the depth of a sample's check by axis name; a centre of space | the tensor's keys |
| harness `STAGE_VERSION` and its guard | a case with time, pinned beside the version's digest | the version and its digest |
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
- Where crops fall: the crops of a `frame`-access series lie on as many frames as the count divided by the
  footprints of a frame, rounded up, and the frames of a movie read a file per frame are filled as the planes
  of a stack are; a crop of eight frames of such a movie lies on runs of frames. The samples of an array
  without t are the ones the crop placement spec's tests pin.
- A larger count reads the frames of a smaller one and then more; two splits cut along y read the same
  frames.
- A sample of several frames has a start along t at every level, the same one, and a `centre_nm` of space
  alone.
- Under `labelled`, a frame without annotation is left and the next one gives the crops.
- The reader was asked for no unit that holds no kept crop, a filter's tests aside (counted in the reads).
- A crop of eight frames that ends at the last frame of a series, at levels 1 and 2: it stages, passes
  `check-stage`, and reads back the same eight frames at both levels.
- `tensorize`, called as the client calls it, on a sample of 8 frames by 32 planes: it passes its check with
  the described shapes; with the frames and the depth exchanged it fails.
- `muvit-nd` on the axes t, z, y, x: a crop of several frames gives the described shapes, with its first and
  last frame in `bbox`; a 3D crop of one frame is one voxel along t with its frame in the sample's metadata;
  a record without time has `bbox` 0 to 0 and `pixel_size` 0 there. On the axes z, y, x and y, x it gives what it gives today, value for value.
- The guard of the staging version keeps its value and its digest, and a case with a time axis is pinned
  beside it.

**Workflows:**

- A definition's sizes and axes with `t`: from each block and from several; `2D+t: {y, x}` gives single
  frames and no t among the axes.
- The same record before and after it is bound again: bound to one time point it weighs the positions of
  one frame, whatever frames its record says; bound as a series of 450 files it weighs those of 450 frames,
  the files counted once.
- A round pinned to a harness that reads no time, whose dataset is bound again between its plan and its
  stage: `read_binding` refuses it with the reason, and no stage job starts.
- Two buffers that hold one artifact, and a second build of it that keeps other crops: after one of them
  registers it, both hold the new candidates, neither holds a frozen row of the old ones, and a draw from
  either reads staged chunks.
- A candidate of several frames, as the harness writes it, is accepted by the registration; one with a
  centre per axis of `starts` is refused.
- `plan.fit` along t: a series long enough is in; one shorter than the crop, and one bound to a time point,
  are out with their reasons; a record without time is in under any block of its own dimensionality.
- A round pinned to a harness that reads no time: a record whose row has a t is out with the reason, and
  no row's rule has a size along t.
- `plan_rule` writes the size along t; the levels key names it; the digest of every recorded rule without t
  is what it was.
- The estimates multiply by the frames. `_split_ranges` equals the harness's over shapes with t (the pinned
  outputs both repositories hold).
- buffer-api refuses a volume whose candidate reads a frame outside its split's range.
- The designer writes `t` into the blocks that have time, and its text at `t patch` 1 is today's.

## 8. Rollout

1. **The harness**, on a branch of the snippets `dev`, after the staging version that holds the shards and
   the placement of crops.
2. **This repository**, on a branch of its own.
3. **Onto the development installation in one stop of the workers**, as step 1 of the crops spec went: stop,
   pull the harness, merge, start. A worker admits a round, so the code of today admits none on the new
   harness. No volume is staged again for it: a series is staged from its source once it is prepared again.
4. **The packages:** `mia-harness` and `mia-buffers` released before a trainer reads a volume with a time
   axis.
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
   - Neuroglancer opens a staged series and steps through its frames, shows each box at its frames only,
     and goes to a box's frame from the layer's list.
6. It reaches prod as every harness change does, before a release of this repository that needs it.

## 9. Decisions

Carried from the crops spec (the user's, 2026-12-12) and not reopened: a patch block is the size of its
dimensionality's crops; a record without an axis is one voxel along it; levels never scale time; one cut of a
volume along the axis with the most room; a consumer names the dimensionalities it draws.

The user's, from the discussion of this draft (2026-12-15): crops are gathered where a read costs a file, to
a density and never a fixed count, by a rule about files and not about dimensions. Those are recorded with the
rule, in the crop placement spec. Crop boxes have a position in time, so that a viewer shows a box at its
frames and can go to them.

The user's (2026-12-15, "the defaults are fine"), each with what it was chosen over:

1. **What is built:** crops of one frame from any frame of a series and crops of several frames, in one
   build. Not single frames first.
2. **How a reader presents time:** one array with a t axis, read one frame at a time. The harness asks no
   reader for a range of frames.
3. **A shard along time:** 64 frames in an array with no z, one frame in an array with z. Not 8 frames by 64
   planes with an index of 128 KB.
4. **What says that a harness reads time:** the axes it names, in a file a round reads from its snapshot. No
   staging version changes: a record without time is staged as it is, and a series bound with a time axis is
   a new binding. Not staging version 4.
5. **The time between frames:** not carried. A voxel along t is a frame, on disk and in `pixel_size`.
6. **The series that are prepared:** the rollout restarts none by itself. A person restarts each from its
   page, or names them in a preparation request that restarts its datasets, which a request does today
   (`PrepPins.again`).

## 10. Costs

What the design costs, as far as it is known:

- **Fewer frames.** Under §5.4 a series stored a file per frame gives its crops from few frames, and the
  crops of one frame overlap. A series whose content changes over time is covered less evenly than one read
  by range.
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
- **Every prepared series takes a round, and most a new reader**, each a job of the developer agent.
- **The code that names t has not run with it.** A review against the code found four places that do not
  take it (§2), after the first draft had counted on the tests finding little. There may be more.
- **A buffer may lose its frozen evaluation lists when another buffer registers a second build** of an
  artifact they share (§5.4).

## 11. What the build settled

Built 2026-12-17. Where the text above left a name or a case open, the build chose:

- **The rule key for frames is `gather_frames`**, beside `gather` (`PlanRule.gather_frames` in the harness,
  `plan.gathered_frames` here): the arrays whose reads cost a frame and that hold several. `gather` keeps its
  meaning, with a frame of an array read by the plane a unit as its planes are, so no rule of today changes its
  digest.
- **The pin's field is `BufferPins.axes`**, the text of the harness's `AXES` file; a pin without it reads no
  time.
- **A prepared row keeps the access word `frame`** (`mia_data.publish.ACCESS`): a row keeps one word per array
  or none, so a crop job that reported `frame` would have left the row without any.
- **A dataset that is not prepared is not asked for frames** (`plan.fit`, `frames`): no binding says which it
  serves, so under a block that names `t` it is out as `not prepared`, never as too short. A prepared row
  without shapes serves one frame, as §5.2 says.
- **A record's weight among its volumes counts frames by planes** (`register._planes`, and `planes` of a volume
  that kept nothing in the harness's report).
- **The designer shows `t patch` as soon as a dimensionality with time is chosen**, before the plan answers.
- **`muvit-nd` is unchanged**: a merged tensorizer is never edited, and it gives `T` as §5.7 says. Its README
  still says it takes no time axis; a tensorizer that supersedes it would say otherwise.

## 12. The live check

Run on 2026-12-17, on the development installation (§8, step 5). **The crops were 128 wide, not 256**
(`y: 128, x: 128`, `levels: [1, 2]`): of the prepared series only one holds a footprint of 64 × 512 × 512, and
it is one archive of 24 GB. The pool of both definitions: the two restarted series, one 3D dataset
(`czcdp-10345-celegans-embryo-centrosomes-cryoet`) and one `2D+t` dataset that was not restarted
(`s-biad2196-neutrophil-tracking-brightfield`), 32 / 4 / 4 crops.

- **The restarts.** `figshare-25766259-division-detection-tracking-confocal` (`2D+t`) and
  `idr0051-zebrafish-tailbud-lightsheet-tracking` (`3D+t`) got a Restart with no note. Each round's debugger
  said by itself what was wrong with the earlier binding (the frames of a video presented as z planes; one
  time point of each series), no snippet read either format as a series, and the developer agent wrote one
  for each (`tiff-zip-frame-files-krokicki-592`, `tiff-timepoint-volumes-tgmm-points-krokicki-593`). Both
  were prepared again within 40 minutes.
- **The new bindings present one array with t.** The first: three arrays `tcyx (19, 4, 512, 512)`, read by
  the plane. The second: five arrays `tzyx` of 31, 147, 24, 12 and 79 frames, read by the frame. Their rounds
  saved 16 plane crops each, from frames 0, 2, 6, 7, 9, 11, 15 and 16 of the first and from five frames of
  three arrays of the second.
- **The series is cut along t.** Every staged volume of both series is cut along t under the first
  definition, and every sample lies in its split's range: the array of 147 frames has val in frames 0 to 15,
  test in 15 to 30 and train from 30 on, with samples at frames 11, 29, 45 and 112. Each dataset draws train,
  val and test. Under `t: 8` the 3D+t series does the same (crops at frames 1 to 8, 16 to 23, 37 to 44 and
  117 to 124 of that array). **The 2D+t series does not**: a video of 19 frames and 512 × 512 holds two
  footprints along every axis, so each video went whole to one split, all three to train, and the dataset
  has no val and no test crop there. The plan had said 4 / 1 / 1.
- **`check-stage` passes** for every artifact, with no sample missing from the coverage and no mismatch in the
  geometry check, and a peek draws
  crops of every dataset from both buffers. The files of a staged series are its shards: 29 files for the
  3 458 chunks the 20 crops of the 3D+t series cover, 224 files for 26 328 chunks under `t: 8`, 24 files for
  the 2D+t series under either.
- **The trainer.** A `BufferDataset` on the first buffer yields `img (2, 1, 32, 128, 128)` for
  `dims=["3D+t"]`, from frames 29, 45 and 112 for train, 11 for val and 29 for test, the same for
  `dims=["3D"]`, and `img (2, 1, 1, 128, 128)` for `dims=["2D+t"]`. On the second it yields
  `img (2, 1, 8, 32, 128, 128)` for `dims=["3D+t"]`, `img (2, 1, 8, 1, 128, 128)` for `dims=["2D+t"]` and
  `img (2, 1, 1, 32, 128, 128)` for `dims=["3D"]`; a crop has the same start along t at both levels, and its
  `pixel_size` along t is 1 at both. It was run from the checkouts: the packages are not released.
- **The 12 series that were not restarted.** In a plan over every record with time, 7 are in the pool under
  the first definition and serve the one time point they are bound to; the other 5 are out for their extent
  in space. Under `t: 8` all 12 are out with `footprint t 8 exceeds 1`. The one in the pool here staged and
  served planes that name no frame, and its row in the second round's plan gives that reason.
- **Transferred beside staged, where a frame is a file** (the 3D+t series). First definition: 20 crops from
  7 frames, 508 MB transferred, 6.3 MB staged on disk. A frame of the long array holds 7 footprints and one
  of the short arrays 3, so the crops of the three staged arrays need 5 frames at least; the stage fetched
  one frame for each split of each array, and two for the 13 train crops of the long one. Under `t: 8`: 20
  crops from 6 runs of 8 frames, 2.2 GB transferred, 48 MB on disk. The 2D+t series, read by range from one
  archive: 4.8 MB for 10 plane crops, 14.2 MB for 4 crops of 8 frames.
- **The crop boxes hold their frames; no viewer was opened.** Each layer has the dimension t, and each box
  reaches from half a frame before its crop's first frame to half a frame after its last, read from the
  layers' files of four volumes. Neuroglancer stepping through the frames, and going to a box's frame from
  the layer's list, was not looked at.
- **Two rounds on the same records.** The second buffer was started beside the first: two of its datasets
  found their record's raw cache held by the first buffer's jobs, the round came to the staged gate with one
  of three datasets, and staged the other two by itself once the locks were free: all three were servable
  thirteen minutes after the gate.
