# MIA: a crop starts on the grid of its footprint, and crops are gathered where a read costs a file — Spec

**Status:** draft v0.1 · 2026-12-15 · not approved, nothing built. Asked for by the user (2026-12-15): everything
that changes what a stage writes for a record that is prepared today goes into one staging version, so that every
record is staged again once, and this spec is that version's second item beside
[sharded staging](2026-12-15-sharded-staging.md). It holds the two rules about where crops fall. The first is new:
a crop starts on the grid of its footprint, so that it touches one chunk per plane. The second was §5.4 of the
[crops along time](2026-12-15-crops-along-time.md) draft and is written here without time: where a read brings in
a whole plane, crops are drawn from that plane until it is used. Its decisions are the user's, from the discussion
of that draft. The claim of §5.1 was run on the harness's own planner (§2). What is marked *call* is the author's
and waits for approval (§9); §10 says what the design costs.

## 1. Intent

A crop is placed at random along every axis, each crop by itself. That costs twice.

A staged chunk is one plane of 256 × 256 pixels, and a crop placed at random lies across four of them on every
plane. The stage job reads whole chunks from the source and writes them whole, so it reads and stages about four
times the voxels its crops hold.

And where the source is a file per plane, a read of any box transfers that plane's file. Crops placed one by one
lie on about as many planes as there are crops, so 64 crops transfer about 64 files where 4 would hold them.

After this spec a crop starts, along y and x, on a multiple of its footprint, so it lies in one chunk per plane at
every level and a stage reads and writes the crops' own voxels. And the crops of an array whose reads cost a plane
are drawn plane by plane, each plane used before the next is opened. The rule, the plan digest, the weights, the
cut into splits and every check stay as they are.

## 2. Today

- **Every crop is placed by itself.** For each split the stage job draws a start along every axis, uniformly
  among the starts that keep the crop's footprint inside the volume and inside the split's range, a multiple of
  the coarsest factor apart along an axis a level scales (`plan.select_samples`). The footprint is the raw voxels
  the coarsest level covers (`plan.footprint`): the patch times the coarsest factor along y and x. A position
  drawn again is not listed twice.
- **A chunk is one plane of patch × patch**, on a grid that starts at the first crop of the level
  (`plan.stage_plan`). A crop whose start is not a multiple of the patch from there touches two chunks along y
  and two along x.
- **Chunks are read and written whole.** What writing a kept crop reads is its chunks (`_ahead`,
  `chunk_blocks`), and the plan's estimates count "up to 4 chunks per plane of a crop per level"
  (`plan._planned`).
- **Measured on the harness's planner** (`level_start`, `stage_plan`), 40 crops in a volume of 40 × 30
  footprints, the chunks planned over one chunk per plane of each crop:

  | levels | plane crops, as today | crops 32 planes deep, as today | either, on the grid of the footprint |
  | --- | ---: | ---: | ---: |
  | 1 | 3.8 | 3.6 | 1.0 |
  | 1, 2 | 3.8 | 3.7 | 1.0 |
  | 1, 2, 4 | 3.9 | 3.8 | 1.0 |
  | 1, 2, 4, 8 | 3.7 | 3.7 | 1.0 |

- **The first buffer of 256³ crops**, planned over the prepared datasets of the development installation on
  2026-12-15 (one level, 20,000 train crops and 500 each for val and test): 198 datasets, 20,689 crops. Their
  raw arrays, at one byte a voxel, are 1.4 TB as crops are placed today and 0.35 TB on the grid. That is what
  the buffer takes on disk: in the one volume of 256-plane crops staged there, five label arrays take 1.8 MB
  beside the raw's 849 MB (zstd, 420 to 2,400 times smaller than their voxels), and the raw is 1.4 times
  smaller than its voxels.
- **The weight already counts the grid.** A dataset's positions are the footprints it holds side by side
  (`plan.positions`), and the room a volume gives a split is counted the same way (`room_per_split`). Of the 198
  datasets one is asked for more crops than it holds footprints (3 of 2).
- **An array says what a read costs** (`access`: `chunk`, `plane`, `file`; snippets SPEC §2), reported by the
  opened array. Of a `plane` array the harness asks the box its crops cover on each plane, and the reader still
  takes the plane's file. The placement does not read `access`: 64 plane crops of a stack of 100 planes stored a
  file per plane lie on about 47 planes.
- **About 165 of 360 readers say `plane` where their format could serve a box** (the review of
  `2026-12-15-read-cost.md` §2, from reading their code).
- **The staging version is 3 on the development installation** (shards), and 2 on the production installation.

## 3. Goals, non-goals, anti-goals

**Goals**

1. A crop touches one chunk per plane at every level: a stage reads from the source and writes to the shared
   file system the voxels its crops hold.
2. Where a read costs a plane, the crops of the array are drawn from one plane until it is used. The rule is
   read from `access` and names no dimension.
3. Where the crops fall follows from the seed, the record, the volume, the rule, and the array's shape and
   `access`: two jobs of one binding place them alike.
4. A larger count extends a smaller count's crops, and the splits of a volume read the same planes.
5. The rule and its digest, the weights, the cut of a volume, the checks of a staged and of a registered
   volume, and the tensor are unchanged.
6. It is in one staging version with the shards, so a record is staged again once.

**Non-goals**

- The time axis, and the `access` value `frame`: the crops along time spec, which reads this rule along t.
- The plan's estimate of what a stage transfers from an array of `plane` access. A prepared row does not hold
  `access`; the estimate counts chunks.
- Fewer rejected draws where labels are sparse.
- A reader that says `plane` where it could serve a box: that is the reader's, and the read cost spec's.
- Chunks of another size.

**Anti-goals**

- No fixed number of planes or files per dataset: the number follows how much a plane holds (the user's).
- No rule by dimensionality: a stack stored a file per plane and a movie stored a file per frame are one case
  (the user's).
- No chunk written in part. A chunk is written once and whole, and a chunk that was planned holds data.
- No format or host knowledge in the harness.

## 4. Approaches

| Question | Approach | Why not, or why |
| --- | --- | --- |
| The four chunks | As today | Four times the reads and the staged bytes of every crop, at every level. |
| | Write only the crop's box into its chunks | Keeps the random start. A chunk that two crops share is then put together from parts of both, the reads ahead of a draw and the writer's reads have to agree on boxes, a planned chunk holds fill that no check tells from data, and four chunks per plane are still indexed and decoded. |
| | Smaller chunks | At 64 × 64 a crop still reads 1.6 times its voxels, in 16 times the chunks. |
| | **A crop starts on the grid of its footprint** | Chosen (*call*). The draw changes and nothing else: the writer, the reader and the checks are as they are. Its cost: a crop no longer starts anywhere along y and x (§10). |
| Where a read costs a plane | Every crop by itself | About a file per crop. |
| | A fixed number of planes | Refused by the user: too many where a plane holds 64 crops, too few where it holds one. |
| | **A plane is drawn from until it gave as many crops as it holds footprints** | Chosen, the user's. |

## 5. Design

### 5.1 The grid

- **Along y and x a crop's coarsest level starts on the grid of its footprint**: at the volume's offset plus a
  whole number of footprints. The starts that exist are then the footprints the volume holds side by side
  inside the split's range, which is what the weight counts.
- **So every level of every crop lies in one chunk per plane.** A finer level is placed in the middle of the
  footprint (`level_start`), so at each level the starts of all crops of a volume differ by multiples of the
  patch, and the level's chunk grid starts at the first of them (`stage_plan`, unchanged).
- **The grid's offset is drawn once per volume and axis** from the seed, the record and the volume: a multiple
  of the coarsest factor, within what the axis has left over after its whole footprints. A volume 300 pixels
  wide under a footprint of 256 then gives its one crop from anywhere in it, the same place for every crop of
  that volume and another place in the next volume. Along the axis a volume is cut along there is no offset
  where the volume has several ranges: its ranges are whole footprints from the volume's start
  (`split_ranges`, unchanged). *Call.*
- **The other axes are drawn as today.** A chunk is one plane deep, so a start along z costs nothing extra: a
  plane crop's plane and a deep crop's start along z are drawn from every start there is.
- **A split's draws end when every position was drawn**, with the crops kept (`ended: positions` in its
  selection). The crops of one volume that share their planes do not overlap, and a split holds at most as
  many crops as its range holds positions; registration scales a short volume's weight by staged over wanted,
  as it does today.

### 5.2 What a read costs

- **An array says the unit a read brings in:**

  | `access` | a read of any box costs | who says so |
  | --- | --- | --- |
  | `chunk` | about the box | a chunked store, a file read by range |
  | `plane` | the plane the box lies in | a file per plane, a page that is compressed whole |
  | `file` | the array | one file, taken whole |

- **`access` says what the source is, and is the same in every job** (snippets SPEC §2 gains the sentence): a
  reader takes a file whole because the file cannot be read in part, never because the cache holds it. The
  placement reads `access`, so two jobs of one binding place their crops alike only if it holds.
- **A unit** is one plane of an array of `plane` access. A crop deeper than a plane lies on a run of planes, as
  many as its footprint along z, and the run is one unit.
- **An array of `chunk` or `file` access has no units**: a read costs what it asks for, or there is one unit
  and nothing to choose. Its crops are drawn each by itself, as §5.1 says.

### 5.3 The draws on an array of `plane` access

- **A unit is drawn from until every position of it was drawn.** A start along z is drawn and kept, and the
  positions of the grid on that unit, inside the split's range, are drawn in a random order, each once. Then
  the next start is drawn. Without a filter a unit gives as many crops as it holds footprints side by side.
- **Under a filter a unit is left when each of its positions was tested.** A position the filter rejects is
  not drawn again, and no count of rejected draws decides when a unit is given up.
- **A volume's starts along z come in one order**, drawn from the seed, the record and the volume, and neither
  from the split nor from the count. A split takes the starts of that order that lie in its range, and of
  each unit the positions that lie in its range. So the splits of a volume cut along y or x read the same
  planes, and a larger count reads the planes of a smaller one and then more: what one round left in the raw
  cache serves the next.
- **A volume's draws end** at the count, at 2,000 rejected draws in a row, at the job's byte cap, as today, and
  when no start is left.
- **`stage.json` says** the `access` the placement used and how many units each split drew from.

  | array of `plane` access | crop | a unit holds | 64 crops read |
  | --- | --- | --- | --- |
  | a stack, a file per plane of 2,048 × 2,048 | one plane, one level | 64 | 1 plane, where a plane per crop reads about 47 of 100 |
  | the same stack | one plane, levels 1 and 2 | 16 | 4 planes |
  | the same stack | 32 planes, levels 1 and 2 | 16 in a run of 64 planes | 4 runs |
  | a stack, a file per plane of 512 × 512 | one plane, levels 1 and 2 | 1 | 64 planes, each used whole |

### 5.4 The estimates and the staging version

- **The plan counts one chunk per plane of a crop per level** for its staged bytes and for what the stage
  reads (`plan._planned`), where it counts four today. A round pinned to a harness of a staging version
  before this one keeps the four (`jobspec`, beside `plane_round`), and so does its plan.
- **The staging version is 4.** The same rule over the same arrays now gives other crops, and version 3 names
  the shards the development installation has staged. The plan digest is the rule's and does not change, so
  a volume is staged again by its artifact id's staging version alone. The production installation goes from
  2 to 4.

## 6. What changes and what does not

| where | changes | stays |
| --- | --- | --- |
| harness `plan.py` | `select_samples`: the starts along y and x, the offset, the units and their order, `ended: positions` | `split_ranges`, `footprint`, `level_start`, `stage_plan`, `share_out` |
| harness `stage.py` | the array's `access` is given to the draws and written to `stage.json` | the filters, the reads ahead of a draw, the byte cap, the writer, the geometry check |
| harness `STAGE_VERSION` and its guard | 4, with the new digest; a case of `plane` access | |
| snippets `SPEC.md` §2 | `access` is a fact of the source, the same in every job | every merged snippet |
| `mia_buffers/plan.py`, `jobspec.py` | the estimates of staged and read bytes, by the pinned staging version | positions, weights, `crops_for`, the rule and its digest |
| `docs/development.md`, `AGENTS.md` | where they say a write reads whole chunks around a crop | |
| buffer-api, the sampler, the client, the page, mia-data | nothing | the checks of a registered volume: a crop inside its volume and its split's range |

No workflow issues other commands.

## 7. Tests

In the harness, each named after what it holds:

- Every crop of a volume touches one chunk per plane at each of the levels 1, 2, 4 and 8, for a plane crop
  and a deep one, with an offset and without.
- The crops of a split lie inside its range, and no two of them that share a plane overlap.
- A volume cut along y has no offset along y, and its ranges are those of today.
- A split asked for more crops than its range holds positions ends with `positions` and holds each once.
- An array of `plane` access: 64 crops come from as few planes as hold them; a larger count keeps the smaller
  count's crops; two splits cut along x draw from the same planes; a deep crop's run is filled as one.
- Under a filter that rejects every position of the first unit, that unit is left after one test of each.
- An array of `chunk` access is drawn from every plane, as today.
- The same inputs give the same crops in two runs.
- The guard of the staging version: 4, with the new digest.

In this repository: the estimate of a round pinned to version 4 and of one pinned to version 3, for a plane
rule and a deep one; the pinned outputs of `split_ranges` are unchanged.

## 8. Rollout

1. **The harness**, on a branch of the snippets `dev`, which holds the shards.
2. **This repository**, on a branch of its own: the estimates.
3. **Onto the development installation:** the harness pulled, the branch merged, `mia restart`. Every volume
   there is staged again by the next round of a buffer that holds it.
4. **Live check on the development installation**, written down:
   - the record of 256-plane crops the sharded staging check staged: the chunks its plan names beside one per
     plane of its crops, and the bytes its job transferred and its time beside those under version 3;
   - a stack read by a reader of `plane` access, under a plane block: the files it fetched beside its crops
     divided by the footprints of a plane, and beside what its last stage fetched;
   - a definition of 2D and 3D records: `check-stage` passes, the splits draw, and the page's Next crop
     draws;
   - Neuroglancer shows the crop boxes on the grid.
5. **The packages and the production installation:** one harness release holds the shards and this spec, so
   a record of the production installation is staged again once.

## 9. Decisions

**The user's (2026-12-15):**

- Crops are gathered where a read costs a file; how many files are read follows a density and never a fixed
  count; the rule is about files and not about dimensions. A unit is filled to a density of 1, and the rule
  holds by what a read costs (the array's `access`).
- Whatever changes what a stage writes for a record prepared today goes into one staging version with the
  shards.

**For the user (defaults in bold):**

1. **A crop starts on the grid of its footprint along y and x** / only the crop's box is written into its
   chunks, which keeps the random start and changes the writer, the reads ahead of a draw and what a planned
   chunk holds.
2. **The grid's offset is drawn once per volume** / the grid starts at the volume's start, so the strip past
   the last whole footprint is never drawn from, in any volume.
3. **Under a filter a unit is left when each of its positions was tested** / after a run of rejected draws, as
   the crops along time draft had it before the grid made a unit's positions countable.
4. **A split that has drawn every position ends short, and its weight is scaled as a short volume's is today**
   / positions are drawn again, so a small dataset holds the same crop several times.

## 10. Costs

- **A crop no longer starts anywhere along y and x.** The crops of a volume are tiles of its grid: a dataset
  gives at most as many different views of a plane as the plane holds footprints, and a small dataset cannot
  be given more crops than that by shifting them.
- **What the offset leaves out stays out.** In one volume the strip beside the grid is never drawn from; over
  the volumes of a dataset it lies elsewhere each time.
- **Fewer planes.** Of an array of `plane` access the crops come from few planes: 64 plane crops of a stack
  of 2,048 × 2,048 at one level come from one plane, and the crops of one plane lie side by side. A stack
  whose content changes along z is covered less evenly than one read by range.
- **A reader's wrong `plane` costs coverage.** About 165 readers say `plane` where their format could serve a
  box. Their crops are gathered although a box would have cost little.
- **A unit without content costs its transfer.** A filter learns that a plane holds no annotation after the
  plane was fetched.
- **Every volume is staged again, and every buffer loses its frozen evaluation lists**, as with any change of
  the staging version. That is the cost this spec shares with the shards by being in their version.
- **The plan's estimate knows nothing of `access`.** For a stack stored a file per plane it counts chunks
  where the job transfers planes.
