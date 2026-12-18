# MIA: a stage reads its crops' own voxels, and crops are gathered where a read costs a file — Spec

**Status:** v0.5 · approved 2026-12-15 (v0.4) · built 2026-12-15 on the branches `crop-placement` of both
repositories · on the development installation since 2026-12-16, where the live check of §8 passed.
v0.5 corrects three things the build found: a stack of
512 × 512 planes holds four footprints
at one level, not at two (§5.3, §7); the crop job's report says each raw's access beside its shapes, since
the verification compares the shapes whole (§5.2); and the coverage check of `check-stage` no longer compares
the reader's place for a sample with the planned starts, which the reader now takes (§5.1). v0.4 takes in a review of
four findings, each of which held against the code: the reader places a sample by its descriptor's starts
(§5.1); an array read by whole planes keeps its one read per plane, at the draw as at the write (§5.1); the
placement reads the access a dataset was prepared with, since a reader may report another from one job to the
next (§5.2); and units are gone through again when crops are still owed (§5.3). Asked for by the user
(2026-12-15): everything that changes what a stage writes for a record that is prepared today goes into one
staging version, so that every record is staged again once, and this spec is that version's second item beside
[sharded staging](2026-12-15-sharded-staging.md). v0.2 takes out the grid v0.1 placed crops on: crops are placed
at random, which the user ruled on 2026-11-15 and again on this draft. v0.3 says how overlapping crops are
read and written (§5.1). The rule for gathering is the user's as
they put it on 2026-12-15: from the crops a volume owes and the crops a file holds, as many files as are needed
are chosen at random, and the crops are placed at random inside them. It was §5.4 of the
[crops along time](2026-12-15-crops-along-time.md) draft and is written here without time. §9 lists the
decisions and §10 what the design costs.

## 1. Intent

A crop is placed at random along every axis, each crop by itself. The placement stays. Two things it costs today
do not have to be paid.

A staged chunk is one plane of 256 × 256 pixels, and a crop placed at random lies across four of them on every
plane. The stage job reads whole chunks from the source and writes them whole, so it reads and stages about four
times the voxels its crops hold.

And where the source is a file per plane, a read of any box transfers that plane's file. Crops placed one by one
lie on about as many planes as there are crops, so 64 crops transfer about 64 files where 4 would hold them.

After this spec a stage reads from the source the box of each crop and no more, and a chunk holds the parts of it
that crops cover. And of an array whose reads cost a plane, as many planes are chosen at random as the crops need,
and the crops are placed at random inside those. The rule, the plan digest, the weights, the cut into splits and
every check stay as they are.

## 2. Today

- **Every crop is placed by itself, at random.** For each split the stage job draws a start along every axis,
  uniformly among the starts that keep the crop's footprint inside the volume and inside the split's range
  (`plan.select_samples`). The footprint is the raw voxels the coarsest level covers (`plan.footprint`). Crops
  of a split may overlap, and a position drawn again is not listed twice.
- **A chunk is one plane of patch × patch**, on a grid that starts at the first crop of the level
  (`plan.stage_plan`). A crop touches two chunks along y and two along x.
- **Chunks are read and written whole.** The writer asks the source for each chunk's rows and columns
  (`chunk_cut`, `chunk_blocks`), what writing a kept crop reads is read at its draw through the same function
  (`_ahead`), and the plan's estimates count "up to 4 chunks per plane of a crop per level" (`plan._planned`).
- **Measured on the harness's planner** (`level_start`, `stage_plan`), 40 crops in a volume of 40 × 30
  footprints: the chunks planned are 3.6 to 3.9 times one chunk per plane of each crop, at one level and at
  the levels 1, 2, 4 and 8, for plane crops and for crops 32 planes deep.
- **The first buffer of 256³ crops**, planned over the prepared datasets of the development installation on
  2026-12-15 (one level, 20,000 train crops and 500 each for val and test): 198 datasets, 20,689 crops. Their
  raw arrays, at one byte a voxel, are 1.4 TB in whole chunks and 0.35 TB as the crops' own voxels. That is
  what the buffer takes on disk: in the one volume of 256-plane crops staged there, five label arrays take
  1.8 MB beside the raw's 849 MB (zstd, 420 to 2,400 times smaller than their voxels), and the raw is 1.4
  times smaller than its voxels.
- **An array says what a read costs** (`access`: `chunk`, `plane`, `file`; snippets SPEC §2), reported by the
  opened array. Of a `plane` array the harness asks the box its chunks cover on each plane, and the reader
  still takes the plane's file. The placement does not read `access`: 64 plane crops of a stack of 100 planes
  stored a file per plane lie on about 47 planes.
- **About 165 of 360 readers say `plane` where their format could serve a box** (the review of
  `2026-12-15-read-cost.md` §2, from reading their code).
- **The staging version is 3 on the development installation** (shards), and 2 on the production installation.

## 3. Goals, non-goals, anti-goals

**Goals**

1. Crops are placed at random and may overlap, as today.
2. A stage reads from the source, and keeps on the shared file system, the voxels its crops hold.
3. Where a read costs a plane, the planes a volume's crops come from are as many as the crops need, chosen at
   random. The rule names no dimension.
4. Where the crops fall follows from the seed, the record, the volume, the rule and the array's shape: two
   jobs of one artifact place them alike, whatever their caches hold.
5. A larger count extends a smaller count's crops, and the splits of a volume read the same planes.
6. The rule and its digest, the weights, the cut of a volume, the checks of a registered volume and the tensor
   are unchanged, and so are the checks of a staged volume but for one comparison (§5.1).
7. It is in one staging version with the shards, so a record is staged again once.

**Non-goals**

- The time axis, and the `access` value `frame`: the crops along time spec, which reads this rule along t.
- The plan's estimate of what a stage transfers from an array of `plane` access: it counts voxels.
- Fewer rejected draws where labels are sparse.
- A reader that says `plane` where it could serve a box: that is the reader's, and the read cost spec's.
- Chunks of another size.

**Anti-goals**

- No grid for crops (the user's).
- No fixed number of planes or files per dataset: the number follows how much a plane holds (the user's).
- No rule by dimensionality: a stack stored a file per plane and a movie stored a file per frame are one case
  (the user's).
- No chunk written twice. A chunk is written once, with everything its crops cover.
- No format or host knowledge in the harness.

## 4. Approaches

| Question | Approach | Why not, or why |
| --- | --- | --- |
| The four chunks | Whole chunks, as today | Four times the reads and the staged bytes of every crop, at every level. |
| | Crops on a grid | Refused by the user: crops are placed at random. |
| | Smaller chunks | At 64 × 64 a crop still reads 1.6 times its voxels, in 16 times the chunks. |
| | **A chunk holds the parts of it that crops cover** | Chosen. The four chunks of a crop are still written, each with the crop's part of it and fill beside it, which compresses to nothing. Its cost: a planned chunk no longer holds the source everywhere (§10). |
| Where a read costs a plane | Every crop by itself | About a file per crop. |
| | A fixed number of planes | Refused by the user: too many where a plane holds 64 crops, too few where it holds one. |
| | **As many planes as the crops need, each giving as many crops as it holds footprints** | Chosen, the user's. |

## 5. Design

### 5.1 A chunk holds what its crops cover

- **Every crop of a volume is drawn before a chunk of it is written.** The stage draws all crops of a volume,
  testing and fetching each as it is kept, and writes the volume afterwards (`stage`: `_plan_volume`, then
  `_write_volume`). So the plan knows, for each chunk, every crop that touches it.
- **The plan names, for each chunk, the part of it each of its crops covers** (`plan.stage_plan`): the rows
  and columns of the chunk that lie in that crop's box at that level. The parts of one crop, over its four
  chunks, are its box.
- **The writer reads those parts from the source and no more** (`chunk_cut`, which gives a part where it
  gives the whole chunk today), and writes the chunk once: every part's voxels, and the fill value beside
  them.
- **Of an array read by region, the reads at a draw are the crop's own parts** (`_ahead`), whatever other
  crops are kept before or after it, and the writer asks for each part again (`chunk_blocks`, which reads a
  part where it reads a chunk). So the write fetches nothing the draws did not, and a stage that ended its
  draws at the byte cap writes what it kept, as it does today.
- **An array read by whole planes keeps its one read per plane** (`reads_whole_planes`): the box that spans
  every part on the plane, because such a reader pays for the plane with each read. Two crops far apart on a
  plane make that box span what lies between them. So for such an array the reads at a draw stay as they
  are: with each kept crop the box of every plane it touches is read again as it then stands, under the
  byte cap, and the write repeats the last of those reads.
- **Where two crops overlap**, the voxels they share are asked for once per crop and transferred once: the
  second read is served from the job's blocks, which the byte cap does not count. In the chunk they are
  the same voxels, written once.
- **The reader takes a sample's box from the starts its descriptor names** (`Pyramid.locate`), the integers
  the writer placed it by. Today it works the starts out again from `centre_nm`, and where a size is odd the
  two can differ by a voxel: with a patch of 255, the levels 1 and 2, a voxel of 0.7 nm and a coarsest start
  of 134, the writer starts level 1 at 262 and the reader at 261. In 50,000 placements each, a patch of 255
  and a depth of 5 planes differed about 320 times, a patch of 256 and a depth of 32 never. Whole chunks
  hide the difference; a chunk of parts would serve a column of fill.
- **The coverage check of `check-stage` finds chunks that were not staged**, for every planned sample at
  every level. It also compared where the reader found a sample with the starts the plan recorded; the
  reader takes those starts now, so that comparison says nothing and is gone. That a sample reads back equal
  to the source is the geometry check's, as before.
- **Nothing else serves the fill.** buffer-api hands out registered candidates only, and the geometry check
  rereads samples. A chunk that was not planned is still told apart by its shard's index.
- **The intensity sample is drawn from what crops cover** (`intensity_sample`), so that no fill enters a
  volume's percentiles.
- **In a viewer** a crop is shown with fill around it up to the edges of its chunks, where the source's own
  pixels are shown today. The crop boxes mark the crops as they do.

### 5.2 What a read costs

- **An array says the unit a read brings in:**

  | `access` | a read of any box costs | who says so |
  | --- | --- | --- |
  | `chunk` | about the box | a chunked store, a file read by range |
  | `plane` | the plane the box lies in | a file per plane, a page that is compressed whole |
  | `file` | the array | one file, taken whole |

- **A reader may report another access from one job to the next**, and no merged reader can be changed.
  `tiff-zip-member` says `file` for a deflated member it has to fetch, and `plane` when an offline job finds
  the extracted member in the cache (`io.open`). Placed by what the array reports, one artifact could hold
  other crops in a second build with no cap met.
- **So the placement reads the access the dataset was prepared with.** The round that saves a
  binding keeps each raw array's `access` on the prepared row, beside its shapes
  (`mia_data.publish.prepared_row`, from the crop job's report, which says it as `source_access`). The rule
  names the raws to gather: those whose row says `plane` and that hold more than one plane (`plan_rule`).
  The key is written only where there is such a raw and the round is pinned to a harness of this staging
  version (`jobspec`, beside `plane_round`), so every other rule keeps its digest. The stage job places by
  the rule, and `stage.json` says what each opened array reported beside it.
- **A dataset prepared before this is placed as today** until it is prepared again: its row holds no access,
  its rule names no raw, and each of its crops is placed by itself.
- **A unit** is one plane of a raw the rule gathers. A crop deeper than a plane lies on a run of planes, as
  many as its footprint along z, and the run is one unit.
- **Every other array has no units**: a read costs what it asks for, or there is one unit and nothing to
  choose. Its crops are drawn as today, each by itself along every axis.

### 5.3 The draws on a raw the rule gathers

- **A unit holds as many crops as footprints fit side by side in it**, inside the split's range. That is the
  measure the weight counts (`plan.positions`), taken of one unit.
- **As many units are chosen as the crops need, at random.** A split that owes 64 crops, of units that hold
  16, draws from 4 units. The units are taken from the volume's order of starts along z, which is drawn from
  the seed, the record and the volume, and neither from the split nor from the count.
- **Inside a unit the crops are placed at random**, along y and x as today: they may overlap, and a position
  drawn again is not listed twice.
- **A split takes the starts of the order that lie in its range.** So the splits of a volume cut along y or x
  draw from the same planes, and a larger count draws from the planes of a smaller one and then from more:
  what one round left in the raw cache serves the next.
- **Under a filter the number of units is not known ahead.** A unit gives crops until it gave as many as it
  holds, or until it gives none: after a run of rejected draws eight times the footprints it holds.
  Then the next unit of the order is opened. A draw in a unit that is already fetched transfers nothing.
- **When every unit gave its crops and more are owed, the order is gone through again**, each unit
  giving as many more, at other random places. A plane of 300 × 300 holds one footprint of 256 and 2,025
  places for it; owed 64 crops it gives them, as it does today, where a rule that stopped at what a unit
  holds would give one. The density says how many units a count is spread over, never how few crops a volume
  gives.
- **A volume's draws end** as today: at the count, at 2,000 rejected draws in a row, at the job's byte cap.
  Without a filter a split takes as many draws as it owes, a position drawn again being one.
- **A split that kept fewer crops than it owed says so**, with a filter or without: `stage.json` keeps the
  volume's `selection` whenever staged is less than wanted, so registration scales its weight
  (`register.staged_share`) and the record's servable line names the shortfall. Today a rule without a
  filter drops the selection unless its draws ended early.
- **`stage.json` says** the raws the rule gathers and how many units each split drew from.

  | a gathered raw | crop | a unit holds | 64 crops read |
  | --- | --- | --- | --- |
  | a stack, a file per plane of 2,048 × 2,048 | one plane, one level | 64 | 1 plane, where a plane per crop reads about 47 of 100 |
  | the same stack | one plane, levels 1 and 2 | 16 | 4 planes |
  | the same stack | 32 planes, levels 1 and 2 | 16 in a run of 64 planes | 4 runs |
  | a stack, a file per plane of 512 × 512 | one plane, levels 1 and 2 | 1 | 64 planes, a crop each |
  | a stack of 8 such planes | one plane, one level | 4 | the 8 planes, 8 crops each |

### 5.4 The estimates and the staging version

- **The plan counts a crop's own voxels per level** for what the stage reads from the source, where it counts
  four chunks per plane today (`plan._planned`), and the same for what it stages: the harness's
  `planned_bytes` counts in each chunk the voxels its crops cover, and that is what `limits.stage_bytes` is
  checked against. A round pinned to a harness of a staging version before this one
  keeps today's estimate (`jobspec`, beside `plane_round`), and so does its plan.
- **The staging version is 4, for the chunks.** The same rule over the same arrays now gives other chunks,
  and version 3 names the shards the development installation has staged. The production installation goes
  from 2 to 4.
- **The gathering is in the rule.** A rule that names a raw to gather has another digest, so that dataset is
  staged again when its row gains an access, and no other dataset is.

## 6. What changes and what does not

| where | changes | stays |
| --- | --- | --- |
| harness `plan.py` | `stage_plan`: the parts of a chunk its crops cover; `select_samples`: the units of a raw the rule gathers, their order and their second round; the rule's key | `split_ranges`, `footprint`, `level_start`, `share_out`, the draws of every other array, the digest of a rule that gathers nothing |
| harness `check.py` | the coverage check finds chunks that were not staged | the schemas, the digests, the geometry check |
| harness `pyramid.py` | `chunk_cut` gives a crop's part; `chunk_blocks` reads a part where it reads a chunk; the writer puts the parts into a chunk of fill; `Pyramid.locate` takes a sample's starts from its descriptor | the one read per plane of an array read by whole planes, `read_run`, the shards, the metadata |
| harness `stage.py`, `run.py` | the reads at a draw of an array read by region are the crop's parts; `stage.json` says what each array reported and keeps the selection of a short volume; the intensity sample; the crop job's report gives each array's `access` | the reads at a draw of an array read by whole planes, the filters, the byte cap, the geometry check |
| harness `STAGE_VERSION` and its guard | 4, with the new digest; a case of a gathered raw | |
| snippets `SPEC.md` | what a planned chunk holds | every merged snippet, and `access` as a reader reports it |
| `mia_data/publish.py` | the prepared row holds each raw's `access` | every row written before |
| `mia_buffers/plan.py`, `jobspec.py` | the estimate of read bytes, by the pinned staging version; `plan_rule` names the raws to gather | positions, weights, `crops_for`, the staged bytes, the rule of a dataset whose row holds no `plane` |
| `docs/development.md`, `AGENTS.md` | where they say a write reads whole chunks around a crop | |
| buffer-api, the sampler, the client, the page | nothing | the checks of a registered volume |

No workflow issues other commands.

## 7. Tests

In the harness, each named after what it holds:

- A stage of crops placed at random asks the source for the voxels of their boxes and no others, at one level
  and at the levels 1, 2 and 4, for a plane crop and a deep one; every sample reads back equal to the source.
- A chunk two crops share holds both crops' parts, and where the two overlap the source was fetched once; a
  chunk's voxels outside its crops' parts are the fill value.
- A stage whose draws ended at the byte cap writes the crops it kept without another fetch: overlapping
  crops among them, and two crops far apart on one plane, of an array read by region and of one read by
  whole planes.
- A sample of an odd size reads back equal to the source and holds no fill: a patch of 255 at the levels 1
  and 2 with a voxel of 0.7 nm and a coarsest start of 134, and a depth of 5 planes.
- The intensity sample of a volume whose crops lie on a constant source holds that constant and no fill.
- The samples of a rule that gathers nothing are the ones drawn today (the pinned outputs), whatever the
  array reports.
- A reader that reports `file` in an online job and `plane` in one that finds its file in the cache: the two
  jobs of one rule keep the same crops, with the rule gathering and without.
- A plane of 300 × 300 owed 64 crops of 256 gives 64, at 64 places; a stack of 8 planes of 512 × 512 owed 64
  at one level gives 8 from each.
- A volume that kept fewer crops than it owed under a rule without a filter: its `selection` is in
  `stage.json`.
- A gathered raw: 64 crops come from as few planes as hold them; the crops of a plane are placed
  at random and some overlap; a larger count keeps the smaller count's crops; two splits cut along x draw
  from the same planes; a deep crop's run is filled as one.
- Under a filter, a unit that holds nothing is left and the next one gives the crops; a volume with nothing
  ends at 2,000 rejections in a row.
- The same inputs give the same crops in two runs.
- The guard of the staging version: 4, with the new digest.

In this repository: the estimate of a round pinned to version 4 and of one pinned to version 3, for a plane
rule and a deep one; a prepared row holds its raws' access; the rule of a row that says `plane` names the raw
and has another digest, and the rule of a row without an access is byte for byte today's; a volume registered
with a short selection and no filter gets its weight scaled.

## 8. Rollout

1. **The harness**, on a branch of the snippets `dev`, which holds the shards.
2. **This repository**, on a branch of its own: the estimate, the row's access and the rule.
3. **Onto the development installation:** the harness pulled, the branch merged, `mia restart`. Every volume
   there is staged again by the next round of a buffer that holds it.
4. **Live check on the development installation**, written down:
   - the record of 256-plane crops the sharded staging check staged: the bytes its job transferred, its time
     and the bytes on disk, beside those under version 3;
   - a stack read by a reader of `plane` access, prepared again so that its row says so, under a plane
     block: the files it fetched beside its crops divided by the footprints of a plane, and beside what its
     last stage fetched;
   - a definition of 2D and 3D records: `check-stage` passes, the splits draw, and the page's Next crop
     draws;
   - Neuroglancer on a staged volume, with its crop boxes.
   **Checked 2026-12-16**, by a round of each of the two buffers the sharded staging check staged (a definition
   of 2D and 3D records with 32-plane crops at two levels, and one record of 256-plane crops at one level):

   | | version 3 | version 4 |
   |---|---:|---:|
   | the record of 256-plane crops: bytes transferred | 1.81 GB | 1.59 GB |
   | its job's time | 241 s | 230 s |
   | its bytes on disk | 853.0 MB | 516.1 MB |
   | its files | 77 | 77 |
   | the other six records together: bytes on disk | 205.2 MB | 124.7 MB |

   `check-stage` passed for all seven records. Each of their 124 crops, read from the version 4 artifact, is
   voxel for voxel the crop read from the version 3 artifact, which holds whole chunks, labels included. Every
   split of both buffers drew through the client, the page's Next crop drew for every split, and the crop boxes
   were written beside each volume. A record whose reader takes a file or a source chunk whole transferred what
   it did before, or little less: the estimate counts the voxels a stage asks for, and a reader decides what
   that costs over the network.

   The stack of `plane` access is a FIB-SEM volume of 721 planes of 1,768 × 2,048, a file per plane for the
   raw and one for its mask. Prepared again, its row says `plane` and the rule of a definition of plane crops
   at one level names it (`gather: [0]`). A plane holds 48 footprints. Its 64, 8 and 8 crops lie on 2, 1 and 1
   planes, as the planner places them, where the same rule without the key places them on 76. The job fetched
   those 4 planes of each array, 16.1 MB, in 109 s; `check-stage` passed, `stage.json` says `access: plane`
   and the units of each split, every split drew through the client and the page's Next crop drew.
5. **The packages and the production installation:** one harness release holds the shards and this spec, so
   a record of the production installation is staged again once.

## 9. Decisions

**The user's:**

- Crops are fully random and may overlap; no grid (2026-11-15, and again on this draft, 2026-12-15).
- Crops are gathered where a read costs a file: from the crops owed and the crops a file holds, as many files
  as are needed are chosen at random, and the crops are placed at random inside them. How many files follows
  a density, never a fixed count, and the rule is about files and not about dimensions (2026-12-15).
- Whatever changes what a stage writes for a record prepared today goes into one staging version with the
  shards (2026-12-15).

- A chunk holds the parts of it that crops cover, and the stage reads those alone. Not whole chunks as
  today, which change nothing in the writer and cost every crop about four times its voxels (2026-12-15).
- Under a filter a unit is given up after a run of rejected draws eight times the footprints it holds. At
  eight, a plane that holds 16 crops and where 3 in 100 placements pass is left by mistake about once in
  fifty times (2026-12-15).

- The placement reads the access the dataset was prepared with, carried in the rule. Not what the opened
  array reports, which a merged reader can change between two jobs of one artifact; and not a sentence in
  the snippets SPEC, which no merged reader would follow. The price: a dataset prepared before this is
  gathered only once it is prepared again (2026-12-15).
- Units are gone through again when crops are still owed. Not a volume that gives only what its units hold
  side by side, which would take crops from small volumes that give them today (2026-12-15).
- The reader takes a sample's starts from its descriptor, an array read by whole planes keeps its reads, and
  a short volume always keeps its selection: each is what the code has to do for §5.1 and §5.3 to hold, and
  none is a choice (2026-12-15).

## 10. Costs

- **A planned chunk no longer holds the source everywhere.** Beside its crops it holds fill. A viewer shows a
  crop with fill around it, and anything that read a planned chunk outside a sample would get fill where it
  gets the source today; `NotStaged` says only that a chunk was not planned.
- **Four chunks per plane are still indexed and decoded** for a crop, most of each being fill.
- **Fewer planes.** Of an array of `plane` access the crops come from few planes: 64 plane crops of a stack
  of 2,048 × 2,048 at one level come from one plane, at random places in it. A stack whose content changes
  along z is covered less evenly than one read by range.
- **A reader's wrong `plane` costs coverage.** About 165 readers say `plane` where their format could serve a
  box. Their crops are gathered although a box would have cost little.
- **A unit without content costs its transfer.** A filter learns that a plane holds no annotation after the
  plane was fetched.
- **Every volume is staged again, and every buffer loses its frozen evaluation lists**, as with any change of
  the staging version. That is the cost this spec shares with the shards by being in their version.
- **A dataset prepared today is not gathered.** Its row holds no access, so a stack stored a file per plane
  keeps fetching a plane per crop until its dataset is prepared again, and is then staged once more.
- **An array read by whole planes still fetches what lies between its crops on a plane**, as today: one read
  per plane spans them.
- **The plan's estimate does not use `access`.** For a stack stored a file per plane it counts voxels
  where the job transfers planes.
