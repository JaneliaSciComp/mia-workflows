# MIA: a coarse level is read from the source's own pyramid — Spec

**Status:** v0.5 · approved 2026-12-15 · decisions 7 and 8 of 2026-12-17 change what §1, §5 and §11 say (§10) ·
steps 1 to 5 of §7 built 2026-12-17 on the
branches `source-scales` of mia-snippets and of this repository, not merged; step 4's dataset round on the
development installation and the measurements of §9 are owed. v0.5: a level is a scale of the source only where
the buffer's definition asks for the source's levels and the source stores a scale of exactly the level's
factors; the harness reduces no scale further, and by default it makes every coarse level itself (decisions 7
and 8). Three more things are built otherwise than written here,
each after a run on the dataset of step 4: a scale is judged only on a box that holds 16 of its voxels along y and
x, and one that cannot be judged is not used (§5.3 gave no minimum, and a handful of voxels matched a neighbour by
chance); a label scale is compared by whether each block of the array holds its id, not with the block's nearest
sample (the segmentation's pyramid keeps each block's first voxel, which lost against the middle one at factor 16);
and the row's scales come from the crop job's report, those that held its check for a raw and each of its labels,
not from `describe` (§5.7). v0.4 takes no staging version
(§5.6, decision 4, the user's of 2026-12-15): only a reader that declares its scales is read otherwise, and such a
reader reaches a dataset through a new binding, which names a new artifact by itself. v0.3 takes in a review: the
harness checks a declared scale against the finest on real data, since the geometry check cannot (§5.3); a batch is
admitted by the blocks it has to fetch, not by its logical length (§5.8); a reader that uses `read_many` runs on a
harness without it (§5.8); and a source's kernel can reach past a split's boundary (§5.5). The question is the user's
(2026-12-15), after a stage job of 32-plane crops met its byte cap with nothing written: what would best move the
project toward a buffer of 256³ crops from large volumes. This spec holds the two answers that no other spec owns: a
staged level is read from the scale the source already stores, and the harness fetches several reads at once. What the
other specs under way own is named and not repeated: shards for the trainer's reads (`2026-12-15-sharded-staging.md`),
the crop's axes and the time axis (`2026-12-08-crop-dimensions.md`, `2026-12-15-crops-along-time.md`), where crops
fall and the chunks read around them (`2026-12-15-crop-placement.md`), and what a read costs, the plan's `est. time`
and the stage job's derived limits (`2026-12-15-read-cost.md`). The choices that were the author's are marked *call*
and decided in §10.

## 1. Intent

A stage job writes each level of a crop from the source's finest scale: for a level of factor 4 it reads 64
source voxels for every voxel it writes, and for a crop of 256³ at levels 1, 2 and 4 about 1.2 GB per array
before padding, to write 50 MB. The sources a 256³ buffer is drawn from (Neuroglancer precomputed, OME-Zarr,
Zarr and N5 volumes) store that coarse scale already. After this spec a reader may say which scales its source
holds, the harness reads each level from the coarsest scale that divides it and reduces the remainder as it
does today, a source that offers nothing is read exactly as now, and a stage job's requests go out several at
a time instead of one after the other. The crops a buffer keeps do not change; what their coarse levels are
made from, and what staging them costs, does.

## 2. What has gone wrong so far

One buffer round on the production installation ran 428 stage jobs for 182 job-hours; the 88 jobs of crops
with depth took 141 of them, at a median of 45 s and 77 MB per crop of 256 × 256 × 32 voxels at levels 1, 2
and 4, against 1.9 s and 1.2 MB for a plane crop. One such job, on a precomputed volume at 8 nm, met the
50 GB cap after 8,378 s with nothing written: its draws were still being tested when the cap ended them. The
causes in the harness's own reads were profiled the same day (`2026-12-15-read-cost.md` §2); two were fixed
(a plane reader asked for whole planes; a deep crop read one plane at a time), and the one this spec takes
is the largest left.

What a 3D crop's source bytes are, per array, at one byte a voxel and before padding:

| crop | written (levels 1, 2, 4) | read from the finest scale | read with the source's pyramid |
|---|---:|---:|---:|
| 256 × 256 × 32 | 6 MB | 153 MB | 6 MB |
| 256³ | 50 MB | 1,220 MB | 50 MB |

The writer fills whole chunks around each crop and a random placement touches two chunks per axis in y and
x, so the bytes read are up to four times these. Labels read the same again for their levels. A `labelled`
filter reads the label's whole footprint at full resolution for every draw, rejected draws included; that
read is unchanged by this spec (§5.4). The crops spec's live check on the development installation measured
the same on 2026-12-15: a job of 12 crops of 256³ at one level transferred 1.8 GB in 477 s, 150 MB per crop
for about 100 MB of logical voxels across a raw and five labels.

The last column is the case of a source whose pyramid has every factor a level asks. The common case is
less: a level scales z by the same factor as y and x whatever the voxel sizes (crops spec §5.2), and a
source of anisotropic voxels does not. An 8 × 8 × 40 nm stack halves y and x twice before it halves z, so
its (1, 2, 2) scale serves level 2 with a remainder of (2, 1, 1) along z, and its (1, 4, 4) scale serves
level 4 the same way: levels 1, 2 and 4 read about 7 times the crop's voxels instead of 73.

Of the 978 prepared datasets of the development installation, 126 are read by a reader of one of the four
pyramid formats: a minority of the datasets, the majority of the voxels, and the volumes a 256³ buffer is
drawn from. That count is reach and not coverage: a stage job loads snippets at the binding's pinned commit,
so a reader that learns to declare its scales reaches a dataset only through a new binding (§7).

Requests go out one at a time. The transport opens one connection per read and keeps four for the parts of
one read over 8 MiB or for a whole fetch; a chunked format asks for one chunk at a time, 5,213 requests for
one crop at 19 % CPU, and a request-bound host is paid for by the request.

## 3. Goals, non-goals, anti-goals

Goals:

1. A level of a crop is read from the coarsest scale the source offers that divides the level's factor on
   every axis, and reduced the rest of the way as today. The same voxels land in the same chunks; only where
   their coarse values come from changes.
2. A source that offers no scales, and every reader merged today, is read exactly as now.
3. Alignment is declared, not inferred: a reader offers a scale only where it knows, from what its format
   says, that coarse voxel i covers bound voxels i·f to (i+1)·f on each axis; and the harness checks the
   declaration against the finest scale on real data before it reads a level from it.
4. The `labelled` filter decides on the same voxels as today.
5. Provenance says, per level, which scale it was read from and what remainder the harness applied.
6. The transport fetches several reads at once, within the same byte cap, meter and connection count.
7. A reader written for this harness runs on the harness a round pinned before it.

Non-goals:

- The whole chunks read around a crop: the crop placement spec.
- Fewer rejected draws where labels are sparse (§8).
- A faster trainer: that is the sharded staging spec.
- A level resampled to isotropic voxels: the crops spec rules it out.

Anti-goals:

- No scale chosen by shape or voxel size alone. Matching numbers do not prove a shared origin, and a shifted
  scale passes a check that rereads the same wrong box.
- No format knowledge in the harness. What a source offers is the snippet's to say; which pixels are needed
  is the harness's to decide (snippets SPEC §0).
- No filter tested on a coarse scale.
- No second transport. The addition is one more way to ask `io` for bytes, through the same pool, cap and
  meter.

## 4. Approaches

**A. Read as now, write less.** Writing only the crop's box saves up to four times the bytes, but two crops
that share a chunk would both write into it, and the shard writer refuses a second write of a chunk by
design. A chunk written once with the parts of it that its crops cover needs no merge, and is the crop
placement spec's (`2026-12-15-crop-placement.md`). It does not touch the 10 to 24 times of the coarse levels.

**B. Test the `labelled` filter on a coarse scale.** Up to 64 times fewer bytes per draw. The filter asks
whether any voxel of the footprint is annotated, and a coarse segmentation made by mode or by stride erases
a point or a thin process: the filter would change which crops enter training, not only how their coarse
levels look. Refused.

**C. Read each level from the source's scale (chosen).** The pyramid formats list their scales in the
metadata the reader already parses (a precomputed `info`, an OME-Zarr `multiscales`, an N5 attributes file),
and the precomputed reader already takes the scale to open as a parameter. The harness gains one optional
field of the array contract and one choice per level. The current behaviour is the case where only the
finest scale is offered, so nothing is special-cased.

## 5. Design

### 5.1 The reader offers its scales

`Array` gains one optional attribute, `scales`: the other scales of the same source, each as the factor per
axis against the opened array and the `params` that open it through the same snippet. A reader that does not
set it offers nothing. A scale is offered only where every one of these holds:

- its factors are whole numbers, 1 along every axis it does not scale, and 1 along t always (levels never
  scale time: crops spec decision 3);
- coarse voxel i covers the opened array's voxels i·f to (i+1)·f on each axis, computed from what the format
  says (a precomputed scale's `voxel_offset` and resolution, an OME-Zarr `coordinateTransformations`, an N5
  `offset` and `downsamplingFactors`), and the reader offers no scale for which that does not hold or is not
  said;
- its dtype is the opened array's, and for a label the values are the same ids.

The harness opens an offered scale by calling the snippet's `open_array` with the source's `params` updated
by the scale's. A snippet still knows one source and reads one array at a time; the harness holds the
opened scales for the volume's arrays beside the finest.

The shape of the opened scale is checked against the declaration (ceil of the bound shape over the factor,
per axis) and a scale that fails is dropped with a line in stage.json, never a failure of the job.

### 5.2 The harness chooses per level

For a level of factor f on the axes the plan scales (`plan.scaled`: y and x, and z for a deep rule), the
harness takes the offered scale whose factors divide f on every scaled axis and are 1 on every other, with
the largest product; with none, the finest. The remainder r = f / s per axis is reduced as a level is built
today: block mean for a raw, nearest sample for a label (`down_planes`, `stored_parts`), with r in place of
f. For r of 1 on every axis the scale's voxels are written as they are.

The chunk of a level is the same chunk: its origin and extent in the finest index space are the plan's
(`chunk_cut`), and what changes is the array the block is read from and the index space the read is made in
(origin and extent over s). The reads a stage job makes ahead of a draw's write (`_ahead`, `_raw_planes`)
follow the writer's own reads (`chunk_blocks`), so the fetch ahead and the byte cap at the draw hold as they
do today without a rule of their own.

### 5.3 Alignment is the contract, and the harness checks it

A scale's declaration is the index mapping: a known landmark lands at the same place at every level, a scale
with an offset the format states is refused by the reader, and an odd-sized edge gives the ceil shape and a
last coarse voxel that covers what remains.

The geometry check (§5.5) cannot catch a declaration that is wrong: the writer and the checker read the same
scale, so a scale shifted by a voxel the reader overlooked gives a level whose bytes agree with a reread and
whose coarse labels are displaced from the raw. So the harness checks every scale it is about to use against
the finest scale, on the volume itself, before the first level is read from it. For each of the geometry
samples (`GEOMETRY_SAMPLES`, eight per volume) it reads the sample's box at the finest scale, reduces it by
its own method (block mean for a raw, nearest sample for a label) to the scale's factors, and compares the
result with the scale's voxels at the declared index and at every neighbour one coarse voxel away along each
scaled axis. The declared index must be the best match (the smallest summed absolute difference for a raw,
the most equal ids for a label) on every sample; a scale that fails is dropped with a line in stage.json
that names the sample and the offset that matched better, and its levels are read from the finest, as
today. The check's cost is eight boxes at the finest scale per array and scale, which is bounded and small
beside what the scale saves. The same check runs in `smoke` and `crop`, so the developer sees a dropped
scale while the reader is in front of it, and the crop job's report carries it as a finding.

The harness tests the check on its own test reader, not on a host: an offered scale that is aligned is kept;
one of the same shape, shifted by one voxel, is dropped and names the shift; a raw whose source downsampling
is not a block mean is still best at the declared index. A reader has no tests of its own and is validated
on real data by the harness (`2026-12-15-read-cost.md` §2), so no fixture per reader is kept: the check is
the harness's and runs on the dataset's own files.

### 5.4 The `labelled` filter stays exact

The filter asks whether any voxel of the footprint is annotated, over the whole crop's coarsest-level box
(crops spec §5.6), and keeps reading the bound label array at full resolution. The label's written levels
may come from the source's own segmentation pyramid, which changes how a coarse level looks and what
provenance records, and not which crops are kept. The per-draw cost of the filter is therefore the largest
cost this spec leaves standing, and it is measured before it is designed (§8).

### 5.5 Provenance and checks

- The volume's `attributes.mia` records, per level, the scale it was read from (its factors and params) and
  the remainder applied; the OME-Zarr `multiscales` metadata says the downsampling method is the source's
  where a level was taken from one of its scales with no remainder, and the harness's where a remainder was
  reduced.
- The geometry check (`geometry_check`) rereads planned samples through the snippet at every level, and
  does so from the same offered scale with the same remainder: it still checks that the right voxels landed
  in the right place, against a fresh read of what the level was built from.
- `check-stage` is unchanged. The shard writer's rule that a chunk is written once is unchanged.
- **A source's kernel can be wider than its block.** The harness's block mean uses the voxels of the block
  and no others, so the crops spec's rule that no two crops of different splits share a source voxel at any
  level (its §5.4) holds exactly for every level the harness reduces. A source's coarse voxel may be made
  with a kernel wider than its block (a Gaussian, an area filter over a window), and the formats do not say
  which: at a split's boundary such a voxel carries a trace of finest voxels in the neighbouring range, a
  few voxels wide at that level. Provenance says which levels came from a source scale, so the trace is
  known where it exists. It is accepted (decision 6).

### 5.6 No staging version

The staging version says what a stage writes for the same binding and rule, and this spec changes that for no
binding that exists. A merged reader offers no scale and is never changed, so a volume bound to one is written
voxel for voxel as before. A reader that declares its scales is a new snippet, a dataset reaches it through a new
binding, and the binding's hash is in the artifact id (`jobspec.artifact_id`): that dataset's volumes are staged
again, and no other. So the staging version stays, and no volume is staged again for this spec that is not read
otherwise.

- The per-level record of §5.5 is written where a level was read from a source scale, and nowhere else, so a
  volume whose reader offers none carries the metadata it carries today.
- The guard test (`test_stage_version.py`) keeps its digest, which is taken on a reader that offers no scale.
  A second case, on the test reader with an offered scale, pins what a level read from a scale holds, beside
  it.
- Whether a round's pinned harness reads scales is asked of its snapshot, as its staging version is
  (`jobspec.stage_version`); what in a snapshot says so is left to the builder.

### 5.7 What the plan knows

The plan's `est. read` counts, per level, the finest-scale voxels of the whole chunks around each crop. With
an offered scale the level reads the remainder's share instead: for a level of factor f served by a scale s
the bytes are the chunk's over the product of s. The round that saves a binding keeps, with the prepared
row, the scales its reader offered when the arrays were described (the harness's `describe` reads them from
the opened array), so that the plan estimates from them without opening a source
(`mia_data.publish.prepared_row`, and the plan's `with_measured`). A row with no scales is estimated as
today. The harness a round pins says whether scales are read at all (§5.6): under one that does not read them
the estimate is the finest scale's, whatever the row offers.

### 5.8 Several reads at once

`io` gains one method, `read_many`: a list of reads, each a url and an optional byte range, fetched through
the existing pool of four connections, under the job's byte cap and the host meter, returned in order. It
is one addition to the closed list of transport behaviours (snippets SPEC §0, the boundary of 2026-12-05).
It changes no request a reader makes today: a reader that does not call it is served as now.

- **A batch is admitted by what it has to fetch.** `io` reads in blocks of 1 MiB and keeps them in the
  cache; a block that is there costs nothing, and the cap counts network bytes alone. A batch is therefore
  turned into the distinct blocks it is missing, overlapping reads and reads within one block made one
  fetch, and admitted block by block against the cap as a single read is today. The reads ahead of a draw's
  write (`_ahead`) spend the budget; the write and the geometry check then ask for the same ranges and are
  served from the cache with no budget left, exactly as they are now. A batch that would pass the cap stops
  cleanly: the blocks fetched are counted, the rest are not started, and the stage ends its draws as it does
  at the cap.
- **It is used from a harness that has it, and does without on one that does not.** A round pins its harness
  when it is admitted and takes a dataset's binding at that dataset's source step, so a dataset re-bound in
  between pairs a new reader with the harness of before. That harness never reads `Array.scales`, and the
  reader is served as any reader is. It has no `read_many`, so a reader asks `io` for the method and reads
  one at a time where it is absent (SPEC §2 says so and shows the lines); the harness's test runs its test
  reader against an `io` without the method.
- Four connections is also how hard a job hits a host; the count is not raised here (*call*).
- The first caller is the sharded precomputed reader, asking for every chunk under a box in one call; the
  Zarr, N5 and OME-Zarr readers follow as they are next touched. A reader that keeps a file per chunk gains
  the most: its chunks are separate objects and no range within one file reaches them.

It is tested on the harness's mock server: four requests in flight share one byte budget; two reads in one
cold block fetch it once; a read of a cached block costs nothing; a fetch ahead, then the write and the
geometry check with no budget left, succeeds; a batch that meets the cap stops cleanly; the meter counts
every request; the answers come in the order asked.

## 6. What changes and what does not

- **Harness (mia-snippets):** `Array.scales` in `api.py` and SPEC §2; the check of a scale against the finest
  in `smoke`, `crop` and `stage`; the choice per level and the reads in the scale's index space in
  `pyramid.py` and `stage.py`; provenance per level; the geometry check from the same scale; `describe`
  reports the scales; `io.read_many` admitted by missing blocks; the guard's second case. The
  transport's other behaviours, the meter and `check-stage` are unchanged.
- **Snippets:** the four pyramid-format reader families declare their scales, each through the normal path
  (a new reader, a new binding through a dataset round), and a reader that uses `read_many` reads one at a
  time without it; every merged reader is unchanged and read as now.
- **mia-workflows:** the prepared row carries the scales a reader offered; the plan's `est. read` uses them
  under a pinned harness that reads them; the timeline's provenance names the scale per level.
- **Unchanged:** the stage tables, the statuses, the staging version, the plan digest, the cut into splits, how
  a round is resumed or restarted, the repair agent's rules, the `labelled` filter's answer for every draw.

## 7. Build order

1. **`io.read_many`** on the harness, tested on the mock server. It changes no output and can merge before
   anything else here, once the user allows the addition (§10).
2. **The contract.** `Array.scales` in SPEC §2 and `api.py`. The time axis spec changes SPEC §2 too
   (`Array.axes` ⊆ `tczyx`), and autodev's prompts cite the section: the two are written as one revision
   where the time axis is still open when this is built, so that readers are changed once; otherwise this
   one is the next revision.
3. **The harness:** the choice per level, the reads, the check of a scale against the finest, provenance, the
   geometry check, `describe`, and the guard's second case. About 200 to 300 lines with tests, on the local
   test reader, which gains an offered scale with a landmark, a shifted one of the same shape, and an odd
   edge.
4. **The precomputed reader declares its scales**, and the dataset whose stage job met the cap is re-bound
   to it by a dataset round on the development installation. Under the read cost spec this is a rework for
   cost (its §5.7): the round probes the old binding and the new one in one job and reports what the
   declaration saved. This is the first milestone, and what §9 measures.
5. **The plan's estimate** from the row's scales, and the row itself.
6. **The other three reader families**, as the ranking of the read cost spec brings their datasets up, each
   through the normal snippet path.

## 8. Left out of this build

- **A kernel the reader declares.** No format states its downsampling kernel, so a scale's declaration does
  not carry one; if one day a format does, the harness can keep that scale away from a split's boundary.

- **Draws aimed at labels.** Datasets with sparse annotations spend thousands of draws per kept crop, and each
  draw reads the label's whole footprint at full resolution. The design changes how samples are drawn, which
  is a staging version of its own; it is measured first (§9) and specified apart.
- **Raising the connection count** beyond four.
- **A filter on a coarse scale.** Refused (§4 B), not deferred.

## 9. What to measure before promoting

One program on the development installation, each run a buffer round with the same seed, so that the draws
are the same, and the job's cache empty each time. This spec adds, with the binding a dataset has and then
with the one it is re-bound to:

- the re-bound dataset of §7 step 4, 64 crops of 256³ at levels 1, 2 and 4: all 64 kept, bytes fetched and
  logical voxel bytes reported apart, requests and seconds per crop, `check-stage` passing. Targets: under
  four times the written bytes fetched, under a minute per crop.
- one sparse-label dataset with the `labelled` filter: the same draws accepted and rejected with both
  bindings, which is the check that the filter did not change, and the count of draws per kept crop, which
  is the number the next spec starts from.
- with the read cost spec's step 2 in place, the rework's own comparison of the two bindings in one job
  gives the per-crop numbers; before it, the job record and the host meter give them per job.

A fast, valid short volume is recovery and not evidence that the requested buffer is feasible: the criterion
is every planned crop kept.

## 10. Decisions

**The user's (2026-12-15):**

1. A level taken from the source's scale carries the source's downsampling: the data its own viewers show,
   and provenance says so.
2. The transport gains `read_many`, one addition to the closed list; four connections, unchanged.
3. The `labelled` filter stays exact, and its per-draw cost is measured before it is designed.
4. This spec takes no staging version: a volume is staged again when its dataset is re-bound to a reader that
   declares its scales, and for no other reason. Its harness is released when it is ready, with no other
   harness work waiting for it or waited for.
5. The first milestone is the re-bound dataset on the development installation (§7 step 4), before the other
   reader families.
6. A level taken from a source scale may carry, at a split's boundary, a trace of the neighbouring range a
   few voxels wide, where the source's kernel was wider than its block (§5.5); provenance names such levels.

**The user's (2026-12-17), after the first run on the dataset of §7 step 4:**

7. No scale is reduced further. A level is the scale the source stores at exactly the level's factors, with
   its voxels as stored, or it is reduced by the harness from the finest scale in one step. §1 and §5 chose the
   coarsest scale that divides a level and reduced the rest; a second reduction of voxels that a source
   already reduced, and for some sources compressed with loss, lowers their quality, and training data must
   not carry that.
8. Source levels are a choice of the buffer, off by default. A definition asks with
   `sampling.use_source_multiscales: true`; the plan rule of a dataset whose prepared row holds scales then says
   `use_source_multiscales`, under a round whose harness reads scales, and only such a rule makes the harness open a
   reader's scales. The rule's digest keeps those artifacts apart from the others', so one dataset can be
   staged both ways. The reason is the measurement: on the same 256³ crop the source's levels differ from the
   harness's block mean by 6.3 grey levels a voxel at level 2 and 7.1 at level 4 (mean absolute difference, of
   255; correlation 0.993 and 0.988), and the label ids are equal at level 2 and at 97.9 % of the voxels at
   level 4. A buffer whose datasets do not all offer scales would otherwise hold coarse levels made two ways,
   and a model trained on a source's levels would meet others at inference. Decision 1 holds for a buffer
   that asks. Decision 4's sentence on re-binding holds for the binding alone: a re-bound dataset is staged
   again, and its levels are the harness's unless the buffer asks.

## 11. Rollout

The harness deploys first, as every harness change, and when it is ready (decision 4). A round pinned to a
harness before this one plans and stages as it does today, and its estimate is the finest scale's. No serving
version is touched and no volume is staged again for the harness alone: the staging version stays (§5.6). A
reader that declares its scales reaches a dataset through a new binding, so the volumes of the four formats
are staged again, and gain the saving, as their datasets are re-bound, the one of §7 step 4 first; until then
a round that holds them takes the pyramids it finds. Nothing stored is rewritten and nothing is converted.
