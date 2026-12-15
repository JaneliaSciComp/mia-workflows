# MIA: staged chunks are kept in shards, written by appending — Spec

**Status:** draft v0.2 · 2026-12-15 · not approved, nothing built in the harness; a mockup of the layout
exists (§8, step 1). An amendment of the
[crops of every dimensionality](2026-12-08-crop-dimensions.md) spec (§5.6 "What is staged", its chunk layout,
and decision 5) and of the [sparse staging](2026-11-01-sparse-ome-zarr-0.6-staging.md) spec (§2.3 "Chunks",
§4.1 the writer, §4.2 the reader's check for a missing chunk, §6 coverage). Everything else in both stands.
Asked for by the user (2026-12-15): the first buffer for pre-training is to hold crops of 256 × 256 × 256
voxels, the user asked whether Zarr v3 sharding would make fewer files, then whether a shard can be appended
to, and then for this amendment "for sharded staging with the appending writer". That choice is the user's,
and so are two more of the same day (§9); what is marked *call* is the author's, and §9 lists what is still to
decide.

## 1. Intent

A staged volume keeps one file per chunk, and a chunk is one plane of 256 × 256 pixels. That suits plane
crops, which touch four chunks. A crop 256 planes deep touches up to 1,024 chunks per level and channel, so a
trainer opens up to 1,024 files to read one sample, and a buffer of 20,000 such crops is about 20 million
files on the shared file system.

The chunks stay exactly as they are, and many of them are kept in one file, a *shard*, which is part of the
Zarr v3 format. A 256³ crop is then about 8 files per level and channel instead of 1,024. The stage job writes
a shard by adding each chunk to the end of its file as the chunk is ready, and writes the shard's table of
contents once, when the volume is written. Nothing is rewritten and nothing is held in memory.

## 2. Today

- A level's array has chunks of `(1 for c, 1 for z, 256, 256)` and the stage job writes only the chunks a
  planned crop touches (`pyramid.py`, sparse staging §2.3). Each chunk is a file.
- A file that is missing means the chunk was not planned. The reader checks, before it reads a sample, that a
  file exists for every chunk the sample touches, and raises `NotStaged` otherwise, so that the fill value of
  an unplanned chunk never reaches a model (`Pyramid.locate`, sparse staging §4.2). `check-stage` runs the
  same check for every planned sample (coverage, §6 there).
- The crops spec foresaw the cost for deep crops and left it open: "chunks several planes deep, if a deep
  buffer cannot feed a trainer", to be decided by a measurement that has not been made (§5.6 and decision 5
  there). Chunks 32 or 64 planes deep would cut the files, but a crop would then stage planes at both of its
  ends that no crop needs, and the source would be read for them.

Measured on 2026-12-15 with the harness's own zarr (3.4.1), one crop of 256 × 256 × 256 voxels written plane
by plane as the stage job writes, on local disk (the file counts carry over to the shared file system, the
times do not):

| way of writing | files | write | read the crop back |
| --- | --- | --- | --- |
| a file per chunk (today) | 1,024 | 0.9 s | 0.34 s |
| shards, written by zarr chunk by chunk | 20 | 4.6 s | 0.22 s |
| shards, zarr given each whole shard at once | 20 | 0.2 s | |
| shards, chunks appended, the index written at the end | 20 | 0.19 s | read by zarr, every value equal |

zarr-python writes part of a shard by reading the whole shard, adding the chunk and writing the whole shard
again (`_encode_partial_single`), which is the 4.6 s, and it grows with every chunk a shard already holds. The
format does not ask for that: a shard is the bytes of its chunks in any order, followed by an index that
gives each chunk's offset and length.

## 3. Goals, non-goals, anti-goals

**Goals**

- A deep crop is a handful of files per level and channel, not a file per plane.
- A chunk is what it is today: one plane of 256 × 256, the same values, the same compression. The source is
  asked for exactly the planes the crops cover, and the staged bytes do not grow.
- A chunk that was not planned is still told apart from one that was, and a sample that touches one still
  fails with `NotStaged`, at `check-stage` and in a trainer.
- The stage job writes each chunk once and never reads back or rewrites what it wrote, and holds no more in
  memory than it does today.
- A volume staged before this change is read as it is, for as long as a buffer version serves it.
- A record that is staged gets its shards from the chunk files it has, without its source being read again
  (§5.7; proposed, decision 4).

**Non-goals**

- Chunks deeper than a plane. With shards the reason for them is gone.
- Placing crops on the chunk grid. A crop still touches up to four chunks per plane, so up to four times its
  own voxels are staged, as today.
- Rewriting a saved artifact. A staged artifact is never written again: a record's shards are a new artifact
  beside the one it has (§5.7).
- The size limits and the quota a 256³ buffer needs. They are needed for that buffer and are a separate
  change.
- A shard's extent along time. Step 2 of the crops spec decides it when it adds the axis.

**Anti-goals**

- A second way to say that a chunk is missing. The shard's index is the only place that says it; no list of
  written chunks is kept beside the volume.
- A layout only this harness can read. A staged volume stays a plain Zarr v3 array that zarr-python and a
  viewer open without the harness.
- A setting for the shard size. It is one value in the harness, and changing it changes the staging version.

## 4. Approaches

1. **Chunks several planes deep** (the crops spec's fallback). Fewest changes: one number in the writer. A
   crop that does not start on the chunk grid along z then stages up to twice its depth, on top of the four
   chunks per plane, and the source is read for planes no crop needs. Rejected for that.
2. **Shards written by zarr, each one collected in memory and written whole.** No format code in the harness.
   The stage job reads its source in order along z, so it would hold every planned chunk of a 64-plane slab
   of the volume until the slab is complete: up to about 4 GB for 128 crops at 16 bits a voxel.
3. **Shards written by appending** (chosen by the user). The harness writes the shard files itself: about
   thirty lines that follow the format's definition of a shard, guarded by a test that zarr reads back what
   they wrote. The job stays plane by plane and holds only each shard's index, 16 KB.

## 5. Design

### 5.1 The layout

- A level's array keeps its chunks of one plane of `patch × patch`, one channel. It declares the Zarr v3
  sharding codec around them, so its metadata says both the chunk shape and the shard shape, and any Zarr v3
  reader finds the chunks.
- **A shard holds 64 planes by 4 × 4 chunks of one channel** (*call*, §9): 1,024 chunks, whose index is
  16 KB. Written out, in the order the arrays keep their axes (c, z, y, x; an array has only those it needs)
  and for the patch of 256:

  | | c | z | y | x | holds |
  | --- | --- | --- | --- | --- | --- |
  | a chunk, in voxels | 1 | 1 | 256 | 256 | one plane of 256 × 256, as today |
  | a shard, in chunks | 1 | 64 | 4 | 4 | 1,024 chunks |
  | a shard, in voxels | 1 | 64 | 1,024 | 1,024 | a slab 64 planes thick and 1,024 × 1,024 across, one file |

  In the array's metadata the shard is the outer `chunk_shape`, `[64, 1024, 1024]` for a single-channel
  stack, and the chunk is the sharding codec's `chunk_shape`, `[1, 256, 256]`. So "4 × 4 × 64" counts chunks (x, y, z), never
  voxels. A 256³ crop is 256 chunks along z and up to 2 × 2 across, so it lies in 4 or 5 slabs along z.
- Along a level that scales z, a shard is 64 of that level's own planes. An array that has fewer chunks than
  that along an axis has a shard as long as the array there, so the single plane of a 2D image has a shard of
  1 × 4 × 4 chunks and a small index, and a stack 314 × 344 across has shards of 64 × 512 × 512 voxels.
- A shard file holds only the chunks that were planned. A shard none of whose chunks was planned has no file.
- A 256 × 256 × 256 crop touches 4 or 5 shards along z and 1, 2 or 4 across the plane: between 4 and 20 files
  per level and channel, about 8 for a crop placed at random, where it touches up to 1,024 today. A plane crop
  touches 1, 2 or 4 files where it touches 4.
- **Every staged array is laid out this way** (the user's, §9): raw and labels, every level, every dimensionality.
  There is one writer and one layout, and a plane crop is the case of a crop one plane deep.
- The codecs are named when the array is created and are the ones arrays have today: little-endian bytes,
  then zstd at level 0. The index is at the end of the shard, as little-endian 64-bit pairs followed by a
  CRC-32C checksum. These are the format's defaults.

### 5.2 The writer

- zarr creates each array and its metadata, as today. The harness writes the shard files.
- For each chunk the stage job has ready, the writer pads it to the chunk's shape with the fill value where
  the chunk lies on the edge of the level's box (zarr stores such a chunk whole), encodes it with the array's
  two codecs, adds the bytes to the end of the chunk's shard file, and notes the offset and the length in that
  shard's index, which it keeps in memory.
- When a volume's arrays are written, the writer adds each shard's index and checksum to the end of its file.
  A shard is complete only then.
- **A chunk is written once.** The plan names each chunk once and the writer refuses a second write of the
  same chunk with an error: a second copy would leave the first as dead bytes in the file, and would mean the
  plan is wrong.
- The order of the writes does not matter to the format, so the stage job keeps the order it reads its source
  in: by plane for a source that is read a plane at a time, by column of chunks for the others.
- The writer holds no chunk data. It holds the index of each shard of the volume it is writing (16 KB each)
  and, as today, the sums of the planes of a coarse level that are not all read yet.
- *Call:* the writer opens a shard's file to add a chunk and closes it again, one open per chunk, which is
  what creating a file per chunk costs today. It is marked `# ponytail:` there: a set of files kept open, if
  the stage job's writing time shows it.
- **A job that is stopped part-way** leaves shards without an index in its `.building-` directory. Nothing
  reads that directory: the worker renames it only after `check-stage` passed, and a job that runs again
  starts the volume's group from nothing, as today.

### 5.3 The reader

- Reading a sample's voxels does not change: the reader asks zarr for the region, and zarr reads the chunks
  from their shards by byte range.
- **The check for a missing chunk reads the shard's index.** For the chunks a sample touches, the reader reads
  the index of each shard they lie in (the last 16 KB of the file), verifies its checksum, and raises
  `NotStaged` for a chunk whose entry is empty, for a shard that has no file, and for a shard whose index does
  not pass its checksum. That is one small read per shard, where today it is one look at the file system per
  chunk.
- `NotStaged.keys` names each missing chunk by its place in the chunk grid, as today, and the message names
  the shard's file.
- **The reader goes by what the array's metadata says.** An array that declares shards is checked by its
  indexes, one that declares none by its chunk files. So a volume staged under staging version 2 is read as
  it is, and a buffer version that serves such volumes keeps serving them.
- *Call:* the reader keeps no index between samples. A staged volume never changes once it is saved, so
  keeping them would be safe; it is left out until a measurement asks for it.

### 5.4 The checks

- `check-stage`'s coverage locates every planned sample at every level through the reader, so it now reads the
  indexes. A shard that was never completed, or a chunk that is missing from a complete shard, fails the
  stage and names the sample.
- The geometry check reads its eight samples through zarr and compares them with fresh reads of the source,
  as today. It is the proof that the bytes the harness appended decode to the right values.
- The planned bytes and the cap on them (`MIA_HARNESS_STAGE_BYTES`) count uncompressed chunks and do not
  change. On disk a shard adds its index to the bytes of its chunks, at most 16 KB a file.

### 5.5 The staging version

- The staging version goes from 2 to 3: for the same inputs the stage job writes another layout. Every record
  gets a new artifact from the next round of a buffer that holds it: made from its version 2 artifact where
  that is on disk (§5.7), staged from its source otherwise.
- The guard test's digest takes each array's shard shape beside its chunk shape, so a later change of the
  shard size fails the test until the version changes too.
- This repository reads the version only to tell a plane round (`jobspec.plane_round`: versions "" and "1"),
  so nothing here changes for the layout. §5.7 is the one change to a worker.

### 5.6 What a trainer needs

- A trainer reads through the harness (`mia-harness`, the dependency of `mia-buffers`), so it needs the
  release that reads shards. The client's dependency names that release as its lowest.
- A trainer with an older harness gets `NotStaged` for every sample of a sharded volume, because that
  harness looks for a file per chunk. It never reads fill values. The rollout checks this once (§8).
- The harness imports `numcodecs` (to compress a chunk) and `google-crc32c` (the index's checksum). Both are
  in its environment already as zarr's own dependencies, and its package names them as its own.

### 5.7 A record that is staged already

Proposed (decision 4). Without it every staged record is read from its source again, as after the change to
version 2.

- **A chunk file of today is a shard's chunk, byte for byte.** Both layouts encode a chunk with the same two
  codecs and store a chunk on the edge whole. So a volume's shards are made by appending its chunk files, as
  they are, to shard files and writing the indexes: nothing is decoded and the source is not read. Tried on
  2026-12-15 on a staged volume of 32-plane crops with two levels and a label: 3,728 files became 55, and zarr
  reads every value of every array equal from both (§8, step 1).
- **The shards are a new artifact.** An artifact's id holds the staging version, and a saved artifact is never
  written again. The version 2 artifact stays where it is, a buffer version that serves it keeps reading it,
  and the keeper evicts it once nothing refers to it, as it does every artifact a round has replaced.
- **The stage job makes them.** A round that is to stage a record looks, in the activity that starts the stage
  job, for the artifact of the same recipe under staging version 2: the same binding, levels key, voxel size
  and plan digest. Where that directory is on disk the job is `harness stage --from <that artifact>`. It
  writes each volume through the writer of §5.2 with the chunk files as its chunks, copies the groups'
  metadata, `stage.json` (with the `selection` a filter left) and the crop boxes, and records in the
  provenance the commit that wrote the shards and the artifact they were made from. Where no such directory
  is on disk, the job stages from the source as today.
- **`check-stage` runs after it as after any stage job:** coverage through the indexes, and the geometry
  check's eight samples against fresh reads of the source. Those eight samples are all that is read from the
  source. The worker renames the result into place as it does every artifact.
- The round holds the record's lock while its stage job runs, and the keeper takes that lock before it
  evicts, so the version 2 artifact is not removed under the job.
- *Call:* a copy whose `check-stage` fails fails the stage like any other, and the build is left for the
  sweep. Nothing falls back to the source by itself.
- **It is removed again.** `--from` and the worker's look serve one change of layout. Both are deleted once
  no installation holds a version 2 artifact, and are marked so where they are written.

## 6. What changes and what does not

| | changes | stays |
| --- | --- | --- |
| harness `pyramid.py` | arrays are created with shards; the writer hands each chunk to the shard writer; `locate` checks presence by the index for an array that has shards | what is read from the source and in which order, downsampling, levels, geometry, metadata under `attributes.mia` |
| harness, new `shard.py` | the index's layout, the appending writer, the reading of an index | |
| harness `stage.py`, `cli.py` | `--from`: a volume's chunks are taken from an artifact's chunk files (§5.7) | staging from the source |
| harness `check.py`, `tensorize.py` | nothing | coverage and the geometry check go through the reader |
| harness `STAGE_VERSION` and its guard | 3; the digest takes the shard shape | |
| snippets `SPEC.md` | the layout and what `NotStaged` checks | the reader contract, the commands |
| `mia-harness`, `mia-buffers` on PyPI | a release each; the client's lowest harness | the client's interface |
| this repository | the activity that starts a stage job looks for the record's version 2 artifact and names it to the job (§5.7); `docs/development.md` where it says a deep crop touches four chunk files per plane | the workflows and the commands they issue, the planner, the estimate of staged bytes, artifact ids, registration, the keeper, the page |

The estimate of a dataset's staged bytes (`plan._planned`) counts chunks and is the same number.

## 7. Tests

In the harness, each named after what it holds:

- A shard written by appending is read by zarr value for value: for `uint8`, `uint16`, `float32` and a 64-bit
  label type, with a chunk on the edge of the array and an array smaller than a shard.
- A chunk that was not written reads as missing from the index while its neighbours in the same shard read as
  written, and `locate` raises `NotStaged` naming it.
- A second write of a chunk is refused.
- A shard that was not completed is not staged: `locate` raises for every sample that touches it, and
  `check-stage` fails. The test that removes a chunk's file to make a sample unstaged removes the shard's
  file, and a second one cuts a shard short.
- A crop 64 planes deep that lies inside one column of shards is at most two files per level and channel.
- A volume laid out with a file per chunk (a fixture written the way version 2 writes) is located and read,
  and a chunk file removed from it raises `NotStaged`.
- The guard of the staging version: 3, with the new digest.
- A volume made with `--from` a version 2 fixture holds, array by array, the values of the fixture and the
  chunks its files name, passes `check-stage`, and its source was asked for nothing while it was written.

In this repository: the stage job of a record whose version 2 artifact is on disk is given that directory,
and one whose is not is given none.

The existing tests of the writer, the reader, the stage command and the tensorizers pass unchanged where they
compare values.

## 8. Rollout

1. **Before the build:** staged volumes copied into shards and opened in Neuroglancer with their crop boxes.
   Neuroglancer reads Zarr v3 shards as far as the author knows; this has not been checked here, and a viewer
   that cannot open a staged volume would be a reason to stop. The copies are made by a script kept beside
   them (`to_shards.py`, the copy of §5.7 without the harness), which also reads both layouts through zarr and
   compares every value. They are in a folder of their own outside the installation's roots, which Fileglancer
   serves: nothing registers them and no buffer reads them.
2. **The harness**, built on a branch of the snippets `dev`, merged there, then into the fork's `main`, and
   the installation's harness checkout pulled. No worker is stopped: a round runs the harness it pinned, from
   its own snapshot, so a round in flight finishes under version 2 and a round admitted afterwards pins 3.
3. **The packages:** `mia-harness` and `mia-buffers` released, before a trainer reads a version 3 volume.
4. **Live check on the development installation.** It is also the check the crops spec still owes (§8
   there): a definition that selects 2D and 3D records at 32 planes with `levels: [1, 2]`, and one 3D dataset
   at 256 planes with one level. Written down:
   - the files of a staged deep volume beside the chunks its plan names;
   - the stage job's time beside the same dataset's job under version 2, where one exists;
   - samples per second of one process over the shared file system, for a plane buffer, the 32-plane buffer
     and the 256-plane dataset;
   - Neuroglancer opens a version 3 volume with its crop boxes;
   - a trainer with the harness release of today gets `NotStaged` from a version 3 volume;
   - a record staged under version 2 gets its version 3 artifact from its chunk files: the job's record shows
     no transfer but the geometry check's, and the files of both artifacts side by side.
5. It reaches prod as every harness change does (AGENTS.md: A harness change reaches prod through dev's fork),
   before a release of this repository that needs it.

## 9. Decisions

**The user's (2026-12-15):**

- Staged chunks are kept in Zarr v3 shards, and the stage job writes a shard by appending.
- Every volume is laid out in shards, 2D included: one layout and one writer.
- Neuroglancer is checked on a mockup of the layout before the build (step 1 of §8).

**For the user** (the author's default in bold):

2. **The size of a shard.** **64 planes by 4 × 4 chunks**, a slab of 64 × 1,024 × 1,024 voxels (z, y, x):
   about 8 files for a 256³ crop, a 16 KB index. Or 256 planes by 4 × 4, a block of 256 × 1,024 × 1,024
   voxels: about 3 files, a 64 KB index that every read of a plane crop from a stack also pays. Changing it
   later stages every volume again.
4. **How a staged record gets its shards** (asked by the user, 2026-12-15: "can we upgrade the currently
   staged data somehow?"). **From its chunk files** (§5.7): no source is read but for the check's eight
   samples, at the cost of an option of the stage command and a look in the worker that are deleted
   afterwards. Or from the source, as after the change to version 2: no code beyond the layout's, and every
   host is asked again for what it already gave.
