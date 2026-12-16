# MIA: staged chunks are kept in shards, written by appending — Spec

**Status:** v0.4 · approved 2026-12-15 · every decision taken (§9); built in the harness and checked on the
development installation (§8.2), not yet released. An amendment of the
[crops of every dimensionality](2026-12-08-crop-dimensions.md) spec (§5.6 "What is staged", its chunk layout,
and decision 5) and of the [sparse staging](2026-11-01-sparse-ome-zarr-0.6-staging.md) spec (§2.3 "Chunks",
§4.1 the writer, §4.2 the reader's check for a missing chunk, §6 coverage). Everything else in both stands.
Asked for by the user (2026-12-15): the first buffer for pre-training is to hold crops of 256 × 256 × 256
voxels, the user asked whether Zarr v3 sharding would make fewer files, then whether a shard can be appended
to, and then for this amendment "for sharded staging with the appending writer". That choice is the user's,
and so are the others of the same day (§9); what is marked *call* is the author's.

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

**Non-goals**

- Chunks deeper than a plane. With shards the reason for them is gone.
- Placing crops on the chunk grid. A crop still touches up to four chunks per plane, so up to four times its
  own voxels are staged, as today.
- Converting volumes that are staged. A record is staged again, from its source, by the next round of a
  buffer that holds it.
- The size limits and the quota a 256³ buffer needs. They are needed for that buffer and are a separate
  change.
- A shard's extent along time. Step 2 of the crops spec decides it when it adds the axis.

**Anti-goals**

- A conversion in the system (the user's, §9). Neither the harness nor a worker gets a way to make a
  version 3 volume from a version 2 one: no option, no command, no step of a round.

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
- **A shard holds 64 planes by 4 × 4 chunks of one channel** (the user's, §9): 1,024 chunks, whose index is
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
  is staged again by the next round of a buffer that holds it, as after the change to version 2.
- The guard test's digest takes each array's shard shape beside its chunk shape, so a later change of the
  shard size fails the test until the version changes too.
- This repository reads the version only to tell a plane round (`jobspec.plane_round`: versions "" and "1"),
  so no code here changes.

### 5.6 What a trainer needs

- A trainer reads through the harness (`mia-harness`, the dependency of `mia-buffers`), so it needs the
  release that reads shards. The client's dependency names that release as its lowest.
- A trainer with an older harness gets `NotStaged` for every sample of a sharded volume, because that
  harness looks for a file per chunk. It never reads fill values. The rollout checks this once (§8).
- The harness imports `numcodecs` (to compress a chunk) and `google-crc32c` (the index's checksum). Both are
  in its environment already as zarr's own dependencies, and its package names them as its own.

## 6. What changes and what does not

| | changes | stays |
| --- | --- | --- |
| harness `pyramid.py` | arrays are created with shards; the writer hands each chunk to the shard writer; `locate` checks presence by the index for an array that has shards | what is read from the source and in which order, downsampling, levels, geometry, metadata under `attributes.mia` |
| harness, new `shard.py` | the index's layout, the appending writer, the reading of an index | |
| harness `check.py`, `stage.py`, `tensorize.py` | nothing | coverage and the geometry check go through the reader |
| harness `STAGE_VERSION` and its guard | 3; the digest takes the shard shape | |
| snippets `SPEC.md` | the layout and what `NotStaged` checks | the reader contract, the commands |
| `mia-harness`, `mia-buffers` on PyPI | a release each; the client's lowest harness | the client's interface |
| this repository | `docs/development.md` where it says a deep crop touches four chunk files per plane | the planner, the estimate of staged bytes, artifact ids, registration, the keeper, the page |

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

The existing tests of the writer, the reader, the stage command and the tensorizers pass unchanged where they
compare values.

## 8. Rollout

1. **Before the build (done 2026-12-15):** two staged volumes, one of 256-plane crops at one level and one
   of 32-plane crops at two levels, were copied into shards and the user opened the copy in Neuroglancer. It
   works. A volume with one level loads very slowly, since there is no coarser level to show first, which the
   user accepts. The copies were made by a script kept beside them (`to_shards.py`: a chunk file of today is
   a shard's chunk byte for byte, so it appends the files and writes the indexes), which also read both
   layouts through zarr and found every value equal. The script is for the mockup and is no part of the
   harness or of this repository. The copies are in a folder of their own outside the installation's roots,
   which Fileglancer serves: nothing registers them and no buffer reads them.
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
   - a trainer with the harness release of today gets `NotStaged` from a version 3 volume.
5. It reaches prod as every harness change does (AGENTS.md: A harness change reaches prod through dev's fork),
   before a release of this repository that needs it.

### 8.1 Checked by hand ahead of the rollout (2026-12-15)

With the harness's branch of the snippets `dev` (`sharded-staging`), outside the installation:

- The metadata of an array the harness creates is, key for key, that of the mockup opened in Neuroglancer.
- `harness stage` and `harness check-stage`, run by hand on a copy of the cached files of a record that a
  round staged the same day under version 2 (32-plane crops, levels 1 and 2, one label), pass. Beside the
  volume the harness of version 2 writes from the same inputs: the same samples, the same crop boxes byte for
  byte, every array's values and written chunks equal, 55 files where version 2 writes 3,751, and 59 s where
  version 2 takes 81 s on the same host.
- One crop of 256 planes off the chunk grid (1,024 chunks, 98 MB of 16-bit noise), written to the shared file
  system by the stage writer: 4 files in 2.0 s, read back by zarr in 0.2 s, every value equal.
- The harness of staging version 2 raises `NotStaged` for a sample of a sharded volume; the branch reads it.
- Samples per second of one process over the shared file system, every planned sample of an artifact located
  and read at each of its levels, raw and labels, through the branch's reader. The files had been read
  shortly before, so both columns have the client's cache on their side:

  | crops | voxels read per sample | a file per chunk | shards |
  | --- | --- | --- | --- |
  | planes, three levels, three channels and a label | 1 M | 28 to 30 | 29 to 32 |
  | 32 planes, two levels, a label | 8 M | 3.0 to 4.0 | 11.7 |
  | 256 planes, one level, five labels | 101 M | 0.33 to 0.42 | 1.2 |

### 8.2 The live check on the development installation (2026-12-15)

The installation's harness checkout was put on the branch's commit, and a new round was run on the two
buffers the crops spec's live check left serving: one whose definition selects three 2D and three 3D records
at 32 planes with `levels: [1, 2]`, and one of a single 3D record at 256 planes with one level. Every stage
job ran the branch's harness and its `check-stage` passed; both rounds serve beside their version 2 versions,
and the page's Next crop draws from the new versions and from the old ones.

| record | files, version 2 | files, shards | stage job, version 2 | stage job, shards |
| --- | ---: | ---: | ---: | ---: |
| 3D, 256 planes, five labels, read by range from its source | 26,519 | 77 | 477 s | 241 s |
| 3D, 32 planes (ssTEM) | 3,979 | 118 | 130 s | 120 s |
| 3D, 32 planes (X-ray) | 3,751 | 55 | 78 s | 42 s |
| 3D, 32 planes (confocal) | 2,317 | 105 | 93 s | 183 s |
| 2D, 45 channels | 11,069 | 3,709 | 143 s | 120 s |
| 2D | 285 | 223 | 12 s | 14 s |
| 2D | 151 | 73 | 16 s | 12 s |

The version 2 rounds ran an earlier commit of the harness, so a job's time is not the layout's alone. The
confocal record's job used the same CPU time and read the same bytes from its host in both rounds: the time
it lost was spent waiting for the download. A shard holds one channel, so the record of 45 channels keeps a
third of its files.

Still owed from step 4: Neuroglancer on a volume a round staged, and samples per second measured through the
installation.

## 9. Decisions

**The user's (2026-12-15):**

- Staged chunks are kept in Zarr v3 shards, and the stage job writes a shard by appending.
- Every volume is laid out in shards, 2D included: one layout and one writer.
- Neuroglancer is checked on a mockup of the layout before the build (step 1 of §8): checked, it works.
- No conversion of staged volumes is built into the system: "it has to be done outside the system, or not at
  all". The spec takes "not at all": every record is staged again from its source. A conversion outside the
  system would have to write, by hand, the record a stage job and its check leave (`stage.json`: the artifact
  id, the hashes of the arrays' metadata, the check's result) for a round to take the artifact it finds.
- A shard is 64 planes by 4 × 4 chunks, a slab of 64 × 1,024 × 1,024 voxels (z, y, x): about 8 files for a
  256³ crop, a 16 KB index. The other choice was 256 planes by 4 × 4: about 3 files, and a 64 KB index that
  every read of a plane crop from a stack would also pay. Changing it later stages every volume again.

Nothing is left to decide.
