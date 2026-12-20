# MIA: one place that names every directory, a share laid out to be read, and a disk that cannot fill unseen — Spec

**Status:** v0.5 · 2026-12-19 · approved 2026-12-19 with the defaults of §9. v0.5 takes in a second review, of
the plan, whose five findings were each checked against the code and hold: what each worker's sandbox binds
(§5.1), what the script may retire (§5.3), and which roots the headroom is for, where the reservation says it
and which job is never held (§5.4). v0.4 makes free space one limit enforced in one place (§5.4, the user's,
2026-12-19): the headroom the quotas already have, asked at the reservation every job takes; `quota.free_bytes`,
the wait in `check_quota`, the keeper's eviction for a shortfall and the repair agent's finding are gone. The
plan is `docs/plans/2026-12-19-share-layout.md`; its last section says what it settled (the layout is the
`paths` block itself). v0.2 took in a review of v0.1, whose seven findings were each checked against the code
and hold (§5.1, §5.3, §5.4, §5.5). The direction is the user's (2026-12-19): every part of the code takes its
directories from the same settings, so that a directory can be moved; a one-time offline script reorganises the
share, tested on dev and then run on prod; names say what a directory holds (`raw`, `staged`), and directories
that exist once do not sit among directories that exist once per subject. What is marked *call* is the author's,
and §9 lists the decisions that were the user's, as decided. Rests on the [job
records](2026-11-14-job-records.md) spec (a job's address is its workspace relative to the work root) and the
[stage on demand](2026-11-20-stage-on-demand.md) spec (the raw quota is where staging waits and the keeper
evicts).

## 1. Intent

An installation keeps everything it writes on one share, and nobody could say what filled it. The share reached
0 bytes free, every job failed with an error that named something else, and the page still showed the raw cache
at a third of its quota. The figure was right. The space was somewhere no quota counts and no page shows.

Three things follow. The code names each directory in one place, so that a directory can be moved by a setting.
The share gets a layout a person can read. And the installation looks at the free space of the share it writes
to, says so when it runs low, and stops starting work it cannot finish.

## 2. What happened

All figures are from one installation, 2026-12-19, and its share of 10 TiB, which other groups also write to.

**Where the space was.** The installation's tree held 3.79 TiB, 3.3 TiB of it in the work root:

| In the work root | Size | What it is |
|---|---|---|
| `issue-<N>/` (2,537) | about 2,000 GiB | one per dataset, buffer or request: its rounds' job workspaces |
| `_cache/<record>/` | 1,071 GiB | the raw cache |
| `_snapshots/<sha>/` | 15 to 30 GiB | a copy of the snippets repo per commit, about 750 of them |
| `_buffers`, `_judge-eval`, `cleaner` | about 3 GiB | named by no code |
| `_harness`, `_catalog`, `_jobs`, `_evidence`, `repair` | under 1 GiB each | |

**What filled the workspaces.** A job that gets the raw cache read-only keeps what it fetches in
`<workspace>/cache-private`. In the 30 largest subject directories (930 GiB), such directories held 894 GiB:
660 from match jobs, 167 from debugger jobs, 67 from crop jobs. Nothing removed them, and no later job read one.
Removing them from every ended job freed 1.9 TiB.

**What the installation saw.** The ledger's sum for the raw cache was 1,149 GB and `du` gave 1,150 GB: the page
was right about what it measures. The quotas (3 TB raw, 1 TB staged) are compared with the ledger's sums and
never with the share, so the keeper found nothing over quota and evicted nothing. In the hours with no space,
28 datasets of a buffer round failed ("stage.json is missing", "Disk quota exceeded"), dataset rounds stopped,
and the repair agent opened 66 cases, most of them a diagnosis job each, on datasets whose only problem was the
disk. Its own case directories could not be written.

**Why nobody could find anything.** The raw cache has no setting in that installation's `mia.yaml`: the buffers
code defaults `paths.raw_root` to `<work_root>/_cache`, and mia-data writes to `<work_root>/_cache` without
reading the setting. Ten fixed names are joined onto the work root across the packages (`_cache`, `_snapshots`,
`_snippet_catalogs`, `_harness`, `_catalog`, `_evidence`, `_jobs`, `repair`, `cleaner`, `test-pr`), and
`issue-<N>` is built in five places, so ten kinds of directory lie beside 2,537 subject directories.

## 3. Goals

1. **One module names every directory.** No other module joins a fixed name onto a root. Every directory an
   installation writes is a setting with a default, and mia-data, mia-buffers, autodev, the job runner, the
   page's links and the `mia` command read the same one.
2. **A layout a person can read.** Data, job workspaces, job records and the copies jobs read are apart, each
   under a name that says what it is. A directory that holds one entry per subject holds nothing else.
3. **One offline script moves an installation from the layout of today to the new one.** It runs with the
   services down, moves by renaming, changes nothing it cannot put back, and is tested on dev first.
4. **The share's free space is something the installation knows.** While it is low no job is started, and the
   page shows the figure.
5. **What a job downloaded for itself does not outlive the job.**

**Not goals.** Moving the code (`releases/`, `current`, the harness checkout): their environments hold absolute
paths and would be installed again for no gain. Moving `state_root` or the host-local root. A size for the work
root on the page: it is a walk of millions of files. Removing the copies jobs read (§8).

**What would make this a failure.** A round that was open before the move and cannot go on after it. A trainer
whose samples no longer open. A ledger row written by hand. A second layout that lives beside the first.

## 4. Approaches

The settings module, the free-space check and the script are needed whichever way the share is laid out. The
choice is what happens to the 2,537 subject directories.

**A. Everything moves out from among the subject directories; they keep their name and place.** *(the author's
pick)* The raw cache, the job records, the copies jobs read and the evidence each move to a directory of their
own. `work/` is then job workspaces and nothing else. Nothing stored changes: a workspace's absolute path is in
the state of every open and resting workflow (`DatasetState`'s tested sets, the judge's evidence, a job's
arguments), a job's address is `issue-<N>/<round>/<job>` in the ledger's transfers, in cases and in the links of
timeline entries, and all of them stay true. Open rounds go on after the move. The word `issue` stays in the
directory name.

**B. The subject directories are renamed too**, to `work/datasets/<N>/`, `work/buffers/<N>/`,
`work/requests/<N>/`. The names are better. But every stored workspace path and every stored address then
points at a place that is gone. Temporal histories cannot be rewritten, so either the old `work/issue-<N>`
names stay as links for as long as any workflow that knew them lives (datasets rest for months), or every
activity that takes a path from workflow state translates it, and the page and the ledger's links are
translated for ever. The kind of subject is not in an address, so the translation needs the ledger. This is
about three times the work of A and puts every dataset waiting at `review` at risk for a better word.

**C. Links only.** Leave everything where it is and add well-named links (`raw -> work/_cache`). No code
changes, and nothing is fixed: two names for each place, and the next person still finds twelve kinds of
directory in one.

A is chosen: it gives the layout of §5.2 without touching anything a workflow, a trainer or the ledger holds.
B can follow later on the same settings module if the word matters enough.

## 5. Design

### 5.1 One module names every directory

`mia_core/layout.py` holds a `Layout`: built from a service's `paths` block, with one property per directory
and one function per directory that is named by an id (`workspace(number, round_id)`, `raw(record)`,
`snippets_snapshot(sha)`, `harness_snapshot(commit)`, `catalog(ref)`, `record_file(address)`,
`evidence(issue)`). Each config class exposes it as `cfg.layout`. The fixed names of today become the defaults
of settings, so a `mia.yaml` that sets none of the new ones describes the layout of today, and the change can
be released before anything moves.

| Setting (`paths.`) | Holds | Default | Named today by |
|---|---|---|---|
| `work_root` | job workspaces: `issue-<N>/<round>/<job>/`, `repair/case-<id>/<job>/`, `test-pr/` | required | five modules |
| `records_root` | job records, `<address>.json.gz` | `<work_root>/_jobs` | `mia_core.jobrecord` |
| `raw_root` | the raw cache, `<record>/` | `<work_root>/_cache` | mia-data (fixed), mia-buffers (setting) |
| `staged_root` | pyramids | required | setting |
| `storage_root` | prepared datasets | required | setting |
| `inputs_root` | read-only copies jobs mount: `snippets/<sha>`, `snippet-catalogs/<sha>`, `harness/<commit>`, `catalog/<ref>` | see below | mia-data, mia-buffers |
| `evidence_root` | what a judge saw, per snippets issue | `<work_root>/_evidence` | mia-data (fixed), autodev (`agent.evidence_dir`) |
| `state_root`, `local_root` | as today | | setting |

With `inputs_root` unset, the four kinds of copy stay at `<work_root>/_snapshots`, `_snippet_catalogs`,
`_harness` and `_catalog`: the names differ from the new ones, so the default is per kind, not one join.
`agent.evidence_dir` stays as a deprecated name for `paths.evidence_root`.

What follows from the settings and is not written twice:

- **The roots that take `{path, url}`** (`ROOTS`) gain `records_root` and `raw_root` for every service, so the
  page's folder links come from the same setting.
- **The worker sandboxes** (`mia_ops/services.py`) bind what one table beside the layout says each service
  writes and reads. Today a worker reaches the raw cache, the records, the copies and the evidence only because
  they lie in its work root; once they have roots of their own, each is bound by name:

  | Worker | Read-write | Read-only |
  |---|---|---|
  | mia-data | work, raw, records, inputs, evidence, storage | the harness checkout |
  | mia-buffers | work, raw, staged, records, inputs | storage, the harness checkout |
  | autodev | its work root, its records | |

  A records root that is not bound would lose records without an error, since writing one is best effort. The
  lock directory is bound as today, never the whole host-local root.
- **Job mounts** (`jobspec.py` of both packages) take their paths from the layout.
- **The job runner** takes `records_root` beside `work_root`. A job's address stays its workspace relative to
  `work_root`, and it refuses a job that would get `records_root` writable, as it does `_jobs` today.
- **buffer-api's lookups** of a subject's or a case's records (`issue-<N>/<round>`, `repair/case-<id>`) call the
  layout, and so does the page's parsing of an address (`job.js`, `operations.js`: the pattern is served with
  the roots, not written in the module).
- **`mia up`'s checks** (`cli.py` of both packages) read the same table: each directory a service uses exists,
  and each it writes is writable.

- **What a public pull request may not name** (`Activities._private` in `mia_data/activities.py`) is every
  directory of the layout and the host of every root's URL. Today it lists the work root, which covers the raw
  cache, the records, the copies and the evidence only because they lie inside it.

A test reads every module of the five packages and fails on a string joined onto a `paths` root outside
`mia_core/layout.py` (*call*: by the AST, not a text match, so a comment cannot trip it). A second builds a
config with every root outside the work root and checks that a fix naming any of them, or a URL's host, is
refused.

**Services must agree.** A service's `paths` block may override the shared one, so one class does not make one
layout: mia-data and mia-buffers could still resolve two raw caches. `mia up` and the script load every
service's layout and refuse to go on unless the services that share a directory name the same one: `raw_root`,
`storage_root`, `inputs_root`, `evidence_root` and `records_root` between mia-data and mia-buffers, the
snippets service's records root against what buffer-api reads as `snippets_work_root`'s, and `evidence_root`
between mia-data and the snippets service.

**What a setting cannot move.** Three places are stored as absolute paths in things this change does not
rewrite, and moving them stays out of reach of a setting alone:

- `work_root`: workspaces are in workflow state (§4).
- `staged_root`: a pyramid's path is in the ledger's volumes and in every descriptor a trainer was handed.
- `state_dir`: a round's checked binding is in workflow state by path.

Every other directory of the table moves by a setting and a rename while the services are down.

### 5.2 The layout

```
<share>/
  mia.yaml
  releases/<tag>/   current -> releases/<tag>      code, as today
  mia-snippets/                                     the harness checkout, as today
  raw/<record>/                                     the raw cache                 <- work/_cache
  staged/<levels key>/<record>/<artifact>/          pyramids, as today
  crops/<folder>/                                   prepared datasets, as today
  work/                                             job workspaces, nothing else
    issue-<N>/<round>/<job>/                          as today
    repair/case-<id>/<job>/                           as today
  records/<address>.json.gz                         job records                   <- work/_jobs
  inputs/                                           read-only copies jobs mount
    snippets/<sha>/                                                               <- work/_snapshots
    snippet-catalogs/<sha>/                                                       <- work/_snippet_catalogs
    harness/<commit>/                                                             <- work/_harness
    catalog/<ref>/                                                                <- work/_catalog
  evidence/issue-<K>/                               what a judge saw              <- work/_evidence
  snippets/                                         the snippets service
    work/<owner>__<repo>/issue-<K>/<key>/round-<n>/   as today
    records/                                                                      <- snippets/work/_jobs
  state/<service>/                                  as today
  retired/                                          what no setting names         <- work/_buffers, _judge-eval, cleaner
```

`work/` then holds one directory per subject, plus `repair/` and, where the command was used, `test-pr/`: both
are trees of job workspaces, and their addresses begin with those words. `retired/` is the operator's to look
through and delete; nothing reads it. Records of the old `cleaner` cases stay readable, because they are under
`records/cleaner/`.

### 5.3 The script

`scripts/move_share_layout.py`, run by the operator with the installation's python. It is not imported by any
service and no service runs it.

- **It takes two configs:** the `mia.yaml` the installation ran with and the one it will run with. The places
  of today come from the first through the layout's defaults; the new places from the second. A setting that is
  the same in both moves nothing. It refuses a pair that differs in `work_root`, `staged_root`, `storage_root`,
  a `state_dir` or `local_root` (§5.1, what a setting cannot move), and one whose services do not agree.
- **It refuses to start** unless: no service of the installation is alive and Temporal is down; no lock is held
  under the host-local root; the operator has passed the list of the installation's live cluster jobs and it is
  empty; and each new place is on the same filesystem as its old one.
- **Every move is a rename of a whole directory.** About ten renames for the main services and one for the
  snippets service: no file is copied and none is read, so it takes seconds whatever the directories hold. The
  moves are planned over the distinct directories of all services, so one that two services share is moved
  once, and a directory that any service's old or new config names is never anything but the source or the
  destination of its own move.
- **It retires three names and no others:** `_buffers`, `_judge-eval` and `cleaner`, in the main work root, go
  to `retired/`. Anything else it does not know there is printed for a look and left where it is. It retires
  nothing in another service's work root.
- **Without `--apply` it prints the moves**, what it will retire, what it does not know, and the datasets that
  wait for files a person delivers: the entry that asked for them links the old `incoming` directory, and the
  operator passes the new place on.
- **A journal says what a run is.** `--apply` first writes the whole plan to a journal on the host-local root:
  the installation's name, the hash of each config, and for every move the source, the destination and the
  source directory's device and inode. Then it makes the moves, marking each as made.
  - *A fresh run* has no journal. Every source must exist and every destination must not.
  - *A run with a journal* is a recovery. The configs must hash as the journal says. Each move is then in one
    of two states it accepts: not made (the source is there with the journal's inode, the destination is not)
    or made (the source is gone, the destination is there with the journal's inode). It makes the first kind
    and stops, changing nothing, at any other state.
  - `--undo` reads the same journal and accepts the same two states, backwards.
- **It writes no ledger row and no workflow state.**
- **`--check`, after the services are up,** runs the asset sync through the registry client and waits for its
  answer: the sync is otherwise a step of the keeper's pass and may not have run. It then compares the ledger
  with the disk. Every raw cache on disk has a `ready` row whose path is under `raw_root`, and every such row
  has its directory. Rows at `missing`, `evicted` and `waiting-drop` keep the path they were written with, or
  have none, and are listed apart, not counted as wrong. It also opens a job record of each kind by its
  address, looks for the snapshot of the snippets commit and of the catalog ref that a resting round pins, and
  lists any name in `work/` that is not a subject, `repair` or `test-pr`.

Open rounds need no preparation: a round that waits holds workspaces, and those do not move. A job that runs
has its mounts under the old names, which is why the list of live jobs must be empty.

### 5.4 The share's free space

`shutil.disk_usage(<a root>)` asks the file server what `df` asks: one call, no walk. On that installation it
read 0 bytes when writes failed and 1.9 TiB a minute after the clean-up, so the limit that stops jobs is the
one it sees. It counts every writer on the share, which is the space our jobs can use.

**One limit.** The share keeps `quota.headroom_bytes` free. The setting exists: it is the room the keeper keeps
under each quota for what running jobs still write, and the room kept on the disk is for the same thing. No
setting is added. It is asked of the roots that jobs fill: work, records, raw, staged, storage, inputs and
evidence. The state directory and the host-local root are not among them: a host disk smaller than the
headroom must not stop an installation. Where those roots lie on several filesystems, the one with the least
free space counts.

**One place.** A job is not started while the share has less. buffer-api's reservation, which every dataset
job and every stage job asks for before it is submitted, answers `wait` with the reason, as it does for a full
host, and the look a waiting job repeats (`slot_room`) finds no room until the space is back.

The ledger's reservation says it, not a check in front of it, because the reservation keeps two promises the
wait must not break. A reservation that was already given answers ok again, whatever the disk does meanwhile:
its answer may have been lost on the way. And a job told to wait is noted as waiting in the ledger, the note
is renewed by each look, and the repair agent reads the note: a wait the ledger never heard of would look like
a round that hangs.

A crop job that holds its record's raw lock gives the lock back before it waits, as it does for a full host.
A verify job is never held back for the disk: it follows its crop job with the lock still in hand, mounts no
cache and writes a report, and a wait there would let the lock lapse.

Nothing is refused at submit. A round that reaches the submit holds its raw lock, its slot and its host
reservations, only the wait for the job renews the lock, and a submit retried for hours would start a writer
after another round took the lock.

**One figure.** buffer-api serves the free and total bytes with the quotas, read at most every 30 seconds, and
the Cache page shows them as a meter beside the raw and staged ones, marked while jobs wait for it.

What this does not do:

- **Nothing frees space by itself.** Jobs wait until a person frees some or lowers a quota, after which the
  keeper evicts as it does today.
- **It is a margin, not a promise.** Jobs that run keep writing after the reading, and so do the share's other
  writers.
- **Two more kinds of job are not held:** a snippet developer's and the repair agent's diagnosis. Their
  reservations are answered as with room: their workspaces are small.
- **A root that cannot be read holds nothing.** The figure says that it could not be read.

The quotas stay. They cap what the installation itself takes of a disk it shares; a floor on the free space
alone would let the caches grow until every writer had only the margin left.

### 5.5 What a job leaves

- **Built, on the branch `drop-private-caches`:** when the wait sees a job end, the job runner removes every
  `cache-private` directory under the workspace and every `staging` directory that holds only `blocks`.
- **Not covered:** a job killed because its lock was lost and a job whose wait was cancelled keep theirs.
  *Call:* leave it, and look at the size of such leftovers a month after the release.

### 5.6 The quotas of an installation

A config change, no code: `quota.raw_bytes` is set to what the share can give. On that installation: 1.5e12,
against 1.15 TB held and 1.9 TiB free.

## 6. Rollout

Each step is a release or a hand step of its own, in this order.

1. **Merge `drop-private-caches`** onto `dev`, restart dev. Nothing to move.
2. **The settings module** (§5.1) with its defaults, the privacy check and the agreement between services, on
   a branch, merged onto `dev`. With no new setting in `mia.yaml`, every path is what it was: the checks are
   that dev's rounds, the page's links and `mia up` behave as before.
3. **Free space** (§5.4): the reading, the reservation's wait and the page's figure, on a branch, merged onto
   `dev`.
4. **The script, on dev.** Stop dev, write the new settings into dev's `mia.yaml`, add the new directories to
   the csub base policy's allowed roots, run the script, start dev, run `--check`. Then one dataset round and
   one buffer round from start to end, one resumed round that was waiting before the move, a buffer that
   waited for delivered files before it, and a client read of a version staged before it. The rehearsal also
   stops a run half way (a move refused by a directory made in its way) and finishes it with a second run, and
   runs `--undo` with the old `mia.yaml` once before the final move.
5. **Prod.** One pull request, tag and release (steps 1 to 3 change nothing on disk). Then, at a time with no
   job on the cluster: the before picture, `mia down` including Temporal, the new `mia.yaml` (the settings of
   §5.2, `quota.raw_bytes`, `quota.headroom_bytes`), the allowed roots, the script, `mia up`, `--check`, and the
   checks after any restart.

The way back from step 5 is `mia down`, `--undo`, the old `mia.yaml`, `mia up`: the release itself reads either
layout.

## 7. Tests

- The layout: each directory from a `paths` block with and without the new settings; no other module joins a
  name onto a root; the privacy check with every root outside the work root; services that disagree are
  refused by `mia up` and by the script.
- The script, on a directory tree made in the test: the moves it prints; a fresh run; a run cut off half way
  and finished by the next; a recovery under another config, with a destination that is not the journal's
  directory, and with both source and destination present, each refused; `--undo`; each refusal to start; a
  pair of configs that moves a root which cannot move.
- Free space, with the reading injected: a first reservation is told to wait, holds nothing and is noted as
  waiting; the look finds no room and renews the note until the space is back; the same reservation then
  succeeds; a reservation already given answers ok while the share is short; a verify job is not held; the
  host-local root and the state directory are not read; a root that cannot be read holds nothing.

## 8. What this leaves

- The word `issue` in a subject's directory and in every job address (§4, B).
- The staged root, the work root and the state directory are not movable by a setting (§5.1).
- The copies jobs read (`inputs/`) are never removed: 15 to 30 GiB there. They cannot simply be evicted. A
  buffer reads a record from its round's catalog copy by path and never makes the copy again, a serving buffer
  may need it for a rebuild months later, a stopped dataset resumes with its pins, and nothing records when a
  copy was last mounted. Their lifecycle is a design of its own.
- Two reads that no worker's sandbox reaches, before the move and after it: the buffers worker reads the
  snippets service's job records (`_slot_record` in `mia_buffers/sweep.py`), and the snippets service's
  worker looks for an issue's evidence folder (`evidence_folder` in `autodev/agent.py`). Seen on dev,
  2026-12-19: neither worker's sandbox holds the directory. Each is a read-only row of the table in §5.1 when
  it is taken up.
- The size of the work root is on no page. After §5.5 what is left in a workspace is small: on that
  installation about 0.3 TiB remained outside the raw cache.

## 9. Decisions that were the user's

Decided 2026-12-19, each as proposed.

1. **The subject directories keep their name and place** (§4, A).
2. **The staged root does not become movable now.**
3. **No setting is added for free space** (decided again 2026-12-19, in place of `quota.free_bytes`):
   `quota.headroom_bytes` is also the room the share keeps, 200e9 on both installations.
4. **`quota.raw_bytes` on prod is 1.5e12.**
5. **`retired/` is moved aside by the script** and deleted by hand after a look.
