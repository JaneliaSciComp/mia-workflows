# MIA: one place that names every directory, a share laid out to be read, and a disk that cannot fill unseen — Spec

**Status:** v0.1 · 2026-12-19 · draft, not approved. The direction is the user's (2026-12-19): every part of the
code takes its directories from the same settings, so that a directory can be moved; a one-time offline script
reorganises the share, tested on dev and then run on prod; names say what a directory holds (`raw`, `staged`),
and directories that exist once do not sit among directories that exist once per subject. What is marked *call*
is the author's, and §9 lists the decisions that are the user's to make. Rests on the
[job records](2026-11-14-job-records.md) spec (a job's address is its workspace relative to the work root) and
the [stage on demand](2026-11-20-stage-on-demand.md) spec (the raw quota is where staging waits and the keeper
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
4. **The share's free space is something the installation knows.** Low space is a finding of the repair agent,
   a wait for staging and for new dataset jobs, and a figure on the page.
5. **What a job downloaded for itself does not outlive the job.**

**Not goals.** Moving the code (`releases/`, `current`, the harness checkout): their environments hold absolute
paths and would be installed again for no gain. Moving `state_root` or the host-local root. A size for the work
root on the page: it is a walk of millions of files.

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
- **The worker sandboxes** (`mia_ops/services.py`) bind what the layout says a service writes and reads. mia-data
  gets the raw cache only because it lies in the work root today; it gets `raw_root` read-write by name.
- **Job mounts** (`jobspec.py` of both packages) take their paths from the layout.
- **The job runner** takes `records_root` beside `work_root`. A job's address stays its workspace relative to
  `work_root`, and it refuses a job that would get `records_root` writable, as it does `_jobs` today.
- **buffer-api's lookups** of a subject's or a case's records (`issue-<N>/<round>`, `repair/case-<id>`) call the
  layout, and so does the page's parsing of an address (`job.js`, `operations.js`: the pattern is served with
  the roots, not written in the module).
- **`mia up`'s checks** (`cli.py` of both packages) walk the layout's directories: each exists, is writable by
  the service that writes it, and none is inside another service's writable bind that it should not be in.

A test reads every module of the five packages and fails on a string joined onto a `paths` root outside
`mia_core/layout.py` (*call*: by the AST, not a text match, so a comment cannot trip it).

**What a setting cannot move.** Three places are stored as absolute paths in things this change does not
rewrite, and moving them stays out of reach of a setting alone:

- `work_root`: workspaces are in workflow state (§4).
- `staged_root`: a pyramid's path is in the ledger's volumes and in every descriptor a trainer was handed.
- `state_dir`: a round's checked binding is in workflow state by path.

Every other directory of the table moves by a setting and a rename while the services are down. §9 asks whether
the staged root should become movable now.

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
  of today come from the first through the layout's defaults; the new places from the second. It does nothing
  the two files do not imply, and a setting that is the same in both moves nothing.
- **It refuses to start** unless: no service of the installation is alive and Temporal is down; no lock is held
  under the host-local root; the operator has passed the list of the installation's live cluster jobs and it is
  empty; each new place is on the same filesystem as its old one; and no new place exists with something in it.
- **Every move is a rename of a whole directory.** About ten renames for the main services and one for the
  snippets service: no file is copied and none is read, so it takes seconds whatever the directories hold.
- **Without `--apply` it prints the moves** and what it found that no setting names. With it, it writes each
  move to a journal on the host-local root before making it. A move whose source is gone and whose destination
  is there counts as made, so a second run finishes a first. `--undo` makes the journal's moves backwards.
- **It writes no ledger row and no workflow state.** A raw cache's row holds its path; buffer-api's asset sync
  finds each cache at its new place and writes the row, as it does for any cache it finds.
- **`--check`, after the services are up,** asks buffer-api: every raw row's path is under `raw_root`; a job
  record of each kind opens by its address; the snapshot of the snippets commit a resting round pins exists;
  no name is left in `work/` but subjects, `repair` and `test-pr`.

Open rounds need no preparation: a round that waits holds workspaces, and those do not move. A job that runs
has its mounts under the old names, which is why the list of live jobs must be empty.

### 5.4 The share's free space

`shutil.disk_usage(<a root>)` asks the file server what `df` asks: one call, no walk. On that installation it
read 0 bytes when writes failed and 1.9 TiB a minute after the clean-up, so the limit that stops jobs is the
one it sees. It counts every writer on the share, which is the space our jobs can use.

- **A setting:** `quota.free_bytes`, the least free space the installation works with (*call*: default 0, which
  is off; 200e9 on the installations).
- **A finding.** The repair agent's pass reads the free space of each root's filesystem, once per filesystem.
  Under the limit it is a service finding, and the agent leaves every subject alone, as it does behind a worker
  that is down. No case is opened for a disk.
- **A wait.** `check_quota` answers "wait" when the raw root's filesystem is under the limit, with the reason,
  on the timer that already looks at the quota. The job runner refuses to submit a job while its work root's
  filesystem is under the limit, with an error Temporal retries: no workflow gets a new wait.
- **A figure.** buffer-api serves the free and total bytes of each root's filesystem with the quotas, and the
  Cache page shows one meter per filesystem beside the raw and staged ones.
- **The keeper evicts for space too.** Its target today is the quota less the headroom. With the share under
  the limit it evicts unreferenced assets past the hold as if the quota were what the cache holds now.

A quota per user or group, set apart from the share's, would not show in this figure. None is in force there.

### 5.5 What a job leaves

- **Built, on the branch `drop-private-caches`:** when the wait sees a job end, the job runner removes every
  `cache-private` directory under the workspace and every `staging` directory that holds only `blocks`.
- **Not covered:** a job killed because its lock was lost and a job whose wait was cancelled keep theirs.
  *Call:* leave it, and look at the size of such leftovers a month after the release.
- **The copies jobs read are never removed.** The keeper removes a directory under `inputs/` that no job
  mounted for `quota.hold_hours` and that no open round pins (*call*: both conditions; each copy is made again
  from the mirror or the harness checkout when a round asks for it).

### 5.6 The quotas of an installation

A config change, no code: `quota.raw_bytes` is set to what the share can give. On that installation: 1.5e12,
against 1.15 TB held and 1.9 TiB free.

## 6. Rollout

Each step is a release or a hand step of its own, in this order.

1. **Merge `drop-private-caches`** onto `dev`, restart dev. Nothing to move.
2. **The settings module** (§5.1) on a branch, merged onto `dev`. With no new setting in `mia.yaml`, every path
   is what it was: the checks are that dev's rounds, the page's links and `mia up` behave as before.
3. **Free space** (§5.4) and the keeper's care of `inputs/` (§5.5) on branches, merged onto `dev`.
4. **The script, on dev.** Stop dev, write the new settings into dev's `mia.yaml`, add the new directories to
   the csub base policy's allowed roots, run the script, start dev, run `--check`. Then one dataset round and
   one buffer round from start to end, one resumed round that was waiting before the move, and a client read
   of a version staged before it. Then `--undo` and the old `mia.yaml` once, to see the way back work, and the
   move again.
5. **Prod.** One pull request, tag and release (steps 1 to 3 change nothing on disk). Then, at a time with no
   job on the cluster: the before picture, `mia down` including Temporal, the new `mia.yaml` (the settings of
   §5.2, `quota.raw_bytes`, `quota.free_bytes`), the allowed roots, the script, `mia up`, `--check`, and the
   checks after any restart.

The way back from step 5 is `mia down`, `--undo`, the old `mia.yaml`, `mia up`: the release itself reads either
layout.

## 7. Tests

- The layout: each directory from a `paths` block with and without the new settings; the test of §5.1 that no
  other module joins a name onto a root.
- The script, on a directory tree made in the test: the moves it prints, a run cut off half way and finished by
  the next, `--undo`, and each refusal of §5.3.
- Free space, with the reading injected: the finding, `check_quota`'s wait and its end, the keeper's target.
- The keeper and `inputs/`: a copy an open round pins stays, an old one nobody pins goes.

## 8. What this leaves

- The word `issue` in a subject's directory and in every job address (§4, B).
- The staged root, the work root and the state directory are not movable by a setting (§5.1).
- The size of the work root is on no page. After §5.5 what is left in a workspace is small: on that
  installation about 0.3 TiB remained outside the raw cache.

## 9. Decisions that are the user's

1. **Do the subject directories keep their name and place** (A), or are they renamed by kind (B), at about
   three times the work and with links or a translation that stays for as long as old workflows live?
   *Proposed: A.*
2. **Should the staged root become movable now?** It means storing a pyramid's path relative to the root and
   joining it where a sample is handed out, for rows and descriptors that exist: the ledger's volumes, draws
   and frozen lists would be read under both forms. *Proposed: no; nothing moves it.*
3. **`quota.free_bytes`.** *Proposed: 200e9 on both installations.*
4. **`quota.raw_bytes` on prod.** *Proposed: 1.5e12.*
5. **`retired/`:** moved aside by the script and deleted by hand after a look, or deleted by the script?
   *Proposed: moved aside.*
