# MIA: a copy that nothing uses is removed — Spec

**Status:** v0.3 · 2026-12-19 · approved by the user 2026-12-19 as summarised in §3; v0.2 and v0.3 add what two reviews
of the build found (the wait before the first removal, a held lock is skipped, §5's wording). The question is the user's
(2026-12-19): directories that only ever grow, before they get out of hand. It takes up what the
[share layout](2026-12-19-share-layout.md) spec left open (§8 there: the lifecycle of the copies jobs read).

## 1. Intent

The copies that jobs mount read-only (the snippets, the snippet catalog, the harness and the dataset catalog,
each at one commit) stop piling up. One that nothing has used for 30 days is removed, and one that is needed
again is made again. Nothing has to be operated, and no directory is laid out differently.

## 2. What was measured

On the dev installation, 2026-12-19, under `inputs/`:

| Kind | Copies | One copy | Together, about |
|---|---|---|---|
| snippets | 867 | 11 MB in 1,100 files | 10 GB in 955,000 files |
| dataset catalog | 54 | 14 MB in 2,200 files | 0.7 GB in 119,000 files |
| harness | 50 | 0.1 MB in 18 files | small |
| snippet catalog | 5 | 2 MB in 750 files | small |

- Of the 867 snippets copies, 116 are pinned by a round at all, 107 by the newest round of a subject, and 757
  neither by a newest round nor by a round of the last 14 days. Most are the heads of snippet pull requests,
  copied once for a test.
- The prod installation holds 1,583 snippets copies.
- Listing is not the problem yet: a directory of 6,000 entries lists in 0.1 s. The number of files is what a
  backup, a `du` or a move of the share pays for.

Every copy is an extract of one git commit, from the bare mirror the installation keeps or from the harness
checkout. The functions that make one (`archive_snapshot`, `harness_snapshot`, `snippets.catalog`) return the
copy that is there or make it, one caller at a time under the lock `snapshot/<commit>` on the host-local root.

## 3. Design

1. **Every use makes the copy when it is missing.** A job is given a copy by the function that makes it, never
   by its path alone. Where code reads a copy by path today (an agent job's snippets copy, a buffer round's
   read of a record from its catalog copy), it asks that function first. The look at a job's hosts reads no copy.
2. **Every use is noted.** The function that returns a copy sets the copy directory's modification time to
   now. A copy's time is then when it was last given out, and for copies that exist today when they were made.
3. **The keeper removes a copy that was not used for 30 days.** The buffers worker's keeper is the one that
   deletes in the caches, and it gets this as one more step of its pass, for all four kinds.
   - The 30 days are a constant in the code. A job is given its copy when it is submitted and runs 48 hours at
     most, which leaves four weeks for its wait in the cluster's queue. Nothing here limits that wait: a job
     that waited longer would find no copy and fail, as a job does that could not start.
   - A copy's time says when it was last given out only since uses are noted. The keeper's first pass writes
     down when that was (`<state_dir>/keeper/copies-noted-since`), and no pass removes a copy until 30 days
     later. A job that was given a copy before, by code that noted nothing, has long ended by then.
   - Only a directory named after a commit is a copy, and only a hidden directory `.<commit>.gone` that is no
     link is what a removal left. Anything else in the four directories stays.
   - The keeper tries the commit's lock once and leaves the copy for the next pass when it is held. Under the
     lock it looks at the copy's time again, renames the copy to a hidden name, looks once more, and puts it
     back if it was used meanwhile. It deletes the hidden directory after it gave the lock back. A use that
     finds no copy waits for the lock and makes one.
   - A use notes itself without the lock, so that a hundred rounds that start on one commit do not wait for
     each other. What that leaves open: a use that falls between the keeper's two looks at a copy nothing was
     given for 30 days finds the copy away for the moment of the rename and back, and a read in that very
     moment fails, and its step with it. A keeper that is cut off in that moment leaves the copy hidden, and the next use
     makes one.
   - A hidden directory left by a pass that was cut off is deleted by the next.
   - A pass stops starting removals after ten minutes, so that the first passes on an installation with
     thousands of old copies stay within the keeper's time. The rest goes with the following passes.
   - The pass's report names what it removed (`removed_copies`), the Cache page shows it with the other
     removals, and a dry run only reports.

## 4. What stays

- **A round's state directory.** It holds the round's pins, the dataset's record and bindings, a buffer's spec
  and plan. Later rounds and serving versions read them, and nothing can make them again.
- **The job runner's id files.** One small file per job, opened by name.
- **The mirrors.** A copy is made from them.
- **How directories are laid out.** `work/`, the records, the raw cache and the crops hold one entry per
  subject or record, as many as the catalog has datasets. Nothing lists them but a person.

## 5. What cannot be made again

A commit that is on no branch any more: the head of a pull request that was pushed over or closed unmerged.
The mirror fetches branches and prunes. A prepared dataset names the commit its snippet was merged as, which
is on `main` and stays. Only a round that is resumed on a head that is gone asks for its copy; it fails saying
that the commit cannot be archived, and a Restart pins anew.

The same holds of a catalog commit that is no longer on a branch of the catalog, and of a harness commit that
is no longer in the harness checkout: both are there as long as nobody rewrites those histories, which merges
by merge commit never do.

A timeline entry or a job's workspace that links a copy links nothing once the copy is removed.

## 6. Tests

- A copy that is returned has the time of the call; one that is missing is made.
- An agent job, a crop job, the look at a job's hosts and a buffer's read of a record each work with every copy
  removed.
- The keeper removes a copy older than 30 days and leaves a younger one, a hidden directory in the making
  (`.<commit>.tmp`) and everything outside the four directories; a dry run removes nothing and reports the same.
- A copy that is used between the keeper's look and its rename is put back.
- A hidden directory left by an earlier pass is deleted.
- A pass that is out of time removes nothing more and reports no error.
- No copy is removed until uses were noted for 30 days, and a dry run does not start that time.
- A copy whose lock is held is left without a wait; one that fails is an error entry and the next is tried.
- A buffer round reads a record in a thread of its own.

## 7. Rollout

Nothing by hand, and no job has to end before the restart. The keeper's first pass after it writes down since
when uses are noted. Thirty days later its passes remove what was given to nothing in that time, as many
copies a pass as ten minutes allow, and the report says which.

The move script's `--check` no longer names a copy that a round pins and that is missing: such a copy is made
again by whatever needs it.

## 8. Approaches

- **Remove what was not used, make again what is needed** (this spec). No state of a pull request or a round
  is read, and a wrong removal heals at the next use.
- **Remove only what no round pins.** It needs the state of every pull request and of every round, and a copy
  removed wrongly stays missing. Not taken.
- **Nest the copies in bins by the first characters of the commit.** The files stay. Not taken.
