# MIA: one copy of each catalog record in the ledger — Spec

**Status:** v0.3 · 2026-11-26 · approved 2026-11-26 as v0.2, built the same day; v0.3 changes §6.4 and §8 for a
reason found while building, which the user has not yet seen. The direction (store each record body once and keep every
synced ref) and the way an existing ledger is converted (by the operator, with the services down, never by a
start) are the user's decisions; what is marked *call* is the author's. Built without a separate plan.
Every installation was converted by 2026-12-01. What served only the conversion was then removed (2026-12-04):
the command and its runbook (§6.4, §8), and the reading and writing of a ledger not yet converted.

## 1. Intent

buffer-api's ledger stores the catalog as it was at every synced commit, so that a round, a buffer and a
definition can each name the commit they were made against. It does this by storing every record again on every
sync. The catalog is synced once a day and its records almost never change, so the ledger is now 95% copies of
the same records, and it grows by the size of the whole catalog every day.

The ledger should hold each record body once, however many synced commits contain it, and still answer every
read exactly as it does now.

## 2. What was measured

On a ledger of 552 MB with 31 synced refs (2026-11-26):

| | Now | After this spec |
|---|---|---|
| Ledger file | 552 MB | 57 MB |
| `records` with its index | 528 MB (95.6%) | 16 MB |
| Record bodies | 68,153 stored | 2,296 stored (17 MB) |
| Added by one daily sync | 17.8 MB | 0.54 MB |
| In a year, at today's catalog growth | 10 to 13 GB | about 0.3 GB |
| The 48 timed backups kept | 27 GB | 2.7 GB |

- The 68,153 rows hold 2,296 distinct bodies: in 31 syncs no record changed and none left the catalog.
- Every other table together is 24 MB and grows with the datasets worked on, not with time.
- The "after" column is from running the conversion of §6.4 and §6.5 on a copy of that ledger: 4.4 s to
  convert, 0.8 s to reclaim the space, and all 31 refs read back byte for byte.
- Reads on the migrated copy: all records of a ref 10 ms, one record of a ref 0.4 ms.

## 3. Goals, non-goals, anti-goals

- **Goal:** a record body is stored once per distinct content. A sync adds a small row per record and a body
  only for a record that is new or changed.
- **Goal:** every synced ref stays readable from the ledger. No reader, route, activity or page changes what it
  asks for or what it gets.
- **Goal:** an existing ledger is converted by one command that the operator runs with the services down, and
  the file shrinks. Starting the services converts nothing.
- **Non-goal:** deleting old refs. With bodies stored once a ref costs 0.54 MB, and deleting refs has costs of
  its own (§5, approaches 2 and 3).
- **Non-goal:** the snapshots of the catalog on the work root (one directory per ref, about 14 MB each, never
  deleted), the `draws` table (about 0.5 KB per served sample, kept while its buffer lives), the cadence or
  count of the timed backups, the Temporal database, and a move to another database engine.
- **Anti-goal:** a read that returns a record in any form other than the one stored today, key order included.
  Then nothing that consumes records (the planner, the page, the host lists) has to be checked for depending on
  that form.

## 4. Constraints

- The ledger is one SQLite file on host-local disk, written by one process through one connection.
- Workers reach the records only through buffer-api's routes (`PUT /records/<ref>`, `GET /records`,
  `GET /catalogs`); nothing else opens the file except the timed backup's read-only connection.
- buffer-api cannot sync a ref by itself: a sync reads the catalog repo, which only a worker does. A ref the
  ledger no longer holds is a 409 on the designer's plan until a worker or a person syncs it.
- A ref re-synced after its rows were removed is stamped as the newest, and the page takes the newest as the
  catalog in use. While every ref is kept this cannot happen.
- A restart of buffer-api must lose nothing.
- `mia up` and `mia restart` do not change the shape of stored data (user, 2026-11-26): the conversion is a step
  of its own between `mia down` and `mia up`.
- `mia release <tag>` runs every service's `check` from the new checkout and stops before anything is touched
  when one fails. The buffers `check` needs buffer-api to answer, so a release is made with the services up.

## 5. Approaches

1. **Store each body once, keyed by a hash of its text; `records` keeps ref, id, path and the hash** (chosen).
   No reader changes and no rule decides what may be deleted. Costs one conversion of the table, with the services down.
2. Keep only the newest few refs. Six lines, and the ledger lands near 40 MB. But stored buffers name refs
   weeks old, a page open across a sync names the previous one, the designer's plan cannot sync a missing ref,
   and a re-sync makes an old ref the newest. The number kept only changes how often those happen.
3. Keep the newest few refs and every ref a stored buffer names. Fixes the designer for saved buffers, still
   needs the stamp fixed, and adds a rule ("which refs are still needed") that every new reader has to respect.
4. Compress the bodies in place. About 2.5 times smaller, still one copy per sync, and every read decompresses.
5. Read old refs from their snapshots on the work root. The ledger would depend on a shared directory that
   buffer-api does not otherwise need for a read, and on files that a clean-up may one day remove.

## 6. Design

### 6.1 Tables

```sql
CREATE TABLE IF NOT EXISTS records (ref TEXT, id TEXT, path TEXT NOT NULL, hash TEXT NOT NULL,
                                    PRIMARY KEY (ref, path)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS record_bodies (hash TEXT PRIMARY KEY, data TEXT NOT NULL);
```

- `hash` is the SHA-256, in hex, of the body's stored text: `json.dumps(record)` exactly as `put_records`
  writes it today, keys in the order the record was parsed. Nothing sorts or re-serialises a body, so the text
  that goes in is the text that was there (the anti-goal of §3). That this serialisation is stable from one sync
  to the next is measured: 31 syncs gave 2,296 distinct texts for 2,296 records.
- `records` is `WITHOUT ROWID` (*call*): its rows are small and always found by `(ref, path)` or by `ref`, so the
  primary key is the table and no second index repeats ref and path. Measured 237 B per record per ref, against
  363 B as an ordinary table.
- `record_bodies` is an ordinary table (*call*): its rows are large, and as `WITHOUT ROWID` it measured larger
  (19.9 MB against 17.3 MB) and four times slower to read a whole ref.
- `catalogs` is unchanged.

### 6.2 Writing a ref

`Ledger.put_records(ref, records)` keeps its signature and its return value. In its one transaction:

1. delete the ref's rows from `records`, noting whether there were any;
2. `INSERT OR IGNORE` each body into `record_bodies` under its hash;
3. insert the ref's rows with the hashes;
4. stamp the ref in `catalogs`, as now;
5. if step 1 deleted rows, delete the bodies that no row names any more
   (`DELETE FROM record_bodies WHERE hash NOT IN (SELECT hash FROM records)`).

Step 5 is for a ref synced a second time with other content, which happens when the record parser changes. A
ref synced for the first time, the daily case, replaces nothing and skips it. The sweep took 30 ms over 68,153
rows (*call*: it runs under the ledger's lock, so it is tied to the rare case instead of every sync).

### 6.3 Reading

`Ledger.records(ref)` and `Ledger.record(ref, record_id)` keep their signatures and results; each joins
`records` to `record_bodies` on the hash. `record` filters the ref's rows by `id` with no index on it (*call*):
that is a scan of the ref's small rows, 0.5 MB, measured at 0.4 ms. `catalogs()` and `latest_catalog()` do not
change.

### 6.4 Converting an existing ledger

A ledger whose `records` table still has a `data` column is in the old shape (`PRAGMA table_info`). Two things
look at that, and only the first changes the file.

**The command.** `mia-buffers ledger migrate` (run as `mia exec mia-buffers ledger migrate`, with the
deployment's config like `catalog sync`) works on the ledger file itself, not through buffer-api:

1. it refuses when buffer-api answers at `service.url`, saying to run `mia down` first (*call*: buffer-api is
   the only process that keeps the ledger open, so its answer is the test; only a refused connection counts as
   no answer);
2. in one exclusive transaction it fills `record_bodies` from the distinct bodies of `records`, renames
   `records` aside, creates `records` in its new shape, copies ref, id, path and the hash of each body into it,
   and drops the table set aside. The hash is computed by a function registered on the connection for this, the
   same function §6.2 uses;
3. it gives the space back (§6.5);
4. it prints what it did: refs, rows and bodies, and the file's size before and after.

A failure in step 2 rolls the transaction back and the file is as it was. A ledger already in the new shape
skips step 2, so the command can be run again, and a run that was stopped after step 2 is finished by the next.
The command makes no copy of the ledger: the operator does, before running it (§8).

**The ledger.** `Ledger.__init__` notes which shape the file has and reads and writes `records` in that shape
(*call*, changed in v0.3): on a ledger in the old shape `put_records`, `records` and `record` do what they did
before, a body in every row. A new ledger is made in the new shape. So the code can be released, restarted and
rolled forward on a ledger that is not converted, and the conversion is a separate step taken whenever the
services can be down.

v0.2 had buffer-api refuse an old-shape ledger and gave `check` a `ledger` line that stopped a release. That
cannot work for an installation that runs from releases: `mia release` runs the buffers `check` every time, and
that check needs buffer-api to answer, so a release can never be made with the services down, and the new code
could never be put in place around a conversion.

### 6.5 Giving the space back

Dropping the old table leaves its pages free inside the file; SQLite reuses them but never shrinks the file by
itself. The command, after the conversion or after finding none to do, vacuums a ledger whose free pages are
more than half of all its pages (`PRAGMA freelist_count`, `PRAGMA page_count`, then `VACUUM` and a WAL
checkpoint).

- The rule looks at the file, not at whether the conversion just ran (*call*): a run that was stopped between
  the conversion and the vacuum is finished by running the command again.
- `VACUUM` writes the new file beside the old one: it needs free local disk of the ledger's size after
  shrinking, 57 MB here.
- A failed vacuum is reported and the command exits non-zero, but the ledger is converted and buffer-api starts
  on it: the space is not a matter of correctness.
- buffer-api never vacuums.

## 7. What does not change

- The routes, their bodies and their capability levels; `mia_core.registry.Registry`; the `catalog sync`
  command, the keeper's daily sync, the `plan` activity and the request's `go`.
- The page: it reads the same catalogs and the same rows.
- Plan digests and artifact ids: a body reads back as the text that was stored.
- The timed backup: it copies whatever the file holds, and each copy is now a tenth of the size.
- A ledger restored from a backup taken before the conversion is served as it is, like any other in the old
  shape, and converted by the same command.

## 8. Rollout and the way back

No order with the harness: only buffer-api opens the file, and what it serves is unchanged. The conversion is
done once per installation, by the operator, with every service down. Temporal keeps running, as in any
`mia down`; workers hand their activities back and take them up again after `mia up`. Rounds need not be paused.

The same sequence for every installation, whether it runs from a working checkout or from releases:

1. Put the new code in place the usual way (the checkout, or `mia release <tag>`). The services run on it with
   the ledger as it is; nothing is converted and the ledger keeps growing as before.
2. `mia down`.
3. Copy the ledger aside: `cp <local_root>/service/buffers.sqlite <somewhere safe>`.
4. `mia exec mia-buffers ledger migrate`. On a ledger of 552 MB this took 2.5 s.
5. `mia up`.

**After it:** the file is under 100 MB; `GET /catalogs` lists the same refs with the same counts as before; the
Datasets list opens; a designer plan against a stored buffer's ref answers; and the checks that follow any
restart hold (the same running workflows per namespace, no unexpected jobs).

**Way back.** The code before this change cannot read a converted ledger (`records` has no `data`). Either
restore the copy taken in step 3, which loses what the ledger was told since; or, with the services down, drop
`records` and `record_bodies` and empty `catalogs`, start the old code, and sync again the newest ref and each
ref a stored buffer names. The second way loses nothing: the records are a copy of the catalog repo.

## 9. Tests

Nothing beyond the tests that cover the change. In `tests/test_buffers_ledger.py`:

- two refs with the same records store each body once and read back equal; a record that differs in one ref
  stores two bodies;
- a ref put a second time with other records reads back only the new ones and leaves no body that no row names
  (the existing `test_records_replace_per_ref_and_catalogs_list`, extended);
- `Ledger` on a file written with the old `records` table reads it, writes a new ref to it and leaves its shape
  as it was;
- the conversion on such a file, holding refs that share records and differ in one: `Ledger` then opens it;
  every ref reads back what was stored, key order included; `records` has no `data` column; the file is
  smaller; a second run changes nothing;
- a conversion that fails leaves the file readable as it was.

In `tests/test_buffers_cli.py`: `ledger migrate` says when there is no ledger, refuses and leaves the file as it
was while buffer-api answers, converts once it does not, and finds nothing to do the second time.

Beyond the tests, the built conversion was run on a copy of the 552 MB ledger: 57 MB after 2.5 s, all 31 refs
equal to what the old shape returned, the stored text of each body unchanged, `PRAGMA integrity_check` ok.

The records tests of `tests/test_buffers_api.py` run unchanged.

## 10. Docs

- `docs/development.md`, The registry: the line on the catalog says that the ledger holds the records of each
  synced commit with each distinct record stored once.
- `docs/deployment.md`: a runbook, "converting the ledger", with the two sequences of §8 and the way back.

## 11. Open

1. The code that reads and writes the old shape has no use once every installation is converted; it is removed
   then, together with this note.
2. The work root keeps a snapshot directory per synced ref and nothing removes them. Left alone here; it is the
   same growth, about 14 MB a day, on a shared disk.
