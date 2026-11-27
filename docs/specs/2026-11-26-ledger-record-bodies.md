# MIA: one copy of each catalog record in the ledger — Spec

**Status:** v0.1 · 2026-11-26 · draft, not approved. The direction (store each record body once and keep every
synced ref) is the user's decision; what is marked *call* is the author's. No plan yet.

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
- The "after" column is from running §6.4 and §6.5 on a copy of that ledger: 4.4 s to migrate, 0.8 s to
  reclaim the space, and all 31 refs read back byte for byte.
- Reads on the migrated copy: all records of a ref 10 ms, one record of a ref 0.4 ms.

## 3. Goals, non-goals, anti-goals

- **Goal:** a record body is stored once per distinct content. A sync adds a small row per record and a body
  only for a record that is new or changed.
- **Goal:** every synced ref stays readable from the ledger. No reader, route, activity or page changes what it
  asks for or what it gets.
- **Goal:** an existing ledger is converted when buffer-api opens it, with no step by hand, and the file shrinks.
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

## 5. Approaches

1. **Store each body once, keyed by a hash of its text; `records` keeps ref, id, path and the hash** (chosen).
   No reader changes and no rule decides what may be deleted. Costs a table conversion at open.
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

`Ledger.__init__` runs the schema as now. `CREATE TABLE IF NOT EXISTS` leaves a `records` table that still has
a `data` column as it is, so right after the schema the ledger checks for that column (`PRAGMA table_info`) and,
when it is there, converts in one transaction:

1. fill `record_bodies` from the distinct bodies of `records`;
2. rename `records` aside, create `records` in its new shape, copy ref, id, path and the hash of each body into
   it, drop the table set aside.

The hash is computed by a function registered on the connection for this, the same function §6.2 uses. A
failure rolls the transaction back and the open fails, as any failed open does: the file is as it was. A ledger
that has no `data` column is not touched, so every later open skips the conversion.

### 6.5 Giving the space back

Dropping the old table leaves its pages free inside the file; SQLite reuses them but never shrinks the file by
itself. At open, after the conversion, a ledger whose free pages are more than half of all its pages is
vacuumed (`PRAGMA freelist_count`, `PRAGMA page_count`, then `VACUUM` and a WAL checkpoint).

- The rule looks at the file, not at whether the conversion just ran (*call*): a start that was stopped between
  the conversion and the vacuum is finished by the next start, and a ledger emptied by anything else gets the
  same treatment.
- It runs before the service answers and before the backup thread starts, so no other connection is open.
- `VACUUM` writes the new file beside the old one: it needs free local disk of the ledger's size after
  shrinking, 57 MB here.
- A failed vacuum is logged and buffer-api starts: the space is not a matter of correctness.

## 7. What does not change

- The routes, their bodies and their capability levels; `mia_core.registry.Registry`; the `catalog sync`
  command, the keeper's daily sync, the `plan` activity and the request's `go`.
- The page: it reads the same catalogs and the same rows.
- Plan digests and artifact ids: a body reads back as the text that was stored.
- The timed backup: it copies whatever the file holds, and each copy is now a tenth of the size.
- A ledger restored from a backup taken before this change is converted when it is opened.

## 8. Rollout and the way back

- No order with the harness or the workers: only buffer-api opens the file, and what it serves is unchanged.
- Each installation converts its own ledger at the first start of buffer-api on the new code. That start takes
  about five seconds longer on a ledger of this size.
- Before that start, copy the ledger file aside. The timed backups also hold the old shape for a day.
- After it: the file is under 100 MB, `GET /catalogs` lists the same refs with the same counts as before, the
  Datasets list opens, and a designer plan against a stored buffer's ref answers.
- **Way back.** The code before this change cannot read a converted ledger (`records` has no `data`). Either
  restore the copy taken before the start, which loses what the ledger was told since; or, with buffer-api
  stopped, drop `records` and `record_bodies` and empty `catalogs`, start the old code, and sync again the newest
  ref and each ref a stored buffer names. The second way loses nothing: the records are a copy of the catalog
  repo.

## 9. Tests

In `tests/test_buffers_ledger.py`, and nothing beyond the tests that cover the change:

- two refs with the same records store each body once and read back equal; a record that differs in one ref
  stores two bodies;
- a ref put a second time with other records reads back only the new ones and leaves no body that no row names
  (the existing `test_records_replace_per_ref_and_catalogs_list`, extended);
- a file written with the old `records` table, holding two refs that share one record and differ in another,
  opened by `Ledger`: both refs read back what was stored, key order included; `records` has no `data` column;
  the file is smaller; a second open changes nothing.

The records tests of `tests/test_buffers_api.py` run unchanged.

## 10. Docs

`docs/development.md`, The registry: the line on the catalog says that the ledger holds the records of each
synced commit with each distinct record stored once.

## 11. Open

1. Whether `mia up` waits long enough for a buffer-api whose first start takes ten seconds. Not checked; the
   plan checks it before the rollout.
2. The work root keeps a snapshot directory per synced ref and nothing removes them. Left alone here; it is the
   same growth, about 14 MB a day, on a shared disk.
