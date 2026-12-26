"""The buffer ledger: one SQLite file holding buffers, their volumes, consumers, every draw and the frozen lists,
plus the registry: what exists on disk (`assets`, by kind and key: a staged directory, a record's raw cache) and
which buffers reference a staged directory (`refs`), so a buffer can reuse what an earlier round staged and a
retire can count what is still in use. The registry is an index over the on-disk manifests (stage.json, files.json), rebuildable
from them; the files stay the source of truth. The subjects (datasets, buffer specs, preparation requests)
with their timelines and actions, the shelved table, the assessments and the budgets are recorded here alone.

Spec v0.5 §5 and §9.5: the ledger is the record of a run; replaying a run means replaying its descriptors.
"""

from __future__ import annotations

import dataclasses
import gzip
import hashlib
import json
import os
import re
import shutil
import sqlite3
import threading
import time
import uuid
from collections.abc import Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path, PurePosixPath

from mia_core.judge.policy import set_commit

from .config import OLD_WORDS, VERSION_STATES
from .sampler import Level, Volume, servable

# a dataset's row on a buffer's status board (DatasetStatus.status); the worker package imports these
BOARD_STATUSES = (
    "pending",
    "waiting-dataset",
    "waiting-lock",
    "waiting-slot",
    "waiting-drop",
    "blocked",
    "staging",
    "servable",
    "failed",
    "dropped",
    "waiting-host",
    "waiting-retry",
)
# a board row of a dataset its round still has to stage: it has a job, or waits for one of the round's stage slots
# or for a slot on a host. One that waits for a host that rests or for its next attempt is staged whenever that
# is, and is not among them.
UNFINISHED = ("pending", "staging", "waiting-slot")
EVENT_KINDS = VERSION_STATES  # a version's events: the newest one's kind is the version's state

HEAD_RE = re.compile(r"[0-9a-f]{12}")


def head_of(subject: dict) -> str | None:
    """The snippets commit a verdict is about, as its first 12 hex digits: a crop set's ref ends with it, a snippet
    PR head's ref begins with it. A person's verdict on the crops of a PR head is recorded on the head, the crop
    judge's on the crop set, and this joins the two."""
    kind, ref = subject.get("kind"), str(subject.get("ref") or "")
    if kind == "crop_set":
        return found[0] if (found := set_commit(ref)) else None
    head = ref[:12] if kind == "pr_head" else ""
    return head if HEAD_RE.fullmatch(head) else None


SLOT_ROW_DAYS = 30  # how long a freed host slot's row is kept; removed when the ledger is opened
WAIT_VALUES = "(host, reservation, root, at, namespace, workflow) VALUES (?, ?, ?, ?, ?, ?)"  # a wait note's row
Rests = Mapping[str, Mapping[str, float]]  # host -> its rest (`hostrest.rest`: since, until), of the hosts that rest


def _clock(at: float, now: float) -> str:
    """A time as a refusal says it: the hour and minute, with the day when it is not today's."""
    day = time.strftime("%Y-%m-%d", time.localtime(at))
    return time.strftime(
        "%H:%M" if day == time.strftime("%Y-%m-%d", time.localtime(now)) else "%m-%d %H:%M", time.localtime(at)
    )


def resting(host: str, rest: Mapping[str, float], now: float) -> str:
    """One sentence on a host that rests: until when a job must wait, when that is still ahead, and since when its
    jobs give up on it."""
    since = f"its jobs gave up on it since {_clock(rest['since'], now)}"
    return (
        f"{host} rests until {_clock(rest['until'], now)}: {since}."
        if now < rest["until"]
        else f"{host} rests: {since}."
    )


WAIT_FRESH_S = 25 * 60  # a noted wait counts for this long: more than the longest time between two looks
SCHEMA = """
CREATE TABLE IF NOT EXISTS buffers (id TEXT PRIMARY KEY, config TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS volumes (buffer TEXT, id TEXT, data TEXT NOT NULL, PRIMARY KEY (buffer, id));
CREATE TABLE IF NOT EXISTS consumers (id TEXT PRIMARY KEY, buffer TEXT, info TEXT NOT NULL, last_seen REAL);
CREATE TABLE IF NOT EXISTS draws (buffer TEXT, seq INTEGER, consumer TEXT, descriptor TEXT NOT NULL, ts REAL,
                                  PRIMARY KEY (buffer, seq));
CREATE TABLE IF NOT EXISTS frozen (buffer TEXT, split TEXT, idx INTEGER, descriptor TEXT NOT NULL,
                                   PRIMARY KEY (buffer, split, idx));
CREATE TABLE IF NOT EXISTS assets (kind TEXT, key TEXT, data TEXT NOT NULL, updated REAL, PRIMARY KEY (kind, key));
CREATE TABLE IF NOT EXISTS refs (buffer TEXT, kind TEXT, key TEXT, PRIMARY KEY (buffer, kind, key));
CREATE TABLE IF NOT EXISTS catalogs (ref TEXT PRIMARY KEY, synced_at REAL, count INTEGER);
-- a ref's records name their bodies by hash, and a body is stored once however many refs hold it
CREATE TABLE IF NOT EXISTS records (ref TEXT, id TEXT, path TEXT NOT NULL, hash TEXT NOT NULL,
                                    PRIMARY KEY (ref, path)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS record_bodies (hash TEXT PRIMARY KEY, data TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS datasets (id TEXT PRIMARY KEY, data TEXT NOT NULL, updated_at REAL);
CREATE TABLE IF NOT EXISTS buffer_datasets (buffer TEXT, record TEXT, status TEXT, reason TEXT, job TEXT,
                                            updated_at REAL, host TEXT DEFAULT '', PRIMARY KEY (buffer, record));
CREATE TABLE IF NOT EXISTS buffer_events (buffer TEXT, seq INTEGER, kind TEXT, at REAL, issue INTEGER, event_id TEXT,
                                          detail TEXT, PRIMARY KEY (buffer, seq));
CREATE TABLE IF NOT EXISTS usage (buffer TEXT, day TEXT, draws INTEGER, consumers INTEGER, empty INTEGER,
                                  PRIMARY KEY (buffer, day));
CREATE TABLE IF NOT EXISTS kv (key TEXT PRIMARY KEY, value TEXT);
CREATE TABLE IF NOT EXISTS assessments (id TEXT PRIMARY KEY, gate TEXT, subject_kind TEXT, subject_ref TEXT,
                                        verdict TEXT, author TEXT, at TEXT, data TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS assessments_subject ON assessments (subject_kind, subject_ref);
CREATE TABLE IF NOT EXISTS budgets (root TEXT PRIMARY KEY, data TEXT NOT NULL, updated REAL);
CREATE TABLE IF NOT EXISTS subjects (kind TEXT, number INTEGER, key TEXT NOT NULL, stage TEXT NOT NULL,
    revision INTEGER NOT NULL DEFAULT 0, issue INTEGER, data TEXT NOT NULL, updated REAL,
    PRIMARY KEY (kind, number), UNIQUE (kind, key));
CREATE TABLE IF NOT EXISTS timeline (kind TEXT, number INTEGER, seq INTEGER, at TEXT, round TEXT, stage TEXT,
    body TEXT NOT NULL, marker TEXT NOT NULL, mirrored_at TEXT, comment_url TEXT,
    PRIMARY KEY (kind, number, seq), UNIQUE (kind, number, marker));
CREATE TABLE IF NOT EXISTS actions (id INTEGER PRIMARY KEY, kind TEXT, number INTEGER, action TEXT, actor TEXT,
    at TEXT, key TEXT UNIQUE, payload TEXT NOT NULL, state TEXT NOT NULL, detail TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS actions_subject ON actions (kind, number);
CREATE TABLE IF NOT EXISTS shelved (kind TEXT, number INTEGER, by TEXT, at TEXT, reason TEXT NOT NULL,
    PRIMARY KEY (kind, number));
CREATE TABLE IF NOT EXISTS cases (id INTEGER PRIMARY KEY, kind TEXT NOT NULL, number INTEGER, key TEXT NOT NULL,
    rule TEXT NOT NULL, state TEXT NOT NULL, opened REAL, updated REAL, data TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS cases_state ON cases (state);
CREATE TABLE IF NOT EXISTS transfers (host TEXT, minute INTEGER, job TEXT, service TEXT, requests INTEGER,
    connection_seconds REAL, peak INTEGER, bytes INTEGER, asked_wait_seconds REAL, backoff_seconds REAL,
    answers TEXT NOT NULL, recovered TEXT NOT NULL, final TEXT NOT NULL, PRIMARY KEY (host, minute, job));
CREATE INDEX IF NOT EXISTS transfers_minute ON transfers (minute);
CREATE TABLE IF NOT EXISTS host_slots (host TEXT, reservation TEXT, root TEXT, kind TEXT, record TEXT, taken REAL,
    freed REAL, transfers INTEGER NOT NULL DEFAULT 0, PRIMARY KEY (host, reservation));
CREATE INDEX IF NOT EXISTS host_slots_record ON host_slots (record);
CREATE TABLE IF NOT EXISTS host_waits (host TEXT, reservation TEXT, root TEXT, at REAL,
    namespace TEXT DEFAULT '', workflow TEXT DEFAULT '', PRIMARY KEY (host, reservation));
CREATE TABLE IF NOT EXISTS turn_lists (root TEXT, name TEXT, generation INTEGER, closed INTEGER NOT NULL DEFAULT 0,
    updated REAL, PRIMARY KEY (root, name));
CREATE TABLE IF NOT EXISTS turn_jobs (root TEXT, name TEXT, reservation TEXT, kind TEXT, hosts TEXT NOT NULL,
    weight REAL, record TEXT, dataset TEXT, given REAL, due REAL DEFAULT 0, attempt INTEGER DEFAULT 0,
    PRIMARY KEY (root, name, reservation));
CREATE TABLE IF NOT EXISTS host_approvals (host TEXT, record TEXT, state TEXT, at TEXT, by TEXT, kind TEXT,
    number INTEGER, round TEXT, PRIMARY KEY (host, record));
"""

CASE_COLUMNS = ("id", "kind", "number", "key", "rule", "state", "opened", "updated", "data")

HOST_APPROVAL_COLUMNS = ("host", "record", "state", "at", "by", "kind", "number", "round")

ACTION_COLUMNS = ("id", "kind", "number", "action", "actor", "at", "key", "payload", "state", "detail")
NUMBER_EPOCH = 1767225600  # 2026-01-01T00:00:00Z: a new subject's number is the whole seconds since then

TIMELINE_COLUMNS = ("seq", "at", "round", "stage", "body", "marker")
UNSHELVED_BY_RETIRE = "unshelved: the buffer was retired"  # the entry of a hold that ended with a `retired` write

SUBJECT_COLUMNS = ("kind", "number", "key", "stage", "revision", "issue", "data", "updated")

BOARD_COLUMNS = ("record", "status", "reason", "job", "updated_at", "host")
EVENT_COLUMNS = ("seq", "kind", "at", "issue", "event_id", "detail")


def _num(value: float) -> str:
    """A cap for a message: 14 not 14.0, 500000000000 not 5e+11."""
    return str(int(value)) if float(value).is_integer() else f"{value:g}"


def _volume_from(data: dict) -> Volume:
    data = dict(data)
    data["levels"] = tuple(Level(**{**level, "shape": tuple(level["shape"])}) for level in data["levels"])
    data["shape"] = tuple(data["shape"])
    data["split_planes"] = {split: tuple(planes) for split, planes in data["split_planes"].items()}
    data["samples"] = {split: tuple(candidates) for split, candidates in data.get("samples", {}).items()}
    if data.get("cut"):
        data["cut"] = {**data["cut"], "ranges": {split: tuple(found) for split, found in data["cut"]["ranges"].items()}}
    return Volume(**data)


def _staged_key(artifact: str | None, path: str) -> str:
    """What a buffer's staged reference names: the volume's artifact, else the directory of its pyramid."""
    return artifact or str(PurePosixPath(path).parent)


class Ledger:
    """All reads and writes go through one connection guarded by a lock; writes are single transactions."""

    # ponytail: one process, one connection; a pool if the service ever runs multi-process

    def __init__(self, path: Path):
        path.parent.mkdir(parents=True, exist_ok=True)
        self._path = path
        self._lock = threading.Lock()
        self._retiring = threading.Lock()  # one retire at a time: two would write the same archive's temp file
        # buffer -> its parsed volumes, dropped on every write to the volumes table (put_volume, set_volume_missing)
        # ponytail: whole-buffer cache; per-volume rows if a buffer ever holds thousands of volumes
        self._volumes: dict[str, list[Volume]] = {}
        self._db = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
        self._db.execute("PRAGMA journal_mode=WAL")
        self._db.executescript(SCHEMA)
        # a wait note names the round to wake: a table made without the two columns gets them
        if "workflow" not in {column[1] for column in self._db.execute("PRAGMA table_info(host_waits)")}:
            self._db.execute("ALTER TABLE host_waits ADD COLUMN namespace TEXT DEFAULT ''")
            self._db.execute("ALTER TABLE host_waits ADD COLUMN workflow TEXT DEFAULT ''")
        # a job of a waiting list has a time before which it asks for nothing, and the attempt it is
        if "due" not in {column[1] for column in self._db.execute("PRAGMA table_info(turn_jobs)")}:
            self._db.execute("ALTER TABLE turn_jobs ADD COLUMN due REAL DEFAULT 0")
            self._db.execute("ALTER TABLE turn_jobs ADD COLUMN attempt INTEGER DEFAULT 0")
        # a board row names the host its dataset waits for
        if "host" not in {column[1] for column in self._db.execute("PRAGMA table_info(buffer_datasets)")}:
            self._db.execute("ALTER TABLE buffer_datasets ADD COLUMN host TEXT DEFAULT ''")
        # a buffer references the pyramids it serves from, and no record's download
        self._db.execute("DELETE FROM refs WHERE kind = 'raw'")
        # a case stored as `needs-person` ended with the repair agent giving up
        self._db.execute("UPDATE cases SET state = 'gave-up' WHERE state = 'needs-person'")
        # a stage and a version's event stored as `needs-human` (spec overview §3.3): a buffer's or a request's
        # round stopped; a dataset's stop of unrecorded kind counts as a failure. A dataset row whose state is
        # `needs-human` (spec overview §3.4) has a round open when it waits at `review`, and has stopped otherwise.
        # A timeline entry stays as written.
        self._db.executescript(
            """
            UPDATE subjects SET stage = 'stopped' WHERE stage = 'needs-human' AND kind IN ('buffer', 'prep');
            UPDATE subjects SET stage = 'failed' WHERE stage = 'needs-human' AND kind = 'dataset';
            UPDATE buffer_events SET kind = 'stopped' WHERE kind = 'needs-human';
            UPDATE datasets SET data = json_set(data, '$.data_stage', 'failed')
                WHERE json_extract(data, '$.data_stage') = 'needs-human';
            UPDATE datasets SET data = json_set(data, '$.state', 'in-progress')
                WHERE json_extract(data, '$.state') = 'needs-human' AND json_extract(data, '$.data_stage') = 'review';
            UPDATE datasets SET data = json_set(data, '$.state', 'stopped')
                WHERE json_extract(data, '$.state') = 'needs-human';
            """
        )
        # a buffer's stage and a version's event stored under a word of before (spec buffer-states §3.6): each
        # takes the word it is now. An event keeps its time and its detail, and none is deleted.
        for old, new in OLD_WORDS.items():
            self._db.execute("UPDATE subjects SET stage = ? WHERE stage = ? AND kind = 'buffer'", (new, old))
            self._db.execute("UPDATE buffer_events SET kind = ? WHERE kind = ?", (new, old))
        # what the repair agent stored as `cleaner` (spec overview §6): the actor of its actions, the key of each
        # (a step is sent at most once per key, also one sent before), and its last sweep's report, unless a
        # later one is there. A timeline entry stays as written.
        self._db.executescript(
            """
            UPDATE actions SET actor = 'repair' WHERE actor = 'cleaner';
            UPDATE actions SET actor = 'repair-advice' WHERE actor = 'cleaner-advice';
            UPDATE OR IGNORE actions SET key = 'repair/' || substr(key, 9) WHERE key LIKE 'cleaner/%';
            UPDATE OR IGNORE kv SET key = 'repair' WHERE key = 'cleaner';
            DELETE FROM kv WHERE key = 'cleaner';
            """
        )
        # a freed slot and a wait note are kept SLOT_ROW_DAYS: a host's limit reads the last seven days
        kept_since = time.time() - SLOT_ROW_DAYS * 86400
        self._db.execute("DELETE FROM host_slots WHERE freed < ?", (kept_since,))
        self._db.execute("DELETE FROM host_waits WHERE at < ?", (kept_since,))
        self._db.execute("DELETE FROM turn_lists WHERE closed AND updated < ?", (kept_since,))  # its jobs went then

    def close(self) -> None:
        with self._lock:
            self._db.close()

    def put_buffer(self, buffer: str, config: dict) -> None:
        with self._lock:
            self._db.execute("INSERT OR REPLACE INTO buffers VALUES (?, ?)", (buffer, json.dumps(config)))

    def buffer(self, buffer: str) -> dict | None:
        with self._lock:
            row = self._db.execute("SELECT config FROM buffers WHERE id = ?", (buffer,)).fetchone()
        return json.loads(row[0]) if row else None

    @contextmanager
    def _transaction(self) -> Iterator[sqlite3.Connection]:
        """One locked BEGIN IMMEDIATE ... COMMIT; rolls back and re-raises on error."""
        with self._lock:
            self._db.execute("BEGIN IMMEDIATE")
            try:
                yield self._db
                self._db.execute("COMMIT")
            except BaseException:
                self._db.execute("ROLLBACK")
                raise

    def put_volume(self, buffer: str, volume: Volume, refs: Iterable[tuple[str, str]] = ()) -> int:
        """Upsert the volume and add its (kind, key) references in one transaction. A volume re-registered under
        another artifact or with other candidates takes the buffer's frozen eval lists with it (every split: a
        frozen row names a candidate by index into the volume it was drawn from), and the buffer's reference to the
        old artifact when no other volume still uses it. Returns the frozen rows removed.

        An artifact has one list of candidates, in every buffer: a pyramid that is staged again under its id may
        hold other crops (its draws end at the job's byte cap, which counts what the job transfers). So every
        other buffer's volume of the same artifact whose candidates differ gets the registered one's facts of the
        artifact (candidates and levels), its weight scaled to the new count, and loses its buffer's frozen rows,
        in this transaction: no buffer draws a crop that is not staged."""
        cleared = 0
        with self._transaction() as db:
            previous = self._volume_of(db, buffer, volume.id)
            db.execute(
                "INSERT OR REPLACE INTO volumes VALUES (?, ?, ?)",
                (buffer, volume.id, json.dumps(dataclasses.asdict(volume))),
            )
            db.executemany("INSERT OR IGNORE INTO refs VALUES (?, ?, ?)", [(buffer, kind, key) for kind, key in refs])
            if previous is not None and (previous.artifact, previous.samples) != (volume.artifact, volume.samples):
                cleared = int(db.execute("DELETE FROM frozen WHERE buffer = ?", (buffer,)).rowcount)
            if volume.artifact is not None:
                held = db.execute(
                    "SELECT buffer, data FROM volumes WHERE id = ? AND buffer != ? "
                    "AND json_extract(data, '$.artifact') = ?",
                    (volume.id, buffer, volume.artifact),
                ).fetchall()
                count = sum(len(candidates) for candidates in volume.samples.values())
                for other, data in held:
                    theirs = _volume_from(json.loads(data))
                    if theirs.samples == volume.samples:
                        continue
                    before = sum(len(candidates) for candidates in theirs.samples.values())
                    weight = theirs.weight * count / before if before else theirs.weight
                    same = dataclasses.replace(theirs, samples=volume.samples, levels=volume.levels, weight=weight)
                    db.execute(
                        "UPDATE volumes SET data = ? WHERE buffer = ? AND id = ?",
                        (json.dumps(dataclasses.asdict(same)), other, volume.id),
                    )
                    db.execute("DELETE FROM frozen WHERE buffer = ?", (other,))
                    self._volumes.pop(other, None)
            if previous is not None and (staged := _staged_key(previous.artifact, previous.path)) != _staged_key(
                volume.artifact, volume.path
            ):
                self._drop_unused_staged_ref(db, buffer, staged)
            self._volumes.pop(buffer, None)
        return cleared

    @staticmethod
    def _volume_of(db: sqlite3.Connection, buffer: str, volume_id: str) -> Volume | None:
        """The buffer's volume as stored; None without it."""
        found = db.execute("SELECT data FROM volumes WHERE buffer = ? AND id = ?", (buffer, volume_id)).fetchone()
        return _volume_from(json.loads(found[0])) if found else None

    @staticmethod
    def _drop_unused_staged_ref(db: sqlite3.Connection, buffer: str, staged: str) -> None:
        """Drop the buffer's reference to `staged` unless one of its volumes still lives there."""
        still = {
            _staged_key(known_artifact, known_path)
            for known_artifact, known_path in db.execute(
                "SELECT json_extract(data, '$.artifact'), json_extract(data, '$.path') FROM volumes WHERE buffer = ?",
                (buffer,),
            )
        }
        if staged not in still:
            db.execute("DELETE FROM refs WHERE buffer = ? AND kind = 'staged' AND key = ?", (buffer, staged))

    def volumes(self, buffer: str) -> list[Volume]:
        """The buffer's volumes by id, parsed once per write (every `next` and `split` request reads them); a new list
        each call, so a caller may replace entries."""
        with self._lock:
            if buffer not in self._volumes:
                rows = self._db.execute("SELECT data FROM volumes WHERE buffer = ? ORDER BY id", (buffer,)).fetchall()
                self._volumes[buffer] = [_volume_from(json.loads(row[0])) for row in rows]
            return list(self._volumes[buffer])

    def set_volume_missing(self, buffer: str, volume_id: str, missing: bool, path: str) -> None:
        """Set the flag only while the volume is still registered at `path`, the one stat'ed: a volume re-registered
        at a new path meanwhile keeps its own flag."""
        with self._lock:
            self._db.execute(
                "UPDATE volumes SET data = json_set(data, '$.missing', json(?)) WHERE buffer = ? AND id = ? "
                "AND json_extract(data, '$.path') = ?",
                (json.dumps(missing), buffer, volume_id, path),
            )
            self._volumes.pop(buffer, None)

    # --- a buffer's status board, lifecycle events and summary: what the page shows -------------

    def put_buffer_dataset(
        self,
        buffer: str,
        record: str,
        status: str,
        reason: str | None = "",
        job: str | None = None,
        at: float | None = None,
        host: str = "",
    ) -> dict:
        """Put the record's row on the buffer's board and return the row the board then holds. `at`: when the
        writer decided the status (now, when it names none). Board writes are not delivered in the order they
        were decided, so one decided before the row on the board changes nothing. `host`: the host the reason
        is about, where a dataset waits for one. `reason` None: the writer holds the status and no text (a
        round's whole board, written again): a row that has that status keeps its reason, its job and its
        host, and one that has another loses them."""
        keep = reason is None
        row = (record, status, reason or "", job, time.time() if at is None else at, host)
        with self._lock:
            # ponytail: two writes decided at the same instant keep the one delivered last; a counter per row
            # from the writer is the upgrade
            self._db.execute(
                "INSERT INTO buffer_datasets (buffer, record, status, reason, job, updated_at, host) "
                "VALUES (?, ?, ?, ?, ?, ?, ?) ON CONFLICT (buffer, record) DO UPDATE SET "
                "reason = CASE WHEN ? AND buffer_datasets.status = excluded.status "
                "THEN buffer_datasets.reason ELSE excluded.reason END, "
                "job = CASE WHEN ? AND buffer_datasets.status = excluded.status "
                "THEN buffer_datasets.job ELSE excluded.job END, "
                "host = CASE WHEN ? AND buffer_datasets.status = excluded.status "
                "THEN buffer_datasets.host ELSE excluded.host END, "
                "status = excluded.status, "
                "updated_at = excluded.updated_at WHERE excluded.updated_at >= buffer_datasets.updated_at",
                (buffer, *row, keep, keep, keep),
            )
            held = self._db.execute(
                f"SELECT {', '.join(BOARD_COLUMNS)} FROM buffer_datasets WHERE buffer = ? AND record = ?",
                (buffer, record),
            ).fetchone()
        return dict(zip(BOARD_COLUMNS, held, strict=True))

    def buffer_datasets(self, buffer: str) -> list[dict]:
        with self._lock:
            rows = self._db.execute(
                f"SELECT {', '.join(BOARD_COLUMNS)} FROM buffer_datasets WHERE buffer = ? ORDER BY record", (buffer,)
            ).fetchall()
        return [dict(zip(BOARD_COLUMNS, row, strict=True)) for row in rows]

    def still_staging(self, number: int) -> bool:
        """Whether a round of the buffer spec `number` that is offered at `staged` still has datasets to stage:
        a version of the spec whose newest event is `staged` holds a board row that is one of `UNFINISHED`."""
        marks = ", ".join("?" * len(UNFINISHED))
        # ponytail: scans the spec's board rows on each read of a buffer at `staged`; an index on
        # buffer_datasets (status) once boards hold millions of rows
        with self._lock:
            found = self._db.execute(
                f"SELECT 1 FROM buffer_datasets AS row WHERE row.buffer LIKE ? AND row.status IN ({marks}) AND "
                "(SELECT kind FROM buffer_events AS event WHERE event.buffer = row.buffer "
                "ORDER BY seq DESC LIMIT 1) = 'staged' LIMIT 1",
                (f"i{number}-e%", *UNFINISHED),
            ).fetchone()
        return found is not None

    def boards_of(self, record: str) -> list[dict]:
        """The record's row on every buffer's board, newest first: the board's columns plus `buffer`."""
        with self._lock:
            rows = self._db.execute(
                f"SELECT buffer, {', '.join(BOARD_COLUMNS)} FROM buffer_datasets WHERE record = ? "
                "ORDER BY updated_at DESC",
                (record,),
            ).fetchall()
        return [dict(zip(("buffer", *BOARD_COLUMNS), row, strict=True)) for row in rows]

    def add_event(self, buffer: str, kind: str, *, issue: int | None, event_id: str | None, detail: str) -> dict:
        """Append one event with the buffer's next seq, at now; returns it."""
        with self._transaction() as db:
            (last,) = db.execute(
                "SELECT COALESCE(MAX(seq), 0) FROM buffer_events WHERE buffer = ?", (buffer,)
            ).fetchone()
            row = (last + 1, kind, time.time(), issue, event_id, detail)
            db.execute("INSERT INTO buffer_events VALUES (?, ?, ?, ?, ?, ?, ?)", (buffer, *row))
        return dict(zip(EVENT_COLUMNS, row, strict=True))

    def events(self, buffer: str, limit: int = -1) -> list[dict]:
        """The buffer's events, newest last; with `limit`, only the newest that many."""
        with self._lock:
            rows = self._db.execute(
                f"SELECT * FROM (SELECT {', '.join(EVENT_COLUMNS)} FROM buffer_events WHERE buffer = ? "
                "ORDER BY seq DESC LIMIT ?) ORDER BY seq",
                (buffer, limit),
            ).fetchall()
        return [dict(zip(EVENT_COLUMNS, row, strict=True)) for row in rows]

    def latest_event(self, buffer: str) -> dict | None:
        newest = self.events(buffer, limit=1)
        return newest[0] if newest else None

    def buffers(self) -> list[dict]:
        """One summary per buffer, from stored rows only (never a stat): servable excludes volumes flagged missing. A
        buffer with events but no config yet (planned, never sourced) is listed with `config: None`."""
        midnight = datetime.now(UTC).replace(hour=0, minute=0, second=0, microsecond=0).timestamp()
        with self._lock:
            configs = self._db.execute(
                "SELECT id, config FROM buffers UNION "
                "SELECT DISTINCT buffer, NULL FROM buffer_events WHERE buffer NOT IN (SELECT id FROM buffers) ORDER BY 1"
            ).fetchall()
        out = []
        quarantined = self._quarantined_artifacts()
        for buffer, config in configs:
            volumes = self.volumes(buffer)
            live = [volume for volume in volumes if volume.artifact not in quarantined]
            with self._lock:
                (seen,) = self._db.execute(
                    "SELECT MAX(last_seen) FROM consumers WHERE buffer = ?", (buffer,)
                ).fetchone()
                (today,) = self._db.execute(
                    "SELECT COUNT(*) FROM draws WHERE buffer = ? AND ts >= ?", (buffer, midnight)
                ).fetchone()
            splits = sorted({split for volume in volumes for split in volume.split_planes})
            out.append(
                {
                    "id": buffer,
                    "config": json.loads(config) if config is not None else None,
                    "latest_event": self.latest_event(buffer),
                    "volumes": len(volumes),
                    "missing": sum(volume.missing for volume in volumes),
                    "servable": {split: len(servable(live, split)) for split in splits},
                    "consumers_seen": seen,
                    "draws_today": today,
                }
            )
        return out

    def retire(self, buffer: str, archive_dir: Path | None) -> dict:
        """Drop the buffer's references and, archived first to `<archive_dir>/<buffer>.draws.jsonl.gz`, its draws;
        with no `archive_dir` the draws are kept. Volumes and the config stay for the page. The archive is written
        from a read-only connection, outside the service's lock (a large draws table stalls no other request); then
        one short transaction deletes the refs and the archived draws (`seq` up to the max seen at the start). A
        later retire appends to the archive (copied into the new file), never overwrites it; seq restarts at 1
        after a retire, so it is not unique within an archive."""
        archive = archive_dir / f"{buffer}.draws.jsonl.gz" if archive_dir is not None else None
        with self._retiring:
            last = self.max_seq(buffer)
            if archive is not None and last:
                self._archive_draws(buffer, archive, last)
            # ponytail: draws recorded while the archive was written (seq > last) stay in the table; the next
            # retire archives them. A retired buffer answers 410 to next/split, so only a race leaves any.
            with self._transaction() as db:
                drawn = 0
                if archive is not None:
                    # the daily usage outlives the draws: fold the days being deleted into `usage` first
                    db.execute(
                        "INSERT INTO usage SELECT buffer, strftime('%Y-%m-%d', ts, 'unixepoch'), COUNT(*), "
                        "COUNT(DISTINCT consumer), 0 FROM draws WHERE buffer = ? AND seq <= ? GROUP BY 2 "
                        "ON CONFLICT (buffer, day) DO UPDATE SET draws = COALESCE(draws, 0) + excluded.draws, "
                        "consumers = MAX(COALESCE(consumers, 0), excluded.consumers)",
                        (buffer, last),
                    )
                    drawn = db.execute("DELETE FROM draws WHERE buffer = ? AND seq <= ?", (buffer, last)).rowcount
                refs = db.execute("DELETE FROM refs WHERE buffer = ?", (buffer,)).rowcount
        return {"refs": refs, "draws": drawn, "archive": str(archive) if archive and archive.exists() else None}

    # --- daily usage and the key-value rows: what the page charts -------------------------------

    def count_empty(self, buffer: str, day: str) -> None:
        """One more empty answer (a 204) for the buffer on `day` (YYYY-MM-DD, UTC)."""
        with self._lock:
            self._db.execute(
                "INSERT INTO usage VALUES (?, ?, NULL, NULL, 1) ON CONFLICT (buffer, day) DO UPDATE SET empty = empty + 1",
                (buffer, day),
            )

    def usage(self, buffer: str) -> list[dict]:
        """Per UTC day, oldest first: {day, draws, consumers, empty}. A day's draws are the materialised ones (a retire
        folded them in) plus the live rows still in `draws`; consumers the larger of the two counts."""
        # ponytail: consumers across a retire is a max, not a true distinct count; exact needs the archived ids
        with self._lock:
            stored = self._db.execute(
                "SELECT day, draws, consumers, empty FROM usage WHERE buffer = ?", (buffer,)
            ).fetchall()
            live = self._db.execute(
                "SELECT strftime('%Y-%m-%d', ts, 'unixepoch'), COUNT(*), COUNT(DISTINCT consumer) FROM draws "
                "WHERE buffer = ? GROUP BY 1",
                (buffer,),
            ).fetchall()
        days = {
            day: {"day": day, "draws": draws or 0, "consumers": consumers or 0, "empty": empty or 0}
            for day, draws, consumers, empty in stored
        }
        for day, draws, consumers in live:
            row = days.setdefault(day, {"day": day, "draws": 0, "consumers": 0, "empty": 0})
            row["draws"] += draws
            row["consumers"] = max(row["consumers"], consumers)
        return [days[day] for day in sorted(days)]

    def last_hour(self, buffer: str) -> dict:
        """{draws, requests}: the buffer's draws in the last hour and the `next` requests that served them (one `ts`
        per request: record_draws stamps a request's draws together). The empty answers are the service's, in memory.
        """
        # ponytail: a successful `split` request records no draw, so it is not counted; count it in the service like
        # the empty answers if the health line ever needs val/test traffic
        since = time.time() - 3600
        with self._lock:
            (draws,) = self._db.execute(
                "SELECT COUNT(*) FROM draws WHERE buffer = ? AND ts >= ?", (buffer, since)
            ).fetchone()
            (requests,) = self._db.execute(
                "SELECT COUNT(*) FROM (SELECT DISTINCT consumer, ts FROM draws WHERE buffer = ? AND ts >= ?)",
                (buffer, since),
            ).fetchone()
        return {"draws": draws, "requests": requests}

    def put_kv(self, key: str, value: dict) -> None:
        with self._lock:
            self._db.execute("INSERT OR REPLACE INTO kv VALUES (?, ?)", (key, json.dumps(value)))

    def put_host_approvals(self, rows: list[dict], drop: Sequence[tuple[str, str]] = ()) -> None:
        """Insert or replace each approval by (host, record) and delete each (host, record) in `drop`, in one
        transaction. A system approval has the record ''."""
        with self._transaction() as db:
            for row in rows:
                db.execute(
                    f"INSERT OR REPLACE INTO host_approvals VALUES ({', '.join('?' * len(HOST_APPROVAL_COLUMNS))})",
                    [row[column] for column in HOST_APPROVAL_COLUMNS],
                )
            db.executemany("DELETE FROM host_approvals WHERE host = ? AND record = ?", list(drop))

    def host_approvals(self, record: str | None = None) -> list[dict]:
        """Every approval ordered by (host, record); with `record`, that dataset's and the system's."""
        query = f"SELECT {', '.join(HOST_APPROVAL_COLUMNS)} FROM host_approvals"
        with self._lock:
            if record is None:
                rows = self._db.execute(f"{query} ORDER BY host, record").fetchall()
            else:
                rows = self._db.execute(f"{query} WHERE record IN (?, '') ORDER BY host, record", (record,)).fetchall()
        return [dict(zip(HOST_APPROVAL_COLUMNS, row, strict=True)) for row in rows]

    def approved_hosts(self) -> list[str]:
        """The distinct hosts with an approved row, sorted."""
        with self._lock:
            rows = self._db.execute("SELECT DISTINCT host FROM host_approvals WHERE state = 'approved' ORDER BY host")
            return [host for (host,) in rows]

    def kv(self, key: str) -> dict | None:
        with self._lock:
            row = self._db.execute("SELECT value FROM kv WHERE key = ?", (key,)).fetchone()
        return json.loads(row[0]) if row else None

    def _archive_draws(self, buffer: str, archive: Path, last: int) -> None:
        """Append the buffer's draws with `seq <= last` to the gzipped archive, streamed from a read-only
        connection of its own (never the whole table in memory, never under the service's lock)."""
        archive.parent.mkdir(parents=True, exist_ok=True)
        tmp = archive.with_name(archive.name + ".tmp")
        reader = sqlite3.connect(f"{self._path.resolve().as_uri()}?mode=ro", uri=True)
        try:
            with gzip.open(tmp, "wt") as out:
                if archive.exists():
                    with gzip.open(archive, "rt") as earlier:
                        shutil.copyfileobj(earlier, out)
                rows = reader.execute(
                    "SELECT seq, consumer, ts, descriptor FROM draws WHERE buffer = ? AND seq <= ? ORDER BY seq",
                    (buffer, last),
                )
                for seq, consumer, ts, descriptor in rows:
                    line = {"seq": seq, "consumer": consumer, "ts": ts, "descriptor": json.loads(descriptor)}
                    out.write(json.dumps(line) + "\n")
        finally:
            reader.close()
        # ponytail: a failure between this replace and the delete keeps the draws, so a retry appends their lines
        # again; dedupe by whole line (seq restarts at 1 after a retire, so it is not unique)
        os.replace(tmp, archive)

    def backup(self, dest: Path) -> None:
        """Write a consistent copy of the ledger to `dest`, atomically (temp file, then rename), from a read-only
        connection of its own: the service answers while the copy is written, however slow `dest`'s disk is."""
        dest.parent.mkdir(parents=True, exist_ok=True)
        tmp = dest.with_suffix(".tmp")
        reader = sqlite3.connect(f"{self._path.resolve().as_uri()}?mode=ro", uri=True)
        target = sqlite3.connect(tmp)
        try:
            reader.backup(target)
        finally:
            target.close()
            reader.close()
        os.replace(tmp, dest)

    # --- transfers: what jobs asked of each host, per clock minute ---------------------------------

    def put_transfers(self, job: str, service: str, rows: list[dict]) -> int:
        """Store a job's transfer rows; a row put again replaces itself. Returns how many were written. The
        slots of the job (`job` is its record's address) note that its transfers arrived, also when it has none:
        only then do the minutes it held a slot say anything about its hosts."""
        with self._transaction() as db:
            db.execute("UPDATE host_slots SET transfers = 1 WHERE record = ?", (job,))
            db.executemany(
                "INSERT OR REPLACE INTO transfers VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                [
                    (
                        row["host"],
                        row["minute"],
                        job,
                        service,
                        row["requests"],
                        row["connection_seconds"],
                        row["peak"],
                        row["bytes"],
                        row["asked_wait_seconds"],
                        row["backoff_seconds"],
                        json.dumps(row["answers"]),
                        json.dumps(row["recovered"]),
                        json.dumps(row["final"]),
                    )
                    for row in rows
                ],
            )
        return len(rows)

    def transfers(self, since_minute: int, until_minute: int, host: str | None = None) -> list[dict]:
        """The stored rows of minutes since..until (one host when given), ordered by host, minute, job."""
        query = "SELECT * FROM transfers WHERE minute BETWEEN ? AND ?"
        arguments: list[int | str] = [since_minute, until_minute]
        if host is not None:
            query, arguments = query + " AND host = ?", [*arguments, host]
        with self._lock:
            cursor = self._db.execute(query + " ORDER BY host, minute, job", arguments)
            names = [column[0] for column in cursor.description]
            found = cursor.fetchall()
        rows = [dict(zip(names, values, strict=True)) for values in found]
        for row in rows:
            for name in ("answers", "recovered", "final"):
                row[name] = json.loads(row[name])
        return rows

    def host_answers(self, since_minute: int, until_minute: int) -> dict[str, dict[str, int]]:
        """What each host answered in the minutes since..until, added over its jobs: host -> outcome -> attempts."""
        with self._lock:
            found = self._db.execute(
                "SELECT host, key, SUM(value) FROM transfers, json_each(transfers.answers)"
                " WHERE minute BETWEEN ? AND ? GROUP BY host, key",
                (since_minute, until_minute),
            ).fetchall()
        answers: dict[str, dict[str, int]] = {}
        for host, outcome, attempts in found:
            answers.setdefault(host, {})[outcome] = attempts
        return answers

    # --- catalogs and records: the parsed dataset records of a git ref ---------------------------

    def put_records(self, ref: str, records: list[tuple[str, dict]]) -> int:
        """Replace the ref's records (path, record) and note the sync; returns how many. A body is stored under
        the hash of its text, once; a ref put again takes with it the bodies that no row names any more."""
        bodies = [json.dumps(record) for _, record in records]
        hashes = [hashlib.sha256(body.encode()).hexdigest() for body in bodies]
        with self._transaction() as db:
            replaced = db.execute("DELETE FROM records WHERE ref = ?", (ref,)).rowcount
            db.executemany("INSERT OR IGNORE INTO record_bodies VALUES (?, ?)", zip(hashes, bodies, strict=True))
            db.executemany(
                "INSERT INTO records (ref, id, path, hash) VALUES (?, ?, ?, ?)",
                [(ref, record.get("id"), path, name) for (path, record), name in zip(records, hashes, strict=True)],
            )
            db.execute("INSERT OR REPLACE INTO catalogs VALUES (?, ?, ?)", (ref, time.time(), len(records)))
            if replaced:
                db.execute("DELETE FROM record_bodies WHERE hash NOT IN (SELECT hash FROM records)")
        return len(records)

    # (path, body) over a ref's records: takes the ref, and is extended with AND or ORDER BY
    _records_of = "SELECT r.path, b.data FROM records r JOIN record_bodies b ON b.hash = r.hash WHERE r.ref = ?"

    def records(self, ref: str) -> list[tuple[str, dict]]:
        with self._lock:
            rows = self._db.execute(f"{self._records_of} ORDER BY r.path", (ref,)).fetchall()
        return [(path, json.loads(data)) for path, data in rows]

    def record(self, ref: str, record_id: str) -> tuple[str, dict] | None:
        """One record of a synced ref by its id: (path, record)."""
        with self._lock:
            row = self._db.execute(f"{self._records_of} AND r.id = ?", (ref, record_id)).fetchone()
        return (row[0], json.loads(row[1])) if row else None

    def catalogs(self) -> list[dict]:
        """Every synced ref, newest first: {ref, synced_at, count}."""
        with self._lock:
            rows = self._db.execute("SELECT ref, synced_at, count FROM catalogs ORDER BY synced_at DESC").fetchall()
        return [{"ref": ref, "synced_at": synced_at, "count": count} for ref, synced_at, count in rows]

    def latest_catalog(self) -> str | None:
        catalogs = self.catalogs()
        return catalogs[0]["ref"] if catalogs else None

    # --- datasets: one row per record, the state the prep workflow and the sync keep ---------------

    @staticmethod
    def _merge_dataset(db: sqlite3.Connection, record: str, fields: dict, now: float) -> dict:
        row = db.execute("SELECT data FROM datasets WHERE id = ?", (record,)).fetchone()
        merged = {**(json.loads(row[0]) if row else {}), **fields}
        db.execute("INSERT OR REPLACE INTO datasets VALUES (?, ?, ?)", (record, json.dumps(merged), now))
        return {**merged, "id": record, "updated_at": now}

    def put_dataset(self, record: str, fields: dict) -> dict:
        """Merge `fields` into the record's row (new keys win); returns the merged row."""
        with self._transaction() as db:
            return self._merge_dataset(db, record, fields, time.time())

    @staticmethod
    def _shelved_datasets(db: sqlite3.Connection) -> dict[str, dict]:
        """Record id -> the hold of each shelved dataset."""
        rows = db.execute(
            "SELECT s.key, h.by, h.at, h.reason FROM shelved h JOIN subjects s ON s.kind = h.kind AND "
            "s.number = h.number WHERE h.kind = 'dataset'"
        )
        return {key: {"by": by, "at": at, "reason": reason} for key, by, at, reason in rows}

    @staticmethod
    def _dataset_read(record: str, stored: tuple | None, hold: dict | None) -> dict | None:
        """A dataset's row as it reads: the stored (data, updated_at), and over it `shelved` with the hold's
        reason for a shelved dataset (one without a row gets one made up). None: no row and no hold."""
        row = {**json.loads(stored[0]), "id": record, "updated_at": stored[1]} if stored else None
        if hold is None:
            return row
        made_up = {"id": record, "updated_at": datetime.fromisoformat(hold["at"]).timestamp()}
        return {**(row or made_up), "state": "shelved", "reason": hold["reason"]}

    def dataset(self, record: str) -> dict | None:
        """The record's row as it reads (`_dataset_read`): the stored row is what a shelved dataset reads again
        once it is unshelved."""
        with self._lock:
            stored = self._db.execute("SELECT data, updated_at FROM datasets WHERE id = ?", (record,)).fetchone()
            hold = self._shelved_datasets(self._db).get(record)
        return self._dataset_read(record, stored, hold)

    def dataset_ids(self) -> set[str]:
        """The records with a stored dataset row: those a round or the datasets sync wrote."""
        with self._lock:
            return {record for (record,) in self._db.execute("SELECT id FROM datasets")}

    def datasets(self, state: str | None = None) -> list[dict]:
        """Every dataset's row as it reads (`_dataset_read`), or those that read `state`."""
        with self._lock:
            stored = {record: rest for record, *rest in self._db.execute("SELECT id, data, updated_at FROM datasets")}
            held = self._shelved_datasets(self._db)
        rows = [self._dataset_read(record, stored.get(record), held.get(record)) for record in sorted({*stored, *held})]
        return [row for row in rows if row is not None and (state is None or row.get("state") == state)]

    def sync_datasets(self, prepared: dict[str, dict], *, older_than: float | None = None) -> dict:
        """Mark each given record prepared and drop prepared rows no longer given. A record whose last round did
        not end `done` (one in a round, at review, stopped or cancelled) keeps its state and takes the folder's
        facts only: its folder still holds the crops an earlier round saved. A `revoked` row is never merged over
        (a revocation deletes nothing). With `older_than`, only rows last written before it are dropped: one
        written during the scan stays."""
        now = time.time()
        kept = 0
        with self._transaction() as db:
            for record, fields in prepared.items():
                found = db.execute(
                    "SELECT json_extract(data, '$.state'), json_extract(data, '$.data_stage') FROM datasets WHERE id = ?",
                    (record,),
                ).fetchone()
                state, stage = found or (None, None)
                if state == "revoked":
                    kept += 1
                    continue
                facts = {name: value for name, value in fields.items() if name != "state"}
                if stage in (None, "done"):  # no round reported here, or its last one ended done: the folder decides
                    facts |= {"state": "prepared", "reason": None}
                self._merge_dataset(db, record, facts, now)
            rows = db.execute("SELECT id, updated_at FROM datasets WHERE json_extract(data, '$.state') = 'prepared'")
            stale = [
                record
                for record, updated_at in rows
                if record not in prepared and (older_than is None or updated_at < older_than)
            ]
            db.executemany("DELETE FROM datasets WHERE id = ?", [(record,) for record in stale])
        return {"prepared": len(prepared) - kept, "demoted": len(stale), "revoked_kept": kept}

    # --- subjects: a dataset, a buffer spec or a preparation request (spec webapp-actions §4.1) ---

    @staticmethod
    def _subjects(db: sqlite3.Connection, where: str = "", values: tuple = ()) -> list[dict]:
        rows = db.execute(f"SELECT {', '.join(SUBJECT_COLUMNS)} FROM subjects {where} ORDER BY kind, number", values)
        return [{**dict(zip(SUBJECT_COLUMNS, row, strict=True)), "data": json.loads(row[6])} for row in rows]

    def adopt_subject(self, kind: str, number: int, key: str, *, stage: str = "new", data: dict | None = None) -> dict:
        """Create the subject, or refresh its stage and data while no workflow has written a stage (revision 0):
        after that the registry's stage is the truth. ValueError: the key is taken."""
        with self._transaction() as db:
            try:
                db.execute(
                    "INSERT INTO subjects VALUES (?, ?, ?, ?, 0, ?, ?, ?) ON CONFLICT (kind, number) DO UPDATE SET "
                    "stage = excluded.stage, data = excluded.data, updated = excluded.updated WHERE revision = 0",
                    (kind, number, key, stage, number, json.dumps(data or {}), time.time()),
                )
            except sqlite3.IntegrityError:
                holder = self._subjects(db, "WHERE kind = ? AND key = ?", (kind, key))[0]["number"]
                raise ValueError(f"{kind} {key!r} is already subject #{holder}") from None
            return self._subjects(db, "WHERE kind = ? AND number = ?", (kind, number))[0]

    def set_subject_stage(self, kind: str, number: int, stage: str) -> dict | None:
        """Write the stage a workflow reached and raise the revision; None when there is no such subject."""
        with self._transaction() as db:
            db.execute(
                "UPDATE subjects SET stage = ?, revision = revision + 1, updated = ? WHERE kind = ? AND number = ?",
                (stage, time.time(), kind, number),
            )
            found = self._subjects(db, "WHERE kind = ? AND number = ?", (kind, number))
        return found[0] if found else None

    def subject(self, kind: str, key: str) -> dict | None:
        with self._lock:
            found = self._subjects(self._db, "WHERE kind = ? AND key = ?", (kind, key))
        return found[0] if found else None

    def find_subjects(
        self, *, kind: str | None = None, number: int | None = None, issue: int | None = None, key: str | None = None
    ) -> list[dict]:
        """The subjects matching every filter given (all of them with none)."""
        given = (("kind", kind), ("number", number), ("issue", issue), ("key", key))
        filters = [(name, value) for name, value in given if value is not None]
        where = "WHERE " + " AND ".join(f"{name} = ?" for name, _ in filters) if filters else ""
        with self._lock:
            return self._subjects(self._db, where, tuple(value for _, value in filters))

    # --- timeline: what happened to a subject, in order; what the page shows (§4.3) ---

    @staticmethod
    def _entries(db: sqlite3.Connection, where: str, values: tuple) -> list[dict]:
        rows = db.execute(f"SELECT {', '.join(TIMELINE_COLUMNS)} FROM timeline {where} ORDER BY seq", values)
        return [dict(zip(TIMELINE_COLUMNS, row, strict=True)) for row in rows]

    def append_entry(
        self,
        kind: str,
        number: int,
        *,
        body: str = "",
        marker: str = "",
        round_id: str | None = None,
        stage: str | None = None,
        data: dict | None = None,
    ) -> tuple[dict, dict | None] | None:
        """Write a stage, an entry or both, in one transaction: (subject, entry), or None without such a subject.
        A `stage` always becomes the subject's and raises its revision. A `body` is appended once per marker: a
        second write with the marker (a retried activity, a stage entered twice in a round) returns the first
        entry and appends nothing. Each key of `data` replaces that key of the subject's data; the others stay.
        A buffer that reaches `retired` is no longer shelved (spec retire-anywhere §3.4): its hold is deleted
        here and an entry says so."""
        key = (kind, number)
        with self._transaction() as db:
            if not (found := self._subjects(db, "WHERE kind = ? AND number = ?", key)):
                return None
            if data:
                db.execute(
                    "UPDATE subjects SET data = ?, updated = ? WHERE kind = ? AND number = ?",
                    (json.dumps({**found[0]["data"], **data}), time.time(), *key),
                )
            if stage is not None:
                db.execute(
                    "UPDATE subjects SET stage = ?, revision = revision + 1, updated = ? WHERE kind = ? AND number = ?",
                    (stage, time.time(), *key),
                )
            entry = None
            if body:
                self._add_entry(db, key, round_id, stage, body, marker)
                entry = self._entries(db, "WHERE kind = ? AND number = ? AND marker = ?", (*key, marker))[0]
            subject = self._subjects(db, "WHERE kind = ? AND number = ?", key)[0]
            if (kind, stage) == ("buffer", "retired"):
                if db.execute("DELETE FROM shelved WHERE kind = ? AND number = ?", key).rowcount:
                    unshelved = f"<!-- mia: unshelved by retire {subject['revision']} -->"
                    self._add_entry(db, key, round_id, None, f"{UNSHELVED_BY_RETIRE}\n\n{unshelved}", unshelved)
            return subject, entry

    @staticmethod
    def _add_entry(
        db: sqlite3.Connection, key: tuple[str, int], round_id: str | None, stage: str | None, body: str, marker: str
    ) -> None:
        """Append an entry to a subject's timeline, once per marker."""
        seq = db.execute("SELECT COALESCE(MAX(seq), 0) + 1 FROM timeline WHERE kind = ? AND number = ?", key)
        db.execute(
            "INSERT OR IGNORE INTO timeline (kind, number, seq, at, round, stage, body, marker) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (*key, seq.fetchone()[0], datetime.now(UTC).isoformat(), round_id, stage, body, marker),
        )

    def timeline(self, kind: str, number: int) -> list[dict]:
        with self._lock:
            return self._entries(self._db, "WHERE kind = ? AND number = ?", (kind, number))

    def stage_entry(self, kind: str, number: int, stage: str) -> str | None:
        """The body of the subject's newest entry that set `stage`, or None when no entry did."""
        with self._lock:
            found = self._db.execute(
                "SELECT body FROM timeline WHERE kind = ? AND number = ? AND stage = ? ORDER BY seq DESC LIMIT 1",
                (kind, number, stage),
            ).fetchone()
        return found[0] if found else None

    # --- new subjects and actions: the ids the registry issues (spec webapp-actions §4.1, §4.2) ---

    @staticmethod
    def _issue(db: sqlite3.Connection, name: str, clock: int) -> int:
        """The next id of sequence `name`: the clock's value, or one past the last issued when the clock has not
        moved on. Taken from the clock so a ledger restored from an older backup cannot hand out an id again."""
        row = db.execute("SELECT value FROM kv WHERE key = ?", (f"last_{name}",)).fetchone()
        issued = max(clock, (json.loads(row[0])["last"] if row else 0) + 1)
        db.execute("INSERT OR REPLACE INTO kv VALUES (?, ?)", (f"last_{name}", json.dumps({"last": issued})))
        return issued

    def create_subject(
        self, kind: str, key: str | None, *, data: dict | None = None, number: int | None = None
    ) -> dict:
        """The subject with this key, created when there is none: stage `new`, a number from the clock and no
        issue yet, or the given `number` as both (a dataset whose row already names its GitHub issue).
        Without a key (a preparation request has no name of its own) the key is `<kind>-<number>`."""
        with self._transaction() as db:
            found = self._subjects(db, "WHERE kind = ? AND key = ?", (kind, key)) if key is not None else []
            if found:
                return found[0]
            issue = number
            if number is None:
                number = self._issue(db, "number", int(time.time() - NUMBER_EPOCH))
            if key is None:
                key = f"{kind}-{number}"
            db.execute(
                "INSERT INTO subjects VALUES (?, ?, ?, 'new', 0, ?, ?, ?)",
                (kind, number, key, issue, json.dumps(data or {}), time.time()),
            )
            return self._subjects(db, "WHERE kind = ? AND number = ?", (kind, number))[0]

    def _set_subject(self, kind: str, number: int, column: str, value: object, *, revise: bool = False) -> dict | None:
        with self._transaction() as db:
            db.execute(
                f"UPDATE subjects SET {column} = ?, revision = revision + ?, updated = ? WHERE kind = ? AND number = ?",
                (value, int(revise), time.time(), kind, number),
            )
            found = self._subjects(db, "WHERE kind = ? AND number = ?", (kind, number))
        return found[0] if found else None

    def set_subject_data(self, kind: str, number: int, data: dict, *, revise: bool = False) -> dict | None:
        """Replace what the subject carries (a buffer's definition text); None when there is no such subject.
        `revise` raises the revision, so an action decided on the text as it was is refused."""
        return self._set_subject(kind, number, "data", json.dumps(data), revise=revise)

    @staticmethod
    def _actions(db: sqlite3.Connection, where: str, values: tuple) -> list[dict]:
        rows = db.execute(f"SELECT {', '.join(ACTION_COLUMNS)} FROM actions {where} ORDER BY id", values)
        return [{**dict(zip(ACTION_COLUMNS, row, strict=True)), "payload": json.loads(row[7])} for row in rows]

    def add_action(
        self, kind: str, number: int, action: str, actor: str, *, key: str | None = None, payload: dict | None = None
    ) -> tuple[dict, bool]:
        """Record one thing somebody asked for, `pending` until Temporal has it: (the action, whether it is
        new). Its id is the workflow's event id. A `key` seen before is that same action and adds nothing
        (ValueError when it was used for another subject or action)."""
        with self._transaction() as db:
            if key is not None and (seen := self._actions(db, "WHERE key = ?", (key,))):
                if (seen[0]["kind"], seen[0]["number"], seen[0]["action"]) != (kind, number, action):
                    raise ValueError(f"the key {key!r} was used for another action")
                return seen[0], False
            now = time.time()
            action_id = self._issue(db, "action", int(now * 1000))
            at = datetime.fromtimestamp(now, UTC).isoformat()
            db.execute(
                "INSERT INTO actions VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'pending', '')",
                (action_id, kind, number, action, actor, at, key, json.dumps(payload or {})),
            )
            return self._actions(db, "WHERE id = ?", (action_id,))[0], True

    def settle_action(
        self, action_id: int, state: str, detail: str = "", *, entry: tuple[str, str] | None = None
    ) -> dict | None:
        """Set an action's state (`sent`, `failed`, `refused`) and why; with `entry` (body, marker) the same
        transaction appends it to the subject's timeline, so a sent action is never missing from it. None when
        there is no such action."""
        with self._transaction() as db:
            found = self._actions(db, "WHERE id = ?", (action_id,))
            return self._settle(db, found[0], state, detail, entry) if found else None

    def _settle(
        self, db: sqlite3.Connection, action: dict, state: str, detail: str, entry: tuple[str, str] | None
    ) -> dict:
        """settle_action's writes, inside the caller's transaction."""
        db.execute("UPDATE actions SET state = ?, detail = ? WHERE id = ?", (state, detail, action["id"]))
        if entry is not None:
            key = (action["kind"], action["number"])
            seq = db.execute("SELECT COALESCE(MAX(seq), 0) + 1 FROM timeline WHERE kind = ? AND number = ?", key)
            db.execute(
                "INSERT OR IGNORE INTO timeline (kind, number, seq, at, round, stage, body, marker) "
                "VALUES (?, ?, ?, ?, NULL, NULL, ?, ?)",
                (*key, seq.fetchone()[0], datetime.now(UTC).isoformat(), *entry),
            )
        return self._actions(db, "WHERE id = ?", (action["id"],))[0]

    def shelved(self) -> dict[tuple[str, int], dict]:
        """(kind, number) -> {by, at, reason} of every shelved subject."""
        with self._lock:
            rows = self._db.execute("SELECT kind, number, by, at, reason FROM shelved").fetchall()
        return {(kind, number): {"by": by, "at": at, "reason": reason} for kind, number, by, at, reason in rows}

    def settle_hold(self, action_id: int, reason: str | None, entry: tuple[str, str]) -> dict | None:
        """Carry out a `shelve` (`reason`) or an `unshelve` (None) in one transaction: the subject's hold is
        written or deleted, the action is `sent` and its entry is on the timeline. None without such an action."""
        with self._transaction() as db:
            found = self._actions(db, "WHERE id = ?", (action_id,))
            if not found:
                return None
            action = found[0]
            key = (action["kind"], action["number"])
            if reason is None:
                db.execute("DELETE FROM shelved WHERE kind = ? AND number = ?", key)
            else:
                db.execute(
                    "INSERT OR REPLACE INTO shelved VALUES (?, ?, ?, ?, ?)",
                    (*key, action["actor"], action["at"], reason),
                )
            return self._settle(db, action, "sent", "", entry)

    def action(self, action_id: int) -> dict | None:
        with self._lock:
            found = self._actions(self._db, "WHERE id = ?", (action_id,))
        return found[0] if found else None

    def action_by_key(self, key: str) -> dict | None:
        with self._lock:
            found = self._actions(self._db, "WHERE key = ?", (key,))
        return found[0] if found else None

    def undelivered(self, since: float) -> list[dict]:
        """The actions that failed to reach Temporal and were not retried since, newer than `since` (epoch)."""
        at = datetime.fromtimestamp(since, UTC).isoformat()
        with self._lock:
            return self._actions(self._db, "WHERE state = 'failed' AND at > ?", (at,))

    def actions(self, kind: str, number: int) -> list[dict]:
        with self._lock:
            return self._actions(self._db, "WHERE kind = ? AND number = ?", (kind, number))

    # --- cases: what the repair agent found stuck, what it did and whether that helped (spec cleaner §4.8) ----

    @staticmethod
    def _cases(db: sqlite3.Connection, where: str, values: tuple) -> list[dict]:
        rows = db.execute(f"SELECT {', '.join(CASE_COLUMNS)} FROM cases {where} ORDER BY id DESC", values)
        return [{**dict(zip(CASE_COLUMNS, row, strict=True)), "data": json.loads(row[8])} for row in rows]

    def open_case(self, kind: str, number: int | None, key: str, rule: str, state: str, data: dict) -> dict:
        """A new case about a subject (`kind`, `number`, `key`) or something left behind (no number)."""
        now = time.time()
        with self._transaction() as db:
            added = db.execute(
                "INSERT INTO cases (kind, number, key, rule, state, opened, updated, data) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (kind, number, key, rule, state, now, now, json.dumps(data)),
            )
            return self._cases(db, "WHERE id = ?", (added.lastrowid,))[0]

    def update_case(
        self, case_id: int, *, state: str | None = None, rule: str | None = None, data: dict | None = None
    ) -> dict | None:
        """Set a case's state, rule or data (each only when given; `data` whole). None when there is no such case."""
        with self._transaction() as db:
            found = self._cases(db, "WHERE id = ?", (case_id,))
            if not found:
                return None
            case = found[0]
            db.execute(
                "UPDATE cases SET state = ?, rule = ?, data = ?, updated = ? WHERE id = ?",
                (
                    state or case["state"],
                    rule or case["rule"],
                    json.dumps(case["data"] if data is None else data),
                    time.time(),
                    case_id,
                ),
            )
            return self._cases(db, "WHERE id = ?", (case_id,))[0]

    def cases(self, states: Iterable[str] = (), since: float | None = None) -> list[dict]:
        """The cases, newest first: those in one of `states` (all when none is given) and, with `since`, also
        every case updated after it."""
        states = tuple(states)
        marks = ", ".join("?" * len(states))
        with self._lock:
            if not states:
                return self._cases(self._db, "WHERE updated > ?", (since or 0.0,))
            if since is None:
                return self._cases(self._db, f"WHERE state IN ({marks})", states)
            return self._cases(self._db, f"WHERE state IN ({marks}) OR updated > ?", (*states, since))

    def case(self, case_id: int) -> dict | None:
        with self._lock:
            found = self._cases(self._db, "WHERE id = ?", (case_id,))
        return found[0] if found else None

    def cases_of(self, kind: str, number: int) -> list[dict]:
        """Every case about one subject, whatever its state, newest first."""
        with self._lock:
            return self._cases(self._db, "WHERE kind = ? AND number = ?", (kind, number))

    # --- assessments: the append-only record every gate decision leaves (spec autonomous-gates §5) ----

    def put_assessment(self, assessment: dict) -> dict:
        """Store the assessment unless its id is known already (a retry); returns the stored row either way."""
        subject = assessment.get("subject") or {}
        with self._transaction() as db:
            db.execute(
                "INSERT OR IGNORE INTO assessments VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    assessment["id"],
                    assessment.get("gate"),
                    subject.get("kind"),
                    subject.get("ref"),
                    assessment.get("verdict"),
                    assessment.get("by"),
                    assessment.get("at"),
                    json.dumps(assessment),
                ),
            )
            (data,) = db.execute("SELECT data FROM assessments WHERE id = ?", (assessment["id"],)).fetchone()
        return json.loads(data)

    def assessment(self, assessment_id: str) -> dict | None:
        with self._lock:
            row = self._db.execute("SELECT data FROM assessments WHERE id = ?", (assessment_id,)).fetchone()
        return json.loads(row[0]) if row else None

    def assessments(
        self,
        *,
        subject_kind: str | None = None,
        subject_ref: str | None = None,
        gate: str | None = None,
        by: str | None = None,
        before: str | None = None,
        limit: int = 200,
    ) -> list[dict]:
        """The assessments matching every given filter, newest first. `before` is an assessment id (ids sort by
        time): only older rows, the page's cursor for loading further back."""
        with self._lock:
            rows = self._db.execute(
                "SELECT data FROM assessments WHERE (? IS NULL OR subject_kind = ?) AND (? IS NULL OR subject_ref = ?) "
                "AND (? IS NULL OR gate = ?) AND (? IS NULL OR author = ?) AND (? IS NULL OR id < ?) "
                "ORDER BY id DESC LIMIT ?",
                (subject_kind, subject_kind, subject_ref, subject_ref, gate, gate, by, by, before, before, limit),
            ).fetchall()
        return [json.loads(row[0]) for row in rows]

    def agreement(self, gate: str, limit: int = 5000) -> dict:
        """How the judge and the humans agree at a gate (spec autonomous-gates §9): per subject with a judge
        assessment, its newest judge verdict against the newest human verdict; no human verdict yet is `pending`.
        A person's verdict on a snippet PR head counts for the crop set made from that head (`head_of`).
        A judge's decision that a person's later, opposite verdict overturned (spec judge-decides §5, §6) is a
        disagreement that names who overturned it and when.
        Returns {"judged", "agree", "disagree", "overturned", "abstain", "pending", "pairs": [{subject, judge,
        human, agree, at, overturned_by, overturned_at}]}."""
        newest_judge: dict[str, dict] = {}
        newest_human: dict[str, dict] = {}
        on_head: dict[str, dict] = {}  # snippet PR head -> the newest human verdict recorded on it
        for row in self.assessments(gate=gate, limit=limit):  # newest first: the first seen per subject wins
            subject = row.get("subject") or {}
            key = f"{subject.get('kind')}:{subject.get('ref')}"
            by = str(row.get("by", ""))
            if by == "judge":
                newest_judge.setdefault(key, row)
            elif by.startswith("human:"):
                newest_human.setdefault(key, row)
                if subject.get("kind") == "pr_head" and (head := head_of(subject)):
                    on_head.setdefault(head, row)
        pairs = []
        for key, judge in newest_judge.items():
            human = newest_human.get(key)
            if human is None and key.startswith("crop_set:"):
                human = on_head.get(head_of(judge["subject"]) or "")
            abstained = judge.get("verdict") == "escalate"  # the judge did not decide: neither agreement nor not
            agree = None if human is None or abstained else judge.get("verdict") == human.get("verdict")
            overturned = human if human and agree is False and str(human.get("at")) > str(judge.get("at")) else None
            pairs.append(
                {
                    "subject": key,
                    "judge": judge.get("verdict"),
                    "human": human.get("verdict") if human else None,
                    "agree": agree,
                    "at": judge.get("at"),
                    "overturned_by": overturned.get("by") if overturned else None,
                    "overturned_at": overturned.get("at") if overturned else None,
                }
            )
        return {
            "judged": len(pairs),
            "agree": sum(1 for pair in pairs if pair["agree"] is True),
            "disagree": sum(1 for pair in pairs if pair["agree"] is False),
            "overturned": sum(1 for pair in pairs if pair["overturned_by"]),
            "abstain": sum(1 for pair in pairs if pair["judge"] == "escalate"),
            "pending": sum(1 for pair in pairs if pair["agree"] is None and pair["judge"] != "escalate"),
            "pairs": pairs[:200],
        }

    # --- budgets: what each root request has reserved and spent (spec autonomous-gates §8) ----------

    @staticmethod
    def _fresh_budget(root: str, now: float) -> dict:
        return {
            "root": root,
            "since": now,
            "reserved_usd": 0.0,
            "spent_usd": 0.0,
            "fetched_bytes": 0,
            "staged_bytes": 0,
            "jobs": 0,
            "running": 0,
            "open": {},
            "closed": [],
            "waiting": {},
            "epochs": 1,
        }

    @staticmethod
    def _over_caps(row: dict, usd: float, caps: dict[str, float], now: float) -> tuple[str, bool]:
        """The first cap the reservation would break, as (reason, wait); ('', False) when none. `wait` is True for
        the concurrency cap alone: that one paces work, the others end it. A cap missing from `caps` is not checked."""
        root = row["root"]
        if "max_days" in caps and (days := (now - row["since"]) / 86400) > caps["max_days"]:
            return f"root {root} is {days:.1f} days old, over max_days {_num(caps['max_days'])}", False
        committed = row["reserved_usd"] + row["spent_usd"]
        if "max_usd" in caps and committed + usd > caps["max_usd"]:
            reason = f"root {root}: usd {committed:.2f} reserved or spent + {usd:.2f} would exceed max_usd "
            return reason + _num(caps["max_usd"]), False
        if "max_fetch_bytes" in caps and row["fetched_bytes"] > caps["max_fetch_bytes"]:
            cap = _num(caps["max_fetch_bytes"])
            return f"root {root}: {row['fetched_bytes']} bytes fetched, over max_fetch_bytes {cap}", False
        if "max_concurrent_jobs" in caps and row["running"] + 1 > caps["max_concurrent_jobs"]:
            cap = _num(caps["max_concurrent_jobs"])
            return f"root {root}: {row['running']} jobs running, max_concurrent_jobs {cap}", True
        if "max_jobs" in caps and row["jobs"] + 1 > caps["max_jobs"]:
            return f"root {root}: {row['jobs']} jobs launched, max_jobs {_num(caps['max_jobs'])}", False
        return "", False

    @staticmethod
    def _slots_for(
        db: sqlite3.Connection, root: str, host: str, limit: int, now: float, rest: Mapping[str, float] | None = None
    ) -> tuple[int, str]:
        """How many slots of `host` the root could take now, and why none: what the limit leaves, and none while
        another root that waits there comes before it. A root comes before one that holds more slots on the
        host, and of two that hold the same before the one that was given a slot there later. So the roots
        that want a host take turns at it, whichever asks first or most often, and the root that comes first
        among those that wait always may take one. A root waits while a job of it was noted on the host
        within `WAIT_FRESH_S`. A host that rests (`rest`: {since, until}, from `hostrest.rest`) takes one job at
        a time whatever its limit, and none before `until`."""
        if rest is not None:
            limit = 1
            if now < rest["until"]:
                return 0, f"{resting(host, rest, now)} One job at a time."
        # ponytail: reads the host's slot rows of SLOT_ROW_DAYS at every ask; a table of each root's last
        # slot per host when a busy host makes that slow
        query = "SELECT root, COUNT(CASE WHEN freed IS NULL THEN 1 END), MAX(taken) FROM host_slots WHERE host = ?"
        rows = db.execute(f"{query} GROUP BY root", (host,)).fetchall()
        places = {name: (held, given or 0.0) for name, held, given in rows}  # (slots held, last given one)
        taken, (mine, given) = sum(held for held, _ in places.values()), places.get(root, (0, 0.0))
        if taken >= limit and rest is not None:
            return limit - taken, f"{resting(host, rest, now)} One job at a time, and one holds its slot."
        if taken >= limit:
            jobs = "1 job holds" if taken == 1 else f"{taken} jobs hold"
            return limit - taken, f"{host}: {jobs} a slot, its limit is {limit}"
        query = "SELECT DISTINCT root FROM host_waits WHERE host = ? AND root != ? AND at >= ?"
        others = [other for (other,) in db.execute(query, (host, root, now - WAIT_FRESH_S)).fetchall()]
        if not others:
            return limit - taken, ""
        first = min(others, key=lambda other: (*places.get(other, (0, 0.0)), other))
        fewest, earlier = places.get(first, (0, 0.0))
        if fewest < mine:
            return 0, f"{host}: {first} waits for a slot and holds {fewest}, {root} holds {mine}"
        if fewest == mine and earlier < given:
            turn = f"was given its last one before {root}" if earlier else "has been given none yet"
            return 0, f"{host}: {first} waits for a slot and {turn}; each holds {mine}"
        return min(limit - taken, max(1, fewest - mine)), ""  # a slot it takes puts it behind those that hold as many

    @classmethod
    def _full_host(
        cls,
        db: sqlite3.Connection,
        root: str,
        hosts: list[str],
        limits: Mapping[str, int],
        now: float,
        rests: Rests,
    ) -> tuple[str, str]:
        """The first of `hosts` that has no slot for `root` (`_slots_for`), as (host, reason); ('', '') when each
        has one. A host that `limits` does not name has no limit."""
        for host in hosts:
            if host not in limits:
                continue
            free, why = cls._slots_for(db, root, host, limits[host], now, rests.get(host))
            if free <= 0:
                return host, why
        return "", ""

    def reserve(
        self,
        root: str,
        reservation_id: str,
        kind: str,
        usd: float,
        caps: dict[str, float],
        now: float | None = None,
        *,
        hosts: Sequence[str] = (),
        record: str = "",
        limits: Mapping[str, int] | None = None,
        short: str = "",
        waiter: tuple[str, str] = ("", ""),
        rests: Rests | None = None,
    ) -> dict:
        """Charge a job to its root before it launches and take its slot on each of `hosts`, the hosts the job is
        given for its dataset: {ok, reason, wait, usage, host, hosts, rest}. The checks and the adds are one transaction:
        a job gets its place in the budget and every slot, or nothing. A known reservation id (a repeated call)
        answers ok without charging or taking again. `hosts` are those the reservation has a slot on, as it was
        taken: none of a refusal. A root with nothing running
        whose epoch is older than `max_days` starts a fresh one (counters reset): the caps bound an episode of work,
        and a request busy for `max_days` straight is the runaway they stop. A host that holds as many slots as
        `limits` gives it refuses with `wait`, as the concurrency cap does, and `host` names it; so does a host
        on which another root that holds fewer slots waits for one (`_slots_for`), and so does a host that rests
        (`rests`: host -> its rest), which `rest` then says as data: {host, since, until}. A job told to wait
        is noted in the row's `waiting` with the time, and for a host in `host_waits`, until it is reserved or
        refused for good: its round has nothing else to show for the wait. `record` is the address its job's
        record will have, kept with the reservation and its slots. `short` is why no job may start now (the
        share is short of room): a job the caps allow is told to wait with it as the reason, whatever its hosts
        hold, and is noted as waiting like one a full host refuses. `waiter` is the round that asks, as (Temporal
        namespace, workflow id): a host's note keeps it, for the wake when a slot there is freed
        (`next_waiters`)."""
        now = time.time() if now is None else now
        named = sorted({host.lower() for host in hosts})
        with self._transaction() as db:
            stored = db.execute("SELECT data FROM budgets WHERE root = ?", (root,)).fetchone()
            row = json.loads(stored[0]) if stored else self._fresh_budget(root, now)
            if reservation_id in row["open"] or reservation_id in row["closed"]:
                slots = "SELECT host FROM host_slots WHERE root = ? AND reservation = ? ORDER BY host"
                took = [host for (host,) in db.execute(slots, (root, reservation_id)).fetchall()]
                answer = {"ok": True, "reason": "", "wait": False, "usage": row, "host": "", "hosts": took}
                return {**answer, "rest": None}
            row = self._epoch(row, root, caps, now)
            job = (reservation_id, kind, usd, record, named)
            reason, wait, full = self._take(db, row, root, job, caps, limits or {}, now, short, waiter, rests or {})
            db.execute("INSERT OR REPLACE INTO budgets VALUES (?, ?, ?)", (root, json.dumps(row), now))
        took = [] if reason else named
        rest = {"host": full, **(rests or {})[full]} if full in (rests or {}) else None
        answer = {"ok": not reason, "reason": reason, "wait": wait, "usage": row, "host": full, "hosts": took}
        return {**answer, "rest": rest}

    def _epoch(self, row: dict, root: str, caps: Mapping[str, float], now: float) -> dict:
        """The budget row a reservation is checked against: a fresh one, counters reset, for a root with nothing
        running whose epoch is older than `max_days`."""
        if "max_days" in caps and not row["open"] and (now - row["since"]) / 86400 > caps["max_days"]:
            return {**self._fresh_budget(root, now), "epochs": int(row.get("epochs", 1)) + 1}
        return row

    def _take(
        self,
        db: sqlite3.Connection,
        row: dict,
        root: str,
        job: tuple[str, str, float, str, list[str]],
        caps: Mapping[str, float],
        limits: Mapping[str, int],
        now: float,
        short: str,
        waiter: tuple[str, str],
        rests: Rests,
    ) -> tuple[str, bool, str]:
        """Within a transaction, give `job` (reservation id, kind, usd, record address, hosts) its place in the
        root's budget row and a slot on each of its hosts, or nothing: (why not, whether it is told to wait, the
        host that is full). A job told to wait is noted in the row and, for a host, in `host_waits`; one that
        is given or refused for good is noted no longer. The row is changed and not written."""
        reservation_id, kind, usd, record, named = job
        reason, wait = self._over_caps(row, usd, dict(caps), now)
        full = ""
        if not reason and short:
            reason, wait = short, True
        elif not reason:
            full, reason = self._full_host(db, root, named, limits, now, rests)
            wait = bool(full)
        waiting = row.setdefault("waiting", {})  # a row may hold none
        waiting.pop(reservation_id, None)
        db.execute("DELETE FROM host_waits WHERE root = ? AND reservation = ?", (root, reservation_id))
        if wait:
            waiting[reservation_id] = now
        if full:
            db.execute(f"INSERT OR REPLACE INTO host_waits {WAIT_VALUES}", (full, reservation_id, root, now, *waiter))
        if not reason:
            row["open"][reservation_id] = {"kind": kind, "usd": usd, "at": now, "record": record}
            row["reserved_usd"] += usd
            row["jobs"] += 1
            row["running"] += 1
            db.executemany(
                "INSERT OR REPLACE INTO host_slots VALUES (?, ?, ?, ?, ?, ?, NULL, 0)",
                [(host, reservation_id, root, kind, record, now) for host in named],
            )
        return reason, wait, full

    def settle(
        self,
        root: str,
        reservation_id: str,
        *,
        usd: float | None = None,
        fetched_bytes: int = 0,
        staged_bytes: int = 0,
    ) -> dict:
        """Close an open reservation with what the job cost (`usd` None: unknown, the reservation stands as the
        cost) and moved, and free its host slots; returns the budget row. A closed or unknown reservation changes
        nothing in the budget."""
        now = time.time()
        with self._transaction() as db:
            held = (now, root, reservation_id)
            db.execute("UPDATE host_slots SET freed = ? WHERE root = ? AND reservation = ? AND freed IS NULL", held)
            db.execute("DELETE FROM host_waits WHERE root = ? AND reservation = ?", (root, reservation_id))
            stored = db.execute("SELECT data FROM budgets WHERE root = ?", (root,)).fetchone()
            row = json.loads(stored[0]) if stored else self._fresh_budget(root, now)
            opened = row["open"].pop(reservation_id, None)
            if opened is None:
                return row
            row["reserved_usd"] = max(0.0, row["reserved_usd"] - opened["usd"])
            row["spent_usd"] += usd if usd is not None else opened["usd"]
            row["running"] -= 1
            row["fetched_bytes"] += fetched_bytes
            row["staged_bytes"] += staged_bytes
            row["closed"].append(reservation_id)
            db.execute("INSERT OR REPLACE INTO budgets VALUES (?, ?, ?)", (root, json.dumps(row), now))
        return row

    # --- a round's waiting list and its turn (spec buffer-round-history §5.3, §5.4) -----------------

    def reservation_state(self, root: str, reservation_id: str) -> str:
        """What the reservation is: `open` (given, its job may start or runs), `closed` (given and ended), or
        `unknown` (never given, or given back unused)."""
        row = self.budget(root) or {"open": {}, "closed": []}
        return "open" if reservation_id in row["open"] else "closed" if reservation_id in row["closed"] else "unknown"

    @staticmethod
    def _release(db: sqlite3.Connection, row: dict, root: str, reservation_id: str) -> list[str]:
        """Within a transaction, undo an open reservation whose job never started: its slots are removed (a slot
        that ran no job says nothing about its host, and gives its root no later turn), and its place in the
        root's jobs launched, jobs running and reserved cost is given back. Returns the hosts it held; the row
        is changed and not written."""
        opened = row["open"].pop(reservation_id, None)
        if opened is None:
            return []
        mine = (root, reservation_id)
        held = db.execute("SELECT host FROM host_slots WHERE root = ? AND reservation = ? ORDER BY host", mine)
        hosts = [host for (host,) in held.fetchall()]
        db.execute("DELETE FROM host_slots WHERE root = ? AND reservation = ?", mine)
        row["reserved_usd"] = max(0.0, row["reserved_usd"] - opened["usd"])
        row["running"] -= 1
        row["jobs"] = max(0, row["jobs"] - 1)
        return hosts

    def release(self, root: str, reservation_id: str) -> list[str]:
        """Give back a reservation whose job was never started (`_release`): the hosts whose slots it held. Its
        id is unknown afterwards and in no waiting list, so it is never given again. A reservation that is
        closed or unknown changes nothing: a job that ran is settled, never released."""
        now = time.time()
        with self._transaction() as db:
            stored = db.execute("SELECT data FROM budgets WHERE root = ?", (root,)).fetchone()
            if not stored:
                return []
            row = json.loads(stored[0])
            hosts = self._release(db, row, root, reservation_id)
            if reservation_id not in row["closed"]:
                db.execute("DELETE FROM turn_jobs WHERE root = ? AND reservation = ?", (root, reservation_id))
            db.execute("INSERT OR REPLACE INTO budgets VALUES (?, ?, ?)", (root, json.dumps(row), now))
        return hosts

    def open_turns(
        self,
        root: str,
        name: str,
        generation: int,
        *,
        joined: Sequence[Mapping[str, object]] = (),
        left: Sequence[str] = (),
        whole: bool = False,
        closed: bool = False,
        now: float | None = None,
    ) -> dict:
        """Write or change the waiting list `name` of `root`, the jobs of one sourcing pass that wait for their
        turn: {stale, generation, released, hosts}. `joined` are jobs that wait from now on, each {reservation,
        kind, hosts, weight, record, dataset, due, attempt} (`due`: the time before which the job asks for
        nothing; `attempt`: how many jobs of its dataset failed before it); `left` the reservations that wait no
        longer; `whole` says that `joined` is
        the list, as a run that takes a round over sends it (a job that was given its reservation keeps it).
        A reservation that was given, never started (`turn_started`) and is named in `left` is released;
        `closed` ends the list for good and releases every such reservation of it. A list holds the highest generation it was written with: a call with a
        lower one, and every call to a closed list, is `stale` and changes nothing. The wait notes of the jobs
        that left go. `hosts` are those on which another root may come next now."""
        now = time.time() if now is None else now
        with self._transaction() as db:
            mine = (root, name)
            held = db.execute("SELECT generation, closed FROM turn_lists WHERE root = ? AND name = ?", mine).fetchone()
            if held and (held[1] or generation < held[0]):
                return {"stale": True, "generation": held[0], "released": [], "hosts": []}
            db.execute("INSERT OR REPLACE INTO turn_lists VALUES (?, ?, ?, ?, ?)", (*mine, generation, closed, now))
            was = dict(db.execute("SELECT reservation, given FROM turn_jobs WHERE root = ? AND name = ?", mine))
            if whole or closed:
                db.execute("DELETE FROM turn_jobs WHERE root = ? AND name = ?", mine)
            db.executemany(
                "DELETE FROM turn_jobs WHERE root = ? AND name = ? AND reservation = ?", [(*mine, job) for job in left]
            )
            entries = [] if closed else joined
            columns = "root, name, reservation, kind, hosts, weight, record, dataset, due, attempt, given"
            db.executemany(
                f"INSERT OR REPLACE INTO turn_jobs ({columns}) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                [(*mine, *self._listed(job), was.get(str(job["reservation"]))) for job in entries],
            )
            still = {
                job for (job,) in db.execute("SELECT reservation FROM turn_jobs WHERE root = ? AND name = ?", mine)
            }
            gone = sorted(set(was) - still)
            stored = db.execute("SELECT data FROM budgets WHERE root = ?", (root,)).fetchone()
            released: list[str] = []
            hosts: set[str] = set()
            if stored and gone:
                row = json.loads(stored[0])
                marks = ", ".join("?" * len(gone))
                waited = f"SELECT DISTINCT host FROM host_waits WHERE root = ? AND reservation IN ({marks})"
                hosts.update(host for (host,) in db.execute(waited, (root, *gone)))
                db.executemany(
                    "DELETE FROM host_waits WHERE root = ? AND reservation = ?", [(root, job) for job in gone]
                )
                for job in gone:
                    row.get("waiting", {}).pop(job, None)
                    if (closed or job in left) and was[job] is not None and job in row["open"]:
                        hosts.update(self._release(db, row, root, job))
                        released.append(job)
                db.execute("INSERT OR REPLACE INTO budgets VALUES (?, ?, ?)", (root, json.dumps(row), now))
        return {"stale": False, "generation": generation, "released": released, "hosts": sorted(hosts)}

    @staticmethod
    def _listed(job: Mapping[str, object]) -> tuple[str, str, str, float, str, str, float, int]:
        """A job of a waiting list as its row's values: reservation, kind, hosts (lowercase, sorted, as JSON),
        weight, record address, the dataset it stages, the time before which it asks for nothing and its
        attempt."""
        hosts = job.get("hosts") or ()
        assert isinstance(hosts, Sequence)
        weight, due, attempt = job.get("weight") or 0.0, job.get("due") or 0.0, job.get("attempt") or 0
        assert isinstance(weight, (int, float)) and isinstance(due, (int, float)) and isinstance(attempt, int)
        named = json.dumps(sorted({str(host).lower() for host in hosts}))
        return (
            str(job["reservation"]),
            str(job.get("kind") or "stage"),
            named,
            float(weight),
            str(job.get("record") or ""),
            str(job.get("dataset") or ""),
            float(due),
            attempt,
        )

    def turn_hosts(self, root: str, name: str) -> list[str]:
        """Every host a job of the waiting list takes a slot on, sorted: those a turn needs the limits of."""
        with self._lock:
            rows = self._db.execute("SELECT hosts FROM turn_jobs WHERE root = ? AND name = ?", (root, name)).fetchall()
        return sorted({host for (hosts,) in rows for host in json.loads(hosts)})

    def turn_started(self, root: str, name: str, reservation_id: str) -> None:
        """The job of a reservation the list gave was submitted: it is the list's no longer, and a close of the
        list leaves its reservation to the job's settle."""
        with self._transaction() as db:
            db.execute(
                "DELETE FROM turn_jobs WHERE root = ? AND name = ? AND reservation = ?", (root, name, reservation_id)
            )

    def turn(
        self,
        root: str,
        name: str,
        generation: int,
        caps: Mapping[str, float],
        limits: Mapping[str, int],
        now: float | None = None,
        *,
        skip: Sequence[str] = (),
        give: bool = True,
        short: str = "",
        rests: Rests | None = None,
    ) -> dict:
        """Give the jobs of the waiting list `name` their reservations, the heaviest dataset's first, each as
        `reserve` would: its place in the root's budget and a slot on each of its hosts, or nothing, all in one
        transaction. Of the jobs that read a host which rests, those of a dataset no job failed for come
        first, then those with the fewest attempts: the host takes one job at a time, and a dataset on its
        fifth attempt holds none back. {stale, jobs, hosts, rests}: `jobs` says of each job of the list its `state` (`open`: it holds
        its reservation, given now or before; `waiting`; `closed`: its reservation was given and has ended;
        `refused`: a cap that ends work forbids it), with the `reason` and the `host` of a wait, the `dataset`
        it stages and whether it is `online` (it takes a slot on a host). A job whose time has not come
        (`due`) waits and says the time: it is asked for nothing, no cap is looked at for it, and it holds
        its root no turn at a host. `hosts` are
        those a slot was taken on now; `rests` are the hosts that made a job wait and rest (`rests` as given:
        host -> its rest), so that a round tells a wait for a host that rests from a wait for a slot by data. A
        job that waits is noted at the time of the ask, as a look notes it,
        and names no round to tell. `skip` are the jobs that could not start now whatever is free (a lock, the
        quota): they are asked for nothing and hold their root no turn at a host; an ask that does not `give` asks for
        none, and says what the list holds. An ask of a generation below
        the list's, or of a closed list, is `stale`: nothing is given and nothing noted."""
        now = time.time() if now is None else now
        skipped = set(skip)
        with self._transaction() as db:
            mine = (root, name)
            held = db.execute("SELECT generation, closed FROM turn_lists WHERE root = ? AND name = ?", mine).fetchone()
            if held is None or held[1] or generation < held[0]:
                return {"stale": True, "jobs": {}, "hosts": [], "rests": {}}
            columns = "reservation, kind, hosts, record, dataset, due, attempt"
            query = f"SELECT {columns} FROM turn_jobs WHERE root = ? AND name = ? ORDER BY weight DESC, reservation"
            resting = set(rests or {})
            entries = sorted(  # stable: the heaviest first among those that come alike
                db.execute(query, mine).fetchall(),
                key=lambda entry: entry[6] if resting.intersection(json.loads(entry[2])) else 0,
            )
            stored = db.execute("SELECT data FROM budgets WHERE root = ?", (root,)).fetchone()
            row = self._epoch(json.loads(stored[0]) if stored else self._fresh_budget(root, now), root, caps, now)
            notes = row.setdefault("waiting", {})
            jobs: dict[str, dict] = {}
            took: set[str] = set()
            # what refused a job refuses every lighter one that needs the same: a full host its other jobs, the
            # root's jobs at once (or a share short of room) all of them. Nothing frees within the ask.
            all_wait: tuple[str, str] | None = None
            full_hosts: dict[str, str] = {}
            for reservation_id, kind, hosts, record, dataset, due, _ in entries:
                named = json.loads(hosts)
                about = {"dataset": dataset or "", "online": bool(named)}
                if reservation_id in row["open"]:
                    jobs[reservation_id] = {"state": "open", "reason": "", "host": "", **about}
                    given = (now, root, name, reservation_id)
                    db.execute(
                        "UPDATE turn_jobs SET given = ? WHERE root = ? AND name = ? AND reservation = ? "
                        "AND given IS NULL",
                        given,
                    )
                    continue
                if reservation_id in row["closed"]:
                    jobs[reservation_id] = {"state": "closed", "reason": "", "host": "", **about}
                    continue
                if due and due > now:
                    about["due"] = due
                if "due" in about or reservation_id in skipped or not give:
                    notes[reservation_id] = now
                    db.execute("DELETE FROM host_waits WHERE root = ? AND reservation = ?", (root, reservation_id))
                    jobs[reservation_id] = {"state": "waiting", "reason": "", "host": "", **about}
                    continue
                known = all_wait or next(((host, full_hosts[host]) for host in named if host in full_hosts), None)
                if known is not None:
                    full, reason = known
                    notes[reservation_id] = now
                    if full:
                        note = (full, reservation_id, root, now, "", "")
                        db.execute(f"INSERT OR REPLACE INTO host_waits {WAIT_VALUES}", note)
                    jobs[reservation_id] = {"state": "waiting", "reason": reason, "host": full, **about}
                    continue
                job = (reservation_id, kind, 0.0, record, named)
                reason, wait, full = self._take(db, row, root, job, caps, limits, now, short, ("", ""), rests or {})
                if not reason:
                    took.update(named)
                    db.execute(
                        "UPDATE turn_jobs SET given = ? WHERE root = ? AND name = ? AND reservation = ?",
                        (now, root, name, reservation_id),
                    )
                elif full:
                    full_hosts[full] = reason
                elif wait:
                    all_wait = ("", reason)
                state = "open" if not reason else "waiting" if wait else "refused"
                jobs[reservation_id] = {"state": state, "reason": reason, "host": full, **about}
            if stored or row["open"] or notes:
                db.execute("INSERT OR REPLACE INTO budgets VALUES (?, ?, ?)", (root, json.dumps(row), now))
        rested = {host: rest for host, rest in (rests or {}).items() if host in full_hosts}
        return {"stale": False, "jobs": jobs, "hosts": sorted(took), "rests": rested}

    # --- host slots: one per job and host it is given, open while the job's reservation is ---------

    def room(
        self,
        root: str,
        caps: Mapping[str, float],
        limits: Mapping[str, int],
        waiting: Mapping[str, Sequence[str]] | None = None,
        now: float | None = None,
        *,
        renew: str = "",
        gone: Sequence[str] = (),
        waiter: tuple[str, str] = ("", ""),
        rests: Rests | None = None,
    ) -> dict:
        """What is free now, for a round that was told to wait and looks before it asks again: {jobs, hosts}.
        `jobs` is how many more jobs `root` may run at once under `caps` (None with no such cap), `hosts` how
        many slots of each host of `limits` the root could take now (`_slots_for`: what a reservation would
        answer). A count under zero says a limit fell below what
        is held. Nothing is taken: a reservation asked for after a look can still be refused. `waiting` names
        the reservations the look is for, each with the hosts it waits for a slot on: each is noted as waiting
        at the time of the look (the row's `waiting`, a `host_waits` row per host), so a job that waits long
        still reads as waiting, and so does one that never asked because its round knew the host to be full. A
        reservation the root holds or has closed is no waiter, and a root with no budget row notes nothing. A
        round with many waiters names each once: every note of the root whose reservation begins with `renew`
        is a wait at the time of this look too, and the notes of `gone` are removed. `waiter` is the round that
        looks (as in `reserve`): the notes this look writes name it, and a renewed note keeps the one it has."""
        now = time.time() if now is None else now
        with self._transaction() as db:
            stored = db.execute("SELECT data FROM budgets WHERE root = ?", (root,)).fetchone()
            row = json.loads(stored[0]) if stored else {}
            noted = {name: hosts for name, hosts in (waiting or {}).items() if stored and not self._known(row, name)}
            if stored and (noted or renew or gone):
                notes = row.setdefault("waiting", {})
                for name in gone:
                    notes.pop(name, None)
                notes.update(dict.fromkeys(noted, now))
                moved = [(root, name) for name in (*gone, *noted)]  # a wait is for the hosts last said
                db.executemany("DELETE FROM host_waits WHERE root = ? AND reservation = ?", moved)
                asked = [(host, name, root, now, *waiter) for name, hosts in noted.items() for host in hosts]
                db.executemany(f"INSERT OR REPLACE INTO host_waits {WAIT_VALUES}", asked)
                if renew:
                    notes.update({name: now for name in notes if name.startswith(renew)})
                    kept = (now, root, len(renew), renew)
                    db.execute("UPDATE host_waits SET at = ? WHERE root = ? AND substr(reservation, 1, ?) = ?", kept)
                db.execute("INSERT OR REPLACE INTO budgets VALUES (?, ?, ?)", (root, json.dumps(row), now))
            free = {
                host: self._slots_for(db, root, host, limit, now, (rests or {}).get(host))[0]
                for host, limit in limits.items()
            }
        cap = caps.get("max_concurrent_jobs")
        jobs = None if cap is None else int(cap) - int(row.get("running", 0))
        return {"jobs": jobs, "hosts": free}

    @staticmethod
    def _known(row: dict, reservation_id: str) -> bool:
        """Whether the budget row holds the reservation or has closed it."""
        return reservation_id in row["open"] or reservation_id in row["closed"]

    def slot_hosts(self, root: str, reservation_id: str) -> list[str]:
        """The hosts the reservation holds a slot on now: those a settle of it frees."""
        query = "SELECT host FROM host_slots WHERE root = ? AND reservation = ? AND freed IS NULL ORDER BY host"
        with self._lock:
            return [host for (host,) in self._db.execute(query, (root, reservation_id)).fetchall()]

    def waited_hosts(self, root: str, reservations: Sequence[str]) -> list[str]:
        """The hosts on which any of the root's `reservations` is noted as waiting: those where another root may
        come next once these notes are gone."""
        if not reservations:
            return []
        marks = ", ".join("?" * len(reservations))
        query = f"SELECT DISTINCT host FROM host_waits WHERE root = ? AND reservation IN ({marks}) ORDER BY host"
        with self._lock:
            return [host for (host,) in self._db.execute(query, (root, *reservations)).fetchall()]

    def next_waiters(
        self, host: str, limit: int, now: float | None = None, rest: Mapping[str, float] | None = None
    ) -> list[tuple[str, str]]:
        """The rounds to tell that a slot of `host` was freed, the one to try first first, each as (Temporal
        namespace, workflow id): those of the waits noted there within `WAIT_FRESH_S` whose root could take a
        slot now (`_slots_for`: the share between roots decides, as it does for a reservation), the wait noted
        longest ago first and each round once. A note that names no round is left out."""
        now = time.time() if now is None else now
        query = "SELECT root, namespace, workflow FROM host_waits WHERE host = ? AND at >= ? ORDER BY at, reservation"
        with self._lock:
            waits = self._db.execute(query, (host, now - WAIT_FRESH_S)).fetchall()
            roots = {root for root, _, _ in waits}
            may = {root for root in roots if self._slots_for(self._db, root, host, limit, now, rest)[0] > 0}
        rounds = [(namespace, workflow) for root, namespace, workflow in waits if root in may and workflow]
        return list(dict.fromkeys(rounds))

    def slots_held(self) -> dict[str, int]:
        """How many slots are held on each host now; a host with none is left out."""
        with self._lock:
            rows = self._db.execute("SELECT host, COUNT(*) FROM host_slots WHERE freed IS NULL GROUP BY host")
            return dict(rows.fetchall())

    def host_slots(self, host: str | None = None, since: float | None = None) -> list[dict]:
        """The slot rows (of one host when given) that are held or were freed at or after `since`, oldest first:
        {host, reservation, root, kind, record, taken, freed (None while held), transfers (1 once the job's
        transfers arrived)}."""
        query = "SELECT * FROM host_slots WHERE 1"
        arguments: list[str | float] = []
        if host is not None:
            query, arguments = query + " AND host = ?", [*arguments, host]
        if since is not None:
            query, arguments = query + " AND (freed IS NULL OR freed >= ?)", [*arguments, since]
        with self._lock:
            cursor = self._db.execute(query + " ORDER BY taken, reservation", arguments)
            names = [column[0] for column in cursor.description]
            return [dict(zip(names, row, strict=True)) for row in cursor.fetchall()]

    def host_waits(self, host: str | None = None, now: float | None = None) -> list[dict]:
        """The jobs that wait for a slot (on one host when given) and asked within the last hour, the one that
        asked longest ago first: {host, reservation, root, at}. A job whose round ended stops asking."""
        asked_since = (time.time() if now is None else now) - 3600
        query = "SELECT host, reservation, root, at FROM host_waits WHERE at >= ?"
        arguments: list[str | float] = [asked_since]
        if host is not None:
            query, arguments = query + " AND host = ?", [*arguments, host]
        with self._lock:
            found = self._db.execute(query + " ORDER BY at, reservation", arguments).fetchall()
        return [dict(zip(("host", "reservation", "root", "at"), row, strict=True)) for row in found]

    def budget(self, root: str) -> dict | None:
        with self._lock:
            row = self._db.execute("SELECT data FROM budgets WHERE root = ?", (root,)).fetchone()
        return json.loads(row[0]) if row else None

    def budgets(self) -> list[dict]:
        with self._lock:
            rows = self._db.execute("SELECT data FROM budgets ORDER BY root").fetchall()
        return [json.loads(row[0]) for row in rows]

    # --- unregistering and inspecting volumes (a revocation leaves the buffer; spec autonomous-gates §6) --

    def delete_volume(self, buffer: str, volume_id: str) -> bool:
        """Drop the volume, its frozen rows and the staged reference no other volume of the buffer still needs;
        False when the buffer has no such volume. The raw reference stays (a retire drops it)."""
        with self._transaction() as db:
            previous = self._volume_of(db, buffer, volume_id)
            if previous is None:
                return False
            db.execute("DELETE FROM volumes WHERE buffer = ? AND id = ?", (buffer, volume_id))
            self._drop_frozen_of(db, buffer, volume_id)
            self._drop_unused_staged_ref(db, buffer, _staged_key(previous.artifact, previous.path))
            self._volumes.pop(buffer, None)
        return True

    @staticmethod
    def _drop_frozen_of(db: sqlite3.Connection, buffer: str, volume_id: str) -> None:
        """Take the volume's rows out of every frozen list of the buffer and close the lists up: a list's indices
        stay 0..n-1 (`extend_frozen` appends at its count, `_split` replays it by position) and each row's `seq` is
        its index."""
        rows = db.execute(
            "SELECT split, idx, descriptor FROM frozen WHERE buffer = ? ORDER BY split, idx", (buffer,)
        ).fetchall()
        kept: dict[str, list[dict]] = {}
        for split, _idx, descriptor in rows:
            parsed = json.loads(descriptor)
            if parsed.get("volume") != volume_id:
                kept.setdefault(split, []).append(parsed)
        if sum(len(descriptors) for descriptors in kept.values()) == len(rows):  # none of its rows: nothing to rewrite
            return
        for split in {split for split, _idx, _descriptor in rows}:
            db.execute("DELETE FROM frozen WHERE buffer = ? AND split = ?", (buffer, split))
            db.executemany(
                "INSERT INTO frozen VALUES (?, ?, ?, ?)",
                [(buffer, split, i, json.dumps({**d, "seq": i})) for i, d in enumerate(kept.get(split, []))],
            )

    def volume_rows(self, buffer: str) -> list[dict]:
        """One small row per volume: {id, artifact, record, missing}; the record is the id up to its first '/'."""
        return [
            {
                "id": volume.id,
                "artifact": volume.artifact,
                "record": volume.id.split("/", 1)[0],
                "missing": volume.missing,
            }
            for volume in self.volumes(buffer)
        ]

    def drop_frozen_of(self, buffer: str, volume_id: str) -> None:
        """Take the volume's rows out of the buffer's frozen lists while it stays registered: a quarantined volume's
        rows leave when a list is next served, before the buffer's round unregisters it."""
        with self._transaction() as db:
            self._drop_frozen_of(db, buffer, volume_id)

    def quarantined_volumes(self, buffer: str) -> list[str]:
        """The ids of the buffer's volumes whose staged artifact is quarantined."""
        quarantined = self._quarantined_artifacts()
        return [volume.id for volume in self.volumes(buffer) if volume.artifact in quarantined]

    def live_volumes(self, buffer: str) -> list[Volume]:
        """The buffer's volumes less those whose artifact is quarantined: what the service may draw from and count
        as servable (spec autonomous-gates §6: a revocation stops serving at once, before anything else reacts)."""
        quarantined = self._quarantined_artifacts()
        return [volume for volume in self.volumes(buffer) if volume.artifact not in quarantined]

    def _quarantined_artifacts(self) -> set[str]:
        with self._lock:
            rows = self._db.execute(
                "SELECT key FROM assets WHERE kind = 'staged' AND json_extract(data, '$.quarantined') = 1"
            ).fetchall()
        return {row[0] for row in rows}

    # --- the registry ------------------------------------------------------------------------

    @staticmethod
    def _merge_asset(db: sqlite3.Connection, kind: str, key: str, fields: dict, now: float) -> dict:
        row = db.execute("SELECT data FROM assets WHERE kind = ? AND key = ?", (kind, key)).fetchone()
        merged = {**(json.loads(row[0]) if row else {}), **fields}
        db.execute("INSERT OR REPLACE INTO assets VALUES (?, ?, ?, ?)", (kind, key, json.dumps(merged), now))
        return merged

    def put_asset(self, kind: str, key: str, data: dict) -> dict:
        """Merge `data` into the row (new keys win; a new row when none); returns the merged data."""
        with self._transaction() as db:
            return self._merge_asset(db, kind, key, data, time.time())

    def asset(self, kind: str, key: str) -> dict | None:
        with self._lock:
            row = self._db.execute("SELECT data FROM assets WHERE kind = ? AND key = ?", (kind, key)).fetchone()
        return json.loads(row[0]) if row else None

    def add_ref(self, buffer: str, kind: str, key: str) -> None:
        with self._lock:
            self._db.execute("INSERT OR IGNORE INTO refs VALUES (?, ?, ?)", (buffer, kind, key))

    def refs(self, kind: str, key: str) -> list[str]:
        with self._lock:
            rows = self._db.execute(
                "SELECT buffer FROM refs WHERE kind = ? AND key = ? ORDER BY buffer", (kind, key)
            ).fetchall()
        return [row[0] for row in rows]

    def assets(self, kind: str, state: str | None = None, record: str | None = None) -> list[dict]:
        """Every key of `kind` that has a row or a reference: {key, data (None without a row), refs}. With `state`
        or `record`, only rows whose data has that value; a reference without a row passes no filter. The kind's
        references are read once, with the rows."""
        with self._lock:
            if state is None and record is None:
                rows = self._db.execute(
                    "SELECT key, data FROM assets WHERE kind = ? UNION SELECT DISTINCT key, NULL FROM refs "
                    "WHERE kind = ? AND key NOT IN (SELECT key FROM assets WHERE kind = ?) ORDER BY key",
                    (kind, kind, kind),
                ).fetchall()
            else:
                rows = self._db.execute(
                    "SELECT key, data FROM assets WHERE kind = ? AND (? IS NULL OR json_extract(data, '$.state') = ?) "
                    "AND (? IS NULL OR json_extract(data, '$.record') = ?) ORDER BY key",
                    (kind, state, state, record, record),
                ).fetchall()
            refs: dict[str, list[str]] = {}
            for key, buffer in self._db.execute("SELECT key, buffer FROM refs WHERE kind = ? ORDER BY buffer", (kind,)):
                refs.setdefault(key, []).append(buffer)
        return [
            {"key": key, "data": json.loads(data) if data else None, "refs": refs.get(key, [])} for key, data in rows
        ]

    def asset_bytes(self, kind: str) -> int:
        """Σ `bytes` over the rows of `kind` that are on disk (state neither missing nor evicted)."""
        with self._lock:
            (total,) = self._db.execute(
                "SELECT COALESCE(SUM(json_extract(data, '$.bytes')), 0) FROM assets WHERE kind = ? "
                "AND COALESCE(json_extract(data, '$.state'), '') NOT IN ('missing', 'evicted')",
                (kind,),
            ).fetchone()
        return int(total)

    def staged_last_used(self) -> dict[str, float]:
        """Artifact id → the newest draw from any volume that lives in that artifact."""
        with self._lock:
            rows = self._db.execute(
                "SELECT json_extract(volumes.data, '$.artifact'), MAX(draws.ts) FROM draws JOIN volumes "
                "ON volumes.buffer = draws.buffer AND volumes.id = json_extract(draws.descriptor, '$.volume') "
                "WHERE json_extract(volumes.data, '$.artifact') IS NOT NULL GROUP BY 1"
            ).fetchall()
        return {artifact: ts for artifact, ts in rows}

    def sync_assets(
        self,
        found: dict[tuple[str, str], dict],
        *,
        older_than: float | None = None,
        kinds: tuple[str, ...] = ("raw", "staged"),
    ) -> dict:
        """Merge what a scan found (a new, stateless, missing or evicted row becomes ready, and so does a raw row at
        `partial` or `fetching`, which no job completes; other states are kept),
        mark `missing` every row of `kinds` the scan did not find unless a job is building it or it is evicted (a raw
        row with nothing cached, no bytes and no files, is dropped instead: the scan skips its empty directory), then
        merge each staged row's `last_used` from the draws (a new row, or a known one without it, starts with its
        `scanned_at`; later scans leave it). With `older_than`, a row written since (by a worker,
        during the scan) is neither merged nor marked: the scan may predate that write."""
        last_used = self.staged_last_used()
        now = time.time()
        with self._transaction() as db:
            rows = {
                (kind, key): (json.loads(data), updated)
                for kind, key, data, updated in db.execute("SELECT kind, key, data, updated FROM assets")
            }
            new = 0
            for (kind, key), fields in found.items():
                known = rows.get((kind, key))
                if known is not None and older_than is not None and known[1] >= older_than:
                    continue
                new += known is None
                if "scanned_at" in fields and (known is None or not known[0].get("last_used")):
                    # a new row, or one with no `last_used`, was last used when first seen, never later
                    fields = {"last_used": fields["scanned_at"], **fields}
                at_rest = (None, "missing", "evicted") + (("partial", "fetching") if kind == "raw" else ())
                becomes_ready = known is None or known[0].get("state") in at_rest  # no job holds a raw row
                ready = {**fields, "state": "ready"} | ({"job": None} if kind == "raw" else {})
                self._merge_asset(db, kind, key, ready if becomes_ready else fields, now)
            missing = dropped = 0
            for (kind, key), (data, updated) in rows.items():
                if kind not in kinds or (kind, key) in found or (older_than is not None and updated >= older_than):
                    continue
                if data.get("state") in ("staging", "waiting-drop", "evicted", "missing"):
                    continue
                if kind == "raw" and not data.get("bytes") and not data.get("files"):
                    db.execute("DELETE FROM assets WHERE kind = ? AND key = ?", (kind, key))
                    dropped += 1
                    continue
                self._merge_asset(db, kind, key, {"state": "missing"}, now)
                missing += 1
            for artifact, ts in last_used.items():
                row = db.execute("SELECT data FROM assets WHERE kind = 'staged' AND key = ?", (artifact,)).fetchone()
                if row and ts > (json.loads(row[0]).get("last_used") or 0):
                    self._merge_asset(db, "staged", artifact, {"last_used": ts}, now)
        return {"scanned": len(found), "new": new, "missing": missing, "dropped": dropped}

    def add_consumer(self, buffer: str, info: dict) -> str:
        consumer_id = uuid.uuid4().hex
        with self._lock:
            self._db.execute(
                "INSERT INTO consumers VALUES (?, ?, ?, ?)", (consumer_id, buffer, json.dumps(info), time.time())
            )
        return consumer_id

    def touch(self, buffer: str, consumer_id: str) -> bool:
        with self._lock:
            cursor = self._db.execute(
                "UPDATE consumers SET last_seen = ? WHERE id = ? AND buffer = ?", (time.time(), consumer_id, buffer)
            )
        return cursor.rowcount == 1

    def consumer(self, buffer: str, consumer_id: str) -> dict | None:
        with self._lock:
            row = self._db.execute(
                "SELECT info FROM consumers WHERE id = ? AND buffer = ?", (consumer_id, buffer)
            ).fetchone()
        return json.loads(row[0]) if row else None

    def max_seq(self, buffer: str) -> int:
        with self._lock:
            (last,) = self._db.execute("SELECT COALESCE(MAX(seq), 0) FROM draws WHERE buffer = ?", (buffer,)).fetchone()
        return int(last)

    def consumers(self, buffer: str, stale_s: float) -> list[dict]:
        with self._lock:
            rows = self._db.execute(
                "SELECT id, info, last_seen FROM consumers WHERE buffer = ? ORDER BY last_seen", (buffer,)
            ).fetchall()
        now = time.time()
        return [
            {**json.loads(info), "consumer_id": consumer_id, "last_seen": seen, "stale": now - seen > stale_s}
            for consumer_id, info, seen in rows
        ]

    def record_draws(self, buffer: str, consumer_id: str, descriptors: list[dict]) -> list[dict]:
        """Assign the next sequence numbers and store the draws, atomically; returns the descriptors with seq."""
        now = time.time()
        with self._transaction() as db:
            (last,) = db.execute("SELECT COALESCE(MAX(seq), 0) FROM draws WHERE buffer = ?", (buffer,)).fetchone()
            out = [{**descriptor, "seq": last + i + 1} for i, descriptor in enumerate(descriptors)]
            db.executemany(
                "INSERT INTO draws VALUES (?, ?, ?, ?, ?)",
                [(buffer, d["seq"], consumer_id, json.dumps(d), now) for d in out],
            )
        return out

    def frozen(self, buffer: str, split: str) -> list[dict]:
        with self._lock:
            rows = self._db.execute(
                "SELECT descriptor FROM frozen WHERE buffer = ? AND split = ? ORDER BY idx", (buffer, split)
            ).fetchall()
        return [json.loads(row[0]) for row in rows]

    def extend_frozen(self, buffer: str, split: str, descriptors: list[dict]) -> None:
        with self._transaction() as db:
            (start,) = db.execute(
                "SELECT COUNT(*) FROM frozen WHERE buffer = ? AND split = ?", (buffer, split)
            ).fetchone()
            db.executemany(
                "INSERT INTO frozen VALUES (?, ?, ?, ?)",
                [(buffer, split, start + i, json.dumps(d)) for i, d in enumerate(descriptors)],
            )

    def draws_per_volume(self, buffer: str) -> dict[str, int]:
        with self._lock:
            rows = self._db.execute(
                "SELECT json_extract(descriptor, '$.volume'), COUNT(*) FROM draws WHERE buffer = ? GROUP BY 1 ORDER BY 1",
                (buffer,),
            ).fetchall()
        return {volume: count for volume, count in rows}
