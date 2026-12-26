"""The worker-side client of buffer-api's registry: bearer token, JSON in and out, one error type."""

from __future__ import annotations

import asyncio
import functools
import logging
import time
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from types import TracebackType
from typing import Any
from urllib.parse import quote

import httpx

from mia_core import jobrecord
from mia_core.checkout import code_digest, head_commit
from mia_core.config import ServiceCfg
from mia_core.layout import Layout

SYNC_TIMEOUT_S = 600.0  # a sync walks a whole root (du, stage.json reads): minutes, not the 30 s of a lookup
BUFFERS_PAGE = 200  # the largest page `GET /buffers` gives (mia_buffers.explore.PAGE_LIMIT)


class RegistryError(RuntimeError):
    """A failed registry call: `status` is the HTTP status, or None when the service was not reached."""

    def __init__(self, status: int | None, message: str) -> None:
        super().__init__(message)
        self.status = status
        self.message = message


def read_token(path: Path) -> str:
    """The worker token in `path`, stripped; RegistryError when the file is missing or empty."""
    try:
        token = path.read_text().strip()
    except OSError as err:
        raise RegistryError(None, f"cannot read the service token {path}: {err}") from err
    if not token:
        raise RegistryError(None, f"the service token file {path} is empty")
    return token


class Registry:
    """buffer-api's registry over HTTP; one connection pool for the object's life."""

    def __init__(
        self,
        url: str,
        token: str | None = None,
        *,
        timeout: float = 30.0,
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        headers = {"Authorization": f"Bearer {token}"} if token else {}
        self._client = httpx.Client(base_url=url, timeout=timeout, transport=transport, headers=headers)

    @classmethod
    def from_config(cls, service: ServiceCfg) -> Registry:
        return cls(service.url, read_token(service.token_file) if service.token_file else None)

    def close(self) -> None:
        self._client.close()

    def __enter__(self) -> Registry:
        return self

    def __exit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, tb: TracebackType | None
    ) -> None:
        self.close()

    def request(
        self, method: str, path: str, *, json: Any = None, params: dict | None = None, timeout: float | None = None
    ) -> Any:
        """Send the request; the parsed JSON body (None when empty), or RegistryError on any failure. `timeout`
        (seconds) overrides the client's for this call."""
        per_call = httpx.USE_CLIENT_DEFAULT if timeout is None else httpx.Timeout(timeout)  # httpx: None is no limit
        try:
            response = self._client.request(method, path, json=json, params=params, timeout=per_call)
        except (httpx.HTTPError, httpx.InvalidURL) as err:
            raise RegistryError(None, str(err)) from err
        if response.status_code >= 400:
            try:
                body = response.json()
            except ValueError:
                body = None
            message = body.get("error") if isinstance(body, dict) else None
            raise RegistryError(response.status_code, message or response.text)
        if response.status_code == 204 or not response.content:
            return None
        try:
            return response.json()
        except ValueError as err:
            raise RegistryError(response.status_code, f"not a JSON body: {response.text[:200]}") from err

    def _lookup(self, path: str) -> Any:
        """GET `path`; None when the registry has no such thing (404)."""
        try:
            return self.request("GET", path)
        except RegistryError as err:
            if err.status == 404:
                return None
            raise

    def put_dataset(self, record: str, **fields: Any) -> dict:
        return self.request("PUT", f"/datasets/{quote(record, safe='')}", json=fields)

    def dataset(self, record: str) -> dict | None:
        return self._lookup(f"/datasets/{quote(record, safe='')}")

    def dataset_hosts(self, record: str, ask: Sequence[str] = ()) -> dict:
        """What is held for the dataset: `hosts` its jobs were refused, `approved` the hosts of its own approvals,
        and `usable`, which of the refused hosts and of `ask` are approved for it (a name under an approved pattern
        `*.<domain>` as the pattern). RegistryError when buffer-api cannot say what is usable: never an answer of
        "not approved"."""
        params = {"ask": ",".join(ask)} if ask else None
        answer = self.request("GET", f"/datasets/{quote(record, safe='')}/hosts", params=params)
        if answer.get("usable") is None:
            raise RegistryError(503, f"buffer-api cannot say which hosts are approved for {record}")
        return answer

    def add_refused_hosts(self, record: str, hosts: list[str], round_id: str = "") -> dict:
        """Say that a job of the dataset (of the run `round_id`) was refused these hosts. The answer: the dataset's
        list after it (`hosts`), the reported names that were not on it before (`new`), and those of them approved
        for the dataset now (`usable`, null when buffer-api cannot say)."""
        body = {"hosts": hosts, "round": round_id}
        return self.request("PUT", f"/datasets/{quote(record, safe='')}/hosts", json=body)

    def datasets(self, state: str | None = None) -> list[dict]:
        return self.request("GET", "/datasets", params={"state": state} if state else None)["datasets"]

    # --- subjects: a dataset, a buffer spec or a preparation request (spec webapp-actions §4.1) ------

    def adopt_subject(self, kind: str, number: int, key: str, *, stage: str = "new", data: dict | None = None) -> dict:
        """Create a subject under this number (or refresh one no workflow has written a stage to); 409: key taken."""
        body = {"key": key, "stage": stage, "data": data or {}}
        return self.request("PUT", f"/subjects/{quote(kind, safe='')}/{number}", json=body)

    def subject(self, kind: str, key: str) -> dict | None:
        return self._lookup(f"/subjects/{quote(kind, safe='')}/{quote(key, safe='')}")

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
    ) -> dict:
        """Write a subject's stage, a timeline entry (once per marker), or both: {subject, entry}. `data` rides
        with either: the keys of the subject's data this write replaces. 404: no such subject."""
        fields: dict[str, Any] = {"body": body, "marker": marker, "round": round_id, "stage": stage}
        if data is not None:
            fields["data"] = data
        return self.request("POST", f"/timeline/{quote(kind, safe='')}/{number}", json=fields)

    def timeline(self, kind: str, number: int) -> dict | None:
        """{subject, entries, actions} of the subject with this number; None when there is none."""
        return self._lookup(f"/timeline/{quote(kind, safe='')}/{number}")

    # --- actions: what a person, or a worker for a request, asked of a subject (spec webapp-actions §4.2) ---

    def action(self, action_id: int | str) -> dict | None:
        """The action with this id; None when the id is not an action's."""
        return self._lookup(f"/actions/{action_id}")

    def refuse_action(self, action_id: int | str, detail: str) -> dict:
        """Mark an action its workflow would not act on, with the reason the page shows against the click."""
        return self.request("PUT", f"/actions/{action_id}", json={"state": "refused", "detail": detail})

    def send_action(self, path: str, action: str, **fields: Any) -> dict:
        """Ask for an action as a worker: POST it to an action route (`/datasets/<record>/actions`). `key` makes
        a retried call the same action; `actor` and `root` are honoured because the token is sent."""
        return self.request("POST", quote(path), json={"action": action, **fields})

    def put_asset(self, kind: str, key: str, data: dict) -> dict:
        return self.request("PUT", f"/assets/{quote(kind, safe='')}/{quote(key, safe='')}", json=data)

    def asset(self, kind: str, key: str) -> dict | None:
        found = self._lookup(f"/assets/{quote(kind, safe='')}/{quote(key, safe='')}")
        return None if found is None else found["data"]

    def asset_row(self, kind: str, key: str) -> dict | None:
        """{kind, key, data, refs}: the row with the buffers that reference it; None when the registry has neither."""
        return self._lookup(f"/assets/{quote(kind, safe='')}/{quote(key, safe='')}")

    def assets(self, kind: str, state: str | None = None, record: str | None = None) -> dict:
        """{kind, assets: [{key, data, refs}], bytes}, filtered on the rows' state and record when given."""
        params = {name: value for name, value in (("state", state), ("record", record)) if value is not None}
        return self.request("GET", f"/assets/{quote(kind, safe='')}", params=params or None)

    def sync_assets(self) -> dict:
        return self.request("POST", "/sync/assets", timeout=SYNC_TIMEOUT_S)

    def put_records(self, ref: str, records: list[tuple[str, dict]]) -> dict:
        body = {"records": [{"path": path, "record": record} for path, record in records]}
        return self.request("PUT", f"/records/{quote(ref, safe='')}", json=body)

    def put_transfers(self, job: str, rows: list[dict], service: str = "") -> dict:
        """Store a job's transfer rows (job: its record's address, slashes kept)."""
        return self.request("PUT", f"/transfers/{quote(job)}", json={"service": service, "rows": rows})

    def sync_datasets(self) -> dict:
        return self.request("POST", "/sync/datasets", timeout=SYNC_TIMEOUT_S)

    def catalogs(self) -> list[dict]:
        return self.request("GET", "/catalogs")["catalogs"]

    def records(self, ref: str) -> list[tuple[str, dict]]:
        """The (path, record) pairs synced for `ref`; RegistryError 404 when the ref was never synced."""
        rows = self.request("GET", "/records", params={"ref": ref})["records"]
        return [(row["path"], row["record"]) for row in rows]

    # --- a buffer's status board, events and lifecycle ------------------------------------------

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
        """Put the record's row on the buffer's board; `at`: when the status was decided (now, when None). The
        board keeps the row decided last and returns the one it holds. `host`: the host the dataset waits for,
        where it waits for one. `reason` None: the writer knows the status alone, and a row that has it keeps
        its reason, its job and its host."""
        path = f"/buffers/{quote(buffer, safe='')}/datasets/{quote(record, safe='')}"
        row = {"status": status, "reason": reason, "job": job, "at": at, "host": host}
        return self.request("PUT", path, json=row)

    def buffer_datasets(self, buffer: str) -> list[dict]:
        return self.request("GET", f"/buffers/{quote(buffer, safe='')}/datasets")["datasets"]

    def event(self, buffer: str, kind: str, **fields: Any) -> dict:
        """Append a lifecycle event (`issue`, `event_id`, `detail` optional); returns it with its seq."""
        return self.request("POST", f"/buffers/{quote(buffer, safe='')}/events", json={"kind": kind, **fields})

    def buffers(self, record: str | None = None) -> list[dict]:
        """Every buffer in id order, each naming the newer round of its spec as `superseded_by` (None for the
        newest); with `record`, only those whose board holds the record, each with its row as `board`. Read page by
        page: only the paged list carries both. The pages are no snapshot: a buffer registered meanwhile repeats a
        row, which is kept once."""
        rows: dict[str, dict] = {}
        offset = 0
        while True:
            params: dict[str, Any] = {"limit": BUFFERS_PAGE, "offset": offset}
            if record is not None:
                params["record"] = record
            page = self.request("GET", "/buffers", params=params)
            offset += len(page["buffers"])
            rows.update((row["id"], row) for row in page["buffers"])
            if not page["buffers"] or len(rows) >= page["total"]:
                return sorted(rows.values(), key=lambda row: row["id"])

    def retire(self, buffer: str) -> dict:
        """Drop the buffer's references and archive its draws: {refs, draws, archive}. The archive gzips every
        draw of the buffer: minutes on a large one, so the sync timeout."""
        return self.request("DELETE", f"/buffers/{quote(buffer, safe='')}/refs", timeout=SYNC_TIMEOUT_S)

    def put_keeper(self, report: dict) -> dict:
        """Store the keeper's last pass for the page (`at` added when absent); returns it as stored."""
        return self.request("PUT", "/keeper", json=report)

    # --- the repair agent: what it reads of the installation, and its cases (spec cleaner §4.2, §4.8) -----

    def subjects(self, kind: str) -> list[dict]:
        """Every subject of the kind, each with its status word and the actions it accepts."""
        return self.request("GET", f"/subjects/{quote(kind, safe='')}")["subjects"]

    def health(self) -> dict:
        """{temporal, queues}: whether Temporal answers and whether a worker polls each task queue."""
        return self.request("GET", "/health")

    def run(self, kind: str, number: int) -> dict:
        """The subject's latest run: {status, run_id, task, activities}; `status` None when it never ran."""
        return self.request("GET", f"/run/{quote(kind, safe='')}/{number}", params={"detail": "1"})

    def runs(self) -> list[dict]:
        return self.request("GET", "/runs")["runs"]

    def terminate_run(self, namespace: str, workflow_id: str, run_id: str, reason: str) -> bool:
        """Terminate one run by its ids; False when it was over already."""
        body = {"namespace": namespace, "id": workflow_id, "run_id": run_id, "reason": reason}
        return self.request("POST", "/runs/terminate", json=body)["terminated"]

    def schedules(self) -> list[dict]:
        return self.request("GET", "/schedules")["schedules"]

    def workers(self) -> dict:
        """Service -> {commit, code, at, since}: what each worker said it started on."""
        return self.request("GET", "/workers")["workers"]

    def put_worker(self, service: str, commit: str | None, code: str | None) -> dict:
        """Say what a worker started on: the checkout's commit and the digest of the code it loaded."""
        return self.request("PUT", f"/workers/{quote(service, safe='')}", json={"commit": commit, "code": code})

    def open_case(self, **fields: Any) -> dict:
        return self.request("POST", "/cases", json=fields)

    def update_case(self, case_id: int, **fields: Any) -> dict:
        return self.request("PUT", f"/cases/{case_id}", json=fields)

    def cases(self, days: float | None = None) -> list[dict]:
        """The cases that are not over, and with `days` also every case updated within them; newest first."""
        return self.request("GET", "/cases", params={"days": days} if days is not None else None)["cases"]

    def put_repair_report(self, report: dict) -> dict:
        """Store the repair agent's last sweep for the page (`at` added when absent)."""
        return self.request("PUT", "/repair", json=report)

    # --- assessments, budgets and volumes (spec autonomous-gates §5, §6, §8) ---------------------

    def put_assessment(self, assessment: dict) -> dict:
        return self.request("PUT", f"/assessments/{quote(assessment['id'], safe='')}", json=assessment)

    def assessments(
        self,
        *,
        subject_kind: str | None = None,
        subject_ref: str | None = None,
        gate: str | None = None,
        by: str | None = None,
        before: str | None = None,
        limit: int | None = None,
    ) -> list[dict]:
        """The matching assessments, newest first; `before` (an assessment id) pages further back."""
        given = (
            ("subject_kind", subject_kind),
            ("subject_ref", subject_ref),
            ("gate", gate),
            ("by", by),
            ("before", before),
            ("limit", limit),
        )
        params = {name: value for name, value in given if value is not None}
        return self.request("GET", "/assessments", params=params or None)["assessments"]

    def assessment(self, assessment_id: str) -> dict | None:
        return self._lookup(f"/assessments/{quote(assessment_id, safe='')}")

    def reserve(
        self,
        root: str,
        reservation_id: str,
        kind: str,
        usd: float,
        caps: dict[str, float],
        hosts: Sequence[str] = (),
        record: str = "",
        waiter: tuple[str, str] = ("", ""),
    ) -> dict:
        """Charge a job to its root and take its slot on each of `hosts`, the hosts it is given for its dataset:
        {ok, reason, wait, usage, host}. `record` is the address its record will have. `waiter` is the round that
        asks, as (Temporal namespace, workflow id): buffer-api tells it when a slot it was refused is freed."""
        body = {"reservation_id": reservation_id, "kind": kind, "usd": usd, "caps": caps}
        body |= {"hosts": list(hosts), "record": record, "namespace": waiter[0], "workflow": waiter[1]}
        return self.request("POST", f"/budgets/{quote(root, safe='')}/reserve", json=body)

    def room(
        self,
        root: str,
        caps: dict[str, float],
        hosts: Sequence[str],
        waiting: Mapping[str, Sequence[str]] | None = None,
        renew: str = "",
        gone: Sequence[str] = (),
        waiter: tuple[str, str] = ("", ""),
    ) -> dict:
        """What is free now: {jobs, hosts}. `jobs` is how many more jobs the root may run at once under `caps`
        (None with no such cap), `hosts` the free slots of each of `hosts`. It reserves nothing; the reservations
        of `waiting` (each with the hosts it waits for a slot on) are noted as waiting, those already noted whose
        name begins with `renew` stay so, and the notes of `gone` are taken away. `waiter` is the round that looks
        (as in `reserve`)."""
        body = {"caps": caps, "hosts": list(hosts), "waiting": {name: list(on) for name, on in (waiting or {}).items()}}
        body |= {"renew": renew, "gone": list(gone), "namespace": waiter[0], "workflow": waiter[1]}
        return self.request("POST", f"/budgets/{quote(root, safe='')}/room", json=body)

    def free(
        self,
        root: str,
        caps: dict[str, float],
        names: Sequence[str],
        waiting: Mapping[str, Sequence[str]] | None = None,
        renew: str = "",
        gone: Sequence[str] = (),
        waiter: tuple[str, str] = ("", ""),
    ) -> dict[str, int]:
        """How many more jobs may start now under each of `names`: "" is the root's jobs at once (1 with no
        such cap: nothing to wait for), any other name a host's slots. A round that was told to wait reads this
        before it asks again, for the reservations `waiting` (`renew`, `gone` and `waiter` as in `room`)."""
        found = self.room(root, caps, [name for name in names if name], waiting, renew, gone, waiter)
        free = {str(host): int(slots) for host, slots in found["hosts"].items()}
        if "" in names:
            free[""] = 1 if found["jobs"] is None else int(found["jobs"])
        return free

    def settle(
        self, root: str, reservation_id: str, *, usd: float | None = None, fetched_bytes: int = 0, staged_bytes: int = 0
    ) -> dict:
        body = {
            "reservation_id": reservation_id,
            "usd": usd,
            "fetched_bytes": fetched_bytes,
            "staged_bytes": staged_bytes,
        }
        return self.request("POST", f"/budgets/{quote(root, safe='')}/settle", json=body)

    def open_turns(
        self,
        root: str,
        name: str,
        generation: int,
        joined: Sequence[Mapping[str, object]] = (),
        left: Sequence[str] = (),
        whole: bool = False,
        closed: bool = False,
    ) -> dict:
        """Write, change or close the waiting list `name` of a round: {stale, generation, released, hosts}.
        `joined` are the jobs that wait from now on, each {reservation, kind, hosts, weight, record, dataset,
        due, attempt}; `left` the
        reservations that wait no longer; `whole` says `joined` is the list; `closed` ends it for good and
        releases what it gave and nobody started. A generation below the list's is `stale`."""
        body = {"name": name, "generation": generation, "joined": [dict(job) for job in joined], "left": list(left)}
        body |= {"whole": whole, "closed": closed}
        return self.request("POST", f"/budgets/{quote(root, safe='')}/turns", json=body)

    def turn(
        self, root: str, name: str, generation: int, caps: dict[str, float], skip: Sequence[str] = (), give: bool = True
    ) -> dict:
        """Ask for the turn of the waiting list's jobs: {stale, jobs, hosts, rests}. `jobs` says of each its `state`
        (`open`, `waiting`, `closed`, `refused`) with the `reason` and the `host` of a wait, its `dataset`,
        whether it is `online`, and the time it is `due` when that is still ahead; `rests` are the hosts
        that made a job wait and rest.
        `skip` are the jobs that could not start now whatever is free; an ask that does not `give` only says
        what the list holds."""
        body = {"name": name, "generation": generation, "caps": caps, "skip": list(skip), "give": give}
        return self.request("POST", f"/budgets/{quote(root, safe='')}/turn", json=body)

    def turn_started(self, root: str, name: str, reservation_id: str) -> None:
        """The job of a reservation the waiting list gave was submitted."""
        body = {"name": name, "reservation_id": reservation_id}
        self.request("POST", f"/budgets/{quote(root, safe='')}/started", json=body)

    def release(self, root: str, reservation_id: str) -> list[str]:
        """Give back a reservation whose job was never started: the hosts whose slots it held."""
        body = {"reservation_id": reservation_id}
        return self.request("POST", f"/budgets/{quote(root, safe='')}/release", json=body)["hosts"]

    def reservation(self, root: str, reservation_id: str) -> str:
        """What the reservation is: `open`, `closed` or `unknown`."""
        body = {"reservation_id": reservation_id}
        return self.request("POST", f"/budgets/{quote(root, safe='')}/reservation", json=body)["state"]

    def held_hosts(self, root: str, reservation_id: str) -> list[str]:
        """The hosts the reservation holds a slot on now."""
        body = {"reservation_id": reservation_id}
        return self.request("POST", f"/budgets/{quote(root, safe='')}/reservation", json=body)["hosts"]

    def budget(self, root: str) -> dict | None:
        return self._lookup(f"/budgets/{quote(root, safe='')}")

    def budgets(self) -> list[dict]:
        """Every root's budget row."""
        return self.request("GET", "/budgets")["budgets"]

    def delete_volume(self, buffer: str, volume_id: str) -> None:
        self.request("DELETE", f"/buffers/{quote(buffer, safe='')}/volumes/{quote(volume_id, safe='')}")

    def volumes(self, buffer: str) -> list[dict]:
        """The buffer's volumes as small rows: {id, artifact, record, missing}."""
        return self.request("GET", f"/buffers/{quote(buffer, safe='')}/volumes")["volumes"]

    def status(self, buffer: str) -> dict:
        """The buffer's status (stats its pyramids, flags the missing); a consumer route, the token is harmless."""
        return self.request("GET", f"/buffers/{quote(buffer, safe='')}/status")


def best_effort(action: Callable[[], Any], what: str, log: logging.Logger) -> bool:
    """Run a registry write that must not fail its caller; True on success, a logged warning and False if not."""
    try:
        action()
    except RegistryError as err:
        log.warning("%s: registry write skipped: %s", what, err)
        return False
    return True


async def put_transfers_again(registry: Registry, paths: Layout, log: logging.Logger, days: float = 7.0) -> int:
    """Put to the ledger the transfer rows of every record of `paths` that ended in the last `days` days
    (a put replaces, so rows already there stay as they are). One record per thread hop, so a cancel lands
    between records; a put that fails is logged and the rest go on, a walk that fails is logged and ends the pass.
    The number of records delivered."""
    delivered, ended = 0, jobrecord.ended_since(paths, time.time() - days * 86400)
    while True:
        try:
            found = await asyncio.to_thread(next, ended, None)
        except OSError as error:
            log.warning("the walk of job records under %s stopped: %s", paths.records_root, error)
            return delivered
        if found is None:
            return delivered
        where, record = found
        if rows := record.get("transfers"):
            put = functools.partial(registry.put_transfers, where, rows, str(record.get("service") or ""))
            delivered += await asyncio.to_thread(best_effort, put, f"transfers of {where}", log)


async def report_worker(
    registry: Registry,
    service: str,
    log: logging.Logger,
    retry_s: float = 30.0,
    paths: Layout | None = None,
) -> None:
    """Tell the registry what code this worker loaded (read now, when it starts), again until it is written:
    buffer-api may come up after the worker does, and the repair agent compares the last report it has. Once that is
    written, with `paths`, the transfer rows of its recent job records are put again."""
    started_on = (service, head_commit(), code_digest())
    while not await asyncio.to_thread(best_effort, lambda: registry.put_worker(*started_on), "worker commit", log):
        await asyncio.sleep(retry_s)
    if paths is not None:
        await put_transfers_again(registry, paths, log)
