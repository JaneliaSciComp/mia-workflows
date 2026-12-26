"""Running shell scripts as csub (LSF sandbox) jobs, and reading what they leave behind.

`CsubJobs` submits a job at most once per key, remembering the job id in a file so a worker restart or a
Temporal retry reattaches to the running job instead of starting a second one. It also writes each job's record
(`mia_core.jobrecord`): the request and csub's answer at submit, the outcome at the end of the wait.
`read_untrusted` is how every file written by a sandboxed job is read back.
"""

from __future__ import annotations

import asyncio
import inspect
import logging
import os
import re
import shlex
import shutil
import threading
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import TYPE_CHECKING, Any

from mia_core.config import GatewayCfg
from mia_core.hosts import csub_hosts
from mia_core.jobrecord import usage_of, write_finished, write_submitted
from mia_core.layout import Layout
from mia_core.locks import LockLost
from mia_core.transfers import TRANSFERS_DIR, TRANSFERS_ENV
from mia_core.untrusted import read_untrusted as read_untrusted
from mia_core.untrusted import write_atomic

from .models import JobOutcome

if TYPE_CHECKING:
    import csub

log = logging.getLogger(__name__)

JOB_KEY_RE = re.compile(r"[A-Za-z0-9._-]{1,120}")
REASON_CHARS = 200  # LSF's reason for ending a job is one line; this much of it is kept
BROKER_CALLS = 8  # calls a job runner has at the broker at once: its socket holds 16 more and refuses the rest
STATUS_IDS = 1000  # job ids csub takes in one status request
PRIVATE_CACHE = "cache-private"  # where the harness keeps what a job fetched and could not put in the shared cache
BLOCK_CACHE = "staging"  # where a harness command keeps the blocks of its range reads, in `blocks` and nothing else


def drop_downloads(workspace: Path) -> None:
    """Remove what the harness downloaded into an ended job's workspace, wherever in it the harness ran: every
    `cache-private` directory (whole source files) and every `staging` directory that holds only `blocks` (a
    command removes its own when it exits, and one that was killed does not). No later job reads either. A link
    of such a name stays, and so does its target: what a job left is untrusted."""
    for folder, names, _files in os.walk(workspace):
        for name in (PRIVATE_CACHE, BLOCK_CACHE):
            path = Path(folder) / name
            if name not in names or (name == BLOCK_CACHE and not _only_blocks(path)):
                continue
            names.remove(name)
            shutil.rmtree(path, ignore_errors=True)  # refuses a link; best effort


def _only_blocks(path: Path) -> bool:
    """Whether a directory named `staging` is the harness's: empty, or with `blocks` alone."""
    try:
        return not path.is_symlink() and {entry.name for entry in path.iterdir()} <= {"blocks"}
    except OSError:
        return False


@dataclass
class JobSpec:
    """Everything csub needs to run one job."""

    name: str  # csub job name (no username in it)
    command: str  # shell script; runs with cwd = workspace
    workspace: str  # rw mount + cwd; unique per job (the cwd-lookup key)
    walltime_min: int
    cpus: int = 1
    mem_mb: int = 4000
    allow_hosts: list[str] = field(default_factory=list)
    ro_mounts: list[str] = field(default_factory=list)  # absolute paths
    rw_mounts: list[str] = field(default_factory=list)  # absolute paths, besides the workspace
    agent: str | None = None  # csub launcher agent mode, e.g. "claude"; gated by the policy [agents] table
    env: dict[str, str] = field(default_factory=dict)
    # an agent job's prompt and its stream-json output, relative to the workspace: its record keeps both
    prompt_file: str | None = None
    transcript_file: str | None = None


def through_gateway(spec: JobSpec, gateway: GatewayCfg | None) -> JobSpec:
    """An agent job as it runs on the gateway's key and not on the account's Claude login: no agent mode, so
    nothing of the login is bound into it; the directories of the key and of Claude Code's program read-only;
    the gateway's host as the last it may reach; and a command that reads the key from its file before
    anything else. The key is in no request, no environment a job is submitted with and no command line. Any
    other job, and every job of an installation with no gateway, is returned as it is."""
    if gateway is None or spec.agent != "claude":
        return spec
    key_file, program_dir = shlex.quote(str(gateway.key_file)), shlex.quote(str(gateway.claude_code.parent))
    reads_key = (
        f'export PATH={program_dir}:"$PATH"\n'
        f"export ANTHROPIC_BASE_URL={shlex.quote(gateway.url)} CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC=1\n"
        f'ANTHROPIC_AUTH_TOKEN="$(tr -d \'[:space:]\' < {key_file})" && [ -n "$ANTHROPIC_AUTH_TOKEN" ] \\\n'
        '  || { echo "the gateway\'s key cannot be read" >&2; exit 1; }\n'
        "export ANTHROPIC_AUTH_TOKEN\n"
    )
    mounts = [str(gateway.key_file.parent), str(gateway.claude_code.parent)]
    return replace(
        spec,
        agent=None,
        command=reads_key + spec.command,
        ro_mounts=[*spec.ro_mounts, *(mount for mount in mounts if mount not in spec.ro_mounts)],
        allow_hosts=[*(host for host in spec.allow_hosts if host != gateway.host), gateway.host],
    )


def csub_client(session: str) -> csub.Client:
    """A csub client bound to `session`, which groups a deployment's jobs on the broker."""
    import csub
    from csub.client import load_client_config

    return csub.Client(load_client_config().with_(session=session))


class Gated:
    """A csub client that has at most `BROKER_CALLS` calls at the broker at once; the others wait their turn
    here. The broker answers one request at a time and refuses a connection its socket has no place for."""

    def __init__(self, client: Any):
        self._client, self._gate = client, threading.BoundedSemaphore(BROKER_CALLS)

    def __getattr__(self, name: str) -> Any:
        found = getattr(self._client, name)
        if not callable(found):
            return found

        def call(*args: Any, **kwargs: Any) -> Any:
            with self._gate:
                return found(*args, **kwargs)

        return call


class CsubJobs:
    """Submit-once job runner. Job ids are remembered as `<key>.id` files in `id_dir`; with `paths`, every job
    whose workspace is under its work root leaves a record under its records root."""

    def __init__(
        self,
        session: str,
        id_dir: Path,
        client_factory: Callable[[], Any] | None = None,
        sleep: Callable[[float], Any] = asyncio.sleep,
        poll_s: float = 60.0,
        paths: Layout | None = None,
        gateway: GatewayCfg | None = None,
    ):
        self.session, self.id_dir, self.paths, self.gateway = session, Path(id_dir), paths, gateway
        self._factory = client_factory or (lambda: csub_client(session))
        self._client: Gated | None = None
        self._asked: dict[str, list[asyncio.Future]] = {}  # per job id, the waits that asked for its status
        self._asking: asyncio.Future | None = None  # the task that answers them (`_ask`)
        self._poll: asyncio.Future | None = None  # the poll every waiting job sleeps until (`_next_poll`)
        self._submitting: dict[str, threading.Lock] = {}  # per job key: see `_submit_once`
        self._sleep, self._poll_s = sleep, poll_s
        # Given a record's address, the rows of the transfers its job made and the service; a worker sets it.
        self.transfers_sink: Callable[[str, list[dict], str], Any] | None = None

    @property
    def client(self) -> Any:
        """The csub client, created on first use; every call to the broker goes through its gate."""
        if self._client is None:
            self._client = Gated(self._factory())
        return self._client

    async def submit(self, key: str, spec: JobSpec | Callable[[], JobSpec | Awaitable[JobSpec]]) -> str:
        """Submit at most once per key. Returns the job id.

        The id file is checked first; failing that, the broker is asked for a job already running in the
        spec's workspace (submitted before a crash, but never recorded). A callable `spec` is only built
        when the id file is missing, so an expensive or environment-dependent spec is not built on reattach; the
        callable may return a spec or an awaitable of one, which is awaited."""
        if not JOB_KEY_RE.fullmatch(key):
            raise ValueError(f"invalid job key {key!r}: want {JOB_KEY_RE.pattern}")
        id_file = self.id_dir / f"{key}.id"
        if id_file.exists():
            return id_file.read_text().strip()
        if callable(spec):
            built = spec()
            spec = await built if inspect.isawaitable(built) else built
        spec = through_gateway(spec, self.gateway)
        self._keep_records_apart(key, spec)
        request = {
            "command": spec.command,
            "shell": True,
            "cwd": spec.workspace,
            "name": spec.name,
            "cpus": spec.cpus,
            "mem_mb": spec.mem_mb,
            "walltime_min": spec.walltime_min,
            "allow_hosts": csub_hosts(spec.allow_hosts),  # a pattern `*.<domain>` as its domain
            "agent": spec.agent,
            "session": self.session,
            "mounts": [
                {"path": spec.workspace, "mode": "rw"},
                *({"path": mount, "mode": "rw"} for mount in spec.rw_mounts),
                *({"path": mount, "mode": "ro"} for mount in spec.ro_mounts),
            ],
        }
        request["env"] = {**spec.env, TRANSFERS_ENV: f"{spec.workspace}/{TRANSFERS_DIR}"}
        return await asyncio.to_thread(self._submit_once, key, id_file, spec, request)

    def _submit_once(self, key: str, id_file: Path, spec: JobSpec, request: dict) -> str:
        """Look for the key's job, submit if there is none, and write the id file and the record, as one step no
        other call for the key runs beside. It runs in a thread to its end: an activity attempt that was cancelled
        while csub answered still records the job it started, and the attempt after it waits here and finds it."""
        # ponytail: one lock object per key for the worker's life; drop each after its write if that ever weighs.
        with self._submitting.setdefault(key, threading.Lock()):
            if id_file.exists():
                return id_file.read_text().strip()
            # same workspace (unique per job): submitted, then the worker died before writing the id file
            running = self._running_in(spec.workspace)
            answer = None
            if running:
                job_id = running
            else:
                answer = self.client.submit(request)
                job_id = answer.job_id
            write_atomic(id_file, job_id)
            write_submitted(
                self.paths,
                spec.workspace,
                service=self.session,
                key=key,
                job_id=job_id,
                request=request,
                submit=answer,
                prompt_file=spec.prompt_file,
                transcript_file=spec.transcript_file,
            )
        return job_id

    def _running_in(self, workspace: str) -> str | None:
        """The id of a job the broker holds as running in `workspace`, None when there is none."""
        where = os.path.realpath(workspace)
        for status in self.client.status():
            if os.path.realpath(getattr(status, "cwd", None) or "/nonexistent") == where:
                return status.job_id
        return None

    def find(self, key: str, workspace: str) -> tuple[str, bool] | None:
        """The job submitted under `key`, if there is one: (its id, whether the id file holds it). One that runs
        in `workspace` with no id file was submitted by a worker that stopped before it wrote the file: `submit`
        records it. None: no job was submitted under the key. It waits for a submit of the key that is under
        way, and submits nothing."""
        if not JOB_KEY_RE.fullmatch(key):
            raise ValueError(f"invalid job key {key!r}: want {JOB_KEY_RE.pattern}")
        id_file = self.id_dir / f"{key}.id"
        with self._submitting.setdefault(key, threading.Lock()):
            if id_file.exists():
                return id_file.read_text().strip(), True
            running = self._running_in(workspace)
        return (running, False) if running else None

    async def _status(self, job_id: str) -> Any:
        """The job's status as csub gives it, None when LSF knows no such job. Jobs that are asked about at the
        same time share one call to the broker (`_ask`)."""
        asked: asyncio.Future = asyncio.get_running_loop().create_future()
        self._asked.setdefault(job_id, []).append(asked)
        if self._asking is None or self._asking.done():
            self._asking = asyncio.ensure_future(self._ask())
        return await asked

    async def _ask(self) -> None:
        """Answer every wait that asked for a job's status, with one status call for `STATUS_IDS` jobs; what is
        asked while a call is out goes with the next. A call that fails fails the waits it was for."""
        while self._asked:
            asked, self._asked = self._asked, {}
            ids, found, failure = list(asked), {}, None
            try:
                for start in range(0, len(ids), STATUS_IDS):
                    for status in await asyncio.to_thread(self.client.status, ids[start : start + STATUS_IDS]):
                        found[status.job_id] = status
            except Exception as error:
                failure = error
            for job_id, waits in asked.items():
                for wait in waits:
                    if wait.done():  # its activity was cancelled while the call was out
                        continue
                    if failure is None:
                        wait.set_result(found.get(job_id))
                    else:
                        wait.set_exception(failure)

    async def _next_poll(self) -> None:
        """Sleep until the next poll, which every job being waited for shares: they wake together, and so ask
        for their statuses together. A job that begins to be waited for is asked about at once and joins."""
        if self._poll is None or self._poll.done():
            self._poll = asyncio.ensure_future(self._sleep(self._poll_s))
        await asyncio.shield(self._poll)  # a wait that is cancelled leaves the others their poll

    def _keep_records_apart(self, key: str, spec: JobSpec) -> None:
        """Refuse a job that could write the job records: one whose workspace or read-write mount is the records
        directory, lies in it, or contains it."""
        if self.paths is None:
            return
        records = Path(os.path.realpath(self.paths.records_root))
        for mount in (spec.workspace, *spec.rw_mounts):
            real = Path(os.path.realpath(mount))
            if records.is_relative_to(real) or real.is_relative_to(records):
                raise ValueError(f"job {key}: {mount} is writable and holds the job records ({records})")

    async def wait(self, job_id: str, workspace: str, heartbeat: Callable[[str], None]) -> JobOutcome:
        """Poll until the job is finished (or forgotten by LSF), calling `heartbeat` with each state seen.

        The script writes its exit code to `exit_code` in the workspace; that file settles the outcome when
        LSF has already forgotten the job. A heartbeat that raises `LockLost` kills the job before the error
        propagates: the lock it ran under is gone, so nothing it writes from here on is ours."""
        while True:
            status = await self._status(job_id)
            state = status.state if status else "UNKNOWN"
            try:
                heartbeat(state)
            except LockLost:
                await asyncio.to_thread(self.client.kill, [job_id])
                raise
            if status is None or status.terminal:
                break
            await self._next_poll()
        raw = (read_untrusted(Path(workspace), "exit_code", 64) or "").strip()
        try:
            file_code = int(raw) if raw.isascii() else None
        except ValueError:
            file_code = None
        if state == "UNKNOWN" and file_code is not None:  # LSF forgot the job, but the script ran to the end
            state = "DONE" if file_code == 0 else "EXIT"
        exit_code = status.exit_code if status and status.exit_code is not None else file_code
        said = getattr(status, "exit_reason", None)  # LSF's own line when LSF ended the job (csub passes it on)
        exit_reason = said[:REASON_CHARS] if isinstance(said, str) else ""
        ended = {
            "state": state,
            "exit_code": exit_code,
            "exit_reason": exit_reason or None,
            "exec_host": getattr(status, "exec_host", None),
            "queue": getattr(status, "queue", None),
        }
        rows = await asyncio.to_thread(
            write_finished, self.paths, workspace, job_id=job_id, outcome=ended, usage=usage_of(status)
        )
        where = self.paths.address(workspace) if self.paths else None
        # also with no rows: the ledger then knows the job carried nothing. With None nobody knows what it
        # carried, and its minutes on a host are no evidence of how the host held up
        if where and self.transfers_sink and rows is not None:
            try:
                await asyncio.to_thread(self.transfers_sink, where, rows, self.session)
            except Exception:  # best effort: a delivery never fails a wait
                log.warning("transfers of %s were not delivered", where, exc_info=True)
        await asyncio.to_thread(drop_downloads, Path(workspace))
        return JobOutcome(job_id, state, exit_code, exit_reason=exit_reason)
