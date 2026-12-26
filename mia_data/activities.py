"""The mia-data Temporal activities: the only code that touches GitHub, csub and the filesystem.

The worker keeps each round's trusted inputs (record, downloads entry, pins, checked bindings) under
state_dir/rounds/<round_id>, which is never mounted into a job. Jobs get copies in their workspaces under
work_root. Every file a job wrote is read back with `read_untrusted` and parsed defensively, and the
results that enter workflow history are the small dataclasses in models.py.
"""

from __future__ import annotations

import asyncio
import dataclasses
import functools
import hashlib
import json
import logging
import math
import re
import shutil
import socket
import time
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast
from urllib.parse import quote, urlsplit

import yaml
from temporalio import activity
from temporalio.exceptions import ApplicationError

from autodev.activities import NO_COMMITS, PERMANENT_CSUB, permanent_errors
from autodev.agent import hosts_marker
from autodev.github import GitHubError
from autodev.jobs import JobSpec
from mia_core import autonomy
from mia_core.assets import raw_asset
from mia_core.config import manifest_path
from mia_core.hosts import covered, csub_hosts, is_host_or_pattern, missing_hosts
from mia_core.jobrecord import job_link, transferred_bytes
from mia_core.judge.evidence import (
    PROGRAM_FILE,
    PROGRAM_SOURCE,
    evidence_digest,
    named_judge,
    read_claude_json,
    read_verdict,
)
from mia_core.judge.evidence import build as build_evidence
from mia_core.judge.policy import POLICY_VERSION, authorized, new_assessment
from mia_core.judge.schema import (
    effective_verdict,
    prompt_text,
    prompt_version,
    worst_finding,
)
from mia_core.layout import Layout
from mia_core.locks import LockLost, heartbeat_through, release_or_log, take_or_holder
from mia_core.registry import Registry, RegistryError, best_effort
from mia_core.temporal import heartbeats, this_round
from mia_core.untrusted import SECRET_RE, neutralize, read_untrusted
from mia_core.untrusted import loads as _loads
from mia_core.untrusted import text as _text
from mia_core.untrusted import texts as _texts
from mia_core.untrusted import write_atomic as write_atomic

from . import catalog, snippets
from . import publish as crop_publish
from .binding import check_binding, hosts, record_gaps, record_urls
from .config import HUMAN_LABELS, STAGE_SENTENCES, STAGES, dataset_state, round_open
from .fix import BASE_FILE as FIX_BASE
from .fix import BRANCH as FIX_BRANCH
from .fix import FIX_BYTES, FixRefused, NothingChanged, check_fix, pr_body, pr_title
from .fix import FIXED_FILE as FIX_FILE
from .fix import SOURCE_FILE as FIX_SOURCE
from .gallery import crop_evidence, crop_json, gallery_files
from .jobspec import (
    ADVICE_FILE,
    SHA_RE,
    HostsNotAllowed,
    NoReachableFiles,
    PinMoved,
    advise_prompt,
    check_hosts_allowed,
    check_usable,
    crop_job,
    debug_job,
    debug_prompt,
    harness_pin,
    harness_snapshot,
    judge_job,
    lock_dir,
    match_job,
    match_prompt,
    smoke_job,
    snapshot,
    snapshot_path,
    verify_job,
    with_hosts,
)
from .models import (
    ADVISERS,
    DEBUGGER,
    WAITS_FOR,
    AssessmentWritten,
    AutodevLook,
    DatasetState,
    DebugResult,
    FixResult,
    GalleryResult,
    JobArgs,
    JobDone,
    JudgeResult,
    LockTaken,
    MatchResult,
    Pins,
    PrUpdate,
    Reservation,
    Revocation,
    RoundLimits,
    SmokeResult,
    VerifyResult,
    sets_view,
)
from .poll import run_poll
from .publish import CROP_ID_RE, REVOKED_FILE, Conflict
from .status import (
    PLACED,
    render_binding,
    render_crops_table,
    render_jobs,
    render_judge_comment,
    render_links,
    render_result,
    stage_entries,
)

if TYPE_CHECKING:
    from temporalio.client import Client

    from autodev.github import GitHub
    from autodev.jobs import CsubJobs

    from .config import Config

log = logging.getLogger(__name__)


def _refused_host(report: dict) -> object:
    """The host a harness report says the job was refused (`host_not_allowed`: {host, chain}), or None."""
    refused = report.get("host_not_allowed")
    return refused.get("host") if isinstance(refused, dict) else None


def _host_names(value: object) -> list[str]:
    """What a job wrote as the hosts it was refused (a list, or one value), lowercased, keeping only exact host
    names and patterns `*.<domain>`: at most 20."""
    named = (item.lower() for item in (value if isinstance(value, list) else [value]) if isinstance(item, str))
    return [host for host in named if is_host_or_pattern(host)][:20]


TEST_PR_RE = re.compile(r"i0-e(\d+)-[0-9a-f]{7}")  # `mia-data test-pr`'s round id: PR <n> at a head, no data issue
ROUND_RE = re.compile(rf"i\d+-e\d+|{TEST_PR_RE.pattern}")
# what a job leaves in its workspace that says how it went: copied for the debugging agent, each cut at this size
ROUND_FILES = (
    "binding.yaml",
    "outcome.json",
    "smoke.json",
    "crops/report.json",
    "verify.json",
    "claude.json",
    "claude.err",
    "exit_code",
)
EVIDENCE_BYTES = 1 << 20
HISTORY_ROUNDS = 3  # how many earlier rounds' job files the debugger of a round is given
HISTORY_CHARS = 100_000  # ... and how much of the end of the dataset's timeline
ADVICE_CHARS = 16000  # what is kept of an advice for the match agent
LOG_BYTES = 64 << 10  # the end of a job's stdout and stderr
KIND_RE = re.compile(r"[a-z][a-z0-9-]{0,60}")  # a job kind, optionally with a suffix (crop-<sha>)
HEX64 = re.compile(r"[0-9a-f]{64}")
NAME_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]*")  # a snippet directory
SNIPPET_BRANCH_RE = re.compile(r"snippets/issue-(\d+)")  # the branch of the pull request autodev makes for an issue


def snippet_suffix(org: str | None, issue: str) -> str:
    """What the name of a new snippet for mia-snippets issue `issue` ends in: `-i<issue>`, or `-<org>-<issue>`
    where the installation names its snippets after an org (`github.snippet_org`)."""
    return f"-{org}-{issue}" if org else f"-i{issue}"


# the heading of autodev's summary of a round that changed nothing (`autodev.activities.render_summary`)
NO_COMMITS_RE = re.compile(rf"### \S+: round \d+ {NO_COMMITS}[^\n]*\n")
MARKER_RE = re.compile(r"(?s)<!--.*?-->")
HEADING_RE = re.compile(r"(?m)^#+\s*")  # a Markdown heading's hashes, which mean nothing inside a sentence
# the line of a snippets issue that names the hosts its agent's job may reach (`open_snippet_issue`)
REACH_RE = re.compile(r"The reader's job may reach [^\n]*?<!-- autodev: hosts[^>]*?-->")
EVIDENCE_FILE_BYTES = 64 << 20  # the largest file of the judge's evidence that is shared with the developer
NO_CHANGE_RE = re.compile(r"<!-- \S+: no-change (\S+) -->")  # autodev's marker on a validated "nothing to change"
CROP_STATUS = {
    "pending": "test crops running",
    "success": "test crops passed",
    "failure": "test crops failed",
    "error": "test crops could not run",
}
PERMANENT = (
    HostsNotAllowed,
    NoReachableFiles,
    PinMoved,
    Conflict,
    ValueError,
    FileNotFoundError,
    yaml.YAMLError,
)  # inputs that a retry can't fix


def mia_permanent_errors[Fn: Callable[..., Awaitable]](fn: Fn) -> Fn:
    """Decorator: autodev's permanent_errors, plus mia-data's own permanent failures.

    A moved pin, a host outside the policy, a publication conflict, a bad input (malformed YAML too) or a
    missing state file stop the round instead of burning retries. A host error's hosts are the failure's details."""
    inner = permanent_errors(fn)

    @functools.wraps(fn)
    async def wrapper(*args, **kwargs):
        try:
            return await inner(*args, **kwargs)
        except PERMANENT as error:  # the type names the exception: an ApplicationError's text begins with it
            details = getattr(error, "hosts", ())
            raise ApplicationError(str(error), *details, type=type(error).__name__, non_retryable=True) from error

    return cast(Fn, wrapper)


def installation_words(cfg: Config) -> list[str]:
    """The names of this installation's directories and hosts: what nothing sent outside it may hold."""
    paths, service = cfg.paths, cfg.service
    places = [*paths.directories().values(), cfg.harness.dir]
    urls = [getattr(paths, f"{root}_url") for root in paths.ROOTS]
    urls += [service.url, service.public_url] if service else []
    hosts = [urlsplit(url).hostname for url in urls if url]
    return [str(name) for name in (*places, Path.home(), *hosts, socket.gethostname()) if name]


def _small_dict(value: Any, limit: int = 16384) -> dict | None:
    """Job-reported JSON goes into workflow history only as a small dict (the result fields are typed dict)."""
    try:
        return value if isinstance(value, dict) and len(json.dumps(value)) <= limit else None
    except (TypeError, ValueError):
        return None


def _job_json(workspace: str | Path, rel: str) -> Any:
    """A JSON file a job wrote, or None if missing, unreadable or malformed."""
    return _loads(read_untrusted(Path(workspace), rel, 1 << 20))


def _bytes_fetched(paths: Layout, workspace: str) -> int:
    """What the crop job of `workspace` downloaded: the count in its `crops/report.json`. A job that ended before
    it wrote one (LSF killed it) has none: for it, the bytes of the transfers its job record holds."""
    report = _job_json(workspace, "crops/report.json")
    fetched = report.get("bytes_fetched") if isinstance(report, dict) else None
    return fetched if type(fetched) is int and fetched >= 0 else transferred_bytes(paths, workspace)


def _action(event_id: str | None) -> int | None:
    """The action id an event id is (buffer-api sends an action as an event with its id); None for no event."""
    return int(event_id) if event_id and event_id.isdecimal() else None


def _when(iso: str | None) -> datetime | None:
    """An ISO-8601 time as an aware datetime (GitHub's `Z`, or an offset; none given is UTC); None if unreadable."""
    try:
        parsed = datetime.fromisoformat((iso or "").replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)


def _fenced(text: str, lang: str = "") -> str:
    """`text` in a markdown code fence longer than any backtick run inside it."""
    fence = "`" * max(3, 1 + max(map(len, re.findall(r"`+", text)), default=0))
    return f"{fence}{lang}\n{text.rstrip()}\n{fence}"


def history_text(found: dict, limit: int) -> str:
    """A subject's timeline (`Registry.timeline`) as text for an agent: its entries and the actions sent to it,
    oldest first, each under a line that says when and at which stage of which round, or who asked for what;
    the end of it when it is longer than `limit` characters."""
    items = []
    for entry in found.get("entries") or ():
        where = " · ".join(str(part) for part in (entry.get("stage"), entry.get("round")) if part)
        items.append(
            (str(entry.get("at")), f"## {entry.get('at')}" + (f" · {where}" if where else ""), entry.get("body"))
        )
    for action in found.get("actions") or ():
        asked = (
            f"## {action.get('at')} · action `{action.get('action')}` by {action.get('actor')} ({action.get('state')})"
        )
        items.append((str(action.get("at")), asked, (action.get("payload") or {}).get("note")))
    text = "\n\n".join(f"{head}\n\n{body or ''}".rstrip() for _, head, body in sorted(items, key=lambda item: item[0]))
    return text if len(text) <= limit else "(earlier entries are cut)\n\n" + text[-limit:]


def withdrawn_snippets(checkout: Path) -> dict[str, str]:
    """snippet name -> reason, from the WITHDRAWN.yaml of a snippets checkout. A round asks its commit's catalog
    (`snippets.names`)."""
    return snippets.withdrawn_of(read_untrusted(checkout, "WITHDRAWN.yaml", 1 << 20) or "")


class Activities:
    """The activity implementations, bound to the GitHub clients (the data, snippets and catalog repos, and the catalog's writer),
    the csub job runner and the Temporal client.

    `bot` is the GitHub login mia-data posts as. `probe` returns the csub policy's allowed_hosts patterns;
    it is injectable for tests."""

    def __init__(
        self,
        cfg: Config,
        gh_data: GitHub,
        gh_snippets: GitHub,
        gh_catalog: GitHub,
        jobs: CsubJobs,
        bot: str,
        client: Client | None = None,
        probe: Callable[[], list[str]] | None = None,
        catalog_writer: GitHub | None = None,
    ):
        self.cfg, self.gh_data, self.gh_snippets, self.gh_catalog = cfg, gh_data, gh_snippets, gh_catalog
        # the catalog's client that files a record's fix, with tokens of the installation on the catalog; every
        # read goes through `gh_catalog`, which needs none
        self.catalog_writer = catalog_writer
        self.jobs, self.bot, self.client = jobs, bot, client
        if cfg.service is None:
            raise ValueError("mia-data needs a `service` section: buffer-api holds its stages and timelines")
        self.registry = Registry.from_config(cfg.service)  # buffer-api: stages, timelines, actions, budgets
        if jobs is not None:  # a job's transfer rows go to the ledger at its end
            jobs.transfers_sink = self.registry.put_transfers
        self.page_url = cfg.service.page_url
        self.probe = probe or (lambda: list(jobs.client.probe().allowed_hosts))
        # ponytail: in memory, so a worker restart re-sends each PR once (the workflow dedupes by pr_state)
        self._sent: dict[int, tuple] = {}  # poll: PR number -> the (head, state, merge, needs_human) last signalled

    @property
    def temporal(self) -> Client:
        """The Temporal client; only the worker's activities (poll) have one."""
        if self.client is None:
            raise RuntimeError("no Temporal client: this activity runs only inside the worker")
        return self.client

    def all(self) -> list:
        """The main queue's activities; await_job runs on the -await queue."""
        return [
            self.admit,
            self.resume_root,
            self.ask_autodev,
            self.limits,
            self.poll,
            self.set_stage,
            self.write_sets,
            self.stage_result,
            self.comment,
            self.prepare_match,
            self.prepare_debug,
            self.read_debug,
            self.propose_fix,
            self.prepare_advise,
            self.debug_go,
            self.prepare_job,
            self.submit,
            self.read_match,
            self.read_smoke,
            self.read_verify,
            self.take_lock,
            self.release_lock,
            self.publish_gallery,
            self.publish_crops,
            self.refuse_label,
            self.close_snippet_issue,
            self.share_evidence,
            self.read_feedback,
            self.open_snippet_issue,
            self.pr_state,
            self.autodev_look,
            self.set_crop_status,
            self.tree_sha,
            self.adopt_pr_binding,
            self.paused,
            self.reserve,
            self.slot_room,
            self.settle,
            self.assess,
            self.revoke_dataset,
            self.prepare_judge,
            self.read_judge,
            self.kill_job,
        ]

    # --- helpers -----------------------------------------------------------------------------

    def _clean(self, text: str) -> str:
        return neutralize(text, self.gh_data.tokens())

    async def _bot_comment(self, gh: GitHub, number: int, marker: str) -> dict | None:
        """The bot's own comment carrying `marker` (an outsider's copy must not count)."""
        return next(
            (
                comment
                for comment in await gh.issue_comments(number)
                if (comment.get("user") or {}).get("login") == self.bot and marker in (comment.get("body") or "")
            ),
            None,
        )

    async def _comment_once(self, gh: GitHub, number: int, body: str, marker: str) -> str | None:
        """Post the comment unless one with this marker exists. Returns the comment's URL (the earlier one, on a retry)."""
        return (await self._bot_comment(gh, number, marker) or await gh.comment(number, body)).get("html_url")

    async def _post(
        self,
        issue: int,
        body: str,
        marker: str,
        *,
        round_id: str | None = None,
        stage: str | None = None,
        data: dict | None = None,
    ) -> None:
        """Write what a round has to say about its dataset: a stage, a text (once per marker), or both. It is the
        subject's stage and a timeline entry in the registry, a required write, and no GitHub call (spec
        webapp-actions §6). `data` rides with a stage: the keys of the subject's data it replaces."""
        write = functools.partial(
            self.registry.append_entry,
            "dataset",
            issue,
            body=body,
            marker=marker,
            round_id=round_id,
            stage=stage,
            data=data,
        )
        await asyncio.to_thread(write)

    async def _action(self, number: int, event_id: str) -> dict | None:
        """The action whose id is this event id, with its `subject` and the subject's `actions`; None when the
        event is not an action (a signal the workflow made itself). An action of another subject is an error."""
        registry = self.registry
        action = await asyncio.to_thread(registry.action, event_id)
        if action is None:
            return None
        if (action["kind"], action["number"]) != ("dataset", number):
            raise ValueError(f"event {event_id} is not an action on dataset #{number}")
        found = await asyncio.to_thread(registry.timeline, "dataset", number)
        if found is None:
            raise ValueError(f"dataset #{number} is not in the registry")
        return {**action, "subject": found["subject"], "actions": found["actions"]}

    def _round_dir(self, round_id: str) -> Path:
        """state_dir/rounds/<round_id>: the round's record, downloads entry, pins and bindings (never mounted)."""
        if not ROUND_RE.fullmatch(round_id):
            raise ValueError(f"bad round id {round_id!r}")
        return self.cfg.paths.state("rounds") / round_id

    def _pins(self, round_id: str) -> Pins:
        return Pins(**json.loads((self._round_dir(round_id) / "pins.json").read_text()))

    async def _note_refused(self, round_id: str, hosts: object) -> dict | None:
        """Tell the registry which hosts a job of a dataset round was refused, best effort: they show on the
        dataset's page, where a person approves them. `hosts` is what a job left: anything but host names is
        dropped. The registry's answer (`Registry.add_refused_hosts`), or None when nothing was sent or the call
        failed."""
        named = [host.lower() for host in (hosts if isinstance(hosts, list) else [hosts]) if isinstance(host, str)]
        if not named:
            return None
        try:
            record = self._pins(round_id).record
        except (OSError, ValueError, TypeError):
            return None  # ponytail: a PR head's test round lies elsewhere and tells nobody; its match round did
        try:
            return await asyncio.to_thread(self.registry.add_refused_hosts, record, named[:20], round_id)
        except RegistryError as error:
            log.warning("refused hosts of %s: registry write skipped: %s", record, error)
            return None

    def _round_workspace(self, issue: int, round_id: str) -> Path:
        """work_root/issue-<n>/<round>, the parent of the round's job workspaces; a test-pr round's is
        work_root/test-pr/<pr>/<head>."""
        round_dir = self._round_dir(round_id)
        if match := TEST_PR_RE.fullmatch(round_id):
            return self.cfg.paths.test_pr(match.group(1), self._pins(round_id).snippets_commit)
        return self.cfg.paths.round(issue, round_dir.name)

    def _make_workspace(self, issue: int, round_id: str, kind: str, attempt: int) -> Path:
        """Create (if needed) and return the workspace for one job: <round workspace>/<kind>-<attempt>."""
        if not (KIND_RE.fullmatch(kind) and type(attempt) is int and attempt >= 1):
            raise ValueError(f"bad job kind/attempt {kind!r}/{attempt!r}")
        workspace = self._round_workspace(issue, round_id) / f"{kind}-{attempt}"
        workspace.mkdir(parents=True, exist_ok=True)
        return workspace

    def _job_workspace(self, issue: int, round_id: str, workspace: str) -> Path:
        """Check that a workspace path (an activity argument) really is one of this issue's round."""
        path = Path(workspace)
        if path.parent != self._round_workspace(issue, round_id) or path.is_symlink():
            raise ValueError(f"{workspace} is not a workspace of issue {issue} round {round_id}")
        return path

    @staticmethod
    def _crops_dir(workspace: Path) -> Path:
        """The crops/ directory a crop job wrote, which must be a real directory inside its workspace."""
        crops_dir = workspace / "crops"
        if crops_dir.is_symlink() or not crops_dir.is_dir():
            raise ValueError(f"{crops_dir} is not a directory")
        return crops_dir

    def _record(self, round_id: str) -> dict:
        return yaml.safe_load((self._round_dir(round_id) / "record.yaml").read_text()) or {}

    def _dataset_dir(self, round_id: str, pins: Pins) -> Path:
        """Where the dataset's crops are published under storage_root."""
        return self.cfg.paths.storage_root / catalog.dataset_folder(self._record(round_id), pins.record)

    def dataset_fields(self, issue: int, round_id: str, stage: str) -> dict:
        """The registry row for the dataset at `stage`: its state (`dataset_state`: the stage decides, and `done`
        counts as prepared only when the folder holds a binding and a manifest that matches it), the manifest's
        facts when the folder has them, and the reason when a `done` round saved nothing."""
        try:
            pins = self._pins(round_id)
            dataset_dir = self._dataset_dir(round_id, pins)
            crop_publish.check_owner(dataset_dir, pins.record)
            if (dataset_dir / REVOKED_FILE).is_file():  # revoked stays revoked until a new round saves its crops
                return {"state": "revoked", "data_stage": stage, "issue": issue}
            row = crop_publish.prepared_row(dataset_dir)
            why = f"`{dataset_dir.name}` holds no binding.yaml with a matching manifest.json"
        except (ValueError, OSError, Conflict) as err:
            # no derivable folder (unclear record), unreadable, or another record's folder: a state row only
            log.warning("round %s: no prepared lookup: %s", round_id, err)
            row, why = None, str(err)
        facts = {name: value for name, value in (row or {}).items() if name not in ("record", "state")}
        unsaved = stage == "done" and row is None
        reason = f"the round is `done` but its crops are not saved: {why}. Run it again." if unsaved else None
        state = dataset_state(stage, saved=row is not None)
        return {**facts, "state": state, "reason": reason, "data_stage": stage, "issue": issue}

    def _report_dataset(self, registry: Registry, issue: int, round_id: str, stage: str) -> None:
        """Put the dataset's row to the registry; never raises: a catalog record of the wrong shape (it is
        untrusted) or a down service is logged and the stage goes on. A round that ended before it was pinned
        (refused at admission) writes its row too, under the subject's key, which is the record `admit` pins:
        what follows the dataset reads its row."""
        try:
            record = self._pins(round_id).record
        except (ValueError, OSError) as err:
            try:
                found = registry.timeline("dataset", issue)
            except RegistryError:
                found = None
            record = str(((found or {}).get("subject") or {}).get("key") or "")
            if not catalog.ID_RE.fullmatch(record):
                log.warning("round %s: registry write skipped: %s", round_id, err)
                return
        try:
            registry.put_dataset(record, **self.dataset_fields(issue, round_id, stage))
        except Exception:
            log.exception("%s: registry write skipped", record)

    async def _snapshot(self, sha: str) -> Path:
        return await asyncio.to_thread(snapshot, self.cfg, sha, self.gh_snippets.tokens)

    async def _names(self, sha: str) -> snippets.Names:
        """The snippet names of commit `sha`, from its catalog, which is built where there is none."""
        return await asyncio.to_thread(snippets.names, self.cfg, sha, self.gh_snippets.tokens)

    # --- admission and display ---------------------------------------------------------------

    @activity.defn(name="admit")
    @mia_permanent_errors
    async def admit(self, issue: int, event_id: str) -> Pins:
        """Pin the round: the record is the subject's key, record_commit comes from the downloads state (or the
        catalog's main when the record was never downloaded: its jobs fetch on demand), then snippets main and the
        harness checkout. The round is charged to whoever asked for it: the root its `go` carries, else the
        dataset itself. A record that lacks what a round needs (`record_gaps`), or whose dataset folder is another
        record's, is refused here, before any job runs. Written once to state_dir/rounds/<round_id>/; a retry
        returns the same pins."""
        if not re.fullmatch(r"\d+", str(event_id)):
            raise ValueError(f"bad event id {event_id!r}")
        round_dir = self._round_dir(f"i{int(issue)}-e{event_id}")
        if (round_dir / "pins.json").is_file():
            return Pins(**json.loads((round_dir / "pins.json").read_text()))
        action = await self._action(issue, event_id)
        if action is None:
            raise ValueError(f"event {event_id} is not an action: a round is started by one")
        record_id = action["subject"]["key"]
        if not catalog.ID_RE.fullmatch(record_id):
            raise ValueError(f"dataset #{issue} has no valid record id: {record_id!r}")
        root = action["payload"].get("root") or self.cfg.root_of(issue)
        entry = (await catalog.downloaded(self.gh_catalog)).get(record_id)
        if entry is None:
            entry = {"record_commit": await self.gh_catalog.get_ref_sha("main"), "downloaders": []}
        if not SHA_RE.fullmatch(str(entry.get("record_commit"))):
            raise ValueError(f"{record_id}: the downloads entry has no record_commit")
        path = (await catalog.record_paths(self.gh_catalog)).get(record_id)
        if path is None:
            raise ValueError(f"{record_id}: no record on main")
        record = await catalog.record(self.gh_catalog, path, entry["record_commit"])
        if gaps := record_gaps(record):
            raise ValueError(f"{record_id}: the record cannot be run: {'; '.join(gaps)}")
        crop_publish.check_owner(self.cfg.paths.storage_root / catalog.dataset_folder(record, record_id), record_id)
        pins = Pins(
            record_id,
            entry["record_commit"],
            await self.gh_snippets.get_ref_sha("main"),
            *await asyncio.to_thread(harness_pin, self.cfg),
            root=root,
        )
        await asyncio.to_thread(harness_snapshot, self.cfg, pins.harness_commit)  # freeze the source now
        write_atomic(round_dir / "record.yaml", yaml.safe_dump(record, sort_keys=False))
        write_atomic(round_dir / "downloads.json", json.dumps(entry, indent=1))
        write_atomic(round_dir / "pins.json", json.dumps(dataclasses.asdict(pins)))  # last: marks the round admitted
        return pins

    @activity.defn(name="resume_root")
    @mia_permanent_errors
    async def resume_root(self, issue: int, event_id: str) -> str:
        """Who a resumed round is charged to: the root the resume's action carries, else the dataset itself, as
        `admit` reads it for a go."""
        action = await self._action(issue, event_id)
        if action is None:
            raise ValueError(f"event {event_id} is not an action: a round is resumed by one")
        return action["payload"].get("root") or self.cfg.root_of(issue)

    @activity.defn(name="limits")
    async def limits(self) -> RoundLimits:
        """The config values the workflow needs but cannot read itself."""
        cfg = self.cfg
        return RoundLimits(
            cfg.crops.test_per_round,
            cfg.crops.per_round,
            cfg.limits.job_walltime_min,
            cfg.limits.max_pr_revisions,
            cfg.temporal.poll_minutes,
            cfg.limits.agent_max_budget_usd,
            cfg.judge.crops.mode,
            cfg.judge.max_budget_usd,
            cfg.limits.debug_cycles,
            cfg.limits.debug_wait_min,
            cfg.limits.autodev_quiet_hours,
            cfg.judge.crops.max_reworks,
        )

    # --- assessments: a human verdict on record, and the policy's answer (spec autonomous-gates §5) ---

    @activity.defn(name="assess")
    async def assess(
        self,
        issue: int,
        round_id: str,
        gate: str,
        subject_kind: str,
        subject_ref: str,
        verdict: str,
        by: str,
        summary: str = "",
        supersedes: str | None = None,
        action_id: str | None = None,
    ) -> AssessmentWritten:
        """Write the verdict as an assessment in the registry, then ask `authorized()` over everything written about
        the subject; an approve also names its assessment on the dataset row. `action_id` is the event id of the
        person's action, written on the assessment so that what they wrote with it can be shown beside it."""
        registry = self.registry
        row = new_assessment(
            gate=gate,
            subject_kind=subject_kind,
            subject_ref=subject_ref,
            verdict=verdict,
            by=by,
            at=time.time(),
            summary=summary,
            supersedes=supersedes,
            action=_action(action_id),
        )
        await asyncio.to_thread(registry.put_assessment, row)
        rows = await asyncio.to_thread(lambda: registry.assessments(subject_kind=subject_kind, subject_ref=subject_ref))
        auth = authorized(rows)
        if verdict == "approve":
            record = self._pins(round_id).record
            await asyncio.to_thread(
                best_effort, lambda: registry.put_dataset(record, assessment=row["id"]), f"{record}: assessment", log
            )
        return AssessmentWritten(row["id"], auth.ok, auth.reason)

    # --- the judge: evidence in, an assessment out (spec autonomous-gates §4, §9) -------------------

    @activity.defn(name="prepare_judge")
    @mia_permanent_errors
    async def prepare_judge(
        self,
        issue: int,
        round_id: str,
        gate: str,
        crop_workspace: str,
        verify_workspace: str,
        verified: list[dict],
        attempt: int = 1,
        tag: str = "",
    ) -> str:
        """Make the crop judge's workspace, `<round workspace>/judge-crops[-<tag>]-<attempt>` (`tag`: the tested
        commit, so every head of a round keeps its own evidence), with its evidence directory: the question, which
        lists every verified crop with the raw entry it was cut from, where, how it was placed and the raw values
        it holds, each crop's raw.png, overlay.png and crop.json, verify.json, the binding without the author's
        `reasons`, and the record (`crop_evidence`, which names no directory or host of this installation).
        Nothing from the match agent's workspace. Where the gate is given to a named judge (`judge.crops.by`) the
        judge program is copied beside the evidence. Returns the workspace path."""
        if gate != "crops":
            raise ValueError(f"prepare_judge knows the crops gate, not {gate!r}")
        workspace = self._make_workspace(issue, round_id, f"judge-{gate}" + (f"-{tag}" if tag else ""), attempt)
        crop_dir = self._job_workspace(issue, round_id, crop_workspace)
        verify_dir = self._job_workspace(issue, round_id, verify_workspace)
        record_file = self._round_dir(round_id) / "record.yaml"
        crops, items = await asyncio.to_thread(
            crop_evidence, crop_dir, verify_dir, verified, record_file, installation_words(self.cfg)
        )
        question = f"{prompt_text(gate)}\n{crops}"
        author = self._round_workspace(issue, round_id) / "match-1"
        await asyncio.to_thread(build_evidence, workspace, question, items, author_workspace=author)
        if self.cfg.judge.crops.by is not None:  # a named judge: its program runs in the workspace, beside the evidence
            await asyncio.to_thread(shutil.copyfile, PROGRAM_SOURCE, workspace / PROGRAM_FILE)
        return str(workspace)

    @activity.defn(name="read_judge")
    @mia_permanent_errors
    async def read_judge(
        self, issue: int, round_id: str, workspace: str, gate: str, subject_kind: str, subject_ref: str, mode: str
    ) -> JudgeResult:
        """Read the judge's claude.json, apply policy (serious issues only, the confidence floor), write the
        assessment `by: judge` to the registry and `verdict.json` beside the evidence, and render the comment.
        A missing or unreadable verdict is an `escalate` on record, never an error: shadow must not block.
        So is a crop verdict whose findings are not exactly the set's crops, one each (`uncovered`): what the
        judge did say is kept as its findings. At an active gate an approve the policy takes is `authorized`
        (see _granted)."""
        path = self._job_workspace(issue, round_id, workspace)
        verdict, cost, model = await asyncio.to_thread(read_verdict, path, gate == "crops")
        effective, why = effective_verdict(verdict, self.cfg.judge.min_confidence, suspect_rejects=gate == "crops")
        findings = [
            {"item": self._clean(f.item), "severity": f.severity, "note": self._clean(f.note)} for f in verdict.findings
        ]
        summary = self._clean(verdict.summary)
        row = new_assessment(
            gate=gate,
            subject_kind=subject_kind,
            subject_ref=subject_ref,
            verdict=effective,
            by="judge",
            at=time.time(),
            summary=summary,
            findings=findings,
            confidence=verdict.confidence,
            evidence_digest=evidence_digest(path),
            checks={
                "verify": self._pins(round_id).harness_commit,
                "why": why,
                **({"judge": name} if (name := named_judge(path)) else {}),  # what ran, as its program wrote it
            },
            model=model or self.cfg.judge.model,
            prompt_version=prompt_version(gate),
        )
        write_atomic(
            path / "verdict.json",
            json.dumps({"assessment": row, "judge": dataclasses.asdict(verdict), "cost_usd": cost}, indent=1),
        )
        registry = self.registry  # shadow never blocks: a registry outage is logged, the round goes on
        written = await asyncio.to_thread(
            best_effort, lambda: registry.put_assessment(row), f"{round_id}: judge assessment", log
        )
        assessment_id = row["id"] if written else ""
        granted = written and mode == "active" and await asyncio.to_thread(self._granted, row, round_id)
        comment = render_judge_comment(
            gate,
            verdict.verdict,
            effective,
            why,
            summary,
            findings,
            verdict.confidence,
            row["model"],
            row["prompt_version"],
            POLICY_VERSION,
            cost,
            mode,
            granted,
        )
        if jobs := render_jobs(self._job_links([str(path)])):  # the entry that reports a job links its record
            comment += f"\n\n{jobs}"
        return JudgeResult(
            verdict.verdict,
            effective,
            verdict.confidence,
            summary,
            assessment_id,
            cost,
            comment,
            findings,
            granted,
            worst_finding(verdict.findings),
        )

    def _granted(self, row: dict, round_id: str) -> bool:
        """Whether the judge's assessment `row`, already in the registry, authorizes its subject: an approve, at a
        gate whose mode is active, that `authorized()` accepts over everything written about the subject. The
        dataset row then names it, as it names a person's approve. A registry that does not answer grants
        nothing, and a person decides."""
        gates = self.cfg.judge.enabled_gates()
        if row["verdict"] != "approve" or row["gate"] not in gates:
            return False
        registry = self.registry
        try:
            rows = registry.assessments(subject_kind=row["subject"]["kind"], subject_ref=row["subject"]["ref"])
        except RegistryError as error:
            log.warning("%s: the judge's approve grants nothing, the registry did not answer: %s", round_id, error)
            return False
        if not authorized(rows, enabled_gates=gates).ok:
            return False
        record = self._pins(round_id).record
        best_effort(lambda: registry.put_dataset(record, assessment=row["id"]), f"{record}: assessment", log)
        return True

    # --- the operator's switches: the pause and the root budget (spec autonomous-gates §8) -----------

    @activity.defn(name="paused")
    async def paused(self) -> bool:
        """Whether `autonomy.pause` is set in mia.yaml now (re-read: `mia pause` edits the file in place)."""
        return await asyncio.to_thread(autonomy.paused, manifest_path())

    @activity.defn(name="reserve")
    @mia_permanent_errors
    async def reserve(
        self, root: str, reservation_id: str, kind: str, usd: float, args: JobArgs | None = None
    ) -> Reservation:
        """Charge a job to its root before it launches; a refusal names the cap. `usd` is the most Claude Code
        may count for the job, booked as what that costs here (`autonomy.booked`). With the job's `args`
        the reservation also takes the job's slot on each host it is given (`_slot_hosts`) and names the address
        its record will have; a host with no slot free refuses with `wait` and is named. The answer names the
        hosts the reservation holds a slot on, which `submit` keeps the job to. Without a root there is no budget
        to check."""
        if not root:
            return Reservation(True, "no budget")
        caps, paid = self.cfg.autonomy.caps(), self.cfg.autonomy.booked(usd)
        given = await self._slot_hosts(kind, args) if args else []
        record = (self.cfg.paths.address(args.workspace) or "") if args else ""
        asked = (root, reservation_id, kind, paid, caps, given, record, this_round())
        out = await asyncio.to_thread(self.registry.reserve, *asked)
        if out.get("ok"):  # a reservation taken by an earlier try holds what that try was given
            return Reservation(True, hosts=[str(host) for host in out.get("hosts", given)] if args else None)
        return Reservation(False, str(out.get("reason", "")), wait=bool(out.get("wait")), host=str(out.get("host", "")))

    @activity.defn(name="slot_room")
    async def slot_room(
        self, root: str, names: list[str], waiting: dict[str, list[str]] | None = None
    ) -> dict[str, int]:
        """How many more jobs may start now under each of `names`: "" is the root's concurrency cap, any other
        name a host's slots. A round that was told to wait reads this before it asks again; `waiting` are the
        reservations it looks for, each with the hosts it waits for a slot on: the ledger notes them as waiting."""
        caps = self.cfg.autonomy.caps()
        return await asyncio.to_thread(self.registry.free, root, caps, names, waiting or {}, "", (), this_round())

    @activity.defn(name="settle")
    async def settle(self, root: str, reservation_id: str, usd: float | None = None, fetched_bytes: int = 0) -> None:
        """Close the job's reservation with what it cost and moved: `usd` is Claude Code's count, booked as what
        that costs here (`autonomy.booked`); with None the reservation stands as the cost. An accounting
        write never fails a round."""
        if not root:
            return
        registry, paid = self.registry, self.cfg.autonomy.booked(usd)
        await asyncio.to_thread(
            best_effort,
            lambda: registry.settle(root, reservation_id, usd=paid, fetched_bytes=fetched_bytes),
            f"settle {reservation_id}",
            log,
        )

    @activity.defn(name="set_stage")
    @mia_permanent_errors
    async def set_stage(
        self, issue: int, stage: str, state: DatasetState | None = None, detail: str = "", extra: str = ""
    ) -> None:
        """Write the dataset's stage: its registry row, the subject's stage and, within a round, the timeline
        entries of the stage passes involved (`stage_entries`), each once.

        A stage a round works or waits at starts a pass: its entry has the stage line, what the stage is doing
        (`detail`, or the stage's sentence), the caller's `extra` and links to the folders to look at. A pass
        still open in `state` gets its result entry first: what it found (`state.result`), its binding and the
        records of its jobs. A stage the dataset rests at is written by the open pass's result itself, which
        says how the pass ended and where the dataset rests; with no pass open it has an entry of its own.
        Entries are never edited: each start and each result is a new one. The subject's data gets, with
        the stage, the sets a verdict may name, the class of the activity error that ended the round there
        (`state.error`, empty when none did), the hosts the stop is about (`state.host_stop`), what outside a
        round the stop waits for (`state.waits_for`, empty when the round does not know) and the catalog pull
        request that proposes the record's fix (`state.fix_pr`, 0 when the stop waits for none)."""
        if stage not in STAGES:
            raise ValueError(f"unknown stage {stage!r}")
        round_id = state.round_id if state else None
        if round_id:  # the dataset's row: what buffers and requests read
            await asyncio.to_thread(self._report_dataset, self.registry, issue, round_id, stage)
        if not round_id:
            await self._post(issue, "", "", stage=stage)
            return
        paths = self.cfg.paths
        links = {"Workspace": paths.link(self._round_workspace(issue, round_id))}
        if stage == "done":
            pins = self._pins(round_id)
            links["Crops"] = paths.link(self._dataset_dir(round_id, pins))
        assert state is not None
        entries = stage_entries(
            "data",
            round_id,
            stage,
            is_pass=round_open(stage),
            start_n=state.passes.get(stage, 0) + 1 if round_open(stage) else 1,
            sentence=STAGE_SENTENCES.get(stage, ""),
            detail=self._clean(detail),
            extra=self._clean(extra) if extra else "",
            links=render_links(links),
            open_stage=state.pass_stage,
            open_n=state.passes.get(state.pass_stage, 1),
            result=self._clean(state.result),
            shown=self._shown(state) if state.pass_stage else "",
        )
        view = sets_view(state, stage)  # which sets a verdict may name now: the page reads it with the stage
        for body, marker_text, sets in entries:
            marker = self.cfg.marker(marker_text)
            error = state.error if isinstance(state.error, str) else "TimeoutError"  # a timeout's kind
            said = {"error": error, "host_stop": state.host_stop, "waits_for": state.waits_for}
            data = {"sets": view, **said, "fix_pr": state.fix_pr} if sets else None
            await self._post(issue, f"{body}\n{marker}", marker, round_id=round_id, stage=sets, data=data)

    def _shown(self, state: DatasetState) -> str:
        """What goes under the result of the pass open in `state`: the round's binding when the result is about
        it, and a link to the record of each job the pass submitted."""
        binding = render_binding(state.binding, state.binding_hash) if state.result_binding else ""
        return "\n".join(part for part in (binding, render_jobs(self._job_links(state.pass_jobs))) if part)

    def _job_links(self, workspaces: list[str]) -> dict[str, str]:
        """Each job's name and the page's link to its record; a job that left no record is not listed."""
        links = {}
        for workspace in workspaces:
            where = self.cfg.paths.address(workspace)
            if where and self.cfg.paths.record_file(where).is_file():
                links[Path(workspace).name] = job_link(self.page_url, where)
        return links

    @activity.defn(name="write_sets")
    @mia_permanent_errors
    async def write_sets(self, issue: int, state: DatasetState) -> None:
        """Write what the subject's data says of the dataset's sets (`sets_view`), with no stage and no entry: the
        round says that the crop judge no longer owes its verdict on the set under review, or that it does where
        no stage write said so (spec overview §3.5)."""
        await self._post(issue, "", "", data={"sets": sets_view(state, state.stage)})

    @activity.defn(name="stage_result")
    @mia_permanent_errors
    async def stage_result(self, issue: int, state: DatasetState) -> None:
        """Write the result entry of the pass open in `state`, once: for a pass that ended where no stage write
        follows (a PR head whose crops failed waits for the next head)."""
        if not (state.round_id and state.pass_stage):
            return
        body = render_result(state.pass_stage, self._clean(state.result))
        shown = self._shown(state)
        count = state.passes.get(state.pass_stage, 1)
        marker = self.cfg.marker(f"result {state.round_id} {state.pass_stage} {count}")
        text = "\n".join(part for part in (body, shown) if part)
        await self._post(issue, f"{text}\n{marker}", marker, round_id=state.round_id)

    @activity.defn(name="comment")
    @mia_permanent_errors
    async def comment(
        self,
        issue: int,
        body: str,
        marker: str,
        repo: str = "data",
        binding_path: str | None = None,
        binding_hash: str | None = None,
    ) -> str | None:
        """Post once per marker, with the binding appended when one is given: a comment on a snippets issue or PR
        (repo="snippets"; returns its URL), or an entry of the dataset's timeline (returns None; see `_post`)."""
        full_marker = self.cfg.marker(marker)
        body = self._clean(body) + (f"\n\n{render_binding(binding_path, binding_hash)}" if binding_path else "")
        if repo == "snippets":
            return await self._comment_once(self.gh_snippets, issue, f"{body}\n\n{full_marker}", full_marker)
        await self._post(issue, f"{body}\n\n{full_marker}", full_marker)
        return None

    @activity.defn(name="share_evidence")
    @mia_permanent_errors
    async def share_evidence(self, issue: int, round_id: str, workspace: str, snippet_issue: int, name: str) -> None:
        """Copy what the crop judge saw (`<workspace>/evidence/`: the crops as PNGs, the record, the binding, the
        verify report) to `<evidence_root>/issue-<snippet_issue>/<name>/`, where autodev's agent for that
        snippets issue reads it (spec judge-decides §4.1). Regular files only, each read as a job's output is
        read; a copy that exists is replaced."""
        source = self._job_workspace(issue, round_id, workspace) / "evidence"
        folder = self.cfg.paths.evidence(snippet_issue)
        target = folder / re.sub(r"[^A-Za-z0-9._-]", "-", name)

        def copy() -> None:
            staging = folder / f".{target.name}.tmp"
            shutil.rmtree(staging, ignore_errors=True)
            for path in sorted(source.rglob("*")):
                if path.is_symlink() or not path.is_file():
                    continue
                data = read_untrusted(source, str(path.relative_to(source)), EVIDENCE_FILE_BYTES, binary=True)
                if data is None:
                    continue
                copied = staging / path.relative_to(source)
                copied.parent.mkdir(parents=True, exist_ok=True)
                copied.write_bytes(data)
            staging.mkdir(parents=True, exist_ok=True)
            shutil.rmtree(target, ignore_errors=True)
            staging.rename(target)

        await asyncio.to_thread(copy)

    @activity.defn(name="close_snippet_issue")
    @mia_permanent_errors
    async def close_snippet_issue(self, snippet_issue: int, pr: int | None, why: str) -> None:
        """Close a snippets issue, and its pull request when one is given, that no round waits for any more: the
        crops it was opened for were accepted as they are, or autodev answered that nothing needs changing (spec
        judge-decides §4.2, §5.1). One comment says why; what is closed already is left alone."""
        gh = self.gh_snippets
        for number in (int(snippet_issue), *([int(pr)] if pr else [])):
            if (await gh.get_issue(number)).get("state") == "closed":
                continue
            marker = self.cfg.marker(f"closed {number}")
            await self._comment_once(gh, number, f"{self._clean(why)}\n\n{marker}", marker)
            await gh.update_issue(number, state="closed")

    @activity.defn(name="refuse_label")
    @mia_permanent_errors
    async def refuse_label(self, issue: int, label: str, reason: str, event_id: str) -> None:
        """Refuse an action we won't act on and say why, once per event (busy `go`, stray `approve`, ...); an event
        that is no action gets the entry alone."""
        actions = (*HUMAN_LABELS, "cancel")  # every action a person can send
        if label not in {self.cfg.label(kind) for kind in actions} or not re.fullmatch(r"\d+", str(event_id)):
            raise ValueError(f"refuse_label: bad label/event {label!r}/{event_id!r}")
        said = f"Ignoring `{label}`: {self._clean(reason)}"
        if await self._action(issue, event_id) is not None:  # a click: the page shows the reason against it
            await asyncio.to_thread(self.registry.refuse_action, event_id, self._clean(reason))
            said = f"Refused `{label.partition(':')[2]}`: {self._clean(reason)}"
        marker = self.cfg.marker(f"refused {label} {event_id}")
        await self._post(issue, f"{said}\n\n{marker}", marker)

    # --- jobs --------------------------------------------------------------------------------

    @activity.defn(name="prepare_match")
    @mia_permanent_errors
    async def prepare_match(self, issue: int, round_id: str, pins: Pins, attempt: int = 1) -> str:
        """Make the match agent's workspace: prompt.md, what `_agent_inputs` writes and its advice as advice.md:
        the briefing this attempt's debugger wrote (spec advice-step §3.1), else the note of the round's go when
        that is an adviser's. Returns its path. Its file work runs in a thread, as every workspace builder's
        does: a round start never holds the worker's loop for a disk."""
        snapshot_dir = await self._snapshot(pins.snippets_commit)
        briefing = await asyncio.to_thread(self._briefing, issue, round_id, attempt)
        advice = briefing or await self._advice(issue, round_id)

        def write() -> Path:
            workspace = self._make_workspace(issue, round_id, "match", attempt)
            self._agent_inputs(workspace, round_id, snapshot_dir)
            (workspace / ADVICE_FILE).unlink(missing_ok=True)
            if advice:
                (workspace / ADVICE_FILE).write_text(advice + "\n")
            (workspace / "prompt.md").write_text(match_prompt(pins, advised=bool(advice), briefed=bool(briefing)))
            return workspace

        return str(await asyncio.to_thread(write))

    def _briefing(self, issue: int, round_id: str, attempt: int) -> str:
        """What the round's newest debugger up to this attempt advises its match agent (a match that runs again
        in its round has none of its own); "" when none ran, it left no readable outcome, or it found that no
        round can pass."""
        round_workspace = self._round_workspace(issue, round_id)
        newest = next((n for n in range(attempt, 0, -1) if (round_workspace / f"advise-{n}").is_dir()), attempt)
        outcome = _job_json(round_workspace / f"advise-{newest}", "outcome.json")
        if not isinstance(outcome, dict) or outcome.get("outcome") != "rerun":
            return ""
        return self._clean(_text(outcome.get("advice"), ADVICE_CHARS))

    def _agent_inputs(self, workspace: Path, round_id: str, snapshot_dir: Path) -> None:
        """What an agent reads about the round's dataset, written into its workspace: record.yaml, downloads.json,
        the downloader's conversion.json / manifest.json and the SPEC.md of the round's snippets snapshot. The
        descriptions of the snippets it is offered are its job's to copy, from the catalog of its commit."""
        round_dir = self._round_dir(round_id)
        shutil.copyfile(round_dir / "record.yaml", workspace / "record.yaml")
        shutil.copyfile(round_dir / "downloads.json", workspace / "downloads.json")
        dataset_dir = json.loads((round_dir / "downloads.json").read_text()).get("dataset_dir")
        for name in ("conversion.json", "manifest.json"):
            if isinstance(dataset_dir, str) and (data := read_untrusted(Path(dataset_dir), name, 16 << 20)) is not None:
                (workspace / name).write_text(data)
        (workspace / "SPEC.md").write_text(read_untrusted(snapshot_dir, "SPEC.md", 1 << 20) or "")

    async def _advice(self, issue: int, round_id: str) -> str:
        """The advice for this round: the note of the go that started it, when that go is the debugger's or the
        repair agent's with its diagnosis (ADVISERS). "" for any other round."""
        if TEST_PR_RE.fullmatch(round_id):
            return ""
        action = await self._action(issue, round_id.split("-e", 1)[1])
        if action is None or action["actor"] not in ADVISERS:
            return ""
        return self._clean(_text(action["payload"].get("note"), ADVICE_CHARS))

    # --- the debugger: before a round's match, and after a round that failed -------------------

    @activity.defn(name="prepare_advise")
    @mia_permanent_errors
    async def prepare_advise(self, issue: int, round_id: str, pins: Pins, attempt: int = 1) -> str:
        """Make the workspace of the debugging agent that starts a round (spec advice-step §3.3): what the match
        agent reads, `limits.md`, and `history/`: the dataset's timeline (`timeline.md`, its end when it is long)
        and `<round>/<job>/` with what each job of its last HISTORY_ROUNDS earlier rounds left, read as
        `prepare_debug` reads a failed round's. Returns its path, or "" for a dataset no earlier round of which
        is in its timeline: there is nothing to read, and the round matches at once."""
        found = await asyncio.to_thread(self.registry.timeline, "dataset", issue) or {}
        rounds = [entry.get("round") for entry in found.get("entries") or ()]
        earlier = [name for name in dict.fromkeys(rounds) if isinstance(name, str) and name != round_id]
        if not earlier:
            return ""
        snapshot_dir = await self._snapshot(pins.snippets_commit)

        def write() -> Path:
            workspace = self._make_workspace(issue, round_id, "advise", attempt)
            self._agent_inputs(workspace, round_id, snapshot_dir)
            shutil.rmtree(workspace / "history", ignore_errors=True)
            (workspace / "history").mkdir()
            (workspace / "history" / "timeline.md").write_text(self._clean(history_text(found, HISTORY_CHARS)) + "\n")
            kept = [name for name in earlier if ROUND_RE.fullmatch(name) and not TEST_PR_RE.fullmatch(name)]
            for name in kept[-HISTORY_ROUNDS:]:
                self._copy_left(self._round_workspace(issue, name), workspace / "history" / name)
            (workspace / "limits.md").write_text(self._limits_text())
            (workspace / "prompt.md").write_text(advise_prompt(pins))
            return workspace

        workspace = await asyncio.to_thread(write)
        await self._catalog_text(workspace, round_id, pins)
        return str(workspace)

    async def _catalog_text(self, workspace: Path, round_id: str, pins: Pins) -> None:
        """Give the debugger the record's text as the catalog holds it (`record.catalog.yaml`: the branch of the
        record's open fix when there is one, else the round's pinned commit) and the schema it keeps to
        (`record.schema.json`). The same text and where it was read (`fix_base.json`: path, ref, the open pull
        request) are kept in the round's state directory, which no job can write: a fix the debugger leaves is
        checked against these. A record that is no longer on the catalog's main gets none of them."""
        round_dir, branch = self._round_dir(round_id), FIX_BRANCH.format(record=pins.record)

        def clear() -> None:
            for left in (workspace / FIX_SOURCE, workspace / "record.schema.json", round_dir / FIX_SOURCE):
                left.unlink(missing_ok=True)
            (round_dir / FIX_BASE).unlink(missing_ok=True)

        await asyncio.to_thread(clear)
        path = (await catalog.record_paths(self.gh_catalog)).get(pins.record)
        if path is None:
            return
        opened = await self.gh_catalog.find_pr(branch)
        held = await self.gh_catalog.get_file(path, branch) if opened else None
        ref, number = (branch, opened["number"]) if opened and held is not None else (pins.record_commit, None)
        if held is None:
            held = await self.gh_catalog.get_file(path, pins.record_commit)
        if held is None:
            return
        schema = await self.gh_catalog.get_file("schema/dataset.schema.json", pins.record_commit)

        def keep() -> None:
            (workspace / FIX_SOURCE).write_bytes(held)
            if schema is not None:
                (workspace / "record.schema.json").write_bytes(schema)
            write_atomic(round_dir / FIX_SOURCE, held)
            write_atomic(round_dir / FIX_BASE, json.dumps({"path": path, "ref": ref, "pr": number}))  # last

        await asyncio.to_thread(keep)

    def _copy_left(self, round_workspace: Path, into: Path, skip: Path | None = None) -> None:
        """Copy what each job of a round left (ROUND_FILES and the end of its stdout and stderr) from
        `round_workspace` to `into/<job>/`, read as untrusted, cut to size and cleaned of anything that looks
        like a credential. `skip` is a job workspace to leave out; a round with no workspace copies nothing."""
        for job_dir in sorted(round_workspace.iterdir()) if round_workspace.is_dir() else ():
            if job_dir == skip or job_dir.is_symlink() or not job_dir.is_dir():
                continue
            left = {rel: read_untrusted(job_dir, rel, EVIDENCE_BYTES) for rel in ROUND_FILES}
            jobs = job_dir / ".csub" / "jobs"
            runs = sorted(entry.name for entry in jobs.iterdir() if entry.name.isdecimal()) if jobs.is_dir() else []
            for log in ("stdout", "stderr") if runs else ():
                left[log] = read_untrusted(job_dir, f".csub/jobs/{runs[-1]}/{log}", LOG_BYTES, tail=True)
            for rel, data in left.items():
                if data:
                    (into / job_dir.name / rel).parent.mkdir(parents=True, exist_ok=True)
                    (into / job_dir.name / rel).write_text(self._clean(data))  # no credential

    def _limits_text(self) -> str:
        """The limits a round's jobs run under, as the debugger is told them."""
        limits = self.cfg.limits
        return (
            "# The limits its jobs ran under\n\n"
            f"- Time: {limits.job_walltime_min} minutes per job. A job the cluster kills at this limit ends with exit "
            "code 140 and writes no report.\n"
            f"- Data: {int(limits.job_bytes)} bytes fetched per job.\n"
            "- Your own job runs under the same two limits.\n"
        )

    @activity.defn(name="prepare_debug")
    @mia_permanent_errors
    async def prepare_debug(
        self, issue: int, round_id: str, pins: Pins, failure: str, binding: str | None, attempt: int = 1
    ) -> str:
        """Make the debugging agent's workspace: what the match agent reads, `failure.md` (what stopped the round
        and the limits its jobs ran under), the round's checked binding when it got that far, and `round/<job>/`
        with what each job of the round left (ROUND_FILES and the end of its stdout and stderr), read as untrusted,
        cut to size and cleaned of anything that looks like a credential. Returns its path.

        It takes exactly the arguments the workflow sends: Temporal converts an argument to its annotated type
        only when their number matches the parameters', and `pins` must arrive as `Pins`."""
        snapshot_dir = await self._snapshot(pins.snippets_commit)

        def write() -> Path:
            workspace = self._make_workspace(issue, round_id, "debug", attempt)
            self._agent_inputs(workspace, round_id, snapshot_dir)
            (workspace / "binding.yaml").unlink(missing_ok=True)
            if binding:
                if not Path(binding).resolve().is_relative_to(self._round_dir(round_id).resolve()):
                    raise ValueError(f"binding {binding} is not one of round {round_id}'s")
                shutil.copyfile(binding, workspace / "binding.yaml")
            shutil.rmtree(workspace / "round", ignore_errors=True)
            self._copy_left(self._round_workspace(issue, round_id), workspace / "round", skip=workspace)
            failed = f"# What stopped the round\n\n{self._clean(_text(failure, 8000))}\n\n"
            (workspace / "failure.md").write_text(failed + self._limits_text())
            (workspace / "prompt.md").write_text(debug_prompt(pins))
            return workspace

        return str(await asyncio.to_thread(write))

    @activity.defn(name="read_debug")
    @mia_permanent_errors
    async def read_debug(self, issue: int, round_id: str, workspace: str) -> DebugResult:
        """Read the debugging agent's outcome.json into a DebugResult; anything else it left is `failed`."""
        outcome = _job_json(self._job_workspace(issue, round_id, workspace), "outcome.json")
        if not isinstance(outcome, dict) or outcome.get("outcome") not in ("rerun", "blocked"):
            return DebugResult("failed", "the debugging agent left no readable outcome.json")
        await self._note_refused(round_id, outcome.get("hosts"))
        waits_for = outcome.get("waits_for")
        listed = isinstance(outcome.get("record_fix"), list) and bool(outcome["record_fix"])
        job_workspace = self._job_workspace(issue, round_id, workspace)
        return DebugResult(
            outcome["outcome"],
            self._clean(_text(outcome.get("diagnosis"), 6000)) or "(the debugging agent gave no diagnosis)",
            self._clean(_text(outcome.get("advice"), 6000)),
            _host_names(outcome.get("hosts")),
            waits_for if outcome["outcome"] == "blocked" and waits_for in WAITS_FOR else "",
            fix=listed and read_untrusted(job_workspace, FIX_FILE, 1) is not None,
        )

    def _private(self, round_id: str) -> list[str]:
        """What a public pull request may not name: this installation's directories, its hosts and the round."""
        return [*installation_words(self.cfg), round_id]

    @activity.defn(name="propose_fix")
    @mia_permanent_errors
    async def propose_fix(self, issue: int, round_id: str, workspace: str) -> FixResult:
        """Check the fix the debugger of `workspace` left for the dataset's catalog record and file it as a pull
        request against the catalog (spec record-fixes §5.2, §5.3). The fix is the job's `record.fixed.yaml`
        and the `record_fix` list of its outcome.json, read as untrusted, and it is checked against the text
        and the place this round kept in its own directory. A fix that may not be filed, and a write GitHub
        refuses, end in the result's `refused`; an installation that files no fixes says which fields it would
        have proposed. A debugger that proposes nothing new while a fix of the record is open gets that pull
        request, and so does one whose fix the catalog has merged while the dataset's download is behind it.
        Run again it files nothing twice: the branch and the pull request are found by name."""
        job_workspace, round_dir = self._job_workspace(issue, round_id, workspace), self._round_dir(round_id)
        record, gh = self._pins(round_id).record, self.gh_catalog
        branch = FIX_BRANCH.format(record=record)

        def left() -> tuple[Any, bytes, bytes | None, Any] | None:
            """What the round kept of the record, and the fix and outcome the job left; None with no copy kept."""
            try:
                base, source = json.loads((round_dir / FIX_BASE).read_text()), (round_dir / FIX_SOURCE).read_bytes()
            except (OSError, ValueError):
                return None
            fixed = read_untrusted(job_workspace, FIX_FILE, FIX_BYTES + 1, binary=True)
            return base, source, fixed, _job_json(job_workspace, "outcome.json")

        if (found := await asyncio.to_thread(left)) is None:
            return FixResult(refused="this round kept no copy of the record to check a fix against")
        base, source, fixed, outcome = found
        path = base["path"]
        entries = outcome.get("record_fix") if isinstance(outcome, dict) else None
        opened = await gh.find_pr(branch)
        waiting = FixResult(pr=opened["number"], url=opened["html_url"], filed=True) if opened else FixResult()
        if fixed is None:
            return FixResult(refused="the debugger left no fixed record") if entries else waiting
        try:
            text = fixed.decode(errors="replace")
            changes = check_fix(source.decode(errors="replace"), text, entries, self._private(round_id))
            if text.encode() != fixed:
                raise FixRefused("the fixed record is not one YAML mapping")
        except NothingChanged as nothing:
            return waiting if opened else FixResult(refused=str(nothing))
        except FixRefused as refused:
            return FixResult(refused=self._clean(str(refused)))
        fields = [change.field for change in changes]
        on_branch = await gh.get_file(path, branch)
        read_at_branch = base["ref"] == branch
        current = on_branch if read_at_branch else await gh.get_file(path, "main")
        if current == fixed and not read_at_branch:  # main holds this fix already: the round read an older record
            merged = await gh.find_pr(branch, state="closed")
            if merged and merged.get("merged_at"):
                return FixResult(pr=merged["number"], url=merged["html_url"], filed=True)
            return FixResult()
        if current != source and not (read_at_branch and on_branch == fixed):  # equal: this activity's own commit
            return FixResult(refused="the record changed in the catalog since this round read it")
        if on_branch == fixed and not opened:
            # ponytail: a commit whose pull request failed to open, on a branch that has an older declined pull
            # request, reads as declined; the upgrade compares the closed pull request's head with the branch's.
            closed = await gh.find_pr(branch, state="closed")
            if closed and not closed.get("merged_at"):
                declined = f"the catalog closed this fix without merging it: pull request #{closed['number']}"
                return FixResult(refused=declined)
        if not self.cfg.github.catalog_fixes:
            return FixResult(fields)
        held, writer = yaml.safe_load(source), self.catalog_writer or gh
        title, body = pr_title({"id": record, **(held if isinstance(held, dict) else {})}, changes), pr_body(changes)
        try:
            await writer.branch_from(branch, "main")
            committed = await writer.put_file(path, fixed, branch, f"fix({record}): {', '.join(fields)}"[:200])
            if opened is None:
                opened = await writer.create_pr(title, body, branch, "main")
            elif committed:
                await writer.comment(opened["number"], body)
        except (GitHubError, RuntimeError) as error:
            return FixResult(refused=self._clean(f"the pull request could not be filed: {error}"))
        return FixResult(fields, opened["number"], opened["html_url"], True)

    @activity.defn(name="debug_go")
    @mia_permanent_errors
    async def debug_go(self, issue: int, round_id: str, advice: str) -> None:
        """Ask for the dataset's next round as the debugger: a `go` through buffer-api like any other, charged to the
        root the debugged round was, carrying the advice as its note. One go per debugged round, however often this
        is retried."""
        pins = self._pins(round_id)
        go = functools.partial(
            self.registry.send_action,
            f"/datasets/{pins.record}/actions",
            "go",
            key=f"debug {round_id}",
            actor=DEBUGGER,
            **({"root": pins.root} if pins.root else {}),
            **({"note": advice} if advice else {}),
        )
        await asyncio.to_thread(go)

    @activity.defn(name="prepare_job")
    @mia_permanent_errors
    async def prepare_job(self, issue: int, round_id: str, kind: str, attempt: int, binding: str | None) -> str:
        """Make a smoke/crop/verify workspace with record.yaml and (copied from state_dir) binding.yaml.
        Returns its path."""
        workspace, round_dir = self._make_workspace(issue, round_id, kind, attempt), self._round_dir(round_id)
        shutil.copyfile(round_dir / "record.yaml", workspace / "record.yaml")
        if binding:
            if not Path(binding).resolve().is_relative_to(round_dir.resolve()):
                raise ValueError(f"binding {binding} is not one of round {round_id}'s")
            shutil.copyfile(binding, workspace / "binding.yaml")
        return str(workspace)

    def _spec(self, kind: str, args: JobArgs, snapshot_dir: Path | None) -> JobSpec:
        """Build the JobSpec for one job kind from its arguments."""
        cfg = self.cfg
        if kind == "match":
            return match_job(cfg, args)
        if kind == "judge":
            return judge_job(cfg, args)
        if kind == "debug":
            return debug_job(cfg, args)
        existing = self._dataset_dir(args.round_id, args.pins) / "manifest.json" if args.existing else None
        existing = existing if existing and existing.is_file() else None
        if kind in ("smoke", "crop"):
            if snapshot_dir is None:
                raise ValueError(f"{kind} job needs a snippets snapshot")
            if kind == "smoke":
                return smoke_job(cfg, args, snapshot_dir)
            return crop_job(cfg, args, snapshot_dir, existing)
        if kind == "verify":
            if args.crop_workspace is None:
                raise ValueError("verify job needs crop_workspace")
            crop_workspace = Path(args.crop_workspace)
            if crop_workspace.parent != Path(args.workspace).parent:
                raise ValueError(f"crop workspace {args.crop_workspace} is not of this round")
            return verify_job(cfg, args, self._crops_dir(crop_workspace), existing)
        raise ValueError(f"unknown job kind {kind!r}")

    async def _given(self, kind: str, args: JobArgs, snapshot_dir: Path | None) -> JobSpec:
        """The job's spec with every host the job is given: its own, each of which must be approved for its
        dataset (`check_usable`, as buffer-api answers; HostsNotAllowed otherwise), and the dataset's other
        usable hosts. A job that reaches no host (a judge) stays offline. A job whose
        reservation took slots (`args.slot_hosts`) is given no host it holds no slot on: one approved since
        then is left out, and a host of its own that was not approved then is refused as it was then."""
        spec = self._spec(kind, args, snapshot_dir)
        if spec.allow_hosts:
            package_hosts = self.cfg.network.package_hosts
            asked = [host for host in spec.allow_hosts if host not in package_hosts]
            noted = await asyncio.to_thread(self.registry.dataset_hosts, args.pins.record, asked)
            check_usable(spec, noted["usable"], package_hosts)  # before the usable patterns join the spec
            more = noted["usable"]
            if args.slot_hosts is not None:
                held = {*args.slot_hosts, *package_hosts}

                def slotted(host: str) -> bool:  # as buffer-api counts: a name under a pattern has the pattern's
                    return host in held or any(covered(host, pattern) for pattern in args.slot_hosts or ())

                if no_slot := [host for host in spec.allow_hosts if not slotted(host)]:
                    raise HostsNotAllowed(no_slot)
                more = [host for host in more if slotted(host)]
            spec = with_hosts(spec, more)
        return spec

    async def _slot_hosts(self, kind: str, args: JobArgs) -> list[str]:
        """The hosts `submit` gives the job (`_given`), the package hosts aside: the job takes a slot on each. A
        job that `submit` will refuse for a host takes none: it never runs."""
        snippets = kind in ("smoke", "crop")
        snapshot_dir = snapshot_path(self.cfg, args.sha or args.pins.snippets_commit) if snippets else None
        try:
            spec = await self._given(kind, args, snapshot_dir)
        except HostsNotAllowed:
            return []
        packages = {host.lower() for host in self.cfg.network.package_hosts}
        return [host for host in spec.allow_hosts if host.lower() not in packages]

    @activity.defn(name="submit")
    @mia_permanent_errors
    @heartbeats
    async def submit(self, key: str, kind: str, args: JobArgs) -> str:
        """Build the job (the builders refuse a moved harness pin), refuse it a host that is not approved for its
        dataset (`check_usable`, as buffer-api answers), let it reach every host that is, refuse
        hosts a fresh `csub probe` doesn't allow, and submit at most once per key. A refused host is reported for
        the dataset's page first. Returns the job id."""
        from csub import CsubError  # pixi-only dependency, imported where used (as autodev does)

        patterns = await asyncio.to_thread(self.probe)
        snapshot_dir = (
            await self._snapshot(args.sha or args.pins.snippets_commit) if kind in ("smoke", "crop") else None
        )
        if kind in ("match", "debug"):  # the job copies its commit's catalog, whichever code prepared its workspace
            await asyncio.to_thread(snippets.catalog, self.cfg, args.pins.snippets_commit, self.gh_snippets.tokens)
            await self._snapshot(args.pins.snippets_commit)  # and links the commit's copy: there, and used now

        async def build() -> JobSpec:
            try:
                spec = await self._given(kind, args, snapshot_dir)
                check_hosts_allowed(spec, patterns)
            except HostsNotAllowed as error:
                await self._note_refused(args.round_id, error.missing)
                raise
            return spec

        try:
            return await self.jobs.submit(key, build)
        except CsubError as error:
            if error.code in PERMANENT_CSUB:
                raise ApplicationError(str(error), non_retryable=True) from error
            raise

    @activity.defn(name="await_job")
    async def await_job(self, job_id: str, workspace: str, lock: list[str] | None = None) -> JobDone:
        """Wait for the job, heartbeating; with `lock` ([kind, key, owner]) each heartbeat also refreshes that lock.
        A lock found gone kills the job and fails the activity permanently (spec autonomous-gates §3). The answer
        carries what a crop job downloaded and what an agent job cost, which its reservation is settled with."""
        heartbeat = heartbeat_through(lock_dir(self.cfg), lock, activity.heartbeat) if lock else activity.heartbeat
        try:
            outcome = await self.jobs.wait(job_id, workspace, heartbeat)
        except LockLost as error:  # the runner killed the job; the round fails for good rather than retrying the wait
            raise ApplicationError(str(error), type="LockLost", non_retryable=True) from error
        fetched = await asyncio.to_thread(_bytes_fetched, self.cfg.paths, workspace)
        cost = (await asyncio.to_thread(read_claude_json, Path(workspace)))[1]
        known = cost is not None and math.isfinite(cost) and cost >= 0  # the job's own file: a real cost or nothing
        return JobDone(
            outcome.job_id, outcome.state, outcome.exit_code, fetched, cost if known else None, outcome.exit_reason
        )

    @activity.defn(name="kill_job")
    async def kill_job(self, job_id: str) -> None:
        """Kill a cluster job by id: the job of a round that was cancelled (spec webapp-actions §5). The wait on
        it is cancelled by the workflow; a job that already ended is not an error to the runner."""
        await asyncio.to_thread(self.jobs.client.kill, [job_id])

    # --- locks -------------------------------------------------------------------------------

    @activity.defn(name="take_lock")
    @mia_permanent_errors
    async def take_lock(self, kind: str, key: str, owner: str, ttl_s: int) -> LockTaken:
        """Take the lock file `<local_root>/locks/<kind>/<key>`; when someone else holds it, say who."""
        return LockTaken(*await asyncio.to_thread(take_or_holder, lock_dir(self.cfg), kind, key, owner, ttl_s))

    @activity.defn(name="release_lock")
    @mia_permanent_errors
    async def release_lock(self, kind: str, key: str, owner: str) -> None:
        """Release the lock if `owner` still holds it; a lock that lapsed or changed hands is logged and left."""
        await asyncio.to_thread(release_or_log, lock_dir(self.cfg), kind, key, owner)

    # --- job results -------------------------------------------------------------------------

    @activity.defn(name="read_match")
    @mia_permanent_errors
    async def read_match(self, workspace: str) -> MatchResult:
        """Read the match agent's outcome.json and, for matched, check its binding.yaml.

        A checked binding is stored (with the round's snippets_commit) as
        state_dir/rounds/<round>/binding-<attempt>.yaml. The agent says whether it stopped `blocked` (a person has
        to decide or change something) or `failed` (running again may pass); anything we can't trust is `failed`
        with the reason."""
        path = Path(workspace)
        if not (match := re.fullmatch(r"match-(\d+)", path.name)):
            raise ValueError(f"{workspace} is not a match workspace")
        round_id = path.parent.name
        round_dir, pins = self._round_dir(round_id), self._pins(round_id)
        outcome = _job_json(workspace, "outcome.json")
        if not isinstance(outcome, dict):
            return MatchResult("failed", "outcome.json is missing, unreadable or not a JSON object")
        kind = outcome.get("outcome")
        hosts = outcome.get("hosts")
        named = _host_names(hosts) if isinstance(hosts, list) else []
        # worth running again: every host it names is approved for the dataset (a pattern with its domain, which is
        # what its job names to csub), and one is new to it, so the job that was refused had not been given it;
        # buffer-api not asked or not able to say: not granted
        answer = await self._note_refused(round_id, hosts)
        granted = (
            kind == "blocked"
            and bool(named)
            and answer is not None
            and answer.get("usable") is not None
            and bool(answer["new"])
            and not missing_hosts(named, [*answer["usable"], *csub_hosts(answer["usable"])])
        )
        if kind in ("blocked", "failed"):
            reason = _text(outcome.get("reason")) or f"the match agent reported {kind}, with no reason"
            # only the agent's plain `false` rules the debugger's look out: one that does not say is given it
            return MatchResult(
                kind, reason, hosts=named, granted=granted, answerable=outcome.get("answerable") is not False
            )
        if kind == "needs_snippet":
            draft = _small_dict({key: outcome.get(key) for key in ("draft_binding", "what_fails", "tried")}, 32768)
            return MatchResult("needs_snippet", draft=draft or {"what_fails": "(the agent's draft was too large)"})
        if kind != "matched":  # size is the buffer plan's call, not ours: no outcome says a dataset is too small
            return MatchResult("failed", f"unknown match outcome {_text(kind, 100)!r}")
        # a binding is what later jobs act on, so it is read as written and none of its values is replaced
        written = read_untrusted(path, "binding.yaml", 1 << 20, binary=True)
        binding_text = None if written is None else written.decode(errors="replace")
        if binding_text and (found := SECRET_RE.search(binding_text)):
            return MatchResult(
                "failed",
                f"binding check failed: binding.yaml line {binding_text.count(chr(10), 0, found.start()) + 1} holds "
                "what has the shape of a credential (a long word that starts `sk-`, a GitHub token or a JWT), and "
                "no binding is kept that holds one",
            )
        binding, errors = await self._check_binding(binding_text, round_id, pins, pins.snippets_commit)
        if errors:
            return MatchResult("failed", _text("binding check failed: " + "; ".join(errors)))
        binding_path, digest = self._store_binding(
            round_dir / f"binding-{match.group(1)}.yaml", {**binding, "snippets_commit": pins.snippets_commit}
        )
        return MatchResult(
            kind,
            binding_path=binding_path,
            binding_hash=digest,
            reasons=_texts(binding.get("reasons")),
        )

    async def _check_binding(
        self, text: str | None, round_id: str, pins: Pins, sha: str, tested: bool = False
    ) -> tuple[dict, list[str]]:
        """Parse an agent-written binding and check it against the round's record and the snippets at `sha`.
        Returns (binding, errors); the binding is empty when there are errors, and otherwise names the round's
        own `record_commit`, whatever the agent (or an earlier round's example) wrote there. A new match names
        only snippets a match is offered; a `tested` binding (a reader's example) may also name one that was
        superseded since it was written."""
        if text is None:
            return {}, ["the binding is missing or unreadable"]
        try:
            binding = yaml.safe_load(text)
            names = await self._names(sha)
            errors = check_binding(
                binding, self._record(round_id), set(names.usable if tested else names.offered), pins=pins
            )
            if not errors:  # a malformed URL raises in urlsplit
                hosts(
                    [url for array in binding["raw"] + (binding.get("labels") or []) for url in array["urls"]], self.cfg
                )
        except (yaml.YAMLError, ValueError, RecursionError) as error:  # a malformed URL raises in urlsplit
            errors = [f"{type(error).__name__}: {error}"]
        return {**binding, "record_commit": pins.record_commit} if not errors else {}, errors

    @staticmethod
    def _store_binding(path: Path, binding: dict) -> tuple[str, str]:
        """Write the binding as YAML. Returns (path, sha256 of the written bytes)."""
        write_atomic(path, data := yaml.safe_dump(binding, sort_keys=False).encode())
        return str(path), hashlib.sha256(data).hexdigest()

    def _put_raw_asset(self, record: str) -> None:
        """Report the record's raw cache (what `_spec` mounts) to the registry as it is on disk, best effort."""
        if not catalog.ID_RE.fullmatch(record):
            raise ValueError(f"bad record id {record!r}")
        registry = self.registry
        row = {**raw_asset(self.cfg.paths.raw(record)), "last_used": time.time()}
        best_effort(lambda: registry.put_asset("raw", record, row), f"raw asset {record}", log)

    @activity.defn(name="read_smoke")
    @mia_permanent_errors
    async def read_smoke(self, workspace: str, record: str | None = None) -> SmokeResult:
        """Read the smoke job's smoke.json into a SmokeResult, tolerating any shape. With `record` (the job held
        its raw-cache lock), the record's raw asset row is put to the registry first."""
        if record is not None:
            await asyncio.to_thread(self._put_raw_asset, record)
        report = _job_json(workspace, "smoke.json")
        if not isinstance(report, dict):
            return SmokeResult(False, errors=["smoke.json is missing, unreadable or not a JSON object"])
        fetched = report.get("bytes_fetched")
        await self._note_refused(Path(workspace).parent.name, _refused_host(report))
        return SmokeResult(
            report.get("ok") is True,
            report.get("eligible") is True,
            _small_dict(report.get("shapes")),
            _texts(report.get("errors")),
            _texts(report.get("warnings")),
            fetched if type(fetched) is int and fetched >= 0 else 0,
            _text(report.get("host_not_allowed"), 300) or None,
            next(iter(_host_names([_refused_host(report)])), ""),
        )

    @activity.defn(name="read_verify")
    @mia_permanent_errors
    async def read_verify(
        self, workspace: str, crop_workspace: str | None = None, record: str | None = None
    ) -> VerifyResult:
        """Read verify.json: only crops with ok, a valid id and sha256s for crop.json and raw.png count.

        Top-level errors or n == 0 mean nothing was verified. With `crop_workspace`, n_effective, crop_errors and
        host_not_allowed come from the crop job's report.json, and bytes_fetched from it or, for a crop job that
        left none, from its record's transfers (`_bytes_fetched`). With `record` (a trusted crop job that held the raw-cache
        lock), the record's raw asset row is put to the registry first, as the cache is on disk."""
        if record is not None:
            await asyncio.to_thread(self._put_raw_asset, record)
        report = _job_json(workspace, "verify.json")
        if not isinstance(report, dict):
            return VerifyResult(0, 0, ["verify.json is missing, unreadable or not a JSON object"], [])
        errors = _texts(report.get("errors"))
        n_asked, crops = report.get("n"), report.get("crops")
        n_crops = n_asked if type(n_asked) is int and n_asked >= 0 else 0
        verified, failed, seen = [], [], set()
        for crop in (crops if isinstance(crops, list) else [])[:1000]:
            if not isinstance(crop, dict):
                continue
            crop_id, files = crop.get("crop_id"), crop.get("files")
            if (
                crop.get("ok") is True
                and isinstance(crop_id, str)
                and CROP_ID_RE.fullmatch(crop_id)
                and crop_id not in seen
                and isinstance(files, dict)
                and len(files) <= 64
                and {"crop.json", "raw.png"} <= files.keys()
                and all(
                    isinstance(rel, str) and isinstance(digest, str) and HEX64.fullmatch(digest)
                    for rel, digest in files.items()
                )
            ):
                verified.append({"crop_id": crop_id, "files": files})
                seen.add(crop_id)
            else:
                failed.append(f"{_text(crop_id, 100)}: {'; '.join(_texts(crop.get('errors'), 5)) or 'not verified'}")
        if not n_crops and not errors:
            errors = ["verify checked no crops"]
        if errors:
            verified = []
        crop_report = _job_json(crop_workspace, "crops/report.json") if crop_workspace else None
        crop_report = crop_report if isinstance(crop_report, dict) else {}
        await self._note_refused(Path(workspace).parent.name, _refused_host(crop_report))

        def count(key: str) -> int | None:
            value = crop_report.get(key)
            return value if type(value) is int and value >= 0 else None

        fetched = await asyncio.to_thread(_bytes_fetched, self.cfg.paths, crop_workspace) if crop_workspace else 0
        return VerifyResult(
            len(verified),
            n_crops,
            (errors + failed)[:20],
            verified,
            count("n"),
            fetched,
            _texts(crop_report.get("errors"))[:10],
            _text(crop_report.get("host_not_allowed"), 300) or None,
            next(iter(_host_names([_refused_host(crop_report)])), ""),
        )

    # --- publication -------------------------------------------------------------------------

    @activity.defn(name="publish_gallery")
    @mia_permanent_errors
    async def publish_gallery(
        self, issue: int, round_id: str, kind: str, crop_workspace: str, verify_workspace: str, verified: list[dict]
    ) -> GalleryResult:
        """The crops table of the verified crops. Their pictures stay where the jobs wrote them, raw.png in the
        crop job's workspace and overlay.png in the verify job's, and buffer-api serves them from there
        (`GET /gallery/<round>/<kind>/<crop>/(raw|overlay).png`, kind = the tested SHA): the table names those
        URLs, and nothing is copied or sent anywhere. A picture that is missing, or a raw.png that differs from
        its verified checksum, fails here. Returns the URLs and the table."""
        if not SHA_RE.fullmatch(kind):
            raise ValueError(f"bad gallery kind {kind!r}")
        crop_dir = self._job_workspace(issue, round_id, crop_workspace)
        verify_dir = self._job_workspace(issue, round_id, verify_workspace)
        prefix = f"gallery/{round_id}/{kind}"
        files = await asyncio.to_thread(gallery_files, crop_dir, verify_dir, verified)
        urls = {rel: f"{self.page_url}/{prefix}/{rel}" for rel in files if rel.endswith(".png")}
        rows = []
        for crop in verified:
            crop_id = crop["crop_id"]
            said = await asyncio.to_thread(crop_json, crop_dir, crop)
            placement = said.get("placement")  # a job's word: only the harness's two reach the table
            rows.append(
                {
                    "crop_id": crop_id,
                    "plane": said.get("plane") if isinstance(said.get("plane"), dict) else {},
                    "box": said.get("box") if isinstance(said.get("box"), dict) else {},
                    "placement": placement if isinstance(placement, str) and placement in PLACED else "",
                    "raw_url": urls[f"{crop_id}/raw.png"],
                    "overlay_url": urls[f"{crop_id}/overlay.png"],
                }
            )
        return GalleryResult(prefix, urls, render_crops_table(rows))

    @activity.defn(name="publish_crops")
    @mia_permanent_errors
    async def publish_crops(
        self,
        issue: int,
        round_id: str,
        crop_workspace: str,
        verified: list[dict],
        sha: str,
        binding: str | None = None,
    ) -> dict:
        """Publish the verified crops into the dataset folder, marking crops of snippets withdrawn in
        mia-snippets at `sha`, and the approved binding (one of this round's, from state_dir) as binding.yaml
        beside them for mia-buffers to read (spec §6.1). Each crop's overlay.png goes beside its files for the web
        UI's preview: the one drawn for these crops, by the verify job of their crop set (`verify-<tag>-<attempt>`
        beside `crop-<tag>-<attempt>`, the newest attempt first). A round that tested several snippet heads has a
        verify job per head, each with an overlay per crop id. What the crop job measured of each array the binding
        reads (its report's `source_shapes`) is saved with them. Returns {"published", "already", "total"}."""
        crop_dir = self._job_workspace(issue, round_id, crop_workspace)
        crops_dir = self._crops_dir(crop_dir)
        verify_kind = "verify" + crop_dir.name.rpartition("-")[0].removeprefix("crop")
        attempts = [path for path in crop_dir.parent.glob("verify-*") if path.name.rpartition("-")[0] == verify_kind]
        previews = [path / "preview" for path in sorted(attempts, key=lambda path: (len(path.name), path.name))[::-1]]
        if binding and not Path(binding).resolve().is_relative_to(self._round_dir(round_id).resolve()):
            raise ValueError(f"binding {binding} is not one of round {round_id}'s")
        withdrawn = (await self._names(sha)).withdrawn
        timeout = activity.info().start_to_close_timeout if activity.in_activity() else None
        pins = self._pins(round_id)
        dataset_dir = self._dataset_dir(round_id, pins)
        crop_publish.check_owner(dataset_dir, pins.record)
        revoked = (dataset_dir / REVOKED_FILE).is_file()
        published = await asyncio.to_thread(
            crop_publish.publish,
            dataset_dir,
            crops_dir,
            verified,
            withdrawn,
            tmp_max_age_s=2 * (timeout.total_seconds() if timeout else 3600),
            binding=Path(binding) if binding else None,
            previews=previews,
            shapes=crop_publish.raw_shapes(report := _job_json(crop_dir, "crops/report.json")),
            access=crop_publish.raw_access(report),
            scales=crop_publish.raw_scales(report),
        )
        if revoked:  # a new publication repairs a revocation (spec autonomous-gates §6.5)
            (dataset_dir / REVOKED_FILE).unlink(missing_ok=True)
            saved = read_untrusted(dataset_dir, "binding.yaml", crop_publish.MAX_INDEX_FILE, binary=True)
            await self._release_revoked(round_id, pins.record, hashlib.sha256(saved or b"").hexdigest())
        return published

    async def _release_revoked(self, round_id: str, record: str, binding_hash: str) -> None:
        """After a repair: each quarantined staged artifact of the record that was staged from the binding this
        save wrote (`binding_hash`: the sha256 a buffer puts into the asset) gets a `policy:repair` approve (the
        newest assessment, so buffers may reuse it) and its quarantine mark cleared. An artifact of any other
        binding, or of none on record, was read by the recipe that was rejected and is immutable: it stays
        quarantined, and buffers stage the record anew (spec judge-decides §5.5). Best effort: the publication
        stands."""
        registry = self.registry
        try:
            assets = (await asyncio.to_thread(registry.assets, "staged", None, record))["assets"]
            for asset in assets:
                data = asset.get("data") or {}
                if not data.get("quarantined") or data.get("binding_hash") != binding_hash:
                    continue
                key, now = str(asset["key"]), time.time()
                approve = new_assessment(
                    gate="staged",
                    subject_kind="artifact",
                    subject_ref=key,
                    verdict="approve",
                    by="policy:repair",
                    at=now,
                    summary=f"repaired by {round_id}: {record} was saved again",
                )
                await asyncio.to_thread(registry.put_assessment, approve)
                release = {"quarantined": False, "repaired_at": now, "repaired_by": round_id}
                await asyncio.to_thread(registry.put_asset, "staged", key, release)
        except RegistryError as error:
            log.warning("round %s: the revoked artifacts of %s were not released: %s", round_id, record, error)

    @activity.defn(name="revoke_dataset")
    @mia_permanent_errors
    async def revoke_dataset(self, issue: int, round_id: str, actor: str, event_id: str) -> Revocation:
        """A revoke (spec autonomous-gates §6): a reject assessment superseding the dataset's approve, a reject
        and a quarantine mark on every staged artifact of the record, the dataset row flipped to `revoked`, and
        `revoked.json` written last beside the manifest (the folder is no longer prepared; nothing is deleted).
        A retry reads the marker and returns what the first run recorded."""
        registry = self.registry
        pins = self._pins(round_id)
        record, folder = pins.record, self._dataset_dir(round_id, pins)
        marker = folder / REVOKED_FILE
        if marker.is_file():
            return Revocation(**json.loads(marker.read_text())["revocation"])
        if not (folder / "manifest.json").is_file():  # nothing was ever published here: nothing to withdraw
            return Revocation("")
        by, at = f"human:{actor}", time.time()
        summary = f"data:revoke by {actor} (event {event_id})"
        row = await asyncio.to_thread(registry.dataset, record) or {}
        approve_id = row.get("assessment")
        approve = await asyncio.to_thread(registry.assessment, approve_id) if approve_id else None
        subject = approve["subject"] if approve else {"kind": "crop_set", "ref": f"{round_id}:revoked"}
        reject = new_assessment(
            gate="crops",
            subject_kind=subject["kind"],
            subject_ref=subject["ref"],
            verdict="reject",
            by=by,
            at=at,
            summary=summary,
            supersedes=approve_id,
            action=_action(event_id),
        )
        await asyncio.to_thread(registry.put_assessment, reject)
        assets = (await asyncio.to_thread(registry.assets, "staged", None, record))["assets"]
        artifacts: list[str] = []
        for asset in assets:
            if not asset.get("data"):
                continue
            key = str(asset["key"])
            artifact_reject = new_assessment(
                gate="staged",
                subject_kind="artifact",
                subject_ref=key,
                verdict="reject",
                by=by,
                at=at,
                summary=summary,
                action=_action(event_id),
            )
            await asyncio.to_thread(registry.put_assessment, artifact_reject)
            quarantine = {"quarantined": True, "quarantined_at": at, "quarantined_by": by}
            await asyncio.to_thread(registry.put_asset, "staged", key, quarantine)
            artifacts.append(key)
        buffers = sorted({str(ref) for asset in assets for ref in asset.get("refs") or []})
        await asyncio.to_thread(
            registry.put_dataset,
            record,
            state="revoked",
            revoked_at=datetime.fromtimestamp(at, UTC).isoformat(),
            revoked_by=by,
            assessment=reject["id"],
        )
        revocation = Revocation(reject["id"], sorted(artifacts), buffers)
        folder.mkdir(parents=True, exist_ok=True)
        record_of = {"record": record, "by": by, "at": at, "issue": issue, "event_id": event_id}
        write_atomic(marker, json.dumps({**record_of, "revocation": dataclasses.asdict(revocation)}, indent=1))
        return revocation

    # --- snippet development -----------------------------------------------------------------

    @activity.defn(name="read_feedback")
    @mia_permanent_errors
    async def read_feedback(self, issue: int, since: str | None, until: str) -> str:
        """The reviewer's feedback: the note of each reject action after `since` (the set's report) and up to
        `until` (the reject; the workflow passes the action's own `at`, which is why an action's time is stored
        exactly as it was sent). It goes to the agent fixing the snippet (spec §14). Neutralized and capped;
        "(no details)" when there is none."""
        found = await asyncio.to_thread(self.registry.timeline, "dataset", issue)
        after, upto = _when(since), _when(until)

        def in_window(action: dict) -> bool:
            acted = _when(action["at"])
            return bool(acted and upto and (after is None or after < acted) and acted <= upto)

        notes = [
            f"{action['actor']} wrote:\n{_text(action['payload'].get('note'), 8000)}"
            for action in (found or {}).get("actions", [])
            if action["action"] == "reject" and in_window(action) and action["payload"].get("note")
        ]
        return self._clean("\n\n".join(notes))[:16000] or "(no details)"

    async def _reach_line(self, round_id: str) -> str:
        """The line of a snippets issue that says what the reader's job may reach: the hosts the dataset's files
        are on that are approved for the dataset, then every other host approved for it (a host
        its own jobs were refused, a redirect target mostly). autodev grants its
        agent's job these, of what the policy allows, and no other approved host.

        NoReachableFiles when none is approved: the developer could read no file of the record, so it is not
        asked; the record's hosts a person could approve are reported for the dataset's page first."""
        urls, package_hosts = record_urls(self._record(round_id)), self.cfg.network.package_hosts
        # what can be approved, as buffer-api lists it at a start
        approvable = [host for host in hosts(urls, self.cfg) if host not in package_hosts]
        noted = await asyncio.to_thread(self.registry.dataset_hosts, self._pins(round_id).record, approvable)
        passing = [host for host in approvable if not missing_hosts([host], [*noted["usable"], *package_hosts])]
        reach = list(dict.fromkeys([*passing, *noted["usable"]]))
        if not reach:
            await self._note_refused(round_id, approvable)
            raise NoReachableFiles(approvable)
        return f"The reader's job may reach {', '.join(f'`{host}`' for host in reach)}. {hosts_marker(reach)}"

    async def _name_reach(self, existing: dict, reach_line: str) -> None:
        """Write into an issue of an earlier round the hosts its next agent job may reach as they are now: one
        approved since the issue was written is in its text from here on."""
        body = existing.get("body") or ""
        named = REACH_RE.sub(lambda _: reach_line, body, count=1)
        if named != body:
            await self.gh_snippets.update_issue(existing["number"], body=named)

    @activity.defn(name="open_snippet_issue")
    @mia_permanent_errors
    async def open_snippet_issue(
        self, issue: int, round_id: str, draft: dict, snippet_issue: int | None = None, binding: str | None = None
    ) -> int:
        """Open the mia-snippets issue asking autodev for a new snippet, or find it again: the one the workflow
        remembers as `snippet_issue` from an earlier round, while it is still open, else by this round's
        first-line marker on a retry. Returns the issue number.

        With `binding` (one of this dataset's rounds', from state_dir: this round's, or the binding a saved set
        was approved with when that set is rejected later), the request is to supersede the snippets that
        binding names: a reviewer rejected its crops and `draft["what_fails"]` is their comments (spec §14). A
        snippet of the binding that other snippets supersede at the round's pin is named with the offered ones
        that descend from it, and those are what the issue asks to supersede: a new snippet beside them would
        leave the reader with two newest versions."""
        gh, github_cfg, pins = self.gh_snippets, self.cfg.github, self._pins(round_id)
        if binding:
            rounds, given = self._round_dir(round_id).resolve().parent, Path(binding).resolve()
            if not (given.is_relative_to(rounds) and given.relative_to(rounds).parts[0].startswith(f"i{int(issue)}-e")):
                raise ValueError(f"binding {binding} is not one of this dataset's rounds'")
        marker = self.cfg.marker(f"issue={int(issue)} round={round_id}")
        record = self._record(round_id)
        urls = record_urls(record)
        reach_line = await self._reach_line(round_id)

        def ours(existing: dict, prefix: str) -> bool:  # filter by author: an outsider can copy the marker
            return (existing.get("user") or {}).get("login") == self.bot and (existing.get("body") or "").startswith(
                prefix
            )

        async def found(existing: dict) -> int:
            await self._name_reach(existing, reach_line)
            return existing["number"]

        if snippet_issue:  # any round's marker for this data issue will do: the round id is new on a re-trigger
            remembered = await gh.get_issue(int(snippet_issue))
            any_round = self.cfg.marker(f"issue={int(issue)} round=").removesuffix(" -->")
            if remembered.get("state") != "closed" and ours(remembered, any_round):
                return await found(remembered)
        # a closed one is done with (merged, or answered "nothing needs changing"): what is asked now is new
        # ponytail: lists every open issue of the snippets repo, once per round; search by the marker when
        # that list takes more than a few pages
        for existing in await gh.list_issues(state="open"):
            if existing.get("state") != "closed" and ours(existing, marker):
                return await found(existing)
        data_format = _text(((record.get("data") or {}).get("formats") or ["unknown"])[0], 40)
        # ponytail: container guessed from the record's URLs; the agent's what_fails is the authority
        container = (
            "zip"
            if any("::" in url or url.split("?")[0].endswith(".zip") for url in urls)
            else "s3"
            if any(url.startswith("s3://") for url in urls)
            else "http"
        )
        excerpt = yaml.safe_dump(
            {key: record.get(key) for key in ("title", "imaging", "data", "technical")}, sort_keys=False
        )
        draft = draft or {}
        # the dataset's page, not its issue: a dataset may have no issue yet, and its number is not an issue
        # number (spec webapp-actions §4.1, §9)
        data_link = f"[{pins.record}]({self.page_url}/#datasets/{quote(pins.record, safe='')})"
        spec_link = f"[SPEC.md](https://github.com/{github_cfg.snippets_repo}/blob/main/SPEC.md)"
        # the number is this issue's own, which it gets when it is created: `adopt_pr_binding` holds the PR to it
        suffix = snippet_suffix(github_cfg.snippet_org, "<N>")
        naming = f"Name the new snippet `<what-it-reads>{suffix}`, N being this issue's number (SPEC §1)."
        if binding:  # a reviewer rejected this binding's crops: supersede its snippets
            bound = yaml.safe_load(Path(binding).read_text()) or {}
            names = sorted(
                {
                    array["snippet"]
                    for section in ("raw", "labels")
                    for array in bound.get(section) or []
                    if isinstance(array, dict) and isinstance(array.get("snippet"), str)
                }
            )
            listed = ", ".join(f"`{name}`" for name in names) or "(none named)"
            lineage = await self._names(pins.snippets_commit)
            newest = {name: found_newer for name in names if (found_newer := lineage.newest(name))}
            newer = [
                f"`{name}` already has {'a newer version' if len(versions) == 1 else 'newer versions'}: "
                f"{', '.join(f'`{version}`' for version in versions)}. Start from "
                f"{'that one' if len(versions) == 1 else 'the one that reads this dataset best'} and supersede it, "
                f"not `{name}`."
                for name, versions in newest.items()
            ]
            targets = sorted({target for name in names for target in newest.get(name, [name])})
            parts = [
                marker,
                f"For {data_link}: dataset `{pins.record}` is read by {listed}, but a reviewer rejected the crops "
                "made with this binding.",
                "**The reviewer's comments:**",
                _fenced(self._clean(_text(draft.get("what_fails"), 16000))),
                f"Read {spec_link} first. A merged snippet is never edited: add a new one that **supersedes** the "
                f"one at fault (`supersedes: <name>` in its `snippet.yaml`, SPEC §1), and add the binding you test, "
                f"using the new snippet, as `examples/{pins.record}.yaml`. {naming}",
                *newer,
                reach_line,
                "**Record** (at `{pins.record_commit}`):".replace("{pins.record_commit}", pins.record_commit),
                _fenced(self._clean(excerpt[:8000]), "yaml"),
                "**The rejected binding:**",
                _fenced(self._clean(yaml.safe_dump(bound, sort_keys=False)[:16000]), "yaml"),
            ]
            title = f"Fix the crops of {self._clean(pins.record)}: supersede {self._clean(', '.join(targets))}"
        else:
            parts = [
                marker,
                f"For {data_link}: dataset `{pins.record}` has no snippet that reads it.",
                f"Read {spec_link} first, and add the binding you test as `examples/{pins.record}.yaml`. {naming}",
                reach_line,
                f"**Record** (at `{pins.record_commit}`):",
                _fenced(self._clean(excerpt[:8000]), "yaml"),
                "**What fails** (the match agent's report):",
                _fenced(self._clean(_text(draft.get("what_fails"), 4000))),
                "**Tried:**",
                _fenced(self._clean(json.dumps(draft.get("tried"), indent=1)[:8000]), "json"),
                "**Draft binding:**",
                _fenced(self._clean(yaml.safe_dump(draft.get("draft_binding"), sort_keys=False)[:16000]), "yaml"),
            ]
            title = f"New snippet for {self._clean(data_format)}/{container}: {self._clean(pins.record)}"
        return (await gh.create_issue(title, "\n\n".join(parts), ["snippets:go"]))["number"]

    @activity.defn(name="ask_autodev")
    @mia_permanent_errors
    async def ask_autodev(self, snippet_issue: int, marker: str, round_id: str | None = None) -> None:
        """Ask autodev to try a snippets issue again, for a resumed round whose developer had stopped before a
        pull request: one comment per `marker`, and the label autodev starts on. With `round_id` (the resumed
        round) the issue first names what the reader's job may reach as it is now, and autodev is not asked
        when that is nothing (`_reach_line`)."""
        if round_id:
            issue = await self.gh_snippets.get_issue(int(snippet_issue))
            await self._name_reach(issue, await self._reach_line(round_id))
        full_marker = self.cfg.marker(marker)
        said = "mia-data asks autodev to try this issue again: its dataset's round was resumed."
        await self._comment_once(self.gh_snippets, int(snippet_issue), f"{said}\n\n{full_marker}", full_marker)
        await self.gh_snippets.add_labels(int(snippet_issue), ["snippets:go"])

    @activity.defn(name="pr_state")
    @mia_permanent_errors
    async def pr_state(self, pr: int) -> PrUpdate:
        """The PR's current head, state and merge SHA, read fresh, and whether its issue needs a human."""
        pr_data = await self.gh_snippets.get_pr(pr)
        match = SNIPPET_BRANCH_RE.fullmatch(pr_data["head"]["ref"])
        if not match or ((pr_data["head"].get("repo") or {}).get("full_name")) != self.gh_snippets.repo:
            raise ValueError(f"PR #{pr} is not on a snippets/issue-<K> branch of {self.gh_snippets.repo}")
        snippet_issue, merged = int(match.group(1)), bool(pr_data.get("merged"))
        labels = {label["name"] for label in (await self.gh_snippets.get_issue(snippet_issue)).get("labels", [])}
        return PrUpdate(
            pr,
            pr_data["head"]["sha"],
            "merged" if merged else pr_data["state"],
            pr_data.get("merge_commit_sha") if merged else None,
            snippet_issue,
            "snippets:needs-human" in labels,
            pr_data.get("html_url"),
        )

    @activity.defn(name="autodev_look")
    @mia_permanent_errors
    async def autodev_look(self, snippet_issue: int, pr: int | None) -> AutodevLook:
        """What a round that waits for autodev finds when it looks itself, whatever the poller told it: the PR
        (`pr`, the one the round follows, else the open one on the issue's branch), whether an agent round is
        running or autodev has stopped, the last comment autodev left on the issue or the PR, and the summary of
        its newest round that changed nothing."""
        gh = self.gh_snippets
        issue = await gh.get_issue(int(snippet_issue))
        labels = {label["name"] for label in issue.get("labels", [])}
        if pr is None:
            found = await gh.find_pr(f"snippets/issue-{int(snippet_issue)}")
            pr = found["number"] if found else None
        ours = self.cfg.marker("").removesuffix(" -->")  # the worker comments under the same login as autodev
        comments = await gh.issue_comments(int(snippet_issue)) + (await gh.issue_comments(pr) if pr else [])
        said = [
            comment
            for comment in comments
            if (comment.get("user") or {}).get("login") == self.bot and ours not in (comment.get("body") or "")
        ]
        last = max(said, key=lambda comment: comment.get("created_at") or "", default=None)
        unchanged = [comment for comment in said if NO_COMMITS_RE.match(comment.get("body") or "")]
        answer = max(unchanged, key=lambda comment: comment.get("created_at") or "", default=None)
        validated = [comment for comment in unchanged if NO_CHANGE_RE.search(comment.get("body") or "")]
        newest = max(validated, key=lambda comment: comment.get("created_at") or "", default=None)
        return AutodevLook(
            pr,
            "snippets:working" in labels,
            issue.get("state") == "closed" or "snippets:needs-human" in labels,
            _text(self._clean(" ".join(HEADING_RE.sub("", MARKER_RE.sub("", last.get("body") or "")).split())), 400)
            if last
            else "",
            _text(self._clean(NO_COMMITS_RE.sub("", MARKER_RE.sub("", answer["body"]), count=1).strip()), 3000)
            if answer
            else "",
            str(answer.get("created_at") or "") if answer else "",
            NO_CHANGE_RE.findall(newest["body"])[-1] if newest else "",
        )

    @activity.defn(name="set_crop_status")
    @mia_permanent_errors
    async def set_crop_status(self, sha: str, state: str, url: str | None, description: str = "") -> None:
        """Post the `mia-data/crops` commit status on a snippets PR head."""
        if not SHA_RE.fullmatch(sha) or state not in CROP_STATUS:
            raise ValueError(f"bad status {sha!r}/{state!r}")
        await self.gh_snippets.set_status(sha, "mia-data/crops", state, description or CROP_STATUS[state], url)

    @activity.defn(name="tree_sha")
    @mia_permanent_errors
    async def tree_sha(self, sha: str, name: str) -> str | None:
        """Tree SHA of snippets/<name> at `sha` (tells whether a merge changed the snippet); None if absent."""
        if not SHA_RE.fullmatch(sha) or not NAME_RE.fullmatch(name):
            raise ValueError(f"bad tree lookup {sha!r}/{name!r}")
        return await self.gh_snippets.dir_sha(f"snippets/{name}", sha)

    @activity.defn(name="adopt_pr_binding")
    @mia_permanent_errors
    async def adopt_pr_binding(self, round_id: str, pr: int, sha: str) -> dict:
        """Take the PR's example binding, `snippets/<name>/examples/<record>.yaml` at `sha` (a head or the merge
        commit), where <name> is the one snippet directory the PR adds. While the PR is open, <name> must end in
        `-i<K>` (`-<org>-<K>` under `github.snippet_org`), K being the mia-snippets issue the PR is for (its
        branch is `snippets/issue-<K>`): an issue has one pull request, which adds one snippet, so no two pull
        requests can add the same name.

        It is checked like the match agent's binding (this record, its hosts, the schema; it may name a snippet
        superseded since it was written, never a withdrawn one) and must use <name>,
        then stored with `snippets_commit: <sha>` as state_dir/rounds/<round>/binding-pr-<sha7>.yaml. Returns
        {"path", "hash", "name", "errors": []}, or {"errors": [...]}: a bad example fails that head's test."""
        if not SHA_RE.fullmatch(sha):
            raise ValueError(f"bad sha {sha!r}")
        gh, round_dir, pins = self.gh_snippets, self._round_dir(round_id), self._pins(round_id)
        names = sorted(
            {file.split("/")[1] for file in await gh.pr_files(pr) if file.startswith("snippets/") and "/" in file[9:]}
        )
        if len(names) != 1 or not NAME_RE.fullmatch(name := names[0]):
            return {"errors": [_text(f"the PR must add exactly one snippets/<name>/ directory, not {names}", 500)]}
        pr_data = await gh.get_pr(pr)
        asked = SNIPPET_BRANCH_RE.fullmatch(pr_data["head"]["ref"])
        # a merged snippet keeps the name it has: nothing can change it any more
        suffix = snippet_suffix(self.cfg.github.snippet_org, asked[1]) if asked else ""
        if asked and not pr_data.get("merged") and not (name.endswith(suffix) and len(name) > len(suffix)):
            return {
                "errors": [
                    f"the snippet is named `{name}`, but a new snippet's name ends in its issue's number, like "
                    f"`<what-it-reads>{suffix}` (SPEC §1): rename the directory, and write the new name in "
                    "its snippet.yaml and in every `snippet:` of its example binding"
                ]
            }
        if not await gh.dir_sha(f"snippets/{name}", sha):
            return {"errors": [f"snippets/{name} is not in {sha}"]}
        rel = f"snippets/{name}/examples/{pins.record}.yaml"
        raw = await gh.get_file(rel, sha)
        text = raw.decode(errors="replace") if raw is not None and len(raw) <= 1 << 20 else None
        binding, errors = await self._check_binding(text, round_id, pins, sha, tested=True)
        if binding and name not in {array["snippet"] for array in binding["raw"] + (binding.get("labels") or [])}:
            errors = [f"{rel} does not use snippet {name!r}"]
        if errors:
            return {"errors": [f"{rel}: {error}" for error in _texts(errors)]}
        binding_path, digest = self._store_binding(
            round_dir / f"binding-pr-{sha[:7]}.yaml", {**binding, "snippets_commit": sha}
        )
        return {"path": binding_path, "hash": digest, "name": name, "errors": []}

    # --- the poller --------------------------------------------------------------------------

    @activity.defn(name="poll")
    @mia_permanent_errors
    async def poll(self) -> list[str]:
        """One scheduled pass over the snippets repo: changed snippet PRs wake their workflows (see poll.py).
        Returns a log of what was done."""
        return await run_poll(self)
