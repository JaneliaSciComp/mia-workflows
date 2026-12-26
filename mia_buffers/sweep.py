"""One pass of the repair agent (spec cleaner §4): read the installation, name what is wrong with it, find the
subjects that are stuck, open a case for each and carry every open case as far as it goes.

Runs as the `sweep` activity (`Activities.sweep`) and uses the activity object's clients. The rules are in
`mia_buffers.repair`; this module does the reading and the doing. A case is a row of the ledger that holds
its remaining steps, so a pass that fails half way leaves cases the next pass continues: every step that
changes something carries a key, and a step that has to wait returns None and is tried again next time."""

from __future__ import annotations

import asyncio
import copy
import hashlib
import json
import logging
import re
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any
from urllib.parse import quote

from temporalio import activity

from autodev.activities import NO_COMMITS
from autodev.github import GitHubError
from autodev.jobs import STATUS_IDS
from mia_core import autonomy
from mia_core.checkout import code_digest
from mia_core.config import manifest_path
from mia_core.gateway import GatewayDown, GatewayRefused, models
from mia_core.jobrecord import JOB_ID_RE, job_link, open_records, read_record, round_records
from mia_core.judge.evidence import read_claude_json
from mia_core.registry import RegistryError
from mia_core.untrusted import neutralize, write_atomic
from mia_data import catalog
from mia_data.activities import NO_COMMITS_RE
from mia_data.models import REPAIR, REPAIR_ADVISED, round_prefix

from . import models as buffer_models
from .diagnose import (
    QUESTION,
    STAGE_QUESTION,
    case_dir,
    diagnose_job,
    parse_outcome,
    reduce_outcome,
    reduce_stage_outcome,
    workspace_of,
    write_evidence,
    write_stage_evidence,
)
from .repair import (
    ACTIVE,
    ALL_KINDS,
    APPROVED_SINCE,
    CASE_DAYS,
    CATALOG,
    OUTSIDE_STEPS,
    REVISE_TEXT,
    RUNS,
    SNIPPETS,
    STAGE_FAILED,
    STAGE_READ,
    STARTS_WORK,
    WORKFLOW_TYPES,
    all_approved,
    approved_stop,
    evidence_findings,
    last_person,
    leftover_reason,
    plan_for,
    plan_words,
    service_findings,
    sighting,
    stage_sighting,
    standing,
)

if TYPE_CHECKING:
    from .activities import Activities

log = logging.getLogger(__name__)

ACTIONS = ("cancel", "stop", "go", "resume", "recheck")  # steps sent to buffer-api's action routes
STEP_WAIT_S = 2 * 3600  # a step that is still not possible after this long ends its case
ROUND_ENDED_S = 600  # a job still alive this long after its round ended is left over
RECENT_S = 86400  # how long after a round ended its jobs are looked for
SLOT_ENDED_S = 900  # a job slot still held this long after its job ended is left over: its round closes it within 600
SLOT_NEVER_S = 1800  # a reservation this old whose job wrote no record: the job was never submitted
PREFIXES = {"dataset": round_prefix, "buffer": buffer_models.round_prefix}  # what the job keys of a round start with
KEY_RE = re.compile(r"mia-(\d+)-(i\d+-e\d+)-")  # what a round's job keys start with: its subject's number, its id
ISSUE_RE = re.compile(r"mia-snippets issue #(\d+)")
BRANCH_RE = re.compile(r"snippets/issue-(\d+)")
OURS_RE = re.compile(r"<!-- mia-data: issue=(\d+) round=")  # the first line of a snippets issue a round opened
VERSION_RE = re.compile(r"i(\d+)-e\d+")  # a buffer version's id: its round, i<its spec's number>-e<event>
LAST_WORD_CHARS = 400
LAST_COMMENT_CHARS = 300  # of what the catalog's maintainer said when a fix was closed
DEVELOP_STAGES = ("developing", "testing", "merging")  # where a dataset round may wait on autodev
ACTION_PATHS = {
    "dataset": "/datasets/{key}/actions",
    "buffer": "/specs/{key}/actions",
    "prep": "/prep/{number}/actions",
}


class Sweep:
    """One pass. `now` is the pass's clock; every decision of the pass uses it."""

    def __init__(self, activities: Activities, now: float | None = None) -> None:
        self.activities, self.cfg, self.rules = activities, activities.cfg, activities.cfg.repair
        self.registry, self.now = activities.registry, now or time.time()
        self.report: dict[str, Any] = {"mode": self.rules.mode, "findings": [], "opened": [], "did": [], "errors": []}
        self.report["every_s"] = self.rules.minutes * 60  # how soon the next report is due: what makes this one stale
        self.cases: list[dict] = []
        self.working = 0  # cases in work, against `max_parallel`
        self.workers: dict = {}  # service -> {commit, at, since}
        self.present: set[tuple[str, str]] = set()  # the left-over things this pass saw: (case kind, key)
        self.ran: set[str] = set()  # the kinds of left-over thing this pass looked for to its end
        self.refused: dict[str, float] | None = None  # job key -> when its budget last told it to wait for a slot
        self.budgets: list[dict] | None = None  # every root's budget row, as this pass first read them

    async def _ask(self, call: Any, *args: Any, **fields: Any) -> Any:
        """A registry call, off the event loop (the client is synchronous)."""
        return await asyncio.to_thread(call, *args, **fields)

    # --- the pass ----------------------------------------------------------------------------------------------

    async def run(self) -> dict:
        registry, rules, now = self.registry, self.rules, self.now
        if rules.mode == "off":
            return self.report
        findings = await self._service_findings()
        skipped = {kind for finding in findings for kind in finding["kinds"]}
        self.report["findings"] = findings
        if any(finding["id"] == "temporal" for finding in findings):
            return await self._done()
        self.cases = await self._ask(registry.cases, days=CASE_DAYS)
        self.working = sum(
            case["state"] == "working" and not _placeless(case["data"].get("plan") or []) for case in self.cases
        )
        views = [view for kind in ALL_KINDS for view in await self._ask(registry.subjects, kind)]
        evidence: list[dict] = []
        again = {(view["kind"], view["number"]): case for view in views if (case := self._given_up(view))}
        for view in views:
            if view["kind"] not in skipped and (self._due(view) or (view["kind"], view["number"]) in again):
                await self._try(view["key"], self._gather(view, skipped, evidence))
        late = evidence_findings(evidence, rules.pend_hours, now, self.cases)
        findings.extend(late)
        skipped |= {kind for finding in late for kind in finding["kinds"]}
        for item in evidence:
            subject = item["subject"]
            if subject["kind"] in skipped:
                continue
            found, case = sighting(item, rules, now), again.get((subject["kind"], subject["number"]))
            if case is not None and (found or {}).get("rule") != "fixed since":
                await self._try(subject["key"], self._looked(case, item))  # the new code is not what it waits for
            elif found:
                await self._try(subject["key"], self._sighted(item, found))
        await self._try("failed stages", self._failed_stages(views, skipped))  # a listing that fails: one line
        if not any(finding["id"].startswith(("restart ", "worker ")) for finding in findings):
            await self._try("open runs", self._unrunnable())  # a worker on old code does not know every type
        for view in views:
            await self._try(view["key"], self._left_jobs(view))
        if rules.mode == "act":
            await self._try("job slots", self._left_slots())
        by_subject = {(view["kind"], view["number"]): view for view in views}
        if SNIPPETS not in skipped:
            await self._try("snippet work", self._left_snippets(by_subject))
        for case in [case for case in self.cases if case["state"] == "gave-up" and case["rule"] == "record gap"]:
            await self._try(case["key"], self._record_changed(case, by_subject))
        for case in [case for case in self.cases if case["state"] == "gave-up" and case["rule"] == "host not approved"]:
            await self._try(case["key"], self._hosts_approved(case, by_subject))
        for case in [case for case in self.cases if case["state"] == "gave-up" and case["kind"] not in ALL_KINDS]:
            await self._try(case["key"], self._gone(case))
        active = [case for case in self.cases if case["state"] in ACTIVE]
        for case in sorted(active, key=lambda case: case["state"] == "open"):  # one that ends frees a place first
            await self._try(case["key"], self._advance(case, by_subject, skipped))
        return await self._done()

    async def _done(self) -> dict:
        self.report["cases"] = sum(case["state"] in ACTIVE for case in self.cases)
        await self._try("report", self._ask(self.registry.put_repair_report, self.report))
        return self.report

    async def _try(self, what: str, work: Any) -> None:
        """One subject's or one case's part of the pass: its failure is the report's, never the pass's."""
        if activity.in_activity():
            activity.heartbeat(what)  # a pass that outlives its timeout is cancelled here, before the next begins
            await asyncio.sleep(0)  # the worker sends it when the loop runs, and holds at most 1000 until then
        try:
            await work
        except Exception as error:
            log.warning("repair agent: %s failed: %s", what, error, exc_info=not isinstance(error, RegistryError))
            self.report["errors"].append(f"{what}: {type(error).__name__}: {error}"[:500])

    async def _service_findings(self) -> list[dict]:
        registry, cfg = self.registry, self.cfg
        health = await self._ask(registry.health)
        if not health.get("temporal"):
            return service_findings(health, {}, [], None, False, {}, self.now)
        queue_kinds = {queue: [SNIPPETS] for queue in cfg.workers}
        queue_kinds |= {cfg.datasets_pipeline.task_queue: ["dataset"], cfg.task_queue: ["buffer", "prep"]}
        self.workers = workers = await self._ask(registry.workers)
        schedules = await self._ask(registry.schedules)
        checkout = await asyncio.to_thread(code_digest)
        pause = await asyncio.to_thread(autonomy.paused, manifest_path())
        gateway = await self._gateway_problem()
        return service_findings(health, workers, schedules, checkout, pause, queue_kinds, self.now, gateway)

    async def _gateway_problem(self) -> str | None:
        """What the model gateway does not do for the installation, or None: it is asked for its models with the
        installation's key, read from its file now. A job's own word that its key was refused is never this: a
        job's output is untrusted. None too for an installation whose agents run on the login."""
        if self.cfg.gateway is None:
            return None
        try:
            await asyncio.to_thread(models, self.cfg.gateway)
        except GatewayRefused as error:
            log.warning("repair agent: the model gateway: %s", error)
            return "the model gateway refuses the installation's key"
        except GatewayDown as error:
            log.warning("repair agent: the model gateway: %s", error)
            return "the model gateway does not answer"
        return None

    # --- evidence ----------------------------------------------------------------------------------------------

    def _cases_of(self, kind: str, number: int | None, key: str | None = None) -> list[dict]:
        return [
            case
            for case in self.cases
            if case["kind"] == kind and case["number"] == number and (key is None or case["key"] == key)
        ]

    def _due(self, view: dict) -> bool:
        """Whether the subject is worth its evidence: working or stuck for long enough (a stop whose hosts are all
        approved at once), and not looked at already as it stands (a case of its revision exists)."""
        age = self.now - (view.get("updated") or self.now)
        if standing(view) == "working":
            old = age >= self.rules.quiet_minutes * 60
        elif standing(view) == "stopped":
            old = age >= self.rules.stopped_minutes * 60 or bool(approved_stop(view))
        else:
            return False
        seen = any(
            case["data"].get("revision") == view["revision"] for case in self._cases_of(view["kind"], view["number"])
        )
        return old and not seen

    def _worker(self, kind: str) -> dict:
        """What the worker that runs subjects of `kind` said it started on: {commit, since, ...}; {} when unknown."""
        queue = self.cfg.datasets_pipeline.task_queue if kind == "dataset" else self.cfg.task_queue
        return self.workers.get(queue) or {}

    def _given_up(self, view: dict) -> dict | None:
        """The case that gave up on the stopped subject as it stands, when the subject's worker runs a commit
        the agent has not looked at it under: a stop of the worker's own may be fixed by now (`fixed since`),
        and nothing else brings a subject that does not move back to the agent. None otherwise."""
        commit = self._worker(view["kind"]).get("commit")
        cases = [
            case
            for case in self._cases_of(view["kind"], view["number"])
            if case["data"].get("revision") == view["revision"]
        ]
        last = max(cases, key=lambda case: case["id"], default=None)
        if standing(view) != "stopped" or not commit or last is None or last["state"] != "gave-up":
            return None
        if any(commit in (case["data"].get("commit"), case["data"].get("looked")) for case in cases):
            return None
        return last

    async def _looked(self, case: dict, item: dict) -> None:
        """The given-up case was looked at again under the worker's commit and stays as it ended."""
        case["data"]["looked"] = self._worker(item["subject"]["kind"]).get("commit")
        case.update(await self._ask(self.registry.update_case, case["id"], state=case["state"], data=case["data"]))

    async def _gather(self, view: dict, skipped: set[str], evidence: list[dict]) -> None:
        timeline = await self._ask(self.registry.timeline, view["kind"], view["number"])
        if timeline is not None:
            evidence.append(await self._evidence(timeline, skipped))

    async def _evidence(self, timeline: dict, skipped: set[str]) -> dict:
        """The subject's evidence: its timeline and actions, for a working one its run and the jobs of its
        round, and for a working one, a dataset or a request the party it waits for."""
        view = timeline["subject"]
        kind, number = view["kind"], view["number"]
        item = {"subject": timeline["subject"], "entries": timeline["entries"], "actions": timeline["actions"]}
        item["round"] = next((entry["round"] for entry in reversed(item["entries"]) if entry.get("round")), None)
        if standing(view) == "working":
            item["run"] = await self._run(kind, number)
            item["jobs"] = await self._jobs(number, item["round"])
            item["slot"] = await self._slot(kind, number, item["round"])
        if standing(view) == "working" or kind in ("prep", "dataset"):
            item["party"] = await self._party(item, skipped)
        item |= {"worker": self._worker(kind) or None, "retry_hours": self.rules.retry_hours}
        item["earlier"] = self._cases_of(kind, number)
        return item

    async def _run(self, kind: str, number: int) -> dict | None:
        run = await self._ask(self.registry.run, kind, number)
        return run if run.get("status") else None

    async def _slot(self, kind: str, number: int, round_id: str | None) -> float | None:
        """When a job of the dataset's or the buffer's round was last noted as told to wait for a slot (its
        root's jobs at once, a host's): the round looks for room and asks again, with no job and no activity
        meanwhile. None when none was, or each got one."""
        if kind not in PREFIXES or not round_id:
            return None
        if self.refused is None:
            budgets = await self._budgets()
            self.refused = {key: at for budget in budgets for key, at in (budget.get("waiting") or {}).items()}
        prefix = PREFIXES[kind](number, round_id)
        return max((at for key, at in self.refused.items() if key.startswith(prefix)), default=None)

    async def _budgets(self) -> list[dict]:
        if self.budgets is None:
            self.budgets = await self._ask(self.registry.budgets)
        return self.budgets

    async def _left_slots(self) -> None:
        """Reservations still open after their job ended, or with no job. A round closes its job's reservation
        with a write it gives up on after ten minutes, and a reservation left open counts against its request's
        `max_concurrent_jobs` and holds a slot on each of its hosts from then on. One whose job's record ended
        SLOT_ENDED_S ago is closed with what the record says the job cost (none for a job that is no agent's:
        the reservation stands as the cost). One whose record has no end is closed once the cluster no longer
        knows its job: the run that waited for the job was stopped, and LSF forgets a job an hour after it
        ended. One that names a record no job wrote SLOT_NEVER_S after it was taken is closed at no cost: its
        job was never submitted."""
        # ponytail: counts no bytes the job fetched against `max_fetch_bytes`; read the record's transfers once
        # that is seen to matter.
        for budget in await self._budgets():
            old = {key: held for key, held in budget["open"].items() if self.now - held["at"] >= SLOT_ENDED_S}
            records = {key: await asyncio.to_thread(self._slot_record, key, held) for key, held in old.items()}
            open_jobs = [str(record.get("job_id")) for record in records.values() if record and not _ended(record)]
            forgotten = await self._forgotten(open_jobs)
            for key, held in old.items():
                record = records[key]
                ended = _ended(record)
                if record and not ended and str(record.get("job_id")) not in forgotten:
                    continue  # its job runs, or ended within the hour: the run that waits for it closes the slot
                if ended and self.now - ended < SLOT_ENDED_S:
                    continue  # ended so lately that its round may still close the slot itself
                if not record and not (held.get("record") and self.now - held["at"] >= SLOT_NEVER_S):
                    continue
                cost = (record.get("agent") or {}).get("cost_usd") if ended else None if record else 0.0
                paid = self.cfg.autonomy.booked(cost)
                await self._ask(self.registry.settle, budget["root"], key, usd=paid)
                why = "has ended" if ended else "the cluster no longer knows" if record else "was never submitted"
                self.report["did"].append(f"{budget['root']}: closed the job slot of `{key}`, whose job {why}")

    async def _forgotten(self, job_ids: list[str]) -> set[str]:
        """Those of the jobs that the cluster no longer knows. None of them when it cannot be asked: a job
        nobody can ask about counts as alive."""
        ids = sorted({job_id for job_id in job_ids if JOB_ID_RE.fullmatch(job_id)})
        if not ids or self.activities.jobs is None:
            return set()
        try:
            known: set[str] = set()
            for start in range(0, len(ids), STATUS_IDS):
                found = await asyncio.to_thread(self.activities.jobs.client.status, ids[start : start + STATUS_IDS])
                known |= {str(status.job_id) for status in found}
        except Exception as error:
            log.warning("repair agent: csub status of %d jobs failed: %s", len(ids), error)
            return set()
        return set(ids) - known

    def _slot_record(self, key: str, held: dict) -> dict:
        """The record of the job an open reservation is for: the one at the address the reservation names (among
        the rounds' records, then those of the snippets jobs), else, for a dataset round's job that names none,
        the one of its round with its key. {} when no job wrote one since the reservation was taken: a record
        that ended before then is an earlier job's in the same workspace."""
        cfg, record = self.cfg, {}
        if where := held.get("record"):
            layouts = [layout for layout in (cfg.paths, cfg.snippets_paths) if layout is not None]
            record = next((found for layout in layouts if (found := read_record(layout, where))), {})
        elif named := KEY_RE.match(key):
            records = round_records(cfg.paths, cfg.paths.subject_address(int(named[1]), named[2]))
            record = next((record for record in records.values() if record.get("key") == key), {})
        ended = _epoch(record.get("finished_at"))  # a record's times are whole seconds
        return {} if ended and ended + 1 <= held["at"] else record

    async def _jobs(self, number: int, round_id: str | None) -> list[dict]:
        """The jobs of the round whose records have no end, each {address, job_id, live, state, submitted}. A
        job the cluster cannot be asked about counts as alive."""
        if not round_id or self.activities.jobs is None:
            return []
        under = self.cfg.paths.subject_address(number, round_id)
        records = await asyncio.to_thread(open_records, self.cfg.paths, under)
        jobs = []
        for record in records:
            job_id, state, live = str(record.get("job_id")), "UNKNOWN", True
            try:
                statuses = await asyncio.to_thread(self.activities.jobs.client.status, [job_id])
                live = bool(statuses) and not statuses[0].terminal
                state = statuses[0].state if statuses else "GONE"
            except Exception as error:
                log.warning("repair agent: csub status of job %s failed: %s", job_id, error)
            submitted = _epoch(record.get("submitted_at"))
            jobs.append(
                {"address": record["address"], "job_id": job_id, "live": live, "state": state, "submitted": submitted}
            )
        return jobs

    async def _party(self, item: dict, skipped: set[str]) -> dict | None:
        """Who the subject waits for, and whether they are at work: autodev for a dataset whose round waits on
        a snippet or stopped, its datasets for a request. None when it waits for nobody."""
        subject = item["subject"]
        if subject["kind"] == "dataset" and (subject["stage"] in DEVELOP_STAGES or standing(subject) == "stopped"):
            issue = await self._snippet_issue(item)
            if issue is None:
                return None
            if SNIPPETS in skipped:
                return {"issue": issue, "working": True}  # autodev's worker is away: not this round's fault
            return await self._snippets(issue, subject["number"])
        if subject["kind"] == "prep":
            datasets = await self._request_datasets(subject)
            return {
                "working": not datasets or any(standing(view) in ("working", "waiting") for view in datasets),
                "settled": bool(datasets)
                and all(standing(view) == "shelved" or view["stage"] == "done" for view in datasets),
            }
        return None

    async def _snippet_issue(self, item: dict) -> int | None:
        """The snippets issue the subject's last round waited on: the one its entries name, else the one behind
        the snippets pull request they link. An entry may link a pull request of the catalog too (a fix of the
        record), so the link is read with its repository."""
        said = " ".join(entry.get("body") or "" for entry in item["entries"] if entry.get("round") == item["round"])
        if named := ISSUE_RE.findall(said):
            return int(named[-1])
        if pulls := re.findall(rf"/{re.escape(self.activities.gh_snippets.repo)}/pull/(\d+)", said):
            pull = await self.activities.gh_snippets.get_pr(int(pulls[-1]))
            branch = BRANCH_RE.fullmatch((pull.get("head") or {}).get("ref") or "")
            return int(branch.group(1)) if branch else None
        return None

    async def _snippets(self, number: int, dataset: int) -> dict | None:
        """The snippets issue as the rules read it: {issue, state, working, stopped, pr, mergeable, merged,
        last_word, answered}. `pr` is its open pull request, or the one autodev merged when the issue is closed.
        `last_word` is autodev's last comment on the issue or its pull request, on one line. `answered`: autodev
        stopped because its agent ended a round with no commit, so the agent's summary says why. None when the issue
        is not the one a round of this dataset opened: its number came from a timeline entry, which quotes what
        jobs and agents wrote."""
        gh, bot = self.activities.gh_snippets, self.activities.bot
        issue = await gh.get_issue(number)
        ours = OURS_RE.match(issue.get("body") or "")
        if not ours or int(ours.group(1)) != dataset or (issue.get("user") or {}).get("login") != bot:
            return None
        labels = {label["name"] for label in issue.get("labels", [])}
        found = await gh.find_pr(f"snippets/issue-{number}")
        if found is None and issue.get("state") == "closed":  # autodev closes the issue when it has merged
            found = await gh.find_pr(f"snippets/issue-{number}", state="closed")
        pull = await gh.get_pr(found["number"]) if found else None
        comments = await gh.issue_comments(number) + (await gh.issue_comments(pull["number"]) if pull else [])
        said = [
            comment
            for comment in comments
            if (comment.get("user") or {}).get("login") == bot and "<!-- mia" not in (comment.get("body") or "")
        ]
        last = max(said, key=lambda comment: comment.get("created_at") or "", default=None)
        unchanged = any(NO_COMMITS_RE.match(comment.get("body") or "") for comment in said)
        return {
            "issue": number,
            "state": issue.get("state"),
            "working": "snippets:working" in labels,
            "stopped": "snippets:needs-human" in labels,
            "pr": pull["number"] if pull else None,
            "mergeable": pull.get("mergeable") if pull else None,
            "merged": bool(pull and pull.get("merged")),
            "last_word": neutralize(" ".join((last.get("body") or "").split()))[:LAST_WORD_CHARS] if last else "",
            "answered": unchanged and NO_COMMITS in ((last or {}).get("body") or ""),  # as `autodev_said` reads it
        }

    async def _request_datasets(self, subject: dict) -> list[dict]:
        """The dataset subjects a request names in its text (none for a request that selects them)."""
        from .spec import SpecError, load_prep_text

        try:
            records = load_prep_text((subject.get("data") or {}).get("spec") or "").records
        except SpecError:
            return []
        found = [await self._ask(self.registry.subject, "dataset", record) for record in records]
        return [view for view in found if view is not None]

    # --- opening cases -----------------------------------------------------------------------------------------

    async def _open(self, kind: str, number: int | None, key: str, rule: str, data: dict) -> dict:
        case = await self._ask(self.registry.open_case, kind=kind, number=number, key=key, rule=rule, data=data)
        self.cases.append(case)
        self.report["opened"].append(f"{key}: {rule}: {plan_words(data['plan'])}")
        return case

    async def _sighted(self, item: dict, found: dict) -> None:
        """A stuck subject: a case, unless a person acted on it lately or one is open already. A subject that is
        stuck again while its case waits for its remedy's outcome was not helped."""
        subject = item["subject"]
        kind, number = subject["kind"], subject["number"]
        if active := [case for case in self._cases_of(kind, number) if case["state"] in ACTIVE]:
            if active[0]["state"] == "waiting":
                await self._not_helped(active[0], found["seen"])
            return
        acted = last_person(item["actions"])
        # an approval of the hosts it stopped on is the reason to go on, whoever acted on it last
        if (
            found["rule"] != APPROVED_SINCE
            and acted is not None
            and self.now - acted < self.rules.hands_off_hours * 3600
        ):
            return
        data = {
            "seen": found["seen"],
            "what": found["what"],
            "revision": subject["revision"],
            "round": item.get("round"),
            "run_id": (item.get("run") or {}).get("run_id"),
            "plan": plan_for(found, item),
            "steps": [],
        }
        if (item.get("party") or {}).get("issue"):  # the snippets issue and pull request a remedy may name
            data["party"] = {"issue": item["party"]["issue"], "pr": item["party"].get("pr")}
        if commit := (item.get("worker") or {}).get("commit"):
            data["commit"] = commit  # the code the subject's worker ran when the agent looked (`_given_up`)
        if found["rule"] == "record gap":
            data["record"] = await self._record_digest(subject["key"])
        if "hosts" in found:  # the hosts it stopped on, and the round that stopped on them (`_hosts_approved`)
            data |= {"round": found["round"], "hosts": found["hosts"]}
        await self._open(kind, number, subject["key"], found["rule"] or "diagnosis", data)

    async def _record_digest(self, record: str) -> str | None:
        """A digest of the dataset's record as the newest synced catalog has it; None when no catalog holds it."""
        try:
            found = await self._ask(self.registry.request, "GET", f"/catalog/datasets/{quote(record, safe='')}")
        except RegistryError:
            return None
        return hashlib.sha256(json.dumps(found.get("record"), sort_keys=True).encode()).hexdigest()

    async def _record_changed(self, case: dict, views: dict) -> None:
        """A dataset that waits for its record to be corrected (`record gap`) and whose record has changed since:
        its case is closed and a new one runs it again."""
        view = views.get((case["kind"], case["number"]))
        before, now = case["data"].get("record"), await self._record_digest(case["key"])
        if view is None or view["revision"] != case["data"].get("revision") or now in (None, before):
            return
        await self._save(case, "resolved", "its record changed")
        seen = f"{case['data']['seen']}. Its catalog record has changed since"
        data = {"seen": seen, "what": "stopped", "revision": view["revision"], "plan": [{"do": "go"}], "steps": []}
        await self._open(case["kind"], case["number"], case["key"], "input changed", data)

    async def _hosts_approved(self, case: dict, views: dict) -> None:
        """A dataset that waited for a person to approve hosts (`host not approved`) whose hosts are approved by
        now: each its round stopped on (the case's `hosts`) approved for it, else none of those its jobs were
        refused waiting. Its case is closed and a new one resumes it, unless a case of this pass does already."""
        view, hosts = views.get((case["kind"], case["number"])), case["data"].get("hosts")
        if view is None or view["revision"] != case["data"].get("revision"):
            return
        if hosts is not None and not all_approved(hosts, view):
            return
        if hosts is None and (view.get("hosts") or not view.get("hosts_approved")):
            return
        await self._save(case, "resolved", "its hosts were approved")
        if any(other["state"] in ACTIVE for other in self._cases_of(case["kind"], case["number"])):
            return
        seen = f"{case['data']['seen']}. Every host its jobs were refused is approved by now"
        data = {"seen": seen, "what": "stopped", "revision": view["revision"], "plan": [{"do": "resume"}], "steps": []}
        if hosts is not None:
            data |= {"round": case["data"].get("round"), "hosts": hosts}
        await self._open(case["kind"], case["number"], case["key"], APPROVED_SINCE, data)

    async def _failed_stages(self, views: list[dict], skipped: set[str]) -> None:
        """Stage jobs that failed on a dataset in a buffer round that went on without it (spec stage-failure-repair
        §5.1): each `failed` row of the board of a newest version at `staged` or `serving` is one `_try`."""
        if "dataset" in skipped or "buffer" in skipped:
            return  # what is wrong with the installation comes first
        datasets = {view["key"]: view for view in views if view["kind"] == "dataset"}
        for version in await self._ask(self.registry.buffers):
            spec = VERSION_RE.fullmatch(version["id"])
            latest = version["latest_event"] or {}
            if spec is None or version["superseded_by"] is not None or latest.get("kind") not in STAGE_READ:
                continue
            for row in await self._ask(self.registry.buffer_datasets, version["id"]):
                if row["status"] == "failed" and row["job"]:
                    where = f"{version['id']}/{row['record']}"
                    await self._try(where, self._failed_row(version, int(spec.group(1)), row, datasets))

    async def _failed_row(self, version: dict, spec: int, row: dict, datasets: dict[str, dict]) -> None:
        """One failed row: what `stage_sighting` reads about it, and a case about its dataset when it sights one.
        A row whose job left no record, whose dataset has no subject or that the round's files hold nothing about
        is passed over, and so, before anything is read, is a row too old to be sighted or whose job a case holds."""
        record, subject = row["record"], datasets.get(row["record"])
        if subject is None or self.now - row["updated_at"] >= CASE_DAYS * 86400:
            return
        earlier = self._cases_of("dataset", subject["number"])
        if any(case["data"].get("job") == row["job"] for case in earlier):
            return
        under = self.cfg.paths.subject_address(spec, version["id"])
        records = await asyncio.to_thread(round_records, self.cfg.paths, under)
        job = records.get(row["job"])
        if job is None:
            return
        held = await asyncio.to_thread(self.activities.failed_stage, version["id"], record, job["key"])
        if held is None:
            return
        timeline = await self._ask(self.registry.timeline, "dataset", subject["number"])
        item = {
            "version": version,
            "row": row,
            "job": job,
            "held": held,
            "dataset": await self._ask(self.registry.dataset, record),
            "subject": subject,
            "actions": timeline["actions"],
            "earlier": earlier,
        }
        found = stage_sighting(item, self.rules, self.now)
        if found is None:
            return
        data = {
            "seen": found["seen"],
            "what": STAGE_FAILED,
            "revision": subject["revision"],
            "buffer": version["id"],
            "job": row["job"],
            "artifact": held["artifact"],
            "report": held["report"] is not None,
            "plan": [{"do": "diagnose"}],
            "steps": [],
        }
        case = await self._open("dataset", subject["number"], record, STAGE_FAILED, data)
        if held["report"] is not None:
            await asyncio.to_thread(write_atomic, case_dir(self.cfg, case["id"]) / "stage.json", held["report"])

    async def _unrunnable(self) -> None:
        """Open runs of a `Mia…` workflow type no worker registers: each logs an error on every task and never
        ends."""
        for run in await self._ask(self.registry.runs):
            key = f"{run['namespace']}/{run['id']}"
            if run["type"] in WORKFLOW_TYPES or not run["type"].startswith("Mia"):
                continue  # ours by name alone: a namespace may hold Temporal's own runs and other people's
            self.present.add(("run", key))
            if self._cases_of("run", None, key):
                continue
            step = {"do": "terminate", "namespace": run["namespace"], "workflow_id": run["id"], "run_id": run["run_id"]}
            seen = f"an open run of the workflow type `{run['type']}`, which no worker registers"
            await self._open("run", None, key, "unrunnable run", {"seen": seen, "plan": [step], "steps": []})
        self.ran.add("run")

    async def _left_jobs(self, view: dict) -> None:
        """Jobs still alive after their round ended (a round ended from outside kills none). Only where no job
        of the round can be wanted any more: a dataset that stopped, was cancelled or is prepared, a buffer spec
        that was cancelled or retired. A round at a person's turn and a serving buffer still run jobs."""
        ended = self.now - (view.get("updated") or self.now)
        over = {
            "dataset": standing(view) == "stopped" or view["stage"] in ("cancelled", "done"),
            "buffer": view["stage"] in ("cancelled", "retired"),
        }
        if not over.get(view["kind"]) or not ROUND_ENDED_S <= ended <= RECENT_S:
            return
        if any(case["state"] in ACTIVE for case in self._cases_of(view["kind"], view["number"])):
            return  # the subject's own case ends its round's jobs
        timeline = await self._ask(self.registry.timeline, view["kind"], view["number"])
        round_id = next((entry["round"] for entry in reversed(timeline["entries"]) if entry.get("round")), None)
        for job in await self._jobs(view["number"], round_id):
            if job["live"]:
                self.present.add(("job", job["address"]))
            if job["live"] and not self._cases_of("job", None, job["address"]):
                seen = f"job {job['job_id']} of `{view['key']}` is {job['state']} though its round ended"
                plan = [{"do": "kill_job", "job_id": job["job_id"], "address": job["address"]}]
                await self._open(
                    "job", None, job["address"], "left-over job", {"seen": seen, "plan": plan, "steps": []}
                )

    async def _left_snippets(self, views: dict) -> None:
        """Snippets issues and pull requests of ours that nobody follows any more (spec §4.5, leftovers): an open
        issue whose dataset is prepared another way, is shelved, opened a newer issue or has rested for
        `leftover_days`, while autodev is not at work on it; and an open pull request whose issue is closed."""
        gh, bot = self.activities.gh_snippets, self.activities.bot
        ours: list[tuple[int, int, dict]] = []  # (dataset number, issue number, issue)
        for issue in await gh.list_issues(state="open"):
            marker = OURS_RE.match(issue.get("body") or "")
            if marker and (issue.get("user") or {}).get("login") == bot:
                ours.append((int(marker.group(1)), issue["number"], issue))
        newest = {dataset: max(number for other, number, _ in ours if other == dataset) for dataset, _, _ in ours}
        for dataset, number, issue in ours:
            labels = {label["name"] for label in issue.get("labels", [])}
            view = views.get(("dataset", dataset))
            why = leftover_reason(view, labels, number != newest[dataset], self.rules.leftover_days, self.now)
            if why is None:
                continue
            self.present.add(("snippets", f"issue-{number}"))
            if not self._cases_of("snippets", None, f"issue-{number}"):
                pull = await gh.find_pr(f"snippets/issue-{number}")
                step = {"do": "close", "issue": number, "pr": pull["number"] if pull else None, "why": why}
                seen = f"snippets issue #{number} of `{view['key'] if view else dataset}` is open, and {why}"
                await self._open(
                    "snippets",
                    None,
                    f"issue-{number}",
                    "left-over snippet work",
                    {"seen": seen, "plan": [step], "steps": []},
                )
        for pull in await gh.list_prs(state="open"):
            branch = BRANCH_RE.fullmatch((pull.get("head") or {}).get("ref") or "")
            if not branch or (pull.get("user") or {}).get("login") != bot:
                continue
            issue = await gh.get_issue(int(branch.group(1)))
            if issue.get("state") != "closed" or not OURS_RE.match(issue.get("body") or ""):
                continue
            key = f"pull-{pull['number']}"
            self.present.add(("snippets", key))
            if not self._cases_of("snippets", None, key):
                step = {"do": "close", "issue": None, "pr": pull["number"], "why": "its snippets issue is closed"}
                seen = f"snippet pull request #{pull['number']} is open though its issue #{issue['number']} is closed"
                await self._open(
                    "snippets", None, key, "pull request of a closed issue", {"seen": seen, "plan": [step], "steps": []}
                )
        self.ran.add("snippets")

    async def _gone(self, case: dict) -> None:
        """A left-over thing the agent gave up on is resolved once it is gone: a job when the cluster no longer
        runs it, a run or snippet work when a pass that looked for its kind to the end did not see it."""
        data = case["data"]
        if case["kind"] == "job":
            job = next(
                (step["job_id"] for step in [*data.get("plan", []), *data.get("steps", [])] if "job_id" in step), None
            )
            if job is None or self.activities.jobs is None:
                return
            statuses = await asyncio.to_thread(self.activities.jobs.client.status, [job])
            gone = not statuses or statuses[0].terminal
        else:
            gone = case["kind"] in self.ran and (case["kind"], case["key"]) not in self.present
        if gone:
            await self._save(case, "resolved", "it is gone")

    # --- carrying cases on -------------------------------------------------------------------------------------

    async def _save(self, case: dict, state: str, note: str = "") -> None:
        if note:
            case["data"]["note"] = note
        if state == "gave-up" and case["kind"] in ALL_KINDS:
            data, view = case["data"], await self._ask(self.registry.subject, case["kind"], case["key"])
            went = data.get("went")
            unanswered = view is not None and went is not None and view["revision"] == went["revision"]
            if unanswered and self.now - went["at"] <= STEP_WAIT_S:
                # the subject has not answered the agent's last action yet (a cancel's stage write is still to
                # come): the case stays in work and ends once it has, at the revision the answer leaves
                data["giving_up"], state = True, "working"
            elif view is not None:
                # where the subject stands after the agent's last write: the result holds until it moves
                data.pop("giving_up", None)
                data["ended_revision"] = view["revision"]
        saved = await self._ask(self.registry.update_case, case["id"], state=state, data=case["data"])
        if state != case["state"]:
            self.report["did"].append(f"{case['key']}: {state}" + (f": {note}" if note else ""))
        case.update(saved)

    async def _advance(self, case: dict, views: dict, skipped: set[str]) -> None:
        """Carry one case as far as it goes in this pass."""
        data, acting = case["data"], self.rules.mode == "act"
        if case["kind"] not in ALL_KINDS:  # a run, a job, an issue or a pull request that was left behind
            if (case["kind"], case["key"]) not in self.present and not _acted(data):
                return await self._save(case, "resolved", "it is gone")
            if acting:
                await self._work(case, None)
            return
        view = views.get((case["kind"], case["number"]))
        if view is None:
            return await self._save(case, "dropped", "the subject is gone")
        if case["kind"] in skipped:
            return  # what is wrong with the installation comes first: nothing is concluded about its subjects
        if case["state"] == "waiting":
            return await self._outcome(case, view)
        moved = view["revision"] != data.get("revision")
        if case["rule"] != STAGE_FAILED:  # a failed stage's case rests on a dataset at `done`, where it belongs
            moved = moved or standing(view) not in ("working", "stopped")
        if moved and not _acted(data):  # once the case acted, the changes are its own
            return await self._save(case, "resolved", "it moved on by itself")
        if not acting:
            return
        timeline = await self._ask(self.registry.timeline, case["kind"], case["number"])
        acted = last_person(timeline["actions"])
        if acted is not None and acted > case["opened"]:
            return await self._save(case, "dropped", "somebody acted on it")
        if data.get("giving_up"):  # it gave up while its own last action was unanswered: ended once that is settled
            return await self._save(case, "gave-up")
        if not _acted(data) and timeline["subject"]["revision"] != data.get("revision"):  # since the pass began
            return await self._save(case, "resolved", "it moved on by itself")
        if case["state"] == "open" and data.get("what") == "quiet" and self.working < self.rules.max_parallel:
            # a round that was quiet when its case was opened is looked at again before the case takes a place
            if sighting(await self._evidence(timeline, skipped), self.rules, self.now) is None:
                return await self._save(case, "resolved", "it is at work")
        await self._work(case, timeline)

    async def _work(self, case: dict, timeline: dict | None) -> None:
        """Do the case's remaining steps in order until one has to wait, one fails, or none is left."""
        data = case["data"]
        # a place for cases in work: taken here if not held, given back at the end. A case whose next step waits
        # for a clock or the catalog, or only ends it, holds none (`PLACELESS`), and takes one when what follows
        # that step is the agent's own to do.
        held = case["state"] == "working" and not _placeless(data["plan"])
        if case["state"] == "open" and not _placeless(data["plan"]):
            if self.working >= self.rules.max_parallel:
                return
            self.working += 1
            held = True
        state, told, note = "working", False, ""  # told: an entry says already what a person must do
        stage_case = case["rule"] == STAGE_FAILED  # its endings that ran nothing are `dropped`: it stays prepared
        while data["plan"]:
            step, failure = data["plan"][0], None
            try:
                if step["do"] in STARTS_WORK and (tried := self._remedies(case)) >= self.rules.max_remedies:
                    raise Refused(f"the repair agent has started work on this subject {tried} times in seven days")
                # a failed stage's case says what it is about before its diagnosis
                first = stage_case and not data["steps"] and "diagnosis_job" not in data
                if first or (not _acted(data) and step["do"] not in QUIET_STEPS and "diagnosis" not in data):
                    await self._say(case, f"{data['seen']}. Doing: {plan_words(data['plan'])}.", "start")
                result = await self._do(case, step, timeline)
            except Refused as refused:
                data["steps"].append({**step, "at": self.now, "result": f"refused: {refused}"})
                if stage_case:
                    state, note = "dropped", str(refused)
                    await self._say(case, f"Nothing was run: {note}.", "nothing run")
                elif step["do"] in OUTSIDE_STEPS:  # the catalog's answer, or its silence, is what a person reads
                    data["needs"], state = str(refused), "gave-up"
                    data.pop("awaits", None)
                else:
                    data["needs"] = f"{plan_words([step])} was refused: {refused}"
                    state = "gave-up"
                break
            except Exception as error:  # tried again next pass, like a step that is not possible yet
                failure, result = error, None
            if result is None:  # not possible yet, or it failed
                waiting = data.setdefault("waiting", {"step": len(data["steps"]), "since": self.now})
                if waiting["step"] != len(data["steps"]):
                    data["waiting"] = {"step": len(data["steps"]), "since": self.now}
                elif self.now - waiting["since"] > STEP_WAIT_S and (failure or not _patient(case, step)):
                    hours = STEP_WAIT_S // 3600
                    why = f"kept failing for {hours} h: {failure}" if failure else f"was not possible for {hours} h"
                    if failure:
                        log.warning(
                            "repair: case %s gives up, %s %s", case["id"], plan_words([step]), why, exc_info=failure
                        )
                    if stage_case:
                        state, note = "dropped", f"{plan_words([step])} {why}"
                        await self._say(case, f"Nothing was run: {note}.", "nothing run")
                    else:
                        data["needs"] = f"{plan_words([step])} {why}"
                        state = "gave-up"
                if failure and state == "working":
                    await self._save(case, state)  # what the case did so far is kept
                    raise failure
                break
            if step["do"] in OUTSIDE_STEPS:  # the catalog has answered: nothing is asked of it any more
                data.pop("awaits", None)
                data.pop("needs", None)
            if not held and not _placeless(data["plan"][1:]):
                if self.working >= self.rules.max_parallel:
                    break  # the step stays the case's next: it waits here for a place, to the next pass
                self.working += 1
                held = True
            data["steps"].append({**step, "at": self.now, "result": result})
            data["plan"].pop(0)
            data.pop("waiting", None)
            if step["do"] == "needs":
                data["needs"], state, told = step["text"], "gave-up", bool(step.get("told"))
                break
            if step["do"] == "leave":
                state, note = step["state"], step["text"]
                break
            if step["do"] in ACTIONS and timeline is not None:  # the next step decides on the subject as it is now
                timeline = await self._ask(self.registry.timeline, case["kind"], case["number"])
        else:
            state = "waiting" if any(step["do"] in (*STARTS_WORK, "recheck") for step in data["steps"]) else "resolved"
            changed = [step["do"] for step in data["steps"] if step["do"] in (*ACTIONS, *STARTS_WORK)]
            if case["kind"] in ALL_KINDS and changed and changed[-1] in ("cancel", "stop"):
                # the agent ended the round and runs nothing after it: nobody decided that, so a person has to
                asked = (data.get("diagnosis") or {}).get("needs")
                data["needs"] = asked or "the round was ended and nothing runs it again: restart it once it can pass"
                state = "gave-up"
            if data["steps"] and data["steps"][-1]["do"] == "wait":
                data["revision"] = None  # the wait is over: the subject is looked at again as it stands
        if state == "gave-up" and not told:
            await self._say(case, f"could not repair this: {data['needs']}", "needs")
        await self._save(case, state, note)
        if held and (state != "working" or _placeless(data["plan"])):
            self.working -= 1

    async def _outcome(self, case: dict, view: dict) -> None:
        """A case whose remedy is done: resolved when the subject came to rest somewhere good, not helped when
        it stopped again. A subject that has not moved since the remedy's last action has not answered it yet:
        that is "not helped" only after the time a step may take, and a failed stage's case then ran nothing."""
        went = case["data"].get("went")
        if went and view["revision"] == went["revision"]:
            if self.now - went["at"] > STEP_WAIT_S and case["rule"] == STAGE_FAILED:  # the dataset stays prepared
                note = f"nothing changed in {STEP_WAIT_S // 3600} h after the `go`"
                await self._say(case, f"Nothing was run: {note}.", "nothing run")
                await self._save(case, "dropped", note)
            elif self.now - went["at"] > STEP_WAIT_S:
                await self._not_helped(case, f"nothing changed in {STEP_WAIT_S // 3600} h")
            return
        if standing(view) == "stopped" and case["kind"] == "prep":
            # the request ran and came to rest: what it still waits for is its datasets' to repair
            return await self._save(case, "resolved", f"now at `{view['stage']}`: it waits for its datasets")
        if standing(view) == "stopped":
            return await self._not_helped(case, f"stopped again at `{view['stage']}`")
        if standing(view) != "working":
            await self._save(case, "resolved", f"now at `{view['stage']}`")

    async def _not_helped(self, case: dict, seen: str) -> None:
        """The remedy did not help: one diagnosis, with what was tried; after that a person."""
        data = case["data"]
        if data.get("diagnosed") or self.rules.mode != "act":
            data["needs"] = f"the remedy did not help: {seen}"
            await self._say(case, f"could not repair this: {data['needs']}", "needs")
            return await self._save(case, "gave-up")
        data["diagnosed"], data["plan"] = True, [{"do": "diagnose"}]
        data["seen"] = f"{data['seen']}. After the remedy: {seen}"
        data["round"] = data["run_id"] = None  # those were the round the remedy ended: the diagnosis reads today's
        await self._save(case, "working", "the remedy did not help")

    async def _say(self, case: dict, text: str, mark: str) -> None:
        """One timeline entry on the case's subject (none for a run or a job)."""
        if case["kind"] not in ALL_KINDS:
            return
        marker = f"<!-- mia: repair {case['id']} {mark} -->"
        body = f"**Repair agent:** {neutralize(text)}\n\n{marker}"
        await self._ask(self.registry.append_entry, case["kind"], case["number"], body=body, marker=marker)

    # --- steps -------------------------------------------------------------------------------------------------

    async def _do(self, case: dict, step: dict, timeline: dict | None) -> str | None:
        """Carry one step out: what was done, or None when it is not possible yet. Refused: it never will be."""
        do = step["do"]
        first = do == "diagnose" and "diagnosis_job" not in case["data"]
        if case["rule"] == STAGE_FAILED and (do in ("go", "retry") or first):
            if not await self._row_stands(case):
                raise Refused("the round it failed in is over")
        if do == "retry":
            return await self._retry(case)
        if do in ACTIONS:
            assert timeline is not None
            return await self._act(case, step, timeline)
        if do in ("kill_jobs", "kill_job"):
            if self.activities.jobs is None:
                raise Refused("this worker has no job runner")
            return await self._kill(case, step, self.activities.jobs.client)
        if do == "terminate":
            reason = f"no worker runs this workflow type (repair case {case['id']})"
            ended = await self._ask(
                self.registry.terminate_run, step["namespace"], step["workflow_id"], step["run_id"], reason
            )
            return "terminated" if ended else "it was over already"
        if do == "wait":
            step.setdefault("until", self.now + step.get("hours", 1.0) * 3600)
            return "waited" if self.now >= step["until"] else None
        if do in ("snippets_go", "revise", "close", "await_autodev"):
            return await self._github(case, step)
        if do in OUTSIDE_STEPS:
            return await self._catalog(case, step)
        if do == "needs":
            return "left to a person"
        if do == "diagnose":
            assert timeline is not None  # only a subject's case is diagnosed
            return await self._diagnose(case, timeline)
        if do == "report_defect":
            return await self._report_defect(case, step)
        if do == "leave":
            case["data"]["left"] = {"state": step["state"], "text": step["text"]}
            return "left as it is"
        raise Refused(f"`{do}` is not a step the repair agent knows")

    async def _kill(self, case: dict, step: dict, cluster: Any) -> str | None:
        """End the jobs of the case's round (`kill_jobs`) or one job (`kill_job`): done only once the cluster
        says none is alive, so the kill is sent now and confirmed by a later pass."""
        if step["do"] == "kill_jobs":
            live = [job for job in await self._jobs(case["number"], case["data"].get("round")) if job["live"]]
            for job in live:
                await asyncio.to_thread(cluster.kill, [job["job_id"]])
            return None if live else "no job of the round is alive"
        statuses = await asyncio.to_thread(cluster.status, [step["job_id"]])
        if not statuses or statuses[0].terminal:
            return "the job is gone"
        await asyncio.to_thread(cluster.kill, [step["job_id"]])
        return None

    async def _act(self, case: dict, step: dict, timeline: dict) -> str | None:
        """Send one action to buffer-api as `repair`: only one the subject accepts as it stands, with the
        revision just read (buffer-api refuses it if the subject moved meanwhile), a key that makes a second
        send the same action, and for a stop the run it is about."""
        subject, do, data = timeline["subject"], step["do"], case["data"]
        if do == "go" and case["kind"] == "prep":
            do = "resume"  # a request's go starts every dataset it names over: the repair agent only ever resumes one
        if do not in subject["actions"]:
            return None
        if do == "resume" and case["kind"] == "prep" and not await self._request_may_go(subject):
            return None
        actor = REPAIR_ADVISED if do == "go" and step.get("note") else REPAIR  # advice makes the round match first
        fields: dict[str, Any] = {"key": f"repair/{case['id']}/{len(data['steps'])}", "actor": actor}
        fields["revision"] = subject["revision"]
        if do == "stop" and data.get("run_id"):
            fields["run"] = data["run_id"]
        if do in RUNS:
            ran = [
                action for action in timeline["actions"] if action["action"] in RUNS and action["payload"].get("root")
            ]
            if ran:
                fields["root"] = ran[-1]["payload"]["root"]  # charged to whoever the last round was charged to
            if do == "go" and step.get("note"):
                fields["note"] = step["note"]
        path = ACTION_PATHS[case["kind"]].format(key=case["key"], number=case["number"])
        try:
            action = await self._ask(self.registry.send_action, path, do, **fields)
        except RegistryError as error:
            if error.status in (409, 422):
                raise Refused(error.message) from None
            raise
        data["went"] = {"revision": subject["revision"], "at": self.now}  # the outcome is judged once it moved
        return f"action {action['id']}"

    async def _retry(self, case: dict) -> str:
        """Ask the buffer of a failed stage's case to stage the dataset again: a `retry` as `repair`, with the
        buffer's revision as just read, that names the record and the job the case is about. buffer-api refuses
        it once the row is another job's, so a diagnosis never sends back a failure the dataset has left
        behind."""
        data = case["data"]
        spec = VERSION_RE.fullmatch(data["buffer"])
        assert spec is not None  # a case is opened about a version's row
        buffer = (await self._ask(self.registry.timeline, "buffer", int(spec.group(1))))["subject"]
        fields = {"key": f"repair/{case['id']}/{len(data['steps'])}", "actor": REPAIR, "revision": buffer["revision"]}
        path = ACTION_PATHS["buffer"].format(key=buffer["key"])
        try:
            action = await self._ask(
                self.registry.send_action, path, "retry", record=case["key"], job=data["job"], **fields
            )
        except RegistryError as error:
            if error.status in (409, 422):
                raise Refused(error.message) from None
            raise
        return f"action {action['id']}"

    async def _diagnose(self, case: dict, timeline: dict) -> str | None:
        """The diagnosis of one case (spec §4.6), over two or more passes: reserve its cost against the day's
        budget, write the evidence and submit the job; once the job is over, read its answer, keep the steps
        that are on the menu and put them in the plan. None while the budget is spent or the job runs."""
        data, jobs = case["data"], self.activities.jobs
        if jobs is None:
            raise Refused("this worker has no job runner")
        job = data.get("diagnosis_job")
        if job is None:
            week = self.now - 7 * 86400
            earlier = [other for other in self._cases_of(case["kind"], case["number"]) if other["updated"] >= week]
            if sum("diagnosis" in other["data"] for other in earlier) >= self.rules.max_remedies:
                raise Refused(f"it was diagnosed {self.rules.max_remedies} times in seven days")
            stage_evidence = await self._stage_evidence(case) if case["rule"] == STAGE_FAILED else None
            attempt = len(data["steps"])
            root = f"repair-{datetime.fromtimestamp(self.now, UTC).date().isoformat()}"
            reservation = f"case-{case['id']}-{attempt}"
            usd = self.cfg.autonomy.booked(self.cfg.judge.max_budget_usd)  # what its cap costs here
            caps = {"max_usd": self.rules.max_usd_per_day}
            held = await self._ask(self.registry.reserve, root, reservation, "diagnose", usd, caps)
            if not held.get("ok"):
                return None  # the day's budget is spent: the case waits
            workspace = workspace_of(self.cfg, case["id"], attempt)
            item = await self._evidence(timeline, set())
            # what the diagnosis asks for is about the round and the run it was shown
            data["round"], data["run_id"] = item["round"], (item.get("run") or {}).get("run_id")
            under = self.cfg.paths.subject_address(case["number"], item["round"] or "")
            records = await asyncio.to_thread(round_records, self.cfg.paths, under) if item["round"] else {}
            question = QUESTION if stage_evidence is None else STAGE_QUESTION
            findings = self.report["findings"]
            await asyncio.to_thread(write_evidence, workspace, case, item, findings, records, question=question)
            if stage_evidence is not None:
                await asyncio.to_thread(write_stage_evidence, workspace, stage_evidence)
            job_id = await jobs.submit(f"repair-case-{case['id']}-{attempt}", diagnose_job(self.cfg, workspace))
            data["diagnosis_job"] = {
                "id": job_id,
                "workspace": str(workspace),
                "root": root,
                "reservation": reservation,
            }
            return None
        statuses = await asyncio.to_thread(jobs.client.status, [job["id"]])
        if statuses and not statuses[0].terminal:
            return None
        await jobs.wait(job["id"], job["workspace"], lambda state: None)  # it is over: this writes its record
        answer, cost, _ = read_claude_json(Path(job["workspace"]))
        paid = self.cfg.autonomy.booked(cost)
        await self._ask(self.registry.settle, job["root"], job["reservation"], usd=paid)
        del data["diagnosis_job"]
        outcome = parse_outcome(answer)
        if outcome is None:
            raise Refused("the diagnosis left no answer that can be read")
        stage_case = case["rule"] == STAGE_FAILED
        kept = reduce_stage_outcome(outcome) if stage_case else reduce_outcome(outcome, case["kind"], data.get("party"))
        plan = kept.pop("plan")
        record = self.cfg.paths.address(job["workspace"])
        data["diagnosis"], data["diagnosed"] = {**kept, "job": record}, True
        text = kept["needs"] or "the diagnosis proposes no remedy"
        said = f"Diagnosis ({kept['cause']}): {kept['diagnosis']}"
        needs: list[dict] = []
        if stage_case:  # a go with its note, the stage run again, or the dataset left as it is
            leave = {"do": "leave", "state": "resolved", "text": kept["diagnosis"]}  # the diagnosis is its note
            if plan:
                said += " Doing: run it again from the beginning."
            elif kept["cause"] in ("passing", "service"):  # the same job may pass now: its buffer stages it again
                plan, said = [{"do": "retry"}, leave], said + " Doing: stage it again in its buffer."
            elif kept["cause"] == "definition":
                plan, said = [leave], said + " Nothing is run."
            else:
                plan, said = [{"do": "leave", "state": "dropped", "text": text}], f"{said} What it would take: {text}"
        elif not plan:  # no remedy: a person's turn, which the diagnosis's own entry says (`told`)
            needs = [{"do": "needs", "text": text, "told": True}]
        if kept["defect"]:
            plan.insert(0, {"do": "report_defect", **kept["defect"]})
        if plan and not stage_case:
            said += f" Doing: {plan_words(plan)}."
        if needs:
            said += f" What it takes: {text}"
        data["plan"][1:] = plan + needs  # after this step: what the diagnosis asks for replaces whatever was left
        link = f" [Its job]({job_link(self.cfg.service.page_url, record)})." if record else ""
        await self._say(case, said + link, f"diagnosis {len(data['steps'])}")
        return f"{kept['cause']}: {kept['diagnosis'][:300]}"

    async def _row_stands(self, case: dict) -> bool:
        """Whether a failed stage's board row stands as the case saw it (spec stage-failure-repair §5.2): its version
        is the newest of its buffer, at `staged` or `serving`, and the row is `failed` and names the case's job."""
        data = case["data"]
        versions = await self._ask(self.registry.buffers, record=case["key"])
        version = next((version for version in versions if version["id"] == data["buffer"]), None)
        return (
            version is not None
            and version["superseded_by"] is None
            and (version["latest_event"] or {}).get("kind") in STAGE_READ
            and version["board"]["status"] == "failed"
            and version["board"]["job"] == data["job"]
        )

    async def _stage_evidence(self, case: dict) -> dict:
        """What `write_stage_evidence` writes for a failed stage's case: the job's record, the report kept when the
        case opened (else the one the round holds), the binding and plan row the round holds, the dataset's row and
        the record's other boards. Refused when the worker no longer holds the round's files."""
        data, record = case["data"], case["key"]
        records = await asyncio.to_thread(round_records, self.cfg.paths, data["job"].rsplit("/", 1)[0])
        job = records.get(data["job"])
        held = job and await asyncio.to_thread(self.activities.failed_stage, data["buffer"], record, job["key"])
        if not held:
            raise Refused("the worker no longer holds the files of the round it failed in")
        kept = case_dir(self.cfg, case["id"]) / "stage.json"
        report = await asyncio.to_thread(kept.read_text) if kept.is_file() else held["report"]
        boards = await self._ask(self.registry.buffers, record=record)
        return {
            "job": job,
            "report": report,
            "binding": held["binding"],
            "row": held["row"],
            "dataset": await self._ask(self.registry.dataset, record),
            "boards": [version for version in boards if version["id"] != data["buffer"]],
        }

    async def _report_defect(self, case: dict, step: dict) -> str:
        """File a defect the diagnosis found in this installation's own code: an issue in `repair.defects_repo`,
        one per defect (found again by its marker, where this case is added as a comment). With no repository
        configured the defect stays on its case."""
        repo = self.rules.defects_repo
        if not repo:
            return "kept on the case: no `repair.defects_repo` is set"
        gh = copy.copy(self.activities.gh_issues)  # ponytail: the issue repo's client pointed at another repo
        gh.repo = repo
        marker = f"<!-- mia: defect {hashlib.sha256(step['title'].lower().encode()).hexdigest()[:12]} -->"
        about = f"Repair case {case['id']} (`{case['key']}`): {case['data'].get('seen', '')}"
        for issue in await gh.list_issues(state="open", creator=self.activities.bot):
            if marker in (issue.get("body") or ""):
                await gh.comment(issue["number"], f"Seen again. {neutralize(about)}")
                return f"added to issue #{issue['number']}"
        body = f"{step['evidence']}\n\n{neutralize(about)}\n\n{marker}"
        created = await gh.create_issue(f"repair agent: {step['title']}", body, [])
        return f"filed as issue #{created['number']}"

    async def _request_may_go(self, subject: dict) -> bool:
        """Whether a `resume` of the request would run no dataset round (spec §4.7): every dataset it names is
        in a round, at a person's turn, prepared or shelved. What a request sends its datasets goes as
        `prep:<number>`, past each dataset's own limits, so until then the request waits on its datasets'
        cases. Refused when one of those needs a person. The repair agent sends a request no `go`: that one starts
        every dataset it names over."""
        from .spec import SpecError, load_prep_text

        try:
            spec = load_prep_text((subject.get("data") or {}).get("spec") or "")
        except SpecError:
            raise Refused("its text cannot be read, so what a resume would start is not known") from None
        if spec.select is not None or not spec.records:
            raise Refused("it selects its datasets: a resume would run the rounds of whatever it selects")
        for view in await self._request_datasets(subject):
            if standing(view) in ("working", "waiting", "shelved") or view["stage"] == "done":
                continue
            stuck = [case for case in self._cases_of("dataset", view["number"]) if case["state"] == "gave-up"]
            if stuck:
                raise Refused(f"its dataset `{view['key']}` could not be repaired: {stuck[0]['data'].get('needs', '')}")
            return False
        return True

    async def _github(self, case: dict, step: dict) -> str | None:
        """A step on the snippets repository. A comment carries the step's marker, so a second try posts none."""
        gh, do = self.activities.gh_snippets, step["do"]
        marker = f"<!-- mia: repair {case['id']}/{len(case['data']['steps'])} -->"

        async def say(number: int, text: str) -> None:
            if not any(marker in (comment.get("body") or "") for comment in await gh.issue_comments(number)):
                await gh.comment(number, f"{text}\n\n{marker}")

        if do == "await_autodev":  # a command to autodev is read at its next poll: until then the label stays
            issue = await gh.get_issue(step["issue"])
            if "snippets:needs-human" not in {label["name"] for label in issue.get("labels", [])}:
                return "autodev has taken it"
            since = step.setdefault("since", self.now)
            # a round that began and stopped again between two passes has the label back: its comments say it ran
            pull = await gh.find_pr(f"snippets/issue-{step['issue']}")
            comments = await gh.issue_comments(step["issue"]) + (
                await gh.issue_comments(pull["number"]) if pull else []
            )
            if any(
                (comment.get("user") or {}).get("login") == self.activities.bot
                and "<!-- mia" not in (comment.get("body") or "")
                and _epoch(comment.get("created_at")) > since
                for comment in comments
            ):
                return "autodev has taken it, and stopped again"
            if self.now - step["since"] > self.rules.quiet_minutes * 60:
                raise Refused(f"autodev did not take it within {self.rules.quiet_minutes} min")
            return None
        if do == "snippets_go":
            await say(
                step["issue"],
                "The repair agent asks autodev to try this issue again: its last run stopped before a pull request.",
            )
            await gh.add_labels(step["issue"], ["snippets:go"])
            return f"asked on issue #{step['issue']}"
        if do == "revise":
            await say(step["pr"], REVISE_TEXT)
            return f"asked on pull request #{step['pr']}"
        for number in (step.get("pr"), step.get("issue")):  # close: the pull request first, which ends autodev's run
            if number is not None and (await gh.get_issue(number)).get("state") == "open":
                await say(number, f"Closed by the repair agent: {neutralize(step['why'])}.")
                await gh.update_issue(number, state="closed")
        return "closed"

    async def _catalog(self, case: dict, step: dict) -> str | None:
        """A step that waits for the catalog to take the fix of the dataset's record (spec record-fixes §5.5):
        `await_fix` for its pull request to be merged, `await_download` for the copy a round of a downloaded
        dataset reads to hold the fix. While it waits the case says so (`awaits`) and what the catalog has to
        do (`needs`). Refused when the catalog declined, a check failed, or `repair.fix_days` passed in silence.
        A catalog that does not answer a pass is asked again at the next; one that stays away ends the wait."""
        gh, number, data = self.activities.gh_catalog, step["pr"], case["data"]
        try:
            done, needs = await (self._fix_merged if step["do"] == "await_fix" else self._fix_downloaded)(case, step)
        except GitHubError as error:
            if self.now - step.setdefault("failing", self.now) > STEP_WAIT_S:
                hours = STEP_WAIT_S // 3600
                unanswered = f"the catalog could not be asked about pull request #{number} for {hours} h: {error}"
                raise Refused(unanswered) from None
            self.report["errors"].append(f"{case['key']}: {gh.repo}: {error}"[:500])
            return None
        step.pop("failing", None)
        if done is None:
            data["awaits"], data["needs"] = CATALOG, needs
        return done

    async def _fix_merged(self, case: dict, step: dict) -> tuple[str | None, str]:
        """`await_fix`: ("merged", "") once the pull request is merged, else (None, what the catalog has to do)."""
        gh, number, limit = self.activities.gh_catalog, step["pr"], self.rules.fix_days
        pull = await gh.get_pr(number)
        if pull.get("merged"):
            return "merged", ""
        if pull.get("state") != "open":
            people = [
                comment
                for comment in await gh.issue_comments(number)
                if (comment.get("user") or {}).get("type") != "Bot"
                and (comment.get("user") or {}).get("login") != self.activities.bot
            ]
            said = " ".join(str(people[-1].get("body") or "").split())[:LAST_COMMENT_CHARS] if people else ""
            raise Refused(f"the catalog closed pull request #{number} without merging it: {said or 'no comment'}")
        for check in await gh.check_runs(pull["head"]["sha"]):
            if check.get("conclusion") == "failure":
                raise Refused(f"the check `{check.get('name')}` failed on pull request #{number}")
        if self.now - _epoch(pull.get("updated_at")) > limit * 86400:
            raise Refused(f"nobody at the catalog has answered pull request #{number} in {limit:g} days")
        if not step.get("said"):
            await self._say(
                case, f"waits for the catalog to merge [pull request #{number}]({pull['html_url']}).", "await"
            )
            step["said"] = True
        return None, f"the catalog has to merge pull request #{number}: {pull['html_url']}"

    async def _fix_downloaded(self, case: dict, step: dict) -> tuple[str | None, str]:
        """`await_download`: a round of a downloaded dataset reads its record at the commit it was downloaded at,
        so the dataset is run again only once that copy holds the fix: the record's file there is the one the
        merge made, or the one on main now. A record that was never downloaded is read at main."""
        gh, number, record, limit = self.activities.gh_catalog, step["pr"], case["key"], self.rules.fix_days
        entry = (await catalog.downloaded(gh)).get(record)
        if entry is None:
            return "it was never downloaded: a round reads the catalog's main", ""
        path = (await catalog.record_paths(gh)).get(record)
        merge = (await gh.get_pr(number)).get("merge_commit_sha")
        if path and merge:
            held = await gh.get_file(path, str(entry.get("record_commit")))
            if held is not None and held in (await gh.get_file(path, merge), await gh.get_file(path, "main")):
                return "the download holds the fix", ""
        if self.now - step.setdefault("since", self.now) > limit * 86400:
            raise Refused(f"the dataset's download has not caught up with the fix in {limit:g} days")
        return None, f"the catalog's download of the dataset has to catch up with the fix (pull request #{number})"

    def _remedies(self, case: dict) -> int:
        """How many steps that start work the repair agent did on the case's subject in the last seven days."""
        week = self.now - 7 * 86400
        return sum(
            step["do"] in STARTS_WORK and step["at"] >= week
            for other in self._cases_of(case["kind"], case["number"])
            for step in other["data"].get("steps", ())
        )


class Refused(Exception):
    """A step that will never be possible as the case stands; the text says why."""


# steps that change no subject
QUIET_STEPS = ("wait", "needs", "diagnose", "await_autodev", "report_defect", "leave", *OUTSIDE_STEPS)
# steps that take no place among the cases in work: nothing runs for them and the agent asks nothing of anyone
PLACELESS = ("wait", "needs", "leave", *OUTSIDE_STEPS)


def _placeless(plan: list[dict]) -> bool:
    """Whether a case with these steps left takes no place among the cases in work: none is left, or the next
    one waits for a clock or the catalog, or only ends the case."""
    return not plan or plan[0]["do"] in PLACELESS


def _acted(data: dict) -> bool:
    """Whether the case has changed anything yet (a wait or a note to a person changes nothing)."""
    return any(step["do"] not in QUIET_STEPS for step in data.get("steps", ()))


def _patient(case: dict, step: dict) -> bool:
    """Whether the step has a wait of its own, so the common limit on a step that is not possible yet is not
    its limit: a wait, autodev's answer, the catalog's, a diagnosis (its job, the day's budget) and a
    request's go, which waits on its datasets' cases."""
    patient = ("wait", "await_autodev", "diagnose", *OUTSIDE_STEPS)
    return step["do"] in patient or (case["kind"] == "prep" and step["do"] in RUNS)


def _epoch(stamp: str | None) -> float:
    try:
        return datetime.fromisoformat(stamp or "").timestamp()
    except ValueError:
        return 0.0


def _ended(record: dict) -> float:
    """When the job of a record ended, 0 for a record with no end."""
    return _epoch(record.get("finished_at"))


async def run_sweep(activities: Activities, now: float | None = None) -> dict:
    """One pass of the repair agent; its report (also stored for the page)."""
    return await Sweep(activities, now).run()
