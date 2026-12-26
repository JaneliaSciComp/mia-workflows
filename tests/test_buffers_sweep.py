"""One pass of the repair agent against a buffer-api in this process: what it opens a case for, what it sends, and
what it leaves alone (spec cleaner §4)."""

import asyncio
import json
import time
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest
from layout_helpers import layout_of
from temporalio.testing import ActivityEnvironment

from autodev.github import GitHubError
from mia_buffers import sweep as sweep_module
from mia_buffers.api import BufferService
from mia_buffers.config import RepairCfg
from mia_buffers.diagnose import case_dir
from mia_buffers.ledger import Ledger
from mia_buffers.models import job_key as stage_key
from mia_buffers.sweep import run_sweep
from mia_core.config import GatewayCfg
from mia_core.gateway import GatewayDown, GatewayRefused
from mia_core.jobrecord import write_finished, write_submitted
from mia_core.registry import Registry
from mia_data.models import job_key
from tests.test_buffers_api import CFG, PREP_TEXT, REF_A, SHAPE, SPEC_TEXT, Gateway, act, call, worker
from tests.test_buffers_config import make_cfg

HOURS = 3600.0
RUN = {"status": "RUNNING", "run_id": "run-1", "task": None, "activities": []}


class Temporal(Gateway):
    """The gateway stand-in with what the repair agent reads: each subject's run (`runs`, by number, or by kind
    and number; none listed means no open run), the open runs of every type and each queue's worker."""

    def __init__(self):
        super().__init__(running=False)
        self.runs, self.open, self.queues = {}, [], {"mia-data": True, "mia-buffers": True}

    def health(self):
        return {"temporal": True, "queues": dict(self.queues)}

    def run(self, kind, number):
        return self.runs.get((kind, number), self.runs.get(number))

    def run_status(self, kind, number):
        return "RUNNING" if self.run(kind, number) else None

    def open_runs(self):
        return list(self.open)

    def schedules(self):
        return []

    def signal_running(self, kind, number, signal, *args):
        self.running = self.run(kind, number) is not None
        return super().signal_running(kind, number, signal, *args)

    def terminate(self, kind, number, reason, run_id=None):
        self.running = self.runs.pop(number, None) is not None
        return super().terminate(kind, number, reason, run_id)


class Csub:
    """The cluster: `alive` holds the ids of the jobs that run; a kill is recorded and takes the job away."""

    def __init__(self):
        self.alive, self.killed = set(), []

    def status(self, job_ids):
        return [SimpleNamespace(job_id=job, state="RUN", terminal=False) for job in job_ids if job in self.alive]

    def kill(self, job_ids):
        self.killed += job_ids
        self.alive -= set(job_ids)


class Catalog:
    """The catalog repository as the repair agent reads it: the pull request of a record's fix, its comments
    and check runs, a record's file at a commit, and the commit each downloaded record was downloaded at."""

    repo = "o/catalog"

    def __init__(self):
        self.fixes, self.comments, self.checks, self.files, self.downloads, self.down = {}, {}, {}, {}, {}, False

    def fix(self, number, record="rec-a"):
        """An open pull request `number` that fixes `record`."""
        self.fixes[number] = {
            "number": number,
            "state": "open",
            "merged": False,
            "merge_commit_sha": None,
            "updated_at": datetime.now(UTC).isoformat(),
            "html_url": f"https://github.test/o/catalog/pull/{number}",
            "head": {"sha": f"{number:040x}", "ref": f"mia/fix/{record}"},
        }
        self.files[(f"datasets/{record}.yaml", "main")] = b"link: old\n"

    def merge(self, number, record="rec-a"):
        """The maintainer merges it: main holds the fixed record."""
        self.fixes[number] |= {"state": "closed", "merged": True, "merge_commit_sha": "e" * 40}
        self.files[(f"datasets/{record}.yaml", "e" * 40)] = self.files[(f"datasets/{record}.yaml", "main")] = (
            b"link: new\n"
        )

    def download(self, record, commit, text):
        """The catalog's downloader has `record` at `commit`, where its file reads `text`."""
        self.downloads[record] = {"at": "2026-10-01", "record_commit": commit}
        self.files[(f"datasets/{record}.yaml", commit)] = text

    async def get_pr(self, number):
        if self.down:
            raise GitHubError("GET /pulls: 502", 502)
        return self.fixes[number]

    async def issue_comments(self, number):
        return self.comments.get(number, [])

    async def check_runs(self, sha):
        return self.checks.get(sha, [])

    async def get_file(self, path, ref):
        if path.startswith("state/"):
            return json.dumps({"downloaded": self.downloads}).encode() if path == "state/downloads.json" else None
        return self.files.get((path, ref))

    async def request(self, method, path, params=None):
        tree = [{"type": "blob", "path": path} for path, _ in self.files]
        return SimpleNamespace(json=lambda: {"tree": tree})


class Snippets:
    """The snippets repository: issues and pull requests by number (a pull request is also an issue), each a
    dict as GitHub returns it; comments by number."""

    repo = "o/snippets"

    def __init__(self):
        self.issues, self.pulls, self.comments = {}, {}, {}

    def issue(self, number, dataset, labels=(), state="open", said=()):
        body = f"<!-- mia-data: issue={dataset} round=i{dataset}-e1 -->\nwrite a reader"
        named = [{"name": label} for label in labels]
        self.issues[number] = {
            "number": number,
            "state": state,
            "labels": named,
            "body": body,
            "user": {"login": "bot"},
        }
        self.comments[number] = [
            {"body": text, "user": {"login": "bot"}, "created_at": f"2020-01-0{index + 1}"}  # before any pass
            for index, text in enumerate(said)
        ]

    def pull(self, number, issue, mergeable=True, merged=False):
        head = {"ref": f"snippets/issue-{issue}"}
        state = "closed" if merged else "open"
        self.pulls[number] = {
            "number": number,
            "state": state,
            "head": head,
            "mergeable": mergeable,
            "merged": merged,
            "user": {"login": "bot"},
        }
        self.issues[number] = {"number": number, "state": state, "labels": [], "body": "", "pull_request": {}}
        self.comments.setdefault(number, [])

    def labels(self, number):
        return [label["name"] for label in self.issues[number]["labels"]]

    async def get_issue(self, number):
        return self.issues[number]

    async def get_pr(self, number):
        return self.pulls[number]

    async def find_pr(self, branch, state="open"):
        return next(
            (pull for pull in self.pulls.values() if pull["head"]["ref"] == branch and pull["state"] == state), None
        )

    async def list_issues(self, state, creator=None):
        return [issue for issue in self.issues.values() if issue["state"] == state and "pull_request" not in issue]

    async def create_issue(self, title, body, labels):
        number = max(self.issues, default=0) + 1
        self.issues[number] = {"number": number, "state": "open", "labels": [], "body": body, "title": title}
        return self.issues[number]

    async def list_prs(self, state):
        return [pull for pull in self.pulls.values() if pull["state"] == state]

    async def issue_comments(self, number):
        return self.comments.get(number, [])

    async def comment(self, number, body):
        self.comments.setdefault(number, []).append(
            {"body": body, "user": {"login": "bot"}, "created_at": "2027-02-01"}
        )

    async def add_labels(self, number, labels):
        self.issues[number]["labels"] += [{"name": label} for label in labels]

    async def update_issue(self, number, state):
        self.issues[number]["state"] = state
        if number in self.pulls:
            self.pulls[number]["state"] = state


class World:
    def __init__(self, tmp_path, monkeypatch, **repair):
        self.temporal, self.csub, self.snippets, self.catalog = Temporal(), Csub(), Snippets(), Catalog()
        self.service = BufferService(Ledger(tmp_path / "l.sqlite"), token="t", dispatcher=self.temporal)

        def handler(request):
            path, query = request.url.raw_path.decode().split("?")[0], dict(request.url.params)
            status, payload, _ = self.service.handle(
                request.method, path, query, request.content, dict(request.headers)
            )
            return httpx.Response(status, json=payload)

        cfg = make_cfg(tmp_path).model_copy(update={"repair": RepairCfg(**{"mode": "act", **repair})})
        self.cfg = cfg
        registry = Registry("http://svc", "t", transport=httpx.MockTransport(handler))
        self.submitted = []  # the diagnosis jobs: (key, JobSpec)

        async def submit(key, spec):
            self.submitted.append((key, spec))
            self.csub.alive.add(f"d{len(self.submitted)}")
            return f"d{len(self.submitted)}"

        async def wait(job_id, workspace, heartbeat):
            return None

        jobs = SimpleNamespace(client=self.csub, submit=submit, wait=wait)
        self.issues = Snippets()  # the worker's issue repository client; a defect is filed through a copy of it
        self.issues.repo = "o/buffers"
        self.held = {}  # what the round files hold about a stage: (version, record, job key) -> `failed_stage`'s answer
        self.activities = SimpleNamespace(
            cfg=cfg,
            registry=registry,
            jobs=jobs,
            gh_snippets=self.snippets,
            gh_issues=self.issues,
            gh_catalog=self.catalog,
            bot="bot",
            failed_stage=lambda round_id, record, job_key: self.held.get((round_id, record, job_key)),
        )
        monkeypatch.setattr(sweep_module, "code_digest", lambda: "b" * 16)
        monkeypatch.setattr(sweep_module.autonomy, "paused", lambda manifest: False)
        records = [
            {
                "path": f"{name}.yaml",
                "record": {"id": name, "data": {"download_url": f"https://data.example.org/{name}.zip"}, **SHAPE},
            }
            for name in ("rec-a", "rec-b")
        ]
        assert worker(self.service, "PUT", f"/records/{REF_A}", {"records": records})[0] == 200

    def sweep(self, hours=3.0):
        """One pass, `hours` after now: everything written so far is that old to it."""
        return asyncio.run(run_sweep(self.activities, time.time() + hours * HOURS))

    def dataset(self, record="rec-a", stage="developing", run=True):
        """A dataset a person started that is now at `stage` in round `i<number>-e1`; its number."""
        number = act(self.service, f"/datasets/{record}/actions", {"action": "go"})[1]["number"]
        self.stage("dataset", number, stage)
        if run:
            self.temporal.runs[number] = dict(RUN)
        return number

    def stage(self, kind, number, stage, said="", error="", host_stop=None, waits_for="", fix_pr=0):
        # the class of the activity error that ended the round, what outside a round its stop waits for, and the
        # catalog pull request that proposes the record's fix
        data = {"error": error, "waits_for": waits_for, "fix_pr": fix_pr}
        if host_stop is not None:  # the hosts the round stopped on; a stop written before rounds said so has none
            data["host_stop"] = host_stop
        body = {
            "data": data,
            "stage": stage,
            "round": f"i{number}-e1",
            "body": f"**Stage:** `{stage}`\n\n{said}",
            "marker": f"<!-- {stage} {time.time_ns()} -->",
        }
        assert worker(self.service, "POST", f"/timeline/{kind}/{number}", body)[0] == 200

    def answer(self, outcome, cost=0.5):
        """The running diagnosis job ends with this answer (a dict is its JSON object, a string its whole text)."""
        (job,) = [case["data"]["diagnosis_job"] for case in self.cases() if "diagnosis_job" in case["data"]]
        text = outcome if isinstance(outcome, str) else f"Here it is.\n```json\n{json.dumps(outcome)}\n```"
        Path(job["workspace"], "claude.json").write_text(json.dumps({"result": text, "total_cost_usd": cost}))
        self.csub.alive.discard(job["id"])

    def cases(self, state=None):
        query = {"state": state} if state else {"days": "30"}
        return call(self.service, "GET", "/cases", query)[1]["cases"]

    def timeline(self, kind, number):
        return call(self.service, "GET", f"/timeline/{kind}/{number}")[1]

    def job(self, number, name="crops-1", job_id="901"):
        workspace = self.cfg.paths.work_root / f"issue-{number}" / f"i{number}-e1" / name
        workspace.mkdir(parents=True)
        write_submitted(self.cfg.paths, workspace, service="mia-data", key=name, job_id=job_id, request={})
        self.csub.alive.add(job_id)

    def failed_row(self, record="rec-a", version_state="staged", outcome=None, held=None):
        """A prepared dataset at `done` (its number, returned), a buffer whose round a go began and whose workflow
        runs, with the round's version at `version_state`, a `failed` row of that version's board naming a
        finished stage job, and what the worker's round files hold about the row (`held`; by default the dataset's
        binding hash, artifact `a1` and a report)."""
        work_root = self.cfg.paths.work_root
        status, subject, _ = call(self.service, "GET", f"/subjects/dataset/{record}")
        number = subject["number"] if status == 200 else self.dataset(record, stage="done", run=False)
        assert (
            worker(self.service, "PUT", f"/datasets/{record}", {"state": "prepared", "binding_hash": BINDING})[0] == 200
        )
        buffer = act(self.service, "/specs", {"spec": SPEC_TEXT})[1]["subject"]
        spec = buffer["number"]
        self.temporal.runs["buffer", spec] = dict(RUN)
        status, go, _ = act(self.service, f"/specs/{buffer['key']}/actions", {"action": "go"})
        assert status == 202
        version = f"i{spec}-e{go['id']}"
        assert worker(self.service, "PUT", f"/buffers/{version}", CFG)[0] == 200
        assert worker(self.service, "POST", f"/buffers/{version}/events", {"kind": version_state})[0] == 200
        assert worker(self.service, "POST", f"/timeline/buffer/{spec}", {"stage": version_state})[0] == 200
        workspace = work_root / f"issue-{spec}" / version / f"stage-{record}"
        workspace.mkdir(parents=True)
        key = f"stage-{record}-1"
        write_submitted(layout_of(work_root), workspace, service="mia-buffers", key=key, job_id="156179567", request={})
        write_finished(
            layout_of(work_root), workspace, job_id="156179567", outcome=outcome or {"state": "EXIT", "exit_code": 1}
        )
        row = {
            "status": "failed",
            "reason": "stage job 156179567 exited with code 1",
            "job": layout_of(work_root).address(workspace),
        }
        assert worker(self.service, "PUT", f"/buffers/{version}/datasets/{record}", row)[0] == 200
        self.held[(version, record, key)] = held or {
            "artifact": "a1",
            "binding_hash": BINDING,
            "binding": "raw: []\n",
            "row": {"id": record},
            "report": STAGE_REPORT,
        }
        return number


BINDING = "b" * 64  # the hash of a prepared dataset's binding
STAGE_REPORT = '{"selection": {"kept": 0}}'  # the stage.json a failed stage job left


@pytest.fixture
def world(tmp_path, monkeypatch):
    return World(tmp_path, monkeypatch)


def test_in_report_mode_a_case_says_what_would_be_done_and_nothing_is_sent(tmp_path, monkeypatch):
    world = World(tmp_path, monkeypatch, mode="report")
    number = world.dataset(run=False)
    report = world.sweep()
    (case,) = world.cases()
    assert (case["rule"], case["state"], case["number"]) == ("no run", "open", number)
    assert [step["do"] for step in case["data"]["plan"]] == ["cancel", "kill_jobs", "resume"]
    assert report["opened"] == ["rec-a: no run: cancel the round, then end the round's cluster jobs, then resume it"]
    assert [action["actor"] for action in world.timeline("dataset", number)["actions"]] == ["page"]
    assert call(world.service, "GET", "/repair")[1]["opened"] == report["opened"]
    world.sweep()
    assert len(world.cases()) == 1  # the same sighting is the same case
    world.stage("dataset", number, "review")  # the round moved by itself
    world.sweep()
    assert [(case["state"], case["data"]["note"]) for case in world.cases()] == [("resolved", "it moved on by itself")]


def test_with_mode_off_nothing_is_read_or_written(tmp_path, monkeypatch):
    world = World(tmp_path, monkeypatch, mode="off")
    world.dataset(run=False)
    assert world.sweep()["mode"] == "off" and world.cases() == []
    assert call(world.service, "GET", "/repair")[:2] == (200, b"null")


def test_a_pass_over_more_than_a_thousand_subjects_that_need_nothing_ends(world, monkeypatch):
    """Temporal's worker holds at most 1000 heartbeats of an activity until the loop runs, and fails the activity on
    one more: a pass heartbeats once per subject, also for one whose round ended too long ago to ask about."""
    number = world.dataset(stage="done", run=False)
    (view,) = world.activities.registry.subjects("dataset")
    monkeypatch.setattr(world.activities.registry, "subjects", lambda kind: [view] * 1001 if kind == "dataset" else [])
    held: asyncio.Queue = asyncio.Queue(1000)

    def sent():
        while not held.empty():
            held.get_nowait()

    def heartbeat(*details):  # as temporalio.worker._activity does: queued now, sent by a task of the loop
        held.put_nowait(details)
        asyncio.get_running_loop().call_soon(sent)

    env = ActivityEnvironment()
    env.on_heartbeat = heartbeat
    report = asyncio.run(env.run(run_sweep, world.activities, time.time() + 30 * HOURS))
    assert report["errors"] == [] and world.timeline("dataset", number)["actions"][1:] == []


def test_a_round_with_no_run_is_cancelled_and_run_again(world):
    number = world.dataset(run=False)
    world.sweep()
    out = world.timeline("dataset", number)
    sent = [(action["action"], action["key"]) for action in out["actions"] if action["actor"] == "repair"]
    (case,) = world.cases()
    assert sent == [("cancel", f"repair/{case['id']}/0"), ("resume", f"repair/{case['id']}/2")]
    assert world.temporal.sent[-1][:3] == ("dataset", number, "restart") and world.temporal.sent[-1][3].kind == "resume"
    assert case["state"] == "waiting" and [step["do"] for step in case["data"]["steps"]] == [
        "cancel",
        "kill_jobs",
        "resume",
    ]
    said = [entry["body"] for entry in out["entries"] if entry["body"].startswith("**Repair agent:**")]
    assert len(said) == 1 and "no open run" in said[0] and "Doing: cancel the round" in said[0]
    world.temporal.runs[number] = dict(RUN)
    world.stage("dataset", number, "matching")
    world.sweep(0.2)
    assert world.cases()[0]["state"] == "waiting"  # its round is at work
    world.stage("dataset", number, "review")
    world.sweep(0.2)
    assert [(case["state"], case["data"]["note"]) for case in world.cases()] == [("resolved", "now at `review`")]


def test_a_go_is_not_sent_while_a_job_of_the_ended_round_lives(world):
    number = world.dataset(run=False)
    world.job(number)
    world.sweep()
    (case,) = world.cases()
    assert [step["do"] for step in case["data"]["steps"]] == ["cancel"] and case["state"] == "working"
    asked = [action["action"] for action in world.timeline("dataset", number)["actions"] if action["actor"] == "repair"]
    assert world.csub.killed == ["901"] and asked == ["cancel"]  # killed, not yet seen dead: no go
    world.sweep()
    (case,) = world.cases()
    assert [step["do"] for step in case["data"]["steps"]] == ["cancel", "kill_jobs", "resume"] and case[
        "state"
    ] == "waiting"


def test_a_job_that_cannot_be_seen_dead_ends_the_case_at_a_person(world):
    number = world.dataset(run=False)
    world.job(number)
    world.csub.kill = lambda job_ids: None  # the kill does nothing
    world.sweep(3.0)
    world.sweep(6.0)
    (case,) = world.cases()
    assert case["state"] == "gave-up" and "end the round's cluster jobs was not possible" in case["data"]["needs"]
    assert "could not repair this" in world.timeline("dataset", number)["entries"][-1]["body"]
    view = call(world.service, "GET", "/subjects/dataset/rec-a")[1]
    assert case["data"]["ended_revision"] == view["revision"]  # where the subject stood when the case ended
    assert all(sent[3].actor == "page" for sent in world.temporal.sent if sent[2] == "restart")  # no go of its own


def test_a_frozen_run_is_stopped_by_its_run_id(world):
    number = world.dataset()
    world.temporal.runs[number] = {**RUN, "task": 40}
    world.sweep()
    (case,) = world.cases()
    assert case["rule"] == "frozen run" and world.temporal.terminated == [("dataset", number, "run-1")]
    assert [step["do"] for step in case["data"]["steps"]] == ["stop", "kill_jobs", "resume"]


def test_a_person_who_acts_on_the_subject_takes_the_case_over(tmp_path, monkeypatch):
    world = World(tmp_path, monkeypatch, mode="report")
    number = world.dataset()
    world.temporal.runs[number] = {**RUN, "task": 40}
    world.sweep()
    assert act(world.service, "/datasets/rec-a/actions", {"action": "cancel"})[0] == 202  # a person, on the page
    world.activities.cfg = world.cfg.model_copy(update={"repair": RepairCfg(mode="act")})
    world.sweep(6.0)
    (case,) = world.cases()
    assert (case["state"], case["data"]["note"]) == ("dropped", "somebody acted on it")
    assert world.temporal.terminated == []


def test_a_subject_a_person_just_acted_on_gets_no_case(world):
    world.dataset(run=False)
    world.sweep(1.0)  # quiet for an hour, but the go is a person's and an hour old
    assert world.cases() == []


def test_a_worker_that_is_down_keeps_the_repair_agent_off_its_subjects(world):
    world.dataset(run=False)
    world.temporal.queues["mia-data"] = False
    report = world.sweep()
    assert [finding["id"] for finding in report["findings"]] == ["worker mia-data"] and world.cases() == []


def test_runs_frozen_across_a_kind_are_a_finding_not_cases(world):
    for record in ("rec-a", "rec-b"):
        world.temporal.runs[world.dataset(record)] = {**RUN, "task": 12}
    report = world.sweep()
    assert [finding["id"] for finding in report["findings"]] == ["tasks dataset"]
    assert world.cases() == [] and world.temporal.terminated == []


def test_a_remedy_that_did_not_help_is_diagnosed_once_and_then_ends_at_a_person(world):
    number = world.dataset(run=False)
    world.sweep()  # cancel, go
    world.stage("dataset", number, "failed", "the crops do not match the annotation")
    world.sweep()
    (case,) = world.cases()
    assert case["state"] == "working" and "After the remedy: stopped at `failed`" in case["data"]["seen"]
    assert len(world.submitted) == 1  # the diagnosis job
    world.answer({"diagnosis": "the reader swaps axes", "cause": "data", "remedies": [{"do": "go", "note": "use zyx"}]})
    world.sweep()
    # the rule's remedy resumed the round; the diagnosis has advice for the match, which only a new round reads
    assert repair_actions(world, number) == ["cancel", "resume", "go"] and world.cases()[0]["state"] == "waiting"
    world.stage("dataset", number, "failed", "the crops do not match the annotation")
    world.sweep()
    (case,) = world.cases()
    assert case["state"] == "gave-up" and "the remedy did not help" in case["data"]["needs"]
    assert len(world.submitted) == 1  # no second diagnosis


def test_the_weekly_limit_stops_the_repair_agent_from_running_a_subject_again(tmp_path, monkeypatch):
    world = World(tmp_path, monkeypatch, max_remedies=1)
    number = world.dataset(run=False)
    world.sweep()  # cancel, go
    world.stage("dataset", number, "matching")  # the new round, which loses its run too
    world.sweep(6.0)  # not helped: a diagnosis
    world.answer({"diagnosis": "its run was lost again", "cause": "unknown", "remedies": [{"do": "go"}]})
    world.sweep(9.0)
    (case,) = world.cases()
    assert case["state"] == "gave-up" and "started work on this subject 1 times" in case["data"]["needs"]
    gos = [
        action
        for action in world.timeline("dataset", number)["actions"]
        if action["actor"] == "repair" and action["action"] in ("go", "resume")
    ]
    assert [action["action"] for action in gos] == ["resume"]  # the resume counted; the go after it was not sent


def test_a_run_no_worker_can_execute_is_terminated(world):
    world.temporal.open = [{"namespace": "mia-buffers", "id": "old/1", "run_id": "run-0", "type": "MiaBufferPoll"}]
    world.temporal.running = True
    world.sweep()
    (case,) = world.cases()
    assert (case["kind"], case["key"], case["state"]) == ("run", "mia-buffers/old/1", "resolved")
    assert world.temporal.terminated == [("mia-buffers", "old/1", "run-0")]
    world.sweep()
    assert len(world.cases()) == 1


def test_a_job_left_alive_after_its_round_ended_is_killed(world):
    number = world.dataset()
    world.job(number)
    world.stage("dataset", number, "cancelled")
    world.sweep(0.3)  # the round ended 18 minutes ago
    (case,) = world.cases()
    assert (case["rule"], case["key"]) == ("left-over job", f"issue-{number}/i{number}-e1/crops-1")
    assert world.csub.killed == ["901"] and case["state"] == "working"
    world.sweep(0.5)
    assert world.cases()[0]["state"] == "resolved"


def test_a_job_slot_still_held_after_its_job_ended_is_closed(world):
    """2026-12-13: with 600 rounds on one worker, the write that closes a job's reservation waited over ten minutes
    for the worker 17 times and was given up. Each left one of its request's ten job slots taken, and the requests
    ran at half their pace for a day."""
    number = world.dataset(stage="done", run=False)
    root, key, work_root = "o/buffers#7", job_key(number, f"i{number}-e1", "match", 1), world.cfg.paths.work_root
    ledger = world.service.ledger
    assert ledger.reserve(root, key, "match", 0.5, {"max_concurrent_jobs": 1})["ok"]
    workspace = work_root / f"issue-{number}" / f"i{number}-e1" / "match-1"
    workspace.mkdir(parents=True)
    write_submitted(layout_of(work_root), workspace, service="mia-data", key=key, job_id="77", request={})
    world.csub.alive.add("77")
    world.sweep(0.5)  # the job has no end
    assert ledger.budget(root)["running"] == 1
    write_finished(layout_of(work_root), workspace, job_id="77", outcome={"state": "DONE", "exit_code": 0})
    world.sweep(0.1)  # it ended six minutes ago: its round may still close the slot itself
    assert ledger.budget(root)["running"] == 1
    report = world.sweep(0.5)
    assert ledger.budget(root)["running"] == 0 and ledger.budget(root)["closed"] == [key]
    assert report["did"] == [f"{root}: closed the job slot of `{key}`, whose job has ended"]


def _left(world, where, kind="stage", at=None):
    """A reservation of `o/buffers#7` on one host that names the record at `where`; its key and that workspace."""
    root, work_root, limits = "o/buffers#7", world.cfg.paths.work_root, {"files.example.org": 3}
    reserved = world.service.ledger.reserve(
        root, f"key-of-{kind}", kind, 0.0, {}, at, hosts=["files.example.org"], record=where, limits=limits
    )
    assert reserved["ok"]
    return f"key-of-{kind}", work_root / where


def test_a_left_reservation_of_a_stage_job_is_closed_by_the_record_it_names(world):
    """Spec host-slots §5.5: a reservation holds a slot on each of its job's hosts, so one left open keeps a
    host short of a job. The reservation names its job's record, whatever kind of job it is and however its key
    is built."""
    ledger, work_root = world.service.ledger, world.cfg.paths.work_root
    key, workspace = _left(world, "issue-9/i9-e1/stage-rec-a")
    workspace.mkdir(parents=True)
    write_submitted(layout_of(work_root), workspace, service="mia-buffers", key=key, job_id="78", request={})
    world.csub.alive.add("78")
    world.sweep(0.6)  # the job has no end: it runs
    assert ledger.slots_held() == {"files.example.org": 1}
    write_finished(layout_of(work_root), workspace, job_id="78", outcome={"state": "DONE", "exit_code": 0})
    report = world.sweep(0.5)
    assert ledger.slots_held() == {} and ledger.budget("o/buffers#7")["running"] == 0
    assert report["did"] == [f"o/buffers#7: closed the job slot of `{key}`, whose job has ended"]


def test_a_left_reservation_of_a_snippet_job_is_closed(world, tmp_path):
    """Spec host-slots §5.5: a snippet job's record is under the snippets work root, and its reservation is
    under its issue's root, named by the record's address."""
    snippets_root, ledger = tmp_path / "snippets-work", world.service.ledger
    world.activities.cfg = world.cfg.model_copy(update={"snippets_paths": layout_of(snippets_root)})
    where, root, limits = "o-snippets/issue-5/run-1/agent-0", "o/snippets#5", {"files.example.org": 3}
    assert ledger.reserve(root, where, "snippet", 0.0, {}, hosts=["files.example.org"], record=where, limits=limits)[
        "ok"
    ]
    (snippets_root / where).mkdir(parents=True)
    write_submitted(
        layout_of(snippets_root), snippets_root / where, service="snippets", key="autodev-5-0", job_id="79", request={}
    )
    write_finished(
        layout_of(snippets_root), snippets_root / where, job_id="79", outcome={"state": "DONE", "exit_code": 0}
    )
    report = world.sweep(0.5)
    assert ledger.slots_held() == {}
    assert report["did"] == [f"{root}: closed the job slot of `{where}`, whose job has ended"]


def test_a_reservation_whose_run_was_stopped_is_closed_once_the_cluster_forgot_its_job(world):
    """A run that is force stopped while it waits for a job never writes the end of the job's record, and its
    reservation kept a slot of the host for good: three of them and no job of the installation reads that
    host. A cluster that cannot be asked says nothing about the job."""
    ledger, work_root = world.service.ledger, world.cfg.paths.work_root
    key, workspace = _left(world, "issue-9/i9-e1/stage-rec-a")
    workspace.mkdir(parents=True)
    write_submitted(layout_of(work_root), workspace, service="mia-buffers", key=key, job_id="80", request={})
    world.csub.alive.add("80")
    world.sweep(0.6)
    assert ledger.slots_held() == {"files.example.org": 1}
    world.csub.alive.clear()
    world.csub.status = lambda job_ids: 1 / 0
    world.sweep(0.6)
    assert ledger.slots_held() == {"files.example.org": 1}
    del world.csub.status
    report = world.sweep(0.6)
    assert ledger.slots_held() == {} and ledger.budget("o/buffers#7")["running"] == 0
    assert report["did"] == [f"o/buffers#7: closed the job slot of `{key}`, whose job the cluster no longer knows"]


def test_a_reservation_whose_job_was_never_submitted_is_closed_after_thirty_minutes(world):
    """Spec host-slots §5.5: a round that ends between its reservation and its submit leaves a reservation no
    job will close. A record that ended before the reservation was taken is an earlier job's in that workspace."""
    ledger, work_root = world.service.ledger, world.cfg.paths.work_root
    key, workspace = _left(world, "issue-9/i9-e1/stage-rec-a")
    workspace.mkdir(parents=True)
    write_submitted(
        layout_of(work_root), workspace, service="mia-buffers", key="the-build-before", job_id="70", request={}
    )
    write_finished(layout_of(work_root), workspace, job_id="70", outcome={"state": "DONE", "exit_code": 0})
    ledger.settle("o/buffers#7", key)
    key, _ = _left(world, "issue-9/i9-e1/stage-rec-a", "rebuild", time.time() + 60)
    world.sweep(0.4)  # 23 minutes: its submit may still come
    assert ledger.slots_held() == {"files.example.org": 1}
    report = world.sweep(0.6)
    assert ledger.slots_held() == {}
    assert report["did"] == [f"o/buffers#7: closed the job slot of `{key}`, whose job was never submitted"]


def test_a_request_whose_datasets_are_all_prepared_is_told_to_look_again(world):
    number = act(world.service, "/prep", {"spec": PREP_TEXT})[1]["number"]
    world.temporal.runs[number] = dict(RUN)
    world.stage("prep", number, "stopped")
    dataset = world.dataset("rec-a", "done", run=False)
    world.sweep()
    (case,) = world.cases()
    assert case["rule"] == "request behind" and case["state"] == "waiting"
    assert world.temporal.sent[-1] == ("prep", number, "recheck")
    assert dataset


def test_a_request_that_rests_while_a_dataset_needs_a_person_gets_no_case(world):
    number = act(world.service, "/prep", {"spec": PREP_TEXT})[1]["number"]
    world.temporal.runs[number] = dict(RUN)
    world.stage("prep", number, "stopped")
    dataset = world.dataset("rec-a", stage="blocked", run=False)
    world.stage("dataset", dataset, "blocked", "Someone has to decide the label classes", waits_for="record")
    world.sweep()
    assert [case["kind"] for case in world.cases()] == ["dataset"]  # the dataset's own case says what it takes


# --- stopped rounds and what they left behind (spec §4.5: remedies, leftovers) ---


def repair_actions(world, number, kind="dataset"):
    asked = world.timeline(kind, number)["actions"]
    return [action["action"] for action in asked if action["actor"].startswith("repair")]


def test_autodevs_failed_run_is_asked_for_again_and_the_dataset_follows_once_autodev_took_it(world):
    number = world.dataset(run=False)
    world.stage(
        "dataset", number, "blocked", "mia-snippets issue #72: autodev stopped before it opened a pull request."
    )
    world.snippets.issue(
        72, number, ["snippets:needs-human"], said=["### snippets: stopped agent job 1 ended EXIT (exit 1)"]
    )
    world.sweep()
    (case,) = world.cases()
    assert case["rule"] == "autodev's run failed" and case["state"] == "working"
    assert [step["do"] for step in case["data"]["steps"]] == ["snippets_go"] and repair_actions(world, number) == []
    assert "snippets:go" in world.snippets.labels(72) and len(world.snippets.comments[72]) == 2
    assert "**Repair agent:**" in world.timeline("dataset", number)["entries"][-1]["body"]
    world.snippets.issues[72]["labels"] = [{"name": "snippets:working"}]  # autodev read the label
    world.sweep()
    (case,) = world.cases()
    assert case["state"] == "waiting" and repair_actions(world, number) == ["resume"]
    assert len(world.snippets.comments[72]) == 2  # asked once


def test_a_command_autodev_took_and_answered_between_two_passes_was_taken(world):
    # zenodo-20547754, 2026-12-11: autodev's round ran four minutes and stopped again, and the case said
    # "autodev did not take it within 30 min"
    number = world.dataset(run=False)
    world.stage(
        "dataset", number, "blocked", "mia-snippets issue #72: autodev stopped before it opened a pull request."
    )
    world.snippets.issue(72, number, ["snippets:needs-human"], said=["agent job 1 ended EXIT (exit 1)"])
    world.sweep(3.0)
    later = datetime.fromtimestamp(time.time() + 3.05 * HOURS, UTC).isoformat()
    world.snippets.issues[72]["labels"] = [{"name": "snippets:needs-human"}]  # taken, and stopped again
    world.snippets.comments[72].append(
        {"body": "Round 1 started: agent job `2`.", "user": {"login": "bot"}, "created_at": later}
    )
    world.sweep(3.2)
    (case,) = world.cases()
    assert case["state"] == "waiting" and repair_actions(world, number) == ["resume"]


def test_a_reader_autodevs_agent_did_not_write_is_diagnosed_and_autodev_is_not_asked_again(world):
    # zenodo-20547754, 2026-12-11: the agent found that a reader merged after the round's pin fits
    number = world.dataset(run=False)
    world.stage(
        "dataset", number, "blocked", "mia-snippets issue #72: autodev stopped before it opened a pull request."
    )
    answer = "### snippets: round 1 made no commits · $1.57\n\nI made no commits: `mrc-x-161` on main reads it."
    stop = "### snippets: stopped\n\n**Error:** the agent made no commits; its summary is above"
    world.snippets.issue(72, number, ["snippets:needs-human"], said=[answer, stop])
    world.sweep()
    (case,) = world.cases()
    assert case["rule"] == "no reader written" and len(world.submitted) == 1  # the diagnosis job
    assert "snippets:go" not in world.snippets.labels(72) and len(world.snippets.comments[72]) == 2
    world.answer({"diagnosis": "a reader exists", "cause": "autodev", "remedies": [{"do": "go", "note": "use it"}]})
    world.sweep(3.2)
    assert repair_actions(world, number) == ["go"]


def test_a_dataset_is_not_run_again_when_autodev_does_not_take_the_command(world):
    number = world.dataset(run=False)
    world.stage(
        "dataset", number, "blocked", "mia-snippets issue #72: autodev stopped before it opened a pull request."
    )
    world.snippets.issue(72, number, ["snippets:needs-human"], said=["agent job 1 ended EXIT (exit 1)"])
    world.sweep(3.0)
    world.sweep(4.0)  # the label is still there after the quiet time
    (case,) = world.cases()
    assert case["state"] == "gave-up" and "autodev did not take it within 30 min" in case["data"]["needs"]
    assert repair_actions(world, number) == []


def test_a_merge_conflict_is_handed_to_autodev_as_a_revision(world):
    number = world.dataset(run=False)
    world.snippets.issue(72, number, ["snippets:needs-human"], said=["Approved, but merging failed: conflicts"])
    world.snippets.pull(44, 72, mergeable=False)
    world.stage(
        "dataset",
        number,
        "blocked",
        "snippet PR https://github.example/o/snippets/pull/44: its issue has `snippets:needs-human`",
    )
    world.sweep()
    (case,) = world.cases()
    assert case["rule"] == "merge conflict" and world.snippets.comments[44][-1]["body"].startswith(
        "/revise Merge `main`"
    )


def test_a_catalog_pull_request_a_round_links_is_not_taken_for_a_snippets_one(world):
    """s-biad598-tara-oceans (2026-12-13): the round filed a fix of its record in passing and failed for another
    reason. Its entry links the catalog's pull request; asked for that number, the snippets repository has no
    such pull request, and the dataset got no case at any pass."""
    number = world.dataset(run=False)
    said = "**Proposed to the catalog:** [#3078](https://github.test/o/catalog/pull/3078): `shape`\n\n**failed**: match failed"
    world.stage("dataset", number, "failed", said)
    world.sweep()
    assert [case["key"] for case in world.cases()] == ["rec-a"]


def test_a_dataset_whose_pull_request_merged_after_it_stopped_is_run_again(world):
    """zenodo-8235843 (2026-11-18): GitHub refused the merge once because the base branch moved, autodev labelled
    the issue needs-human and merged the pull request two minutes later; the dataset had stopped as blocked in
    between, its approved crops unsaved. The reader is on main: a new round matches it."""
    number = world.dataset(run=False)
    world.snippets.issue(72, number, state="closed", said=["Approved, but merging failed: Base branch was modified"])
    world.snippets.pull(44, 72, merged=True)
    world.stage(
        "dataset",
        number,
        "blocked",
        "snippet PR https://github.example/o/snippets/pull/44: its issue has `snippets:needs-human`",
    )
    world.sweep()
    (case,) = world.cases()
    assert case["rule"] == "merged since" and repair_actions(world, number) == ["resume"]


def test_a_passing_cause_is_run_again_after_the_retry_time(world):
    number = world.dataset(run=False)
    world.stage("dataset", number, "failed", "fetch failed: read timed out after 300 s")
    world.sweep(3.0)
    world.sweep(4.0)
    assert world.cases()[0]["state"] == "working" and repair_actions(world, number) == []  # two hours are not over
    world.sweep(5.5)
    (case,) = world.cases()
    assert case["rule"] == "passing cause" and case["state"] == "waiting"
    assert repair_actions(world, number) == ["resume"]


def test_a_dataset_given_up_over_a_worker_fault_is_resumed_once_its_worker_runs_new_code(world, monkeypatch):
    """Dataset 27657457: its round stopped on the worker's own `GitError`, the agent found a defect it could not
    repair and gave up, the fix was deployed, and nothing looked at the dataset again."""
    worker(world.service, "PUT", "/workers/mia-data", {"commit": "a" * 40, "code": "b" * 16})
    number, other = world.dataset(run=False), world.dataset("rec-b", run=False)
    world.stage("dataset", number, "failed", "git archive bbdffbc: fatal: not a tree object: bbdffbc", error="GitError")
    world.stage(
        "dataset", other, "blocked", "Someone has to decide what class the label arrays mark", waits_for="record"
    )
    world.sweep()
    assert len(world.submitted) == 1  # no rule names the worker's stop: a diagnosis; the other waits for its record
    world.answer("no JSON here")
    world.sweep()
    assert [case["state"] for case in world.cases()] == ["gave-up", "gave-up"]
    world.sweep()
    assert len(world.cases()) == 2 and repair_actions(world, number) == []  # the same code: nothing new
    monkeypatch.setattr(sweep_module, "code_digest", lambda: "d" * 16)  # the fix is deployed and the worker restarted
    worker(world.service, "PUT", "/workers/mia-data", {"commit": "c" * 40, "code": "d" * 16})
    world.sweep()
    fixed, *gave_up = world.cases()
    assert fixed["rule"] == "fixed since" and fixed["number"] == number and repair_actions(world, number) == ["resume"]
    (stays,) = [case for case in gave_up if case["number"] == other]
    assert stays["state"] == "gave-up" and stays["data"]["looked"] == "c" * 40
    assert repair_actions(world, other) == []  # new code is not what that stop waits for
    world.sweep()
    assert len(world.cases()) == 3 and repair_actions(world, number) == ["resume"]  # once per commit


def test_a_record_gap_waits_for_a_person_and_runs_again_once_the_record_changed(world):
    number = world.dataset(run=False)
    world.stage(
        "dataset", number, "blocked", "Someone has to decide what class the label arrays mark", waits_for="record"
    )
    world.sweep()
    (case,) = world.cases()
    assert case["rule"] == "record gap" and case["state"] == "gave-up" and repair_actions(world, number) == []
    assert call(world.service, "GET", "/subjects")[1]["subjects"][0]["repair"]["needs"].startswith(
        "its catalog record needs a decision"
    )
    world.sweep()
    assert len(world.cases()) == 1  # nothing changed: nothing new
    changed = {
        "id": "rec-a",
        "data": {"download_url": "https://data.example.org/rec-a.zip"},
        "classes": ["nucleus"],
        **SHAPE,
    }
    records = {"records": [{"path": "rec-a.yaml", "record": changed}]}
    assert worker(world.service, "PUT", f"/records/{'c' * 40}", records)[0] == 200
    world.sweep()
    new, old = world.cases()
    assert (old["state"], old["data"]["note"]) == ("resolved", "its record changed")
    assert new["rule"] == "input changed" and repair_actions(world, number) == ["go"]


DAYS = 24.0  # hours


def record_stop(world, record="rec-a", pull=12):
    """A dataset whose round stopped waiting for its record, with its debugger's fix filed as `pull`; its number."""
    number = world.dataset(record, run=False)
    world.catalog.fix(pull, record)
    world.stage("dataset", number, "blocked", "the link serves a stub", waits_for="record", fix_pr=pull)
    return number


def said_by_repair(world, number):
    return [
        entry["body"] for entry in world.timeline("dataset", number)["entries"] if "**Repair agent:**" in entry["body"]
    ]


def test_a_merged_fix_runs_the_dataset_again_from_the_beginning(world):
    """Incident 2026-12-08, marburg-macrophage-cells: the debugger knew the right link, the dataset read
    `needs human`, and nothing ran it again when the record was corrected by hand."""
    number = record_stop(world)
    for _ in range(2):  # however many passes it waits: one entry, no action
        world.sweep()
        (case,) = world.cases()
        assert (case["rule"], case["state"], case["data"]["awaits"]) == ("record gap", "working", "catalog")
        assert case["data"]["needs"] == (
            "the catalog has to merge pull request #12: https://github.test/o/catalog/pull/12"
        )
        (said,) = said_by_repair(world, number)
        assert "waits for the catalog to merge [pull request #12](https://github.test/o/catalog/pull/12)." in said
        assert repair_actions(world, number) == []
    world.catalog.merge(12)
    world.sweep(4.0)
    (case,) = world.cases()
    assert repair_actions(world, number) == ["go"] and case["state"] == "waiting"
    assert "awaits" not in case["data"] and "needs" not in case["data"]
    assert [step["result"] for step in case["data"]["steps"]][:2] == [
        "merged",
        "it was never downloaded: a round reads the catalog's main",
    ]


def test_a_fix_the_catalog_closed_needs_a_person_and_quotes_the_maintainer(world):
    number = record_stop(world)
    world.sweep()
    world.catalog.fixes[12]["state"] = "closed"
    world.catalog.comments[12] = [
        {
            "body": "The handle is right.\nYour reader asks for the wrong file. " + "x" * 400,
            "user": {"login": "keeper"},
        },
        {"body": "validate passed", "user": {"login": "checks[bot]", "type": "Bot"}},
    ]
    world.sweep(4.0)
    (case,) = world.cases()
    needs = case["data"]["needs"]
    assert case["state"] == "gave-up" and "awaits" not in case["data"] and repair_actions(world, number) == []
    assert needs.startswith(
        "the catalog closed pull request #12 without merging it: The handle is right. Your reader asks"
    )
    assert len(needs) < 380 and "validate passed" not in needs
    assert f"could not repair this: {needs}" in said_by_repair(world, number)[-1]
    world.catalog.comments[12] = []
    other = record_stop(world, "rec-b", 13)
    world.catalog.fixes[13]["state"] = "closed"
    world.sweep(4.0)
    (case,) = [case for case in world.cases() if case["number"] == other]
    assert case["data"]["needs"] == "the catalog closed pull request #13 without merging it: no comment"


def test_a_fix_whose_check_fails_needs_a_person(world):
    number = record_stop(world)
    head = world.catalog.fixes[12]["head"]["sha"]
    world.catalog.checks[head] = [
        {"name": "lint", "conclusion": "success"},
        {"name": "validate", "conclusion": "failure"},
    ]
    world.sweep()
    (case,) = world.cases()
    assert case["state"] == "gave-up" and repair_actions(world, number) == []
    assert case["data"]["needs"] == "the check `validate` failed on pull request #12"


def test_a_fix_nobody_answers_for_fourteen_days_needs_a_person(world):
    number = record_stop(world)
    world.sweep(13 * DAYS)
    assert world.cases()[0]["state"] == "working"
    world.sweep(15 * DAYS)
    (case,) = world.cases()
    assert case["state"] == "gave-up" and repair_actions(world, number) == []
    assert case["data"]["needs"] == "nobody at the catalog has answered pull request #12 in 14 days"


def test_a_downloaded_record_is_run_again_only_once_its_download_holds_the_fix(world):
    """A round of a downloaded dataset reads its record at the commit it was downloaded at, not at main."""
    number = record_stop(world)
    world.catalog.download("rec-a", "c" * 40, b"link: old\n")
    world.catalog.merge(12)
    world.sweep()
    (case,) = world.cases()
    assert (case["state"], case["data"]["awaits"]) == ("working", "catalog") and repair_actions(world, number) == []
    assert case["data"]["needs"] == (
        "the catalog's download of the dataset has to catch up with the fix (pull request #12)"
    )
    world.catalog.download("rec-a", "d" * 40, b"link: new\n")
    world.sweep(4.0)
    (case,) = world.cases()
    assert repair_actions(world, number) == ["go"] and "awaits" not in case["data"]
    assert case["data"]["steps"][1]["result"] == "the download holds the fix"


def test_a_download_that_never_catches_up_needs_a_person(world):
    number = record_stop(world)
    world.catalog.download("rec-a", "c" * 40, b"link: old\n")
    world.catalog.merge(12)
    world.sweep()
    world.sweep(15 * DAYS)
    (case,) = world.cases()
    assert case["state"] == "gave-up" and repair_actions(world, number) == []
    assert case["data"]["needs"] == "the dataset's download has not caught up with the fix in 14 days"


def test_a_catalog_that_does_not_answer_once_ends_no_wait(world):
    """A wait of days meets a GitHub that is away for a pass: only one that stays away ends the case."""
    record_stop(world)
    world.sweep()
    world.catalog.down = True
    report = world.sweep(10.0)  # long after the wait began
    assert world.cases()[0]["state"] == "working" and any("502" in error for error in report["errors"])
    world.catalog.down = False
    world.sweep(11.0)
    world.catalog.down = True
    world.sweep(12.0)
    assert world.cases()[0]["state"] == "working"  # away again: counted from now
    world.sweep(15.0)
    (case,) = world.cases()
    assert case["state"] == "gave-up"
    assert case["data"]["needs"].startswith("the catalog could not be asked about pull request #12 for 2 h:")


def test_cases_that_wait_for_the_catalog_take_no_place(tmp_path, monkeypatch):
    world = World(tmp_path, monkeypatch, max_parallel=1)
    waits = record_stop(world)
    world.dataset("rec-b")  # one that is diagnosed
    world.sweep()
    assert len(world.submitted) == 1  # the place went to the diagnosis: a wait for the catalog holds none
    world.catalog.merge(12)
    world.sweep()
    (case,) = [case for case in world.cases() if case["number"] == waits]
    # its go waits for the place, and nothing is asked of the catalog any more
    assert repair_actions(world, waits) == [] and case["state"] == "working" and "awaits" not in case["data"]
    world.answer({"diagnosis": "no labels", "cause": "data", "remedies": [], "needs": "drop it"})
    for _ in range(2):
        world.sweep()
    assert repair_actions(world, waits) == ["go"]


def test_a_person_who_acts_ends_the_wait_for_the_catalog(world):
    record_stop(world)
    world.sweep()
    assert act(world.service, "/datasets/rec-a/actions", {"action": "go"})[0] == 202  # a person, on the page
    world.sweep(6.0)
    (case,) = world.cases()
    assert case["state"] in ("dropped", "resolved") and world.catalog.fixes[12]["state"] == "open"


def test_a_case_that_ends_at_once_keeps_no_other_waiting(tmp_path, monkeypatch):
    """2026-12-07: 24 datasets stopped for a person's click, and the agent took an hour to say so, three a pass:
    a case that ended in the pass still counted against the cases in work at once."""
    world = World(tmp_path, monkeypatch, max_parallel=1)
    for record in ("rec-a", "rec-b"):
        world.stage("dataset", world.dataset(record, run=False), "blocked", "no class is named", waits_for="record")
    world.sweep()
    assert [case["state"] for case in world.cases()] == ["gave-up", "gave-up"]


def test_a_case_whose_diagnosis_ended_keeps_no_other_waiting(tmp_path, monkeypatch):
    """Incident 2026-12-08: five datasets stopped, three diagnoses ran at once, and the two cases behind them
    began a pass after those ended: a case in work since an earlier pass kept its place through the pass it
    ended in."""
    world = World(tmp_path, monkeypatch, max_parallel=1)
    for record in ("rec-a", "rec-b"):
        world.dataset(record)
    world.sweep()
    assert len(world.submitted) == 1  # the other case waits for the place
    world.answer({"diagnosis": "no labels", "cause": "data", "remedies": [], "needs": "drop it"})
    world.sweep()
    assert sorted(case["state"] for case in world.cases()) == ["gave-up", "working"] and len(world.submitted) == 2


def test_a_case_about_a_round_that_is_at_work_again_ends_before_its_diagnosis(tmp_path, monkeypatch):
    """2026-12-13: 291 rounds that waited for a job slot of their request each held an open case about being
    quiet. Three at a time went to a paid diagnosis, which cancelled rounds that were not stuck, and the cases
    of the datasets that were stopped waited behind them."""
    world = World(tmp_path, monkeypatch, max_parallel=1)
    for record in ("rec-a", "rec-b"):
        world.dataset(record)
    world.sweep()
    (waiting,) = world.cases("open")  # the other case has the place and its diagnosis runs
    world.job(waiting["number"])  # the round of the case that waits has a job by now
    world.answer({"diagnosis": "no labels", "cause": "data", "remedies": [], "needs": "drop it"})
    world.sweep()
    assert sorted(case["state"] for case in world.cases()) == ["gave-up", "resolved"] and len(world.submitted) == 1


def test_a_case_that_waits_for_a_clock_takes_no_place(tmp_path, monkeypatch):
    """2026-12-14: three cases that waited twelve hours before their resume held every place, and 88 cases
    behind them took no step for up to 17 hours."""
    world = World(tmp_path, monkeypatch, max_parallel=1)
    waits = world.dataset("rec-a", run=False)
    world.stage("dataset", waits, "failed", "fetch failed: read timed out after 300 s")
    world.sweep(3.0)
    assert world.cases()[0]["state"] == "working"  # its two hours began
    world.dataset("rec-b")  # one that is diagnosed
    world.sweep(4.0)
    assert len(world.submitted) == 1  # the place went to the diagnosis: a wait for a clock holds none
    world.sweep(5.5)
    assert repair_actions(world, waits) == []  # the two hours are over: its resume waits for the place
    world.answer({"diagnosis": "no labels", "cause": "data", "remedies": [], "needs": "drop it"})
    world.sweep(5.6)
    world.sweep(5.7)
    assert repair_actions(world, waits) == ["resume"]


def test_a_case_that_only_says_what_is_needed_waits_for_no_place(tmp_path, monkeypatch):
    """2026-12-14: 17 of the cases that waited for a place had only to say what their dataset's record lacks."""
    world = World(tmp_path, monkeypatch, max_parallel=1)
    world.dataset("rec-a")  # one that is diagnosed
    world.sweep()
    assert len(world.submitted) == 1  # its diagnosis runs and holds the place
    told = world.dataset("rec-b", run=False)
    world.stage("dataset", told, "blocked", "no class is named", waits_for="record")
    world.sweep()
    assert {case["number"]: case["state"] for case in world.cases()}[told] == "gave-up"


class Policy:
    """buffer-api's host check over a csub policy that allows `allowed`."""

    def __init__(self):
        self.allowed: set[str] = set()
        self.network = SimpleNamespace(auto_approve=False)

    def never_approved(self, host):
        return None

    def base_patterns(self):
        return sorted(self.allowed)

    def usable(self, record, hosts, rows, base):
        return sorted(host for host in hosts if host in self.allowed)

    def group(self, hosts_by_record):
        return {host: [record] for record, hosts in hosts_by_record.items() for host in hosts}

    def missing(self, needed, approved=None):
        return {host: records for host, records in needed.items() if host not in self.allowed}


def test_a_stop_on_an_unapproved_host_is_resumed_once_the_host_is_approved(world):
    """2026-12-07: a redirect target approved through one dataset's Resume leaves every other dataset that
    stopped on it where it is, and nothing else brings a subject that does not move back to the agent."""
    number = world.dataset(run=False)
    world.service.hosts = Policy()
    assert worker(world.service, "PUT", "/datasets/rec-a/hosts", {"hosts": ["s3.example.org"]})[0] == 200
    world.stage("dataset", number, "blocked", "match blocked: Approve the host `s3.example.org`: all files are there")
    world.sweep()
    (case,) = world.cases()
    assert case["rule"] == "host not approved" and case["state"] == "gave-up" and repair_actions(world, number) == []
    world.sweep()
    assert len(world.cases()) == 1  # nobody approved it: nothing new
    world.service.hosts.allowed.add("s3.example.org")
    world.sweep()
    new, old = world.cases()
    assert (old["state"], old["data"]["note"]) == ("resolved", "its hosts were approved")
    assert new["rule"] == "host approved since" and repair_actions(world, number) == ["resume"]


def refused_and_approved(world, host):
    """rec-a's jobs were refused `host`, which the policy allows: the subject lists it in `hosts_approved`."""
    world.service.hosts = Policy()
    world.service.hosts.allowed.add(host)
    assert worker(world.service, "PUT", "/datasets/rec-a/hosts", {"hosts": [host]})[0] == 200


def test_a_stop_on_a_host_nobody_recorded_waits_like_any_other(world):
    number = world.dataset(run=False)  # a person's go, minutes ago
    world.stage("dataset", number, "blocked", "**Debugger:** under cdn.example.org", host_stop=["*.cdn.example.org"])
    world.sweep(0.1)
    assert world.cases() == [] and repair_actions(world, number) == []


def test_a_person_who_just_acted_does_not_delay_a_resume_over_approved_hosts(world):
    """The approval is the reason to go on: neither the wait after a stop nor the one after a person's action
    holds the resume back. A host approved automatically is approved when the stop is written."""
    number = world.dataset(run=False)  # a person's go, minutes ago
    refused_and_approved(world, "s3.example.org")
    world.stage("dataset", number, "blocked", "match blocked: refused s3.example.org", host_stop=["s3.example.org"])
    world.sweep(0.1)
    (case,) = world.cases()
    assert case["rule"] == "host approved since" and repair_actions(world, number) == ["resume"]
    assert (case["data"]["round"], case["data"]["hosts"]) == (f"i{number}-e1", ["s3.example.org"])


def test_a_second_stop_of_the_round_on_the_same_hosts_goes_to_the_diagnosis(world):
    number = world.dataset(run=False)
    refused_and_approved(world, "s3.example.org")
    world.stage("dataset", number, "blocked", "match blocked: refused s3.example.org", host_stop=["s3.example.org"])
    world.sweep()
    world.stage("dataset", number, "matching")  # the resumed round
    world.stage("dataset", number, "blocked", "match blocked: refused s3.example.org", host_stop=["s3.example.org"])
    world.sweep()
    assert [case["rule"] for case in world.cases()] == ["host approved since"]
    assert repair_actions(world, number) == ["resume"] and len(world.submitted) == 1  # a diagnosis, no second resume


def test_one_case_resumes_a_dataset_whose_gave_up_case_held_the_hosts(world):
    worker(world.service, "PUT", "/workers/mia-data", {"commit": "a" * 40, "code": "b" * 16})
    number = world.dataset(run=False)
    world.service.hosts = Policy()
    assert worker(world.service, "PUT", "/datasets/rec-a/hosts", {"hosts": ["s3.example.org"]})[0] == 200
    world.stage("dataset", number, "blocked", "match blocked: refused", host_stop=["s3.example.org"])
    world.sweep()
    (case,) = world.cases()
    assert (case["rule"], case["state"], case["data"]["hosts"]) == ("host not approved", "gave-up", ["s3.example.org"])
    assert "(s3.example.org) on its page, under Hosts" in case["data"]["needs"]
    world.service.hosts.allowed.add("s3.example.org")
    worker(
        world.service, "PUT", "/workers/mia-data", {"commit": "c" * 40, "code": "b" * 16}
    )  # the sighting sees it too
    world.sweep()
    new, old = world.cases()
    assert (old["state"], old["data"]["note"]) == ("resolved", "its hosts were approved")
    assert new["rule"] == "host approved since" and repair_actions(world, number) == ["resume"]
    assert (new["data"]["round"], new["data"]["hosts"]) == (f"i{number}-e1", ["s3.example.org"])


def test_snippet_work_nobody_follows_is_closed_pull_request_first(world):
    number = world.dataset(stage="done", run=False)
    world.snippets.issue(72, number)
    world.snippets.pull(44, 72)
    busy = world.dataset("rec-b", stage="done", run=False)
    world.snippets.issue(73, busy, ["snippets:working"])  # autodev is at work on it: left alone
    world.sweep()
    (case,) = world.cases()
    assert (case["rule"], case["key"], case["state"]) == ("left-over snippet work", "issue-72", "resolved")
    assert world.snippets.issues[72]["state"] == world.snippets.pulls[44]["state"] == "closed"
    assert "prepared through another reader" in world.snippets.comments[44][-1]["body"]
    assert world.snippets.issues[73]["state"] == "open"


def test_a_pull_request_opened_after_its_issue_was_closed_is_closed(world):
    number = world.dataset(stage="done", run=False)
    world.snippets.issue(72, number, state="closed")
    world.snippets.pull(45, 72)  # autodev's run went on after the close and opened it
    world.sweep()
    (case,) = world.cases()
    assert case["rule"] == "pull request of a closed issue" and world.snippets.pulls[45]["state"] == "closed"


def test_a_request_is_not_set_going_over_a_dataset_that_stopped(world):
    request = act(world.service, "/prep", {"spec": PREP_TEXT})[1]["number"]  # names rec-a
    world.stage("prep", request, "requested")
    dataset = world.dataset("rec-a", stage="failed", run=False)
    world.stage("dataset", dataset, "failed", "fetch failed: read timed out")  # its own case runs it again later
    world.sweep()
    case = next(case for case in world.cases() if case["kind"] == "prep")
    assert case["rule"] == "no run" and [step["do"] for step in case["data"]["steps"]] == ["cancel", "kill_jobs"]
    assert repair_actions(world, request, "prep") == ["cancel"]  # no resume: it would run rec-a's round
    world.stage("dataset", dataset, "review")  # the dataset came to a person's turn
    world.sweep()
    assert repair_actions(world, request, "prep") == ["cancel", "resume"]


def test_a_request_whose_dataset_needs_a_person_needs_one_too(world):
    request = act(world.service, "/prep", {"spec": PREP_TEXT})[1]["number"]
    world.stage("prep", request, "requested")
    dataset = world.dataset("rec-a", stage="blocked", run=False)
    world.stage("dataset", dataset, "blocked", "Someone has to decide the label classes", waits_for="record")
    world.sweep()
    case = next(case for case in world.cases() if case["kind"] == "prep")
    assert case["state"] == "gave-up" and "its dataset `rec-a` could not be repaired" in case["data"]["needs"]
    assert repair_actions(world, request, "prep") == ["cancel"]


def test_the_repair_agent_resumes_a_request_and_never_restarts_its_prepared_datasets(world):
    """spec resume-restart §9: a request whose text says `restart` would start every dataset it names over on a
    `go`, a prepared one too. The repair agent sends it a `resume`, which leaves a prepared dataset alone whatever
    the text says, and no `go` at all."""
    text = PREP_TEXT + "restart: true\n"
    request = act(world.service, "/prep", {"spec": text})[1]["number"]
    world.stage("prep", request, "requested")
    dataset = world.dataset("rec-a", stage="done", run=False)  # prepared: the resume leaves it as it is
    world.sweep()
    case = next(case for case in world.cases() if case["kind"] == "prep")
    assert repair_actions(world, request, "prep") == ["cancel", "resume"] and case["state"] == "waiting"
    assert world.temporal.sent[-1][:3] == ("prep", request, "go") and world.temporal.sent[-1][3].kind == "resume"
    assert repair_actions(world, dataset) == []


def test_incident_2026_12_06_a_request_that_ran_again_and_rests_on_its_datasets_is_repaired(world):
    """prep-29367022 rested while 14 of its datasets needed a person. Its case ended "the remedy did not help",
    after a diagnosis job and a recheck that had nothing to find. A request that answered and came to rest
    again waits for its datasets, which is where its round ends: nothing about it is diagnosed."""
    request = act(world.service, "/prep", {"spec": PREP_TEXT})[1]["number"]
    world.stage("prep", request, "requested")
    world.dataset("rec-a", stage="review", run=False)  # at a person's turn: a resume runs no round of it
    world.sweep()
    assert repair_actions(world, request, "prep") == ["cancel", "resume"]
    world.stage("prep", request, "stopped", "needs a human: `rec-a`")  # it ran, and stopped on its dataset
    world.sweep()
    (case,) = [case for case in world.cases() if case["kind"] == "prep"]
    assert case["state"] == "resolved" and "waits for its datasets" in case["data"]["note"]
    world.sweep(1.0)
    assert len([case for case in world.cases() if case["kind"] == "prep"]) == 1 and not world.submitted


def test_a_case_that_holds_a_go_for_a_request_sends_it_a_resume(world):
    """A stored plan may hold a `go` for a request. A request's `go` starts every dataset it names over, so
    what the repair agent sends is the `resume`."""
    request = act(world.service, "/prep", {"spec": PREP_TEXT + "restart: true\n"})[1]["number"]
    world.stage("prep", request, "stopped")
    world.dataset("rec-a", stage="done", run=False)  # prepared: nothing the resume would run
    revision = world.timeline("prep", request)["subject"]["revision"]
    data = {"seen": "it rests", "what": "stopped", "revision": revision, "plan": [{"do": "go"}], "steps": []}
    world.service.ledger.open_case("prep", request, f"prep-{request}", "passing cause", "open", data)
    world.sweep()
    assert repair_actions(world, request, "prep") == ["resume"]


# --- the diagnosis (spec §4.6) ---

QUIET = "at `developing`"  # a round that is open, with nothing going on and no rule that says why


def test_a_round_that_waits_for_a_job_slot_of_its_request_gets_no_case(world):
    """2026-12-13: with 161 datasets in a request of 20 job slots, the rounds that waited for one had no job and
    no activity, so each got a case, and the diagnosis cancelled three of them as hung."""
    number = world.dataset(stage="matching")
    caps, ledger = {"max_concurrent_jobs": 1}, world.service.ledger
    ledger.reserve("o/buffers#7", job_key(1, "i1-e1", "match", 1), "match", 0.5, caps)  # another round has the slot
    refused = time.time() + 2.5 * HOURS
    assert ledger.reserve("o/buffers#7", job_key(number, f"i{number}-e1", "match", 1), "match", 0.5, caps, refused)[
        "wait"
    ]
    world.sweep(hours=3.0)  # the refusal is half an hour old: the round asks again
    assert world.cases() == []
    world.sweep(hours=4.1)  # it did not: nothing has asked for a slot for over an hour and a half
    (case,) = world.cases()
    assert case["rule"] == "diagnosis" and "at `matching`, told to wait for a job slot" in case["data"]["seen"]


def test_a_buffer_round_whose_datasets_wait_for_a_host_slot_gets_no_case(world):
    """Spec host-slots §5.3: a buffer round whose datasets all wait for a slot on a host that other rounds' jobs
    fill has no job and no activity. Its look renews the wait note of each, and the note says that it waits."""
    spec = act(world.service, "/specs", {"spec": SPEC_TEXT})[1]["subject"]["number"]
    world.stage("buffer", spec, "sourcing")
    world.temporal.runs[spec] = dict(RUN)
    ledger, limits, key = world.service.ledger, {"files.example.org": 1}, stage_key(spec, f"i{spec}-e1", "rec-a")
    ledger.reserve("o/buffers#7", "another-rounds-job", "stage", 0.0, {}, hosts=["files.example.org"], limits=limits)
    asked = ledger.reserve("o/buffers#7", key, "stage", 0.0, {}, hosts=["files.example.org"], limits=limits)
    assert asked["wait"]
    look = {key: ["files.example.org"], stage_key(spec, f"i{spec}-e1", "rec-b"): ["files.example.org"]}
    ledger.room("o/buffers#7", {}, limits, look, time.time() + 2.9 * HOURS)  # the round's last look
    # rec-b never asked: its round knew the host to be full. The look says that it waits too
    assert len(ledger.host_waits("files.example.org", time.time() + 2.9 * HOURS)) == 2
    world.sweep(hours=3.0)
    assert world.cases() == []
    world.sweep(hours=4.5)  # no look for over an hour and a half: the round is not looking any more
    (case,) = world.cases()
    assert case["rule"] == "diagnosis" and "at `sourcing`, told to wait for a job slot" in case["data"]["seen"]


def test_what_no_rule_covers_is_diagnosed_and_only_the_menu_is_carried_out(world):
    number = world.dataset()
    world.job(number)
    world.csub.alive.clear()  # its job is over
    world.sweep()
    (case,) = world.cases()
    assert case["rule"] == "diagnosis" and case["state"] == "working" and QUIET in case["data"]["seen"]
    ((key, spec),) = world.submitted
    evidence = Path(spec.workspace, "evidence")
    assert key == f"repair-case-{case['id']}-0" and spec.agent == "claude" and spec.allow_hosts == []
    assert "You are the diagnosing agent" in (evidence / "question.md").read_text()
    assert QUIET in (evidence / "case.md").read_text() and (evidence / "jobs" / "crops-1.json").is_file()
    assert json.loads((evidence / "run.json").read_text())["run_id"] == "run-1"
    world.sweep()
    assert len(world.submitted) == 1 and world.cases()[0]["state"] == "working"  # the job runs
    asked = [{"do": "cancel"}, {"do": "go", "note": "read the labels as zyx"}, {"do": "approve"}, {"do": "rm -rf"}]
    world.answer({"diagnosis": "the round waits on a signal that was lost", "cause": "defect", "remedies": asked})
    world.sweep()
    (case,) = world.cases()
    assert [step["do"] for step in case["data"]["steps"]] == ["diagnose", "cancel", "kill_jobs"]
    assert [step["do"] for step in case["data"]["plan"]] == ["go"]  # nothing that is not on the menu
    assert case["data"]["diagnosis"]["cause"] == "defect" and case["data"]["diagnosis"]["job"].startswith(
        "repair/case-"
    )
    (said,) = [
        entry["body"] for entry in world.timeline("dataset", number)["entries"] if "**Repair agent:**" in entry["body"]
    ]
    assert "Diagnosis (defect): the round waits on a signal that was lost" in said and "#job/repair/case-" in said
    world.temporal.runs.pop(number)
    world.stage("dataset", number, "cancelled")  # the round answered the cancel
    world.sweep()
    go = world.timeline("dataset", number)["actions"][-1]
    assert (go["action"], go["actor"], go["payload"]["note"]) == ("go", "repair-advice", "read the labels as zyx")
    spent = call(world.service, "GET", "/budgets")[1]["budgets"]
    assert [row["spent_usd"] for row in spent if row["root"].startswith("repair-")] == [0.5]


def test_a_diagnosis_that_proposes_nothing_says_what_a_person_must_do(world):
    world.activities.cfg.autonomy.price_factor = 0.1  # here a dollar Claude Code counts costs ten cents
    number = world.dataset()
    world.sweep()
    world.answer({"diagnosis": "the dataset has no labels at all", "cause": "data", "remedies": [], "needs": "drop it"})
    world.sweep()
    (case,) = world.cases()
    assert case["state"] == "gave-up" and case["data"]["needs"] == "drop it"
    (said,) = [
        entry["body"] for entry in world.timeline("dataset", number)["entries"] if "**Repair agent:**" in entry["body"]
    ]
    assert "Diagnosis (data): the dataset has no labels at all What it takes: drop it" in said  # once, in one entry
    spent = call(world.service, "GET", "/budgets")[1]["budgets"]  # the job counted 0.5
    assert [row["spent_usd"] for row in spent if row["root"].startswith("repair-")] == [pytest.approx(0.05)]
    assert repair_actions(world, number) == []


def test_a_defect_is_kept_on_its_case_when_no_repository_is_named(world):
    world.dataset()
    world.sweep()
    defect = {"title": "the look never fires", "evidence": "run.json has no timer"}
    world.answer(
        {
            "diagnosis": "a timer is missing",
            "cause": "defect",
            "remedies": [{"do": "wait", "hours": 1}],
            "defect": defect,
        }
    )
    world.sweep()
    (case,) = world.cases()
    reported = next(step for step in case["data"]["steps"] if step["do"] == "report_defect")
    assert reported["title"] == "the look never fires" and "no `repair.defects_repo`" in reported["result"]
    assert case["data"]["diagnosis"]["defect"]["evidence"] == "run.json has no timer"


def test_an_answer_that_cannot_be_read_ends_at_a_person(world):
    world.dataset()
    world.sweep()
    world.answer("I could not decide.")
    world.sweep()
    (case,) = world.cases()
    assert case["state"] == "gave-up" and "no answer that can be read" in case["data"]["needs"]


def test_a_diagnosis_waits_while_the_days_budget_is_spent(tmp_path, monkeypatch):
    world = World(tmp_path, monkeypatch, max_usd_per_day=1)  # one diagnosis may cost 2
    world.dataset()
    world.sweep()
    world.sweep(9.0)
    (case,) = world.cases()
    assert case["state"] == "working" and world.submitted == [] and "needs" not in case["data"]


def test_a_defect_is_filed_once_in_the_repository_named_for_it(tmp_path, monkeypatch):
    world = World(tmp_path, monkeypatch, defects_repo="o/code")
    defect = {"title": "The look never fires", "evidence": "run.json has no timer"}
    answer = {
        "diagnosis": "a timer is missing",
        "cause": "defect",
        "remedies": [{"do": "wait", "hours": 1}],
        "defect": defect,
    }
    for record in ("rec-a", "rec-b"):
        world.dataset(record)
    world.sweep()
    for _ in range(2):  # one diagnosis job at a time ends
        job = next(case["data"]["diagnosis_job"] for case in world.cases() if "diagnosis_job" in case["data"])
        Path(job["workspace"], "claude.json").write_text(
            json.dumps({"result": json.dumps(answer), "total_cost_usd": 0.1})
        )
        world.csub.alive.discard(job["id"])
        world.sweep()
    (filed,) = [issue for issue in world.issues.issues.values() if "title" in issue]
    assert filed["title"] == "repair agent: The look never fires" and "run.json has no timer" in filed["body"]
    assert [comment["body"].split(".")[0] for comment in world.issues.comments[filed["number"]]] == ["Seen again"]
    results = [
        step["result"] for case in world.cases() for step in case["data"]["steps"] if step["do"] == "report_defect"
    ]
    assert sorted(results) == [f"added to issue #{filed['number']}", f"filed as issue #{filed['number']}"]


# --- what the repair agent must not do (the review of the first build) ---


def test_a_job_of_a_round_at_a_persons_turn_is_not_left_over(world):
    number = world.dataset(stage="review")
    world.job(number, "judge-1")  # the crop judge runs after the stage was written
    world.sweep(0.5)
    assert world.cases() == [] and world.csub.killed == []


def test_a_go_the_round_has_not_answered_yet_is_neither_resolved_nor_not_helped(world):
    number = world.dataset(run=False)
    world.sweep()  # cancel, go: the subject reads `cancelled` until the new round writes its first stage
    world.sweep(3.2)
    assert world.cases()[0]["state"] == "waiting" and world.submitted == []
    world.temporal.queues["mia-data"] = False  # and while its worker is away nothing is concluded at all
    world.sweep(9.0)
    assert world.cases()[0]["state"] == "waiting"
    world.temporal.queues["mia-data"] = True
    world.sweep(9.0)  # six hours and nothing moved: the remedy did not help
    assert world.cases()[0]["state"] == "working" and "nothing changed in 2 h" in world.cases()[0]["data"]["seen"]
    world.sweep(9.2)
    assert len(world.submitted) == 1  # its diagnosis
    assert repair_actions(world, number) == ["cancel", "resume"]


def test_runs_that_freeze_one_after_another_are_a_finding_from_the_second_on(world):
    first = world.dataset("rec-a")
    world.temporal.runs[first] = {**RUN, "task": 40}
    world.sweep()
    assert world.temporal.terminated == [("dataset", first, "run-1")]
    second = world.dataset("rec-b")  # frozen by the same cause, due a pass later
    world.temporal.runs[second] = {**RUN, "task": 12}
    report = world.sweep()
    assert [finding["id"] for finding in report["findings"]] == ["tasks dataset"]
    assert world.temporal.terminated == [("dataset", first, "run-1")] and len(world.cases()) == 1


def test_a_step_that_fails_on_every_pass_ends_its_case_at_a_person(world):
    number = world.dataset(run=False)
    world.job(number)

    def refuse(job_ids):
        raise RuntimeError("csub: not_found")

    world.csub.kill = refuse
    report = world.sweep(3.0)
    assert any("csub: not_found" in error for error in report["errors"])
    (case,) = world.cases()
    assert case["state"] == "working" and [step["do"] for step in case["data"]["steps"]] == ["cancel"]  # kept
    world.sweep(6.0)
    (case,) = world.cases()
    assert case["state"] == "gave-up" and "kept failing for 2 h: csub: not_found" in case["data"]["needs"]


def test_an_issue_number_in_a_timeline_that_is_not_this_datasets_is_not_acted_on(world):
    number = world.dataset(run=False)
    world.stage("dataset", number, "blocked", "the agent wrote: see mia-snippets issue #99, autodev stopped")
    world.snippets.issue(99, number + 1, ["snippets:needs-human"], said=["agent job 1 ended EXIT (exit 1)"])
    world.sweep()
    (case,) = world.cases()
    assert case["rule"] == "diagnosis" and "party" not in case["data"]
    assert world.snippets.labels(99) == ["snippets:needs-human"] and len(world.snippets.comments[99]) == 1


def test_runs_are_not_judged_unrunnable_while_a_worker_owes_a_restart(world, monkeypatch):
    stray = {"namespace": "mia-buffers", "id": "new/1", "run_id": "run-0", "type": "MiaNewThing"}
    theirs = {
        "namespace": "mia-buffers",
        "id": "temporal-sys-scheduler:x",
        "run_id": "r",
        "type": "temporal-sys-scheduler-workflow",
    }
    world.temporal.open = [stray, theirs]
    worker(world.service, "PUT", "/workers/mia-buffers", {"commit": "a" * 40, "code": "0" * 16})
    report = world.sweep()
    assert [finding["id"] for finding in report["findings"]] == ["restart mia-buffers"] and world.cases() == []
    worker(world.service, "PUT", "/workers/mia-buffers", {"commit": "c" * 40, "code": "b" * 16})
    world.temporal.running = True
    world.sweep()
    assert [case["key"] for case in world.cases()] == ["mia-buffers/new/1"]  # ours by its name; never Temporal's own


def test_a_request_that_selects_its_datasets_is_never_run_again_by_the_repair_agent(world):
    import yaml

    from tests.test_buffers_api import SPEC_TEXT

    spec = yaml.safe_load(PREP_TEXT)
    spec.pop("records")
    spec["select"] = yaml.safe_load(SPEC_TEXT)["select"]
    request = act(world.service, "/prep", {"spec": yaml.safe_dump(spec)})[1]["number"]
    world.stage("prep", request, "requested")
    world.sweep()
    (case,) = world.cases()
    assert case["state"] == "gave-up" and "it selects its datasets" in case["data"]["needs"]
    assert repair_actions(world, request, "prep") == ["cancel"]


def gave_up(world, kind, key, plan):
    body = {"kind": kind, "key": key, "rule": "left over", "state": "gave-up", "data": {"plan": plan, "steps": []}}
    return worker(world.service, "POST", "/cases", body)[1]


def test_a_left_behind_job_the_agent_gave_up_on_is_resolved_once_it_is_gone(world):
    world.csub.alive.add("901")
    case = gave_up(world, "job", "issue-7/i7-e1/crops-1", [{"do": "kill_job", "job_id": "901", "address": "a"}])
    world.sweep()
    assert world.cases()[0]["state"] == "gave-up"  # the job still runs
    world.csub.alive.discard("901")
    world.sweep()
    (after,) = world.cases()
    assert (after["id"], after["state"], after["data"]["note"]) == (case["id"], "resolved", "it is gone")


def test_a_left_behind_run_the_agent_gave_up_on_stays_until_a_pass_that_looked_finds_it_gone(world):
    stray = {"namespace": "mia-buffers", "id": "old/1", "run_id": "run-0", "type": "MiaBufferPoll"}
    world.temporal.open = [stray]
    gave_up(world, "run", "mia-buffers/old/1", [{"do": "terminate"}])
    world.sweep()
    assert world.cases()[0]["state"] == "gave-up"  # it is still there
    world.temporal.open = []
    worker(world.service, "PUT", "/workers/mia-buffers", {"commit": "a" * 40, "code": "0" * 16})
    report = world.sweep()  # a worker owes a restart: open runs are not looked at, so nothing is known to be gone
    assert [finding["id"] for finding in report["findings"]] == ["restart mia-buffers"]
    assert world.cases()[0]["state"] == "gave-up"
    worker(world.service, "PUT", "/workers/mia-buffers", {"commit": "c" * 40, "code": "b" * 16})
    world.sweep()
    assert (world.cases()[0]["state"], world.cases()[0]["data"]["note"]) == ("resolved", "it is gone")


def test_a_case_that_gives_up_right_after_its_own_cancel_ends_once_the_round_answers(tmp_path, monkeypatch):
    """Review of the overview branch: the weekly limit refused the resume in the pass that sent the cancel. The
    case ended at the revision before the round wrote `cancelled`, so the dataset read `done` and was on no list."""
    world = World(tmp_path, monkeypatch, max_remedies=1)
    number = world.dataset(run=False)
    world.sweep()  # no run: cancel, resume (the one remedy of the week)
    world.temporal.runs[number] = dict(RUN)
    world.stage("dataset", number, "matching")  # the resumed round runs, and then writes nothing
    world.sweep(6.0)  # not helped: a diagnosis
    world.answer({"diagnosis": "it hangs", "cause": "unknown", "remedies": [{"do": "cancel"}, {"do": "go"}]})
    world.sweep(9.0)
    view = lambda: call(world.service, "GET", "/subjects/dataset/rec-a")[1]  # noqa: E731
    (case,) = world.cases()
    assert "started work on this subject 1 times" in case["data"]["needs"]
    assert (case["state"], view()["status"]) == ("working", "in repair")  # its cancel is not answered yet
    world.temporal.runs.pop(number, None)
    world.stage("dataset", number, "cancelled")  # the round answers the cancel
    world.sweep(9.2)
    (case,) = world.cases()
    assert case["state"] == "gave-up" and case["data"]["ended_revision"] == view()["revision"]
    assert (view()["phase"], view()["status"]) == ("done", "needs human")
    assert [row["key"] for row in call(world.service, "GET", "/subjects")[1]["subjects"]] == ["rec-a"]


def test_a_round_the_agent_ended_and_runs_nothing_after_needs_a_human(world):
    """Review of the overview branch: a diagnosis that proposed a cancel alone ended its case `resolved`, and the
    dataset rested at `cancelled` on no list, with what the diagnosis asked of a person dropped."""
    number = world.dataset(stage="matching")  # its workflow runs, and writes nothing for hours
    world.sweep()
    needs = "fix the record, then restart"
    world.answer(
        {"diagnosis": "the record has no labels", "cause": "data", "remedies": [{"do": "cancel"}], "needs": needs}
    )
    world.sweep()
    assert repair_actions(world, number) == ["cancel"]
    world.temporal.runs.pop(number, None)
    world.stage("dataset", number, "cancelled")
    world.sweep(3.2)
    (case,) = world.cases()
    view = call(world.service, "GET", "/subjects/dataset/rec-a")[1]
    assert (case["state"], case["data"]["needs"]) == ("gave-up", needs)
    assert (view["status"], view["repair"]["needs"]) == ("needs human", needs)
    said = [entry["body"] for entry in world.timeline("dataset", number)["entries"]]
    assert sum(f"could not repair this: {needs}" in body for body in said) == 1  # said once, not at each pass


def test_the_diagnosing_agent_is_told_where_the_round_stands_not_the_status_a_person_reads(tmp_path):
    from mia_buffers.diagnose import EVIDENCE_DIR, write_evidence

    subject = {"kind": "dataset", "key": "rec-a", "stage": "blocked", "phase": "stopped", "shelved": None}
    item = {"subject": {**subject, "status": "in repair"}, "entries": [], "actions": []}
    write_evidence(tmp_path, {"id": 1, "data": {"seen": "it stopped"}}, item, [], {})
    assert "at `blocked` (stopped)" in (tmp_path / EVIDENCE_DIR / "case.md").read_text()


# --- a failed stage (spec stage-failure-repair §5.1) ---


def test_a_failed_stage_opens_a_case_about_its_dataset_and_keeps_the_report(world):
    number = world.failed_row()
    (version,) = [buffer["id"] for buffer in world.activities.registry.buffers()]
    world.sweep()
    (case,) = world.cases()
    assert (case["kind"], case["number"], case["key"], case["rule"]) == ("dataset", number, "rec-a", "stage failed")
    (row,) = call(world.service, "GET", f"/buffers/{version}/datasets")[1]["datasets"]
    assert (case["data"]["buffer"], case["data"]["job"], case["data"]["artifact"]) == (version, row["job"], "a1")
    assert case["data"]["seen"] == f"failed to stage for buffer {version}: stage job 156179567 exited with code 1"
    assert (case_dir(world.cfg, case["id"]) / "stage.json").read_text() == STAGE_REPORT


def test_in_report_mode_a_failed_stage_opens_a_case_and_submits_nothing(tmp_path, monkeypatch):
    world = World(tmp_path, monkeypatch, mode="report")
    world.failed_row()
    report = world.sweep()
    (case,) = world.cases()
    assert case["rule"] == "stage failed" and report["opened"] == ["rec-a: stage failed: diagnose it"]
    assert world.submitted == []


def test_a_row_the_worker_holds_nothing_about_is_skipped(world):
    world.failed_row()
    world.held.clear()  # the round directory, its plan or its binding copy is gone
    report = world.sweep()
    assert world.cases() == [] and report["errors"] == []


def test_two_buffers_failing_one_dataset_open_one_case(world):
    world.failed_row()
    world.failed_row()
    assert len(world.activities.registry.buffers(record="rec-a")) == 2
    world.sweep()
    assert [case["rule"] for case in world.cases()] == ["stage failed"]


def test_a_worker_that_is_down_keeps_the_agent_off_failed_stages(world):
    world.failed_row()
    world.temporal.queues["mia-buffers"] = False
    report = world.sweep()
    assert [finding["id"] for finding in report["findings"]] == ["worker mia-buffers"] and world.cases() == []


def test_a_failed_stage_is_sighted_again_when_its_weekly_limit_has_passed(world):
    number = world.failed_row()
    for _ in range(3):
        data = {"seen": "it stopped", "diagnosis": {"cause": "data"}, "plan": [], "steps": []}
        world.service.ledger.open_case("dataset", number, "rec-a", "diagnosis", "resolved", data)
    world.sweep()
    assert [case["rule"] for case in world.cases()] == ["diagnosis"] * 3
    world.sweep(8 * 24.0)  # the board as it was
    assert [case["rule"] for case in world.cases()] == ["stage failed"] + ["diagnosis"] * 3


def test_a_failed_row_is_never_sighted_after_thirty_days(world):
    world.failed_row()
    world.sweep()
    assert [case["rule"] for case in world.cases()] == ["stage failed"]
    with world.service.ledger._transaction() as db:
        db.execute("DELETE FROM cases")  # the case is out of the 30-day read
    world.sweep(31 * 24.0)  # the board as it was
    assert world.cases() == []


def test_a_failed_row_whose_case_ended_is_not_read_again(world):
    world.failed_row()
    world.sweep()
    world.answer(stage_answer("passing"))
    world.sweep()
    assert world.cases()[0]["state"] == "resolved"
    held, asked = world.activities.failed_stage, []
    world.activities.failed_stage = lambda *about: asked.append(about) or held(*about)
    world.sweep(6.0)
    assert asked == []


def test_a_damaged_round_older_than_thirty_days_adds_no_error(world):
    world.failed_row()

    def damaged(round_id, record, job_key):
        raise RuntimeError("the round's plan cannot be read")

    world.activities.failed_stage = damaged
    report = world.sweep(31 * 24.0)
    assert report["errors"] == [] and world.cases() == []


# --- a failed stage's case carried out (spec stage-failure-repair §5.2–§5.4) ---

NOTE = "Failed to stage for buffer i1-e1 (filters labelled). The reader raised on gt/055_gt.tif: samples differ."
WRONG_FILES = "the record names files the deposit does not hold"


def stage_answer(cause, remedies=(), needs="", **more):
    """What a diagnosing agent answers about a failed stage."""
    return {
        "diagnosis": f"the stage failed ({cause})",
        "cause": cause,
        "remedies": list(remedies),
        "needs": needs,
        **more,
    }


def repair_entries(world, number):
    return [
        entry["body"] for entry in world.timeline("dataset", number)["entries"] if "**Repair agent:**" in entry["body"]
    ]


def dataset_status(world, record="rec-a"):
    return call(world.service, "GET", f"/subjects/dataset/{record}")[1]["status"]


def test_a_binding_at_fault_is_run_again_with_the_diagnosis_as_its_note(world):
    from mia_buffers.diagnose import STAGE_QUESTION

    number = world.failed_row()
    revision = world.timeline("dataset", number)["subject"]["revision"]
    world.sweep()
    ((_, spec),) = world.submitted
    evidence = Path(spec.workspace, "evidence")
    assert (evidence / "question.md").read_text() == STAGE_QUESTION
    assert (evidence / "stage" / "stage.json").read_text() == STAGE_REPORT
    world.answer(stage_answer("data", [{"do": "go", "note": NOTE}]))
    registry, sent = world.activities.registry, []
    send = registry.send_action
    registry.send_action = lambda path, action, **fields: sent.append(fields) or send(path, action, **fields)
    world.sweep()
    go = world.timeline("dataset", number)["actions"][-1]
    assert (go["action"], go["actor"], go["payload"]["note"]) == ("go", "repair-advice", NOTE)
    assert [fields["revision"] for fields in sent] == [revision]  # buffer-api checks it and does not store it
    start, diagnosis = repair_entries(world, number)
    assert "failed to stage for buffer" in start and "Doing: diagnose it." in start
    assert "Diagnosis (data): the stage failed (data) Doing: run it again from the beginning." in diagnosis
    assert world.cases()[0]["state"] == "waiting"


def test_a_cause_in_the_definition_runs_nothing_and_resolves_the_case(world):
    number = world.failed_row()
    world.sweep()
    world.answer(stage_answer("definition"))
    world.sweep()
    (case,) = world.cases()
    assert case["state"] == "resolved" and case["data"]["left"]["state"] == "resolved"
    assert repair_actions(world, number) == [] and dataset_status(world) == "done"
    assert "Nothing is run." in repair_entries(world, number)[-1] and world.temporal.sent[-1][2] != "retry"
    assert case["data"]["left"]["text"] == case["data"]["note"] == "the stage failed (definition)"  # the diagnosis


@pytest.mark.parametrize("cause", ["passing", "service"])
def test_a_cause_that_may_be_over_sends_the_buffer_a_retry_for_the_dataset(world, cause):
    """Spec stage-retries §5.5: the same job may pass now, so the buffer stages the dataset again. The retry
    names the dataset and the job the case is about, goes to the buffer as `repair`, and is a step that starts
    work; nothing is asked of the dataset, which stays prepared and at `done`."""
    from mia_buffers.repair import STARTS_WORK

    number = world.failed_row()
    world.sweep()
    world.answer(stage_answer(cause))
    registry, sent = world.activities.registry, []
    send = registry.send_action
    registry.send_action = lambda path, action, **fields: sent.append(fields) or send(path, action, **fields)
    world.sweep()
    (case,) = world.cases()
    assert case["state"] == "resolved" and case["data"]["left"]["state"] == "resolved"
    kind, spec, signal, asked = world.temporal.sent[-1]
    assert [fields["revision"] for fields in sent] == [world.timeline("buffer", spec)["subject"]["revision"]]
    assert (kind, signal) == ("buffer", "retry") and asked == ["rec-a", case["data"]["job"], case["data"]["buffer"]]
    retry = world.timeline("buffer", spec)["actions"][-1]
    assert (retry["action"], retry["actor"], retry["state"]) == ("retry", "repair", "sent")
    assert repair_actions(world, number) == [] and dataset_status(world) == "done"
    assert "Doing: stage it again in its buffer." in repair_entries(world, number)[-1]
    assert [step["do"] for step in case["data"]["steps"]] == ["diagnose", "retry", "leave"] and "retry" in STARTS_WORK
    assert case["data"]["left"]["text"] == f"the stage failed ({cause})"


def test_a_retry_about_a_job_the_dataset_has_left_behind_is_not_sent(world):
    """While the diagnosis ran, a person sent the dataset back and its next attempt failed for another reason.
    The diagnosis is about the first job: the row is another job's now, and nothing is sent."""
    number = world.failed_row()
    world.sweep()
    world.answer(stage_answer("passing"))
    first = world.cases()[0]
    row = {"status": "failed", "reason": "raw 0: voxel size unknown", "job": first["data"]["job"] + "-a1"}
    assert worker(world.service, "PUT", f"/buffers/{first['data']['buffer']}/datasets/rec-a", row)[0] == 200
    world.sweep()
    states = {case["id"]: case["state"] for case in world.cases()}
    assert states[first["id"]] == "dropped" and "retry" not in [sent[2] for sent in world.temporal.sent]
    assert "Nothing was run: the round it failed in is over." in repair_entries(world, number)[-1]


def test_a_diagnosis_that_needs_a_person_drops_the_case_and_the_dataset_stays_done(world):
    number = world.failed_row()
    world.sweep()
    world.answer(stage_answer("record", needs=WRONG_FILES))
    world.sweep()
    (case,) = world.cases()
    assert (case["state"], case["data"]["note"], case["data"]["left"]) == (
        "dropped",
        WRONG_FILES,
        {"state": "dropped", "text": WRONG_FILES},
    )
    assert f"What it would take: {WRONG_FILES}" in repair_entries(world, number)[-1]
    assert dataset_status(world) == "done" and repair_actions(world, number) == []
    assert not any("could not repair this" in body for body in repair_entries(world, number))


def test_a_diagnosis_that_contradicts_itself_runs_nothing(world):
    number = world.failed_row()
    world.sweep()
    world.answer(stage_answer("passing", [{"do": "go", "note": NOTE}]))
    world.sweep()
    (case,) = world.cases()
    assert case["state"] == "resolved" and repair_actions(world, number) == []


def test_an_unreadable_answer_about_a_failed_stage_drops_the_case(world):
    number = world.failed_row()
    world.sweep()
    world.answer("I could not decide.")
    world.sweep()
    (case,) = world.cases()
    assert (case["state"], case["data"]["note"]) == ("dropped", "the diagnosis left no answer that can be read")
    assert "needs" not in case["data"] and dataset_status(world) == "done"
    assert not any("could not repair this" in body for body in repair_entries(world, number))
    assert "Nothing was run: the diagnosis left no answer that can be read." in repair_entries(world, number)[-1]


def test_a_go_the_dataset_no_longer_takes_drops_the_case(world):
    number = world.failed_row()
    world.sweep()
    world.answer(stage_answer("data", [{"do": "go", "note": NOTE}]))

    async def collected(job_id, workspace, heartbeat):  # while the job is collected, a person's round reaches review
        world.stage("dataset", number, "review")

    world.activities.jobs.wait = collected
    world.sweep()
    (case,) = world.cases()
    assert case["state"] == "dropped" and repair_actions(world, number) == []
    assert not any("could not repair this" in body for body in repair_entries(world, number))


def test_a_go_nothing_takes_up_drops_the_case_and_the_dataset_stays_done(world):
    number = world.failed_row()
    world.sweep()
    world.answer(stage_answer("data", [{"do": "go", "note": NOTE}]))
    world.sweep()
    assert world.cases()[0]["state"] == "waiting" and repair_actions(world, number) == ["go"]
    world.sweep(6.0)  # three hours after the go, and no round wrote a stage
    (case,) = world.cases()
    assert (case["state"], case["data"]["note"]) == ("dropped", "nothing changed in 2 h after the `go`")
    assert "Nothing was run: nothing changed in 2 h after the `go`." in repair_entries(world, number)[-1]
    assert dataset_status(world) == "done"


def test_a_round_cancelled_before_the_diagnosis_takes_its_case_with_it(tmp_path, monkeypatch):
    world = World(tmp_path, monkeypatch, max_usd_per_day=0)  # no diagnosis can be paid for: it waits
    number = world.failed_row()
    (version,) = [buffer["id"] for buffer in world.activities.registry.buffers()]
    world.sweep()
    assert world.cases()[0]["state"] == "working" and world.submitted == []
    assert worker(world.service, "POST", f"/buffers/{version}/events", {"kind": "retired"})[0] == 200
    world.sweep()
    (case,) = world.cases()
    assert (case["state"], case["data"]["note"]) == ("dropped", "the round it failed in is over")
    assert world.submitted == [] and repair_actions(world, number) == []
    assert "Nothing was run: the round it failed in is over." in repair_entries(world, number)[-1]


def test_a_round_cancelled_during_the_diagnosis_sends_no_go(world):
    number = world.failed_row()
    (version,) = [buffer["id"] for buffer in world.activities.registry.buffers()]
    world.sweep()
    assert worker(world.service, "POST", f"/buffers/{version}/events", {"kind": "retired"})[0] == 200
    world.answer(stage_answer("data", [{"do": "go", "note": NOTE}]))
    world.sweep()
    spent = call(world.service, "GET", "/budgets")[1]["budgets"]
    assert [row["spent_usd"] for row in spent if row["root"].startswith("repair-")] == [0.5]
    (case,) = world.cases()
    assert (case["state"], case["data"]["note"]) == ("dropped", "the round it failed in is over")
    assert repair_actions(world, number) == []
    assert "Nothing was run: the round it failed in is over." in repair_entries(world, number)[-1]


def test_a_dataset_somebody_ran_before_the_agent_acted_resolves_the_case(world):
    number = world.failed_row()
    world.sweep()  # its diagnosis is submitted
    assert act(world.service, "/datasets/rec-a/actions", {"action": "go"})[0] == 202  # a person, on the page
    world.stage("dataset", number, "matching")
    world.answer(stage_answer("data", [{"do": "go", "note": NOTE}]))
    world.sweep()
    (case,) = world.cases()
    assert (case["state"], case["data"]["note"]) == ("resolved", "it moved on by itself")
    assert repair_actions(world, number) == []


def test_a_rework_that_stops_ends_the_case_and_is_sighted_as_a_stopped_dataset(world):
    number = world.failed_row()
    world.sweep()
    world.answer(stage_answer("data", [{"do": "go", "note": NOTE}]))
    world.sweep()
    world.stage("dataset", number, "failed", "fetch failed: read timed out after 300 s")
    world.sweep(6.0)
    (case,) = world.cases()
    assert case["state"] == "gave-up" and dataset_status(world) == "needs human"
    world.sweep(9.0)
    new, old = world.cases()
    assert old["id"] == case["id"] and new["rule"] != "stage failed" and new["data"]["what"] == "stopped"


@pytest.mark.parametrize(("cause", "opened"), [("definition", 0), ("passing", 1), ("service", 1)])
def test_a_conclusion_is_not_asked_for_again_by_the_next_round(world, cause, opened):
    world.failed_row()
    world.sweep()
    world.answer(stage_answer(cause))
    world.sweep()
    world.failed_row()  # another buffer's round fails a new job of the same artifact
    world.sweep(6.0)
    assert [case["rule"] for case in world.cases()] == ["stage failed"] * (1 + opened)


def test_a_defect_found_in_a_failed_stage_is_reported_and_the_dataset_left(world):
    world.failed_row()
    world.sweep()
    defect = {"title": "the stage drops the label array", "evidence": "the report has no label array"}
    world.answer(stage_answer("defect", defect=defect))
    world.sweep()
    (case,) = world.cases()
    assert [step["do"] for step in case["data"]["steps"]] == ["diagnose", "report_defect", "leave"]
    assert case["state"] == "dropped" and case["data"]["left"]["state"] == "dropped"


def test_a_round_whose_files_are_gone_drops_its_case(tmp_path, monkeypatch):
    world = World(tmp_path, monkeypatch, max_usd_per_day=0)  # no diagnosis can be paid for: it waits
    world.failed_row()
    world.sweep()
    world.held.clear()  # the round directory, its plan or its binding copy is gone
    world.sweep()
    (case,) = world.cases()
    assert (case["state"], case["data"]["note"]) == (
        "dropped",
        "the worker no longer holds the files of the round it failed in",
    )
    assert world.submitted == []


def test_a_diagnosis_that_keeps_failing_drops_its_case_and_the_dataset_stays_done(tmp_path, monkeypatch):
    world = World(tmp_path, monkeypatch, max_usd_per_day=0)
    world.failed_row()
    world.sweep()

    def damaged(round_id, record, job_key):
        raise RuntimeError("the round's plan cannot be read")

    world.activities.failed_stage = damaged
    world.sweep(6.0)
    (case,) = world.cases()
    assert (
        case["state"] == "dropped" and "kept failing for 2 h: the round's plan cannot be read" in case["data"]["note"]
    )
    assert dataset_status(world) == "done"


GATEWAY = GatewayCfg(url="https://gateway.example.org", key_file="/keys/mia/key", claude_code="/programs/cc/claude")


def _answers(monkeypatch, error=None):
    """What the gateway says when the repair agent asks for its models: a list, or `error`."""

    def models(gateway):
        if error is not None:
            raise error
        return ["vendor/model"]

    monkeypatch.setattr(sweep_module, "models", models)


@pytest.mark.parametrize(
    ("error", "said"),
    [
        (GatewayRefused("gateway.example.org answered 401"), "the model gateway refuses the installation's key"),
        (GatewayDown("gateway.example.org gave no model list (URLError)"), "the model gateway does not answer"),
    ],
)
def test_a_gateway_that_gives_no_model_list_keeps_the_repair_agent_off_every_subject(world, monkeypatch, error, said):
    world.dataset(run=False)
    world.cfg.gateway = GATEWAY
    _answers(monkeypatch, error)
    report = world.sweep()
    assert [(finding["id"], finding["text"]) for finding in report["findings"]] == [("gateway", said)]
    assert world.cases() == []
    _answers(monkeypatch)  # the key was replaced, or the gateway is back: nothing is restarted
    report = world.sweep()
    assert report["findings"] == [] and world.cases() != []


def test_an_installation_with_no_gateway_asks_nobody(world, monkeypatch):
    monkeypatch.setattr(sweep_module, "models", lambda gateway: pytest.fail("asked"))
    assert world.sweep()["findings"] == []
