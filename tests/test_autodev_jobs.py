import asyncio
import gzip
import json
import subprocess
import threading
import time
from types import SimpleNamespace

import pytest
from layout_helpers import layout_of
from test_autodev_agent import FakeCsub

from autodev.jobs import BROKER_CALLS, CsubJobs, JobSpec, through_gateway
from mia_core import jobrecord
from mia_core.config import GatewayCfg
from mia_data.crop_test import describe_failure
from mia_data.models import JobDone


def _jobs(tmp_path, fake):
    return CsubJobs("dep", tmp_path / "ids", client_factory=lambda: fake, poll_s=0)


async def test_submit_once_per_key(tmp_path):
    fake = FakeCsub()
    spec = JobSpec("j", "true", str(tmp_path / "ws"), 10)
    assert await _jobs(tmp_path, fake).submit("k1", spec) == "777"
    assert (tmp_path / "ids" / "k1.id").read_text() == "777"
    fresh = CsubJobs("dep", tmp_path / "ids", client_factory=lambda: pytest.fail("client used"))
    assert await fresh.submit("k1", spec) == "777" and len(fake.submitted) == 1


async def test_find_says_whether_a_key_has_a_job_and_submits_nothing(tmp_path):
    workspace = tmp_path / "ws"
    fake, spec = FakeCsub(), JobSpec("j", "true", str(workspace), 10)
    jobs = _jobs(tmp_path, fake)
    assert jobs.find("k1", str(workspace)) is None and fake.submitted == []
    fake.existing = [SimpleNamespace(job_id="55", cwd=str(workspace))]  # submitted by a worker that wrote no id file
    assert jobs.find("k1", str(workspace)) == ("55", False) and not (tmp_path / "ids" / "k1.id").exists()
    assert await jobs.submit("k1", spec) == "55" and fake.submitted == []  # the submit records the job it finds
    fake.existing = []
    assert jobs.find("k1", str(workspace)) == ("55", True)


async def test_overlapping_submits_of_one_key_start_one_job(tmp_path):
    """An attempt cancelled while csub answers and the attempt after it: the second waits and finds the id."""

    class Watched:
        """The key's lock, which says when a second call waits for it."""

        def __init__(self):
            self.lock, self.waited_for = threading.Lock(), threading.Event()

        def __enter__(self):
            if not self.lock.acquire(blocking=False):
                self.waited_for.set()
                self.lock.acquire()

        def __exit__(self, *error):
            self.lock.release()

    class SlowCsub(FakeCsub):
        def submit(self, spec):
            assert watched.waited_for.wait(10)  # csub answers once the second call waits for the first
            return super().submit(spec)

    fake, spec, watched = SlowCsub(), JobSpec("j", "true", str(tmp_path / "ws"), 10), Watched()
    jobs = _jobs(tmp_path, fake)
    jobs._submitting["k1"] = watched
    assert await asyncio.gather(jobs.submit("k1", spec), jobs.submit("k1", spec)) == ["777", "777"]
    assert len(fake.submitted) == 1


async def test_a_spec_factory_may_be_sync_or_async(tmp_path):
    fake = FakeCsub()

    async def async_spec():
        return JobSpec("j", "true", str(tmp_path / "ws"), 10)

    assert await _jobs(tmp_path, fake).submit("k1", async_spec) == "777"
    assert await _jobs(tmp_path, fake).submit("k2", lambda: JobSpec("j", "true", str(tmp_path / "ws"), 10)) == "777"
    assert len(fake.submitted) == 2


async def test_reattach_by_cwd(tmp_path):
    ws = tmp_path / "ws"
    fake = FakeCsub(
        existing=[SimpleNamespace(job_id="555", cwd="/elsewhere"), SimpleNamespace(job_id="556", cwd=str(ws))]
    )
    assert await _jobs(tmp_path, fake).submit("k1", JobSpec("j", "true", str(ws), 10)) == "556"
    assert fake.submitted == [] and (tmp_path / "ids" / "k1.id").read_text() == "556"


async def test_a_pattern_goes_to_csub_as_its_domain_and_stays_in_the_harness_list(tmp_path):
    fake, ws = FakeCsub(), str(tmp_path / "ws")
    hosts = ["zenodo.org", "*.dl.example.org", "dl.example.org"]
    env = {"MIA_HARNESS_ALLOWED_HOSTS": ",".join(hosts)}
    await _jobs(tmp_path, fake).submit("k1", JobSpec("harness", "true", ws, 30, allow_hosts=hosts, env=env))
    sent = fake.submitted[0]
    assert sent["allow_hosts"] == ["zenodo.org", "dl.example.org"]
    assert sent["env"]["MIA_HARNESS_ALLOWED_HOSTS"] == "zenodo.org,*.dl.example.org,dl.example.org"


async def test_plain_job_spec(tmp_path):
    fake = FakeCsub()
    ws = str(tmp_path / "ws")
    await _jobs(tmp_path, fake).submit(
        "k1",
        JobSpec(
            "harness",
            "echo hi",
            ws,
            30,
            cpus=2,
            mem_mb=8000,
            allow_hosts=["pypi.org"],
            ro_mounts=["/data", "/tools"],
            env={"A": "1"},
        ),
    )
    s = fake.submitted[0]
    assert (
        s["agent"] is None
        and s["env"] == {"A": "1", "MIA_HARNESS_TRANSFERS_DIR": f"{ws}/transfers"}
        and s["session"] == "dep"
        and s["cwd"] == ws
    )
    assert s["mounts"] == [
        {"path": ws, "mode": "rw"},
        {"path": "/data", "mode": "ro"},
        {"path": "/tools", "mode": "ro"},
    ]
    assert (s["name"], s["command"], s["cpus"], s["mem_mb"], s["walltime_min"], s["allow_hosts"]) == (
        "harness",
        "echo hi",
        2,
        8000,
        30,
        ["pypi.org"],
    )


async def test_rw_mounts_follow_the_workspace(tmp_path):
    fake = FakeCsub()
    ws = str(tmp_path / "ws")
    await _jobs(tmp_path, fake).submit("k1", JobSpec("j", "true", ws, 10, ro_mounts=["/ro"], rw_mounts=["/cache"]))
    assert fake.submitted[0]["mounts"] == [
        {"path": ws, "mode": "rw"},
        {"path": "/cache", "mode": "rw"},
        {"path": "/ro", "mode": "ro"},
    ]


@pytest.mark.parametrize("key", ["../x", "", "a/b", "x" * 121])
async def test_bad_key_rejected(tmp_path, key):
    with pytest.raises(ValueError):
        await _jobs(tmp_path, FakeCsub()).submit(key, JobSpec("j", "true", str(tmp_path), 10))
    assert not (tmp_path / "ids").exists()


async def test_wait_reads_exit_code_when_csub_forgot_the_job(tmp_path):
    (tmp_path / "exit_code").write_text("3\n")
    out = await _jobs(tmp_path, FakeCsub(states=["UNKNOWN"])).wait("777", str(tmp_path), lambda s: None)
    assert (out.state, out.exit_code) == ("EXIT", 3)


async def test_an_ended_job_keeps_its_files_and_loses_what_the_harness_downloaded(tmp_path):
    ws, elsewhere = tmp_path / "ws", tmp_path / "elsewhere"
    gone = [ws / "cache-private", ws / "catalog" / "cache-private", ws / "staging" / "blocks", ws / "run" / "staging"]
    kept = [elsewhere, ws / "catalog" / "staging" / "docs"]  # a `staging` that is not the harness's block cache
    for folder in gone + kept:
        folder.mkdir(parents=True)
        (folder / "block").write_bytes(b"x" * 10)
    (ws / "run" / "staging" / "block").unlink()  # an empty one, as a command leaves it before its first read
    (ws / "exit_code").write_text("0\n")
    (ws / "crops").mkdir()
    (ws / "crops" / "cache-private").symlink_to(elsewhere)  # a job's link is not followed
    await _jobs(tmp_path, FakeCsub(states=["DONE"])).wait("777", str(ws), lambda s: None)
    assert not any(path.exists() for path in (ws / "cache-private", ws / "catalog" / "cache-private"))
    assert not (ws / "staging").exists() and not (ws / "run" / "staging").exists()
    assert (ws / "exit_code").exists() and all((folder / "block").exists() for folder in kept)


async def test_recorded_id_skips_building_the_spec(tmp_path, monkeypatch):
    from autodev_helpers import K, make_cfg

    from autodev.agent import AgentJobs
    from autodev.models import Workspace

    j = AgentJobs(make_cfg(tmp_path), client_factory=lambda: pytest.fail("client used"))
    (j.cfg.paths.state_dir / "jobs").mkdir(parents=True)
    (j.cfg.paths.state_dir / "jobs" / f"issue-7-{K}-r1.id").write_text("444")
    assert (await j.submit(7, K, 1, Workspace(str(tmp_path), "a", "b"))).job_id == "444"


async def test_wait_kills_the_job_when_the_heartbeat_loses_the_lock(tmp_path):
    from mia_core.locks import LockLost

    fake = FakeCsub(states=["RUN", "RUN", "DONE"])
    beats = []

    def heartbeat(state):
        beats.append(state)
        if len(beats) == 2:
            raise LockLost("raw", "rec", "me")

    with pytest.raises(LockLost):
        await _jobs(tmp_path, fake).wait("777", str(tmp_path), heartbeat)
    assert fake.killed == ["777"] and beats == ["RUN", "RUN"]


async def test_wait_kills_even_when_the_lock_is_lost_on_the_terminal_poll(tmp_path):
    from mia_core.locks import LockLost

    fake = FakeCsub(states=["DONE"])

    def heartbeat(state):
        raise LockLost("raw", "rec", "me")

    with pytest.raises(LockLost):
        await _jobs(tmp_path, fake).wait("777", str(tmp_path), heartbeat)
    assert fake.killed == ["777"]  # harmless on a finished job; the wait still fails, so nothing is read from it


def _record(root, where):
    return json.loads(gzip.decompress((root / "_jobs" / f"{where}.json.gz").read_bytes()))


async def test_a_job_leaves_its_record_in_two_halves(tmp_path, monkeypatch):
    root, ws = tmp_path / "work", tmp_path / "work" / "issue-1" / "r1" / "match-1"
    ws.mkdir(parents=True)
    (ws / "prompt.md").write_text("the prompt")
    (ws / "claude.jsonl").write_text('{"type": "assistant", "message": {"content": [{"type": "text", "text": "hi"}]}}')
    jobs = CsubJobs("dep", tmp_path / "ids", client_factory=lambda: FakeCsub(), paths=layout_of(root))
    spec = JobSpec(
        "j",
        "claude -p …",
        str(ws),
        10,
        env={"KEY": "v-secret"},
        prompt_file="prompt.md",
        transcript_file="claude.jsonl",
    )
    job_id = await jobs.submit("k1", spec)
    first = _record(root, "issue-1/r1/match-1")
    assert (first["service"], first["key"], first["job_id"]) == ("dep", "k1", "777")
    assert first["request"]["command"] == "claude -p …" and first["request"]["env"] == [
        "KEY",
        "MIA_HARNESS_TRANSFERS_DIR",
    ]
    assert first["submit"]["job_id"] == "777" and "outcome" not in first
    done = await jobs.wait(job_id, str(ws), lambda state: None)
    record = _record(root, "issue-1/r1/match-1")
    assert record["outcome"]["state"] == done.state == "DONE" and record["outcome"]["exit_reason"] is None
    assert "usage" not in record and done.exit_reason == ""  # this csub reports no figures and LSF ended nothing
    assert record["agent"]["prompt"] == "the prompt" and record["agent"]["turns"] == [
        {"role": "assistant", "text": "hi"}
    ]
    assert b"v-secret" not in gzip.decompress((root / "_jobs" / "issue-1/r1/match-1.json.gz").read_bytes())


async def test_a_job_found_by_its_workspace_records_the_request_alone(tmp_path):
    root, ws = tmp_path / "work", tmp_path / "work" / "ws"
    fake = FakeCsub(existing=[SimpleNamespace(job_id="556", cwd=str(ws))])
    jobs = CsubJobs("dep", tmp_path / "ids", client_factory=lambda: fake, paths=layout_of(root))
    assert await jobs.submit("k1", JobSpec("j", "true", str(ws), 10)) == "556"
    record = _record(root, "ws")
    assert record["job_id"] == "556" and record["submit"] is None and record["request"]["command"] == "true"


async def test_a_job_lsf_ended_says_why_and_what_it_used(tmp_path):
    """The crop job of a whole-slide dataset, killed at its memory limit before it printed a line: exit 130 and
    empty logs said nothing, LSF's own reason and its figures do."""
    killed = "TERM_MEMLIMIT: job killed after reaching LSF memory usage limit"

    class KilledCsub(FakeCsub):
        def status(self, ids=None):
            if ids is None:
                return self.existing
            return [
                SimpleNamespace(
                    job_id=ids[0],
                    state="EXIT",
                    exit_code=130,
                    exit_reason=killed,
                    max_mem_mb=16076.8,
                    mem_limit_mb=15360.0,
                    terminal=True,
                )
            ]

    root, ws = tmp_path / "work", tmp_path / "work" / "issue-1" / "r1" / "crop-1"
    ws.mkdir(parents=True)
    jobs = CsubJobs("dep", tmp_path / "ids", client_factory=lambda: KilledCsub(), paths=layout_of(root))
    done = await jobs.wait(
        await jobs.submit("k1", JobSpec("j", "harness crop", str(ws), 10)), str(ws), lambda state: None
    )
    assert (done.state, done.exit_code, done.exit_reason) == ("EXIT", 130, killed)
    record = _record(root, "issue-1/r1/crop-1")
    assert record["outcome"]["exit_reason"] == killed
    assert record["usage"] == {"max_mem": "16076.8 MB", "memlimit": "15360.0 MB"}
    assert describe_failure("crop", JobDone(done.job_id, done.state, done.exit_code, exit_reason=done.exit_reason)) == (
        f"crop job 777 ended EXIT (exit 130; LSF: {killed})"
    )
    assert describe_failure("crop", JobDone("5", "EXIT", 1)) == "crop job 5 ended EXIT (exit 1)"


async def test_a_record_that_cannot_be_written_harms_neither_submit_nor_wait(tmp_path, monkeypatch):
    def broken(*args, **kwargs):
        raise OSError("disk full")

    monkeypatch.setattr(jobrecord, "write_atomic", broken)
    root, ws = tmp_path / "work", tmp_path / "work" / "ws"
    ws.mkdir(parents=True)
    jobs = CsubJobs("dep", tmp_path / "ids", client_factory=lambda: FakeCsub(), paths=layout_of(root))
    job_id = await jobs.submit("k1", JobSpec("j", "true", str(ws), 10))
    assert job_id == "777" and (await jobs.wait(job_id, str(ws), lambda state: None)).state == "DONE"
    assert not (root / "_jobs").exists()


@pytest.mark.parametrize("writable", ["work", "work/_jobs", "work/_jobs/issue-1"])
async def test_no_job_gets_the_records_writable(tmp_path, writable):
    root = tmp_path / "work"
    jobs = CsubJobs("dep", tmp_path / "ids", client_factory=lambda: pytest.fail("client used"), paths=layout_of(root))
    with pytest.raises(ValueError, match="holds the job records"):
        await jobs.submit("k1", JobSpec("j", "true", str(root / "ws"), 10, rw_mounts=[str(tmp_path / writable)]))
    with pytest.raises(ValueError, match="holds the job records"):
        await jobs.submit("k2", JobSpec("j", "true", str(tmp_path / writable), 10))


def _row(minute, **fields):
    return json.dumps({"minute": minute, "host": "a.org", "requests": 1, "bytes": 5, "answers": {"206": 1}, **fields})


async def test_every_job_is_told_where_its_transfers_go(tmp_path):
    fake, ws = FakeCsub(), str(tmp_path / "ws")
    await _jobs(tmp_path, fake).submit("k1", JobSpec("j", "true", ws, 10))
    assert fake.submitted[0]["env"] == {"MIA_HARNESS_TRANSFERS_DIR": f"{ws}/transfers"}


async def test_a_jobs_transfers_go_to_its_record_and_to_the_sink(tmp_path, monkeypatch):
    root, ws = tmp_path / "work", tmp_path / "work" / "r1" / "stage-1"
    (ws / "transfers").mkdir(parents=True)
    (ws / "transfers" / "5-1.jsonl").write_text(_row(int(time.time() // 60)))
    jobs, given = CsubJobs("dep", tmp_path / "ids", client_factory=lambda: FakeCsub(), paths=layout_of(root)), []
    jobs.transfers_sink = lambda where, rows, service: given.append((where, rows, service))
    job_id = await jobs.submit("k1", JobSpec("j", "true", str(ws), 10, allow_hosts=["a.org"]))
    await jobs.wait(job_id, str(ws), lambda state: None)
    record = _record(root, "r1/stage-1")
    assert record["transfers"][0]["bytes"] == 5 and record["transfers_dropped"] == 0
    assert given == [("r1/stage-1", record["transfers"], "dep")]
    jobs.transfers_sink = lambda *args: 1 / 0
    assert (await jobs.wait(job_id, str(ws), lambda state: None)).state == "DONE"  # a sink that raises


async def test_a_job_with_no_transfers_delivers_an_empty_list(tmp_path):
    """Spec host-slots §5.5: the ledger learns that a job's transfers arrived also when the job carried nothing,
    so a minute in which it held a slot is not mistaken for one whose rows are still to come."""
    root, ws = tmp_path / "work", tmp_path / "work" / "r1" / "judge-1"
    ws.mkdir(parents=True)
    jobs, given = CsubJobs("dep", tmp_path / "ids", client_factory=lambda: FakeCsub(), paths=layout_of(root)), []
    jobs.transfers_sink = lambda where, rows, service: given.append((where, rows, service))
    job_id = await jobs.submit("k1", JobSpec("j", "true", str(ws), 10))
    await jobs.wait(job_id, str(ws), lambda state: None)
    assert given == [("r1/judge-1", [], "dep")]


async def test_transfers_nobody_could_read_are_not_delivered_as_none(tmp_path, monkeypatch):
    """A job whose transfer files could not be read was delivered as one that carried nothing, and the minutes
    it held a host's slot counted as evidence that the host held up: a learned limit could rise on them."""
    from mia_core import jobrecord

    monkeypatch.setattr(jobrecord, "collect", lambda *args: 1 / 0)
    root, ws = tmp_path / "work", tmp_path / "work" / "r1" / "stage-1"
    ws.mkdir(parents=True)
    jobs, given = CsubJobs("dep", tmp_path / "ids", client_factory=lambda: FakeCsub(), paths=layout_of(root)), []
    jobs.transfers_sink = lambda where, rows, service: given.append((where, rows, service))
    job_id = await jobs.submit("k1", JobSpec("j", "true", str(ws), 10, allow_hosts=["a.org"]))
    assert (await jobs.wait(job_id, str(ws), lambda state: None)).state == "DONE"
    assert given == [] and _record(root, "r1/stage-1")["transfers_refused"]


async def test_a_job_found_again_keeps_the_minutes_before_it_was_found(tmp_path, monkeypatch):
    root, ws = tmp_path / "work", tmp_path / "work" / "r1" / "stage-1"
    (ws / "transfers").mkdir(parents=True)
    (ws / "transfers" / "5-1.jsonl").write_text(_row(int(time.time() // 60) - 30))  # half an hour ago
    fake = FakeCsub(existing=[SimpleNamespace(job_id="556", cwd=str(ws))])
    jobs = CsubJobs("dep", tmp_path / "ids", client_factory=lambda: fake, paths=layout_of(root))
    job_id = await jobs.submit("k1", JobSpec("j", "true", str(ws), 10, allow_hosts=["a.org"]))  # found, not sent
    await jobs.wait(job_id, str(ws), lambda state: None)
    assert fake.submitted == [] and len(_record(root, "r1/stage-1")["transfers"]) == 1


class ManyJobs:
    """A cluster of several jobs: each status call is kept, and answers for every job it names with the state
    of that call (the last state from then on)."""

    def __init__(self, states=("RUN", "DONE"), error=None):
        self.states, self.calls, self.error = list(states), [], error

    def status(self, ids):
        self.calls.append(sorted(ids))
        if self.error:
            raise self.error
        state = self.states.pop(0) if len(self.states) > 1 else self.states[0]
        return [SimpleNamespace(job_id=job, state=state, exit_code=0, terminal=state == "DONE") for job in ids]


async def test_jobs_waited_for_at_once_share_each_status_call(tmp_path):
    """Incident 2026-12-14: 147 rounds each asked the broker for their own job's status and for a submit, and
    the broker's socket refused what it had no place for."""
    cluster = ManyJobs()
    jobs = _jobs(tmp_path, cluster)
    outcomes = await asyncio.gather(*(jobs.wait(job, str(tmp_path / job), lambda state: None) for job in "abc"))
    assert [outcome.state for outcome in outcomes] == ["DONE"] * 3
    assert cluster.calls == [["a", "b", "c"], ["a", "b", "c"]]  # one call per poll, never one per job


async def test_a_status_call_that_fails_fails_the_waits_it_was_for(tmp_path):
    jobs = _jobs(tmp_path, ManyJobs(error=OSError("broker down")))
    waits = (jobs.wait(job, str(tmp_path / job), lambda state: None) for job in "ab")
    failures = await asyncio.gather(*waits, return_exceptions=True)
    assert [str(failure) for failure in failures] == ["broker down"] * 2


async def test_a_cancelled_wait_leaves_the_others_their_poll(tmp_path):
    sleeping, wake = asyncio.Event(), asyncio.Event()

    async def sleep(seconds):
        sleeping.set()
        await wake.wait()

    jobs = CsubJobs("dep", tmp_path / "ids", client_factory=lambda: ManyJobs(), sleep=sleep)
    first, second = (asyncio.ensure_future(jobs.wait(job, str(tmp_path / job), lambda state: None)) for job in "ab")
    await sleeping.wait()  # both jobs run, and both waits sleep until the poll they share
    first.cancel()
    wake.set()
    assert (await second).state == "DONE"
    assert first.cancelled()


def test_a_job_runner_has_few_calls_at_the_broker_at_once(tmp_path):
    entered, go, counting = threading.Semaphore(0), threading.Event(), threading.Lock()
    inside = peak = 0

    def probe():
        nonlocal inside, peak
        with counting:
            inside += 1
            peak = max(peak, inside)
        entered.release()
        assert go.wait(10)
        with counting:
            inside -= 1

    client = _jobs(tmp_path, SimpleNamespace(probe=probe, session="dep")).client
    callers = [threading.Thread(target=client.probe) for _ in range(3 * BROKER_CALLS)]
    for caller in callers:
        caller.start()
    for _ in range(BROKER_CALLS):
        assert entered.acquire(timeout=10)
    go.set()  # the calls at the broker answer, and the ones that waited take their turn
    for caller in callers:
        caller.join(10)
    assert peak == BROKER_CALLS and client.session == "dep"


GATEWAY = GatewayCfg(url="https://gateway.example.org", key_file="/keys/mia/key", claude_code="/programs/cc/claude")
TEST_KEY = "sk-TESTKEY0000000000000000"


def test_agent_job_through_the_gateway():
    spec = JobSpec(
        "j",
        "claude -p hi",
        "/work/j",
        10,
        allow_hosts=["data.example.org"],
        agent="claude",
        env={"MIA_HARNESS_ALLOWED_HOSTS": "data.example.org"},
    )
    given = through_gateway(spec, GATEWAY)
    assert given.agent is None
    assert given.ro_mounts == ["/keys/mia", "/programs/cc"]
    assert given.allow_hosts == ["data.example.org", "gateway.example.org"]
    assert given.env == spec.env
    assert given.command.endswith("claude -p hi") and "/keys/mia/key" in given.command
    assert through_gateway(given, GATEWAY) == given  # applied twice changes nothing more
    assert spec.agent == "claude" and spec.ro_mounts == [] and spec.allow_hosts == ["data.example.org"]


def test_judge_has_the_gateway_and_no_other_host():
    assert through_gateway(JobSpec("j", "c", "/w", 10, agent="claude"), GATEWAY).allow_hosts == ["gateway.example.org"]


def test_a_mount_or_host_the_job_already_has_is_named_once():
    spec = JobSpec(
        "j",
        "c",
        "/w",
        10,
        allow_hosts=["gateway.example.org", "a.example.org"],
        ro_mounts=["/keys/mia"],
        agent="claude",
    )
    given = through_gateway(spec, GATEWAY)
    assert given.ro_mounts == ["/keys/mia", "/programs/cc"]
    assert given.allow_hosts == ["a.example.org", "gateway.example.org"]


@pytest.mark.parametrize("gateway, agent", [(None, "claude"), (GATEWAY, None)])
def test_left_as_it_is(gateway, agent):
    spec = JobSpec("j", "c", "/w", 10, allow_hosts=["data.example.org"], agent=agent)
    assert through_gateway(spec, gateway) == spec


def _gateway_at(tmp_path):
    """A gateway whose key file exists and holds the test key and a newline."""
    (tmp_path / "keys").mkdir()
    (tmp_path / "keys" / "key").write_text(TEST_KEY + "\n")
    return GatewayCfg(
        url="https://gateway.example.org", key_file=tmp_path / "keys" / "key", claude_code=tmp_path / "cc" / "claude"
    )


async def test_a_submitted_agent_job_asks_for_the_gateway_and_holds_no_key(tmp_path):
    fake, gateway = FakeCsub(), _gateway_at(tmp_path)
    jobs = CsubJobs("dep", tmp_path / "ids", client_factory=lambda: fake, poll_s=0, gateway=gateway)
    await jobs.submit("k1", JobSpec("j", "claude -p hi", str(tmp_path / "ws"), 10, agent="claude"))
    request = fake.submitted[0]
    assert request["agent"] is None and request["allow_hosts"] == ["gateway.example.org"]
    read_only = [mount["path"] for mount in request["mounts"] if mount["mode"] == "ro"]
    assert read_only == [str(tmp_path / "keys"), str(tmp_path / "cc")]
    assert TEST_KEY not in json.dumps(request)


async def test_a_job_that_is_no_agent_is_submitted_as_it_was(tmp_path):
    fake = FakeCsub()
    jobs = CsubJobs("dep", tmp_path / "ids", client_factory=lambda: fake, poll_s=0, gateway=_gateway_at(tmp_path))
    await jobs.submit("k1", JobSpec("j", "true", str(tmp_path / "ws"), 10, allow_hosts=["data.example.org"]))
    request = fake.submitted[0]
    assert request["command"] == "true" and request["allow_hosts"] == ["data.example.org"]
    assert [mount["mode"] for mount in request["mounts"]] == ["rw"]


def _run_prefix(gateway, tail):
    """Run what an agent job's command starts with, then `tail`, as the job's shell does."""
    command = through_gateway(JobSpec("j", tail, "/w", 10, agent="claude"), gateway).command
    return subprocess.run(["/bin/sh", "-c", command], capture_output=True, text=True, timeout=30)


def test_the_command_reads_the_key_from_its_file(tmp_path):
    gateway = _gateway_at(tmp_path)
    ran = _run_prefix(gateway, 'printf "%s|%s|%s" "$ANTHROPIC_AUTH_TOKEN" "$ANTHROPIC_BASE_URL" "${PATH%%:*}"')
    assert ran.returncode == 0
    assert ran.stdout == f"{TEST_KEY}|https://gateway.example.org|{tmp_path / 'cc'}"


@pytest.mark.parametrize("content", [None, "", " \n"])
def test_a_key_that_cannot_be_read_ends_the_job_before_its_command(tmp_path, content):
    gateway = _gateway_at(tmp_path)
    if content is None:
        gateway.key_file.unlink()
    else:
        gateway.key_file.write_text(content)
    ran = _run_prefix(gateway, "echo reached")
    assert ran.returncode == 1 and "reached" not in ran.stdout and "the gateway's key cannot be read" in ran.stderr
