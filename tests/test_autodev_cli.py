import pytest
from layout_helpers import layout_of

from autodev.cli import main, proxy_target


def test_proxy_target_from_sandbox_env():
    assert proxy_target({"https_proxy": "http://127.0.0.1:41234"}) == "127.0.0.1:41234"
    assert proxy_target({"HTTPS_PROXY": "http://127.0.0.1:9"}) == "127.0.0.1:9"
    assert proxy_target({}) is None


def test_help_lists_commands(capsys):
    with pytest.raises(SystemExit) as e:
        main(["--help"])
    assert e.value.code == 0
    out = capsys.readouterr().out
    for cmd in ("check", "init-labels", "worker", "schedule"):
        assert cmd in out
    assert "restart" not in out and "attach" not in out


def test_csub_problems_roots_are_path_prefixes():
    from pathlib import Path
    from types import SimpleNamespace

    from autodev.cli import _csub_problems

    cfg = SimpleNamespace(
        agent=SimpleNamespace(allow_hosts=[]), paths=SimpleNamespace(work_root=Path("/x/work2")), gateway=None
    )
    hosts = ["api.anthropic.com", "claude.ai", "platform.claude.com"]
    probe = SimpleNamespace(agents=["claude"], allowed_hosts=hosts, allowed_roots=["/x/work"], env_allow=["MIA_*"])
    assert any("allowed_roots" in m for m in _csub_problems(cfg, probe))
    probe.allowed_roots = ["/x"]
    assert _csub_problems(cfg, probe) == []


def test_csub_problems_name_the_variables_every_job_is_given():
    from pathlib import Path
    from types import SimpleNamespace

    from autodev.cli import _csub_problems

    cfg = SimpleNamespace(
        agent=SimpleNamespace(allow_hosts=[]), paths=SimpleNamespace(work_root=Path("/x/work")), gateway=None
    )
    probe = SimpleNamespace(agents=["claude"], allowed_hosts=[], allowed_roots=["/x"], env_allow=["ANTHROPIC_*"])
    assert _csub_problems(cfg, probe) == [
        "env not allowed: MIA_HARNESS_TRANSFERS_DIR, MIA_HARNESS_USER_AGENT "
        '(broker.toml [broker]: add "MIA_HARNESS_*" to env_allow)'
    ]
    probe.env_allow = ["MIA_HARNESS_*"]
    assert _csub_problems(cfg, probe) == []


def test_csub_problems_with_a_gateway_ask_for_its_host_and_directories_and_for_no_claude_mode():
    """`check` on a gateway installation: `mia up` wants the policy's [agents] table empty, so the check may not
    ask for the Claude mode; what an agent job needs there is the gateway's host and its two directories."""
    from pathlib import Path
    from types import SimpleNamespace

    from autodev.cli import _csub_problems

    gateway = SimpleNamespace(
        host="gateway.example.org", key_file=Path("/x/key/key"), claude_code=Path("/x/program/claude")
    )
    cfg = SimpleNamespace(
        agent=SimpleNamespace(allow_hosts=[]), paths=SimpleNamespace(work_root=Path("/x/work")), gateway=gateway
    )
    probe = SimpleNamespace(
        agents=[], allowed_hosts=["gateway.example.org"], allowed_roots=["/x"], env_allow=["MIA_HARNESS_*"]
    )
    assert _csub_problems(cfg, probe) == []
    probe.allowed_hosts = []
    assert _csub_problems(cfg, probe) == ["gateway host not allowed: gateway.example.org (`mia up` adds it)"]
    probe.allowed_hosts, probe.allowed_roots = ["gateway.example.org"], ["/x/work", "/x/key"]
    assert _csub_problems(cfg, probe) == ["gateway.claude_code: /x/program is not under allowed_roots"]
    probe.allowed_roots, probe.agents = ["/x"], ["claude"]
    assert _csub_problems(cfg, probe) == [
        "agent mode permitted: claude (with a gateway the policy's [agents] table is empty)"
    ]


async def test_apply_schedule_updates_when_the_server_says_already_registered():
    """A plain ALREADY_EXISTS (no WorkflowExecutionAlreadyStartedFailure detail, as newer servers and the proxy
    answer) must lead to an update, like the SDK's ScheduleAlreadyRunningError does."""
    from temporalio.client import ScheduleAlreadyRunningError
    from temporalio.service import RPCError, RPCStatusCode

    from autodev.cli import apply_schedule

    class Handle:
        updates: list = []
        deleted: list = []
        broken = False  # True: the server's scheduler workflow has a failed task; describe/update fail

        async def update(self, fn):
            if self.broken:
                raise RPCError(
                    "Unable to query workflow due to Workflow Task in failed state.",
                    RPCStatusCode.FAILED_PRECONDITION,
                    b"",
                )
            self.updates.append(fn)

        async def delete(self):
            Handle.deleted.append(1)
            Handle.broken = False

    class Client:
        def __init__(self, error):
            self.error, self.created = error, []

        async def create_schedule(self, schedule_id, schedule):
            if self.error:
                error, self.error = self.error, None  # exists once; after a delete the create succeeds
                raise error
            self.created.append(schedule_id)

        def get_workflow_handle(self, *_):
            raise AssertionError

        def get_schedule_handle(self, schedule_id):
            return Handle()

    plain = RPCError('schedule "autodev-x-poll" is already registered', RPCStatusCode.ALREADY_EXISTS, b"")
    assert await apply_schedule(Client(plain), "autodev-x-poll", object()) == "updated"
    assert await apply_schedule(Client(ScheduleAlreadyRunningError()), "autodev-x-poll", object()) == "updated"
    assert len(Handle.updates) == 2
    fresh = Client(None)
    assert await apply_schedule(fresh, "autodev-x-poll", object()) == "created" and fresh.created == ["autodev-x-poll"]
    with pytest.raises(RPCError):  # a non-transient failure surfaces at once
        await apply_schedule(Client(RPCError("no", RPCStatusCode.PERMISSION_DENIED, b"")), "autodev-x-poll", object())
    Handle.broken = True  # the schedule exists but its scheduler workflow is wedged: delete it and create afresh
    wedged = Client(plain)
    assert await apply_schedule(wedged, "autodev-x-poll", object()) == "recreated"
    assert Handle.deleted == [1] and wedged.created == ["autodev-x-poll"] and len(Handle.updates) == 2


async def test_apply_schedule_retries_a_server_that_is_still_starting_instead_of_deleting(monkeypatch):
    """Right after `temporal server start-dev` the update fails with "shard status unknown" (INTERNAL) and the
    namespace cache answers NOT_FOUND for a namespace that exists: transient, never a reason to delete the schedule."""
    from temporalio.service import RPCError, RPCStatusCode

    from autodev import cli
    from autodev.cli import apply_schedule

    monkeypatch.setattr(cli, "SCHEDULE_RETRY_SECONDS", 0)
    starting = [
        RPCError("shard status unknown", RPCStatusCode.INTERNAL, b""),
        RPCError("Namespace default is not found.", RPCStatusCode.NOT_FOUND, b""),
        RPCError("connection refused", RPCStatusCode.UNAVAILABLE, b""),
    ]

    class Handle:
        updated = 0
        deleted = 0

        async def update(self, fn):
            if starting:
                raise starting.pop(0)
            Handle.updated += 1

        async def delete(self):
            Handle.deleted += 1

    class Client:
        created: list = []

        async def create_schedule(self, schedule_id, schedule):
            raise RPCError("already registered", RPCStatusCode.ALREADY_EXISTS, b"")

        def get_schedule_handle(self, schedule_id):
            return Handle()

    assert await apply_schedule(Client(), "autodev-x-poll", object()) == "updated"
    assert Handle.updated == 1 and Handle.deleted == 0 and not starting

    starting[:] = [RPCError("shard status unknown", RPCStatusCode.INTERNAL, b"")] * 5
    with pytest.raises(RPCError, match="shard status unknown"):  # still down after the last attempt: surfaces
        await apply_schedule(Client(), "autodev-x-poll", object(), attempts=3)
    assert Handle.deleted == 0


async def test_an_autodev_worker_says_what_code_it_started_on(tmp_path):
    """Incident 2026-11-17: the repair agent compares the code of every worker that reports, and the autodev workers
    (this repo's and the snippets one) reported nothing, so one on old code was never named."""
    import asyncio

    from autodev.cli import report_code
    from mia_core.checkout import code_digest, head_commit

    calls = []

    class Registry:
        def put_worker(self, service, commit, code):
            calls.append((service, commit, code))

    report = report_code(Registry(), "snippets", layout_of(tmp_path))
    assert isinstance(report, asyncio.Task)
    await report
    assert calls == [("snippets", head_commit(), code_digest())]
    assert report_code(None, "snippets", tmp_path) is None  # a deployment with no buffer-api has nobody to tell


def test_every_worker_entry_point_reports_its_code():
    """A worker that does not report is one the repair agent cannot see."""
    import inspect

    import autodev.cli
    import mia_buffers.cli
    import mia_data.cli

    for module in (autodev.cli, mia_data.cli, mia_buffers.cli):
        source = inspect.getsource(module)
        assert "job_workers(" in source and "report_worker(" in source, module.__name__
