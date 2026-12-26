"""mia_ops.services against a fake tmux / temporal CLI: subprocess.run is replaced by a recorder."""

import json
import re
import shlex
import subprocess
import tomllib
from pathlib import Path
from types import SimpleNamespace

import pytest

from mia_core.gateway import GatewayDown, GatewayRefused
from mia_core.hosts import allowed_patterns
from mia_ops import services
from mia_ops.manifest import load_manifest
from mia_ops.services import Stack, Temporal

API_URL = "http://buffer-host.example.org:8765"


def write_mia_yaml(
    tmp_path,
    address="localhost:7233",
    managed=True,
    token_mode=0o600,
    local_root=None,
    csub=None,
    url=API_URL,
    gateway=None,
):
    """A mia.yaml; `local_root=""` leaves the key out; `csub` is the text of a csub block, `gateway` that of a
    gateway block, with which each autodev has the budget a gateway requires."""
    budget = ", agent: {max_budget_usd: 5}" if gateway else ""
    (tmp_path / "token").write_text("t" * 64)
    (tmp_path / "token").chmod(token_mode)
    (tmp_path / "harness").mkdir(exist_ok=True)
    local = tmp_path / "local" if local_root is None else local_root
    paths = (
        f"state_root: {tmp_path}/state, work_root: {tmp_path}/w, storage_root: {tmp_path}/store, "
        f"staged_root: {tmp_path}/staged" + (f", local_root: {local}" if local else "")
    )
    (tmp_path / "mia.yaml").write_text(
        f"temporal: {{managed: {str(managed).lower()}, state_dir: {tmp_path}/temporal, address: {address}}}\n"
        f"github: {{auth: token, token_file: {tmp_path}/token, catalog_repo: o/c, snippets_repo: o/s}}\n"
        f"paths: {{{paths}}}\nharness: {{dir: {tmp_path}/harness}}\n"
        f"service: {{url: {url}, token_file: {tmp_path}/token}}\n"
        "services:\n"
        f"  autodev: {{app: autodev, github: {{repo: o/r}}, temporal: {{namespace: autodev}}{budget}}}\n"
        f"  snippets: {{app: autodev, github: {{repo: o/s2}}{budget}}}\n"
        "  mia-data: {app: mia-data, github: {data_repo: o/d}, temporal: {namespace: mia-data}}\n"
        "  mia-buffers: {app: mia-buffers, github: {buffers_repo: o/b, datasets_repo: o/d}, "
        "temporal: {namespace: mia-buffers}}\n"
        + (f"csub: {csub}\n" if csub else "")
        + (f"gateway: {gateway}\n" if gateway else "")
    )
    return tmp_path / "mia.yaml"


def make_stack(tmp_path, **kw):
    """The stack of the mia.yaml that `write_mia_yaml` writes: four services, one of each app and a second autodev."""
    manifest = load_manifest(write_mia_yaml(tmp_path, **kw))
    manifest.sandbox_dir = tmp_path / "sandbox"
    return Stack(manifest)


@pytest.fixture
def fake(monkeypatch, tmp_path):
    """Records every subprocess.run; tmux sessions and Temporal health are simulated."""
    state = SimpleNamespace(calls=[], running=set(), healthy=False, namespace_rc=0, windows="  worker: alive\n")
    state.worker_starts, state.api_starts, state.workers = True, True, ""  # workers: what pgrep finds
    state.probe_rc, state.probe_err = 0, ""  # what `csub probe` through a relay's socket answers
    monkeypatch.setattr(services, "CSUB", tmp_path / "csub")  # the file exists only in the tests that need it
    monkeypatch.setattr(services, "worker_started", lambda svc, since: state.worker_starts)
    monkeypatch.setattr(services, "api_started", lambda svc, endpoint: state.api_starts)
    for name in ("python", "csub-broker"):
        (tmp_path / name).write_text("#!/bin/sh\n")
        (tmp_path / name).chmod(0o755)
    (tmp_path / "sandbox").mkdir()
    (tmp_path / "sandbox/sandbox-run.sh").write_text("#!/bin/sh\n")
    (tmp_path / "sandbox/sandbox-run.sh").chmod(0o755)
    monkeypatch.setattr(services, "PY", tmp_path / "python")
    monkeypatch.setattr(services, "BROKER", tmp_path / "csub-broker")
    monkeypatch.setattr(services, "SCRATCH", tmp_path / "scratch")
    monkeypatch.setattr(services.shutil, "which", lambda name: "/usr/bin/temporal")
    monkeypatch.setattr(services.time, "sleep", lambda s: None)
    monkeypatch.setenv("USER", "me")
    monkeypatch.setenv("HOME", str(tmp_path))
    (tmp_path / ".config/csub").mkdir(parents=True)
    (tmp_path / ".config/csub/broker.toml").write_text('[sandbox]\nallowed_hosts = ["github.com"]\n')
    monkeypatch.delenv("TEMPORAL_ADDRESS", raising=False)
    monkeypatch.setattr(services, "require_local_dir", lambda p: p.mkdir(parents=True, exist_ok=True))

    def run(argv, **kw):
        argv = [str(a) for a in argv] if isinstance(argv, list) else argv
        state.calls.append((argv, kw))
        rc = 0
        if isinstance(argv, list) and argv[0] == "tmux":
            if argv[1] == "has-session":
                rc = 0 if argv[3].lstrip("=") in state.running else 1
            elif argv[1] == "new-session":
                state.running.add(argv[argv.index("-s") + 1])
                if argv[argv.index("-s") + 1] == "temporal":
                    state.healthy = True
                command = argv[argv.index("-n") + 2]
                if " relay " in command and (found := re.search(r"(\S+/csub\.sock)", command)):
                    state.stale_sock = Path(found.group(1)).exists()  # a socket a dead relay left behind?
                    Path(found.group(1)).parent.mkdir(parents=True, exist_ok=True)
                    Path(found.group(1)).touch()  # the relay serves its socket
            elif argv[1] == "kill-session":
                state.running.discard(argv[3].lstrip("="))
                if argv[3] == "=temporal":
                    state.healthy = False
            elif argv[1] == "list-panes":
                return subprocess.CompletedProcess(argv, 0, stdout="4242\n", stderr="")
        elif isinstance(argv, list) and argv[0] == "pgrep":
            return subprocess.CompletedProcess(argv, 0, stdout=state.workers, stderr="")
        elif isinstance(argv, list) and argv[-1:] == ["probe"]:
            return subprocess.CompletedProcess(argv, state.probe_rc, stdout="", stderr=state.probe_err)
        elif isinstance(argv, list) and argv[0] == "/usr/bin/temporal":
            if argv[1:4] == ["operator", "cluster", "health"]:
                rc = 0 if state.healthy else 1
            elif argv[1:4] == ["operator", "namespace", "describe"]:
                rc = 1  # never exists, so create always runs
            elif argv[1:4] == ["operator", "namespace", "create"]:
                rc = state.namespace_rc
        if kw.get("check") and rc:
            raise subprocess.CalledProcessError(rc, argv)
        return subprocess.CompletedProcess(argv, rc, stdout=state.windows, stderr="")

    monkeypatch.setattr(services.subprocess, "run", run)
    return state


def tmux_calls(fake, verb):
    return [c for c, _ in fake.calls if c[:2] == ["tmux", verb]]


# ---- Stack


def test_stack_loads_each_service_with_its_app(tmp_path, fake):
    s = make_stack(tmp_path)
    assert list(s.services) == ["autodev", "snippets", "mia-data", "mia-buffers"]
    assert s.temporal_address == "localhost:7233"
    assert s.services["mia-data"].cfg.harness.dir == tmp_path / "harness"
    assert s.services["autodev"].secret == tmp_path / "token"
    assert s.services["autodev"].run == tmp_path / "scratch/me/autodev"


def test_stack_rejects_disagreeing_temporal_addresses(tmp_path, fake):
    path = write_mia_yaml(tmp_path)
    path.write_text(path.read_text().replace("{namespace: mia-data}", "{namespace: mia-data, address: other:1}"))
    with pytest.raises(SystemExit, match="disagree"):
        Stack(load_manifest(path))


def test_select(tmp_path, fake):
    s = make_stack(tmp_path)
    want_t, picked = s.select([])
    assert want_t and [p.name for p in picked] == ["autodev", "snippets", "mia-data", "mia-buffers"]
    want_t, picked = s.select(["mia-data"])
    assert not want_t and [p.name for p in picked] == ["mia-data"]
    assert s.select(["temporal"]) == (True, [])
    with pytest.raises(SystemExit, match="unknown service"):
        s.select(["nope"])


# ---- Temporal


def test_temporal_host_from_address(tmp_path, fake):
    assert Temporal(make_stack(tmp_path, address="temporal.k8s.svc:7233")).host == "temporal.k8s.svc"
    assert Temporal(make_stack(tmp_path, address="temporal.k8s.svc")).host == "temporal.k8s.svc"


def test_managed_up_starts_dev_server_and_waits(tmp_path, fake):
    t = Temporal(make_stack(tmp_path))
    t.up()
    (session,) = tmux_calls(fake, "new-session")
    assert session[session.index("-s") + 1] == "temporal" and "start-dev" in session[-1]
    assert str(tmp_path / "temporal/temporal.db") in session[-1]
    assert t.status() == "running"
    t.up()  # idempotent: healthy, so no second session
    assert len(tmux_calls(fake, "new-session")) == 1


def test_managed_down_and_external_status(tmp_path, fake):
    t = Temporal(make_stack(tmp_path))
    assert t.status() == "stopped"
    fake.healthy = True  # started by hand
    assert t.status() == "external"
    t.up()
    assert not tmux_calls(fake, "new-session")
    assert t.down(explicit=False) == 0 and not tmux_calls(fake, "kill-session")


def test_unmanaged_never_touches_temporal(tmp_path, fake, capsys):
    t = Temporal(make_stack(tmp_path, managed=False))
    assert t.status() == "external (unreachable)"
    with pytest.raises(SystemExit, match="unreachable"):
        t.up()
    assert not tmux_calls(fake, "new-session")
    fake.healthy = True
    assert t.status() == "external (healthy)"
    t.up()
    assert t.down(explicit=False) == 0 and "left alone" in capsys.readouterr().out
    with pytest.raises(SystemExit, match="external"):
        t.down(explicit=True)
    assert not tmux_calls(fake, "kill-session")


def test_unmanaged_needs_cli_on_path(tmp_path, fake, monkeypatch):
    monkeypatch.setattr(services.shutil, "which", lambda name: None)
    with pytest.raises(SystemExit, match="PATH"):
        Temporal(make_stack(tmp_path, managed=False)).cli()


def test_ensure_namespace_creates_then_waits(tmp_path, fake):
    fake.healthy = True
    Temporal(make_stack(tmp_path)).ensure_namespace("autodev")
    verbs = [c[1:4] for c, _ in fake.calls if c[0] == "/usr/bin/temporal"]
    assert ["operator", "namespace", "create"] in verbs and ["workflow", "list", "-n"] in verbs


def test_ensure_namespace_failure_is_one_line(tmp_path, fake):
    fake.healthy, fake.namespace_rc = True, 1
    with pytest.raises(SystemExit, match="could not create namespace"):
        Temporal(make_stack(tmp_path)).ensure_namespace("autodev")


# ---- service_up


def worker_command(fake, session):
    (call,) = [
        c
        for c, _ in fake.calls
        if c[:2] == ["tmux", "new-window"]
        and c[c.index("-t") + 1] == f"={session}"
        and c[c.index("-n") + 1] == "worker"
    ]
    return call[call.index("-n") + 2]


def schedule_calls(fake):
    return [
        (c, kw)
        for c, kw in fake.calls
        if c[1] == "-m"
        and c[2] in ("autodev.cli", "mia_data.cli", "mia_buffers.cli")
        and c[3:5] == ["schedule", "apply"]
    ]


def test_up_starts_temporal_then_broker_and_worker(tmp_path, fake):
    s = make_stack(tmp_path)
    t = Temporal(s)
    assert services.service_up(s.services["autodev"], s, t) == 0
    sessions = [c[c.index("-s") + 1] for c in tmux_calls(fake, "new-session")]
    assert sessions == ["temporal", "autodev"]
    broker_call = tmux_calls(fake, "new-session")[1]
    broker = broker_call[broker_call.index("-n") + 2]
    assert broker_call[-5:] == [";", "set-option", "-w", "remain-on-exit", "on"]  # a dead broker stays, marked dead
    assert "csub-broker" in broker and f"{tmp_path}/scratch/me/autodev/csub.sock" in broker and "broker.log" in broker
    worker = worker_command(fake, "autodev")
    for piece in (
        f"--ro {services.PROJECT_DIR}",
        f"--ro {tmp_path}/mia.yaml",
        f"--ro {tmp_path}/token",
        f"--rw {tmp_path}/w",
        f"--rw {tmp_path}/scratch/me/autodev",
        "--allow github.com --allow api.github.com --allow localhost",
        f"MIA_SERVICE=autodev MIA_CONFIG={tmp_path}/mia.yaml",
        f"CSUB_TRANSPORT=unix CSUB_SOCKET={tmp_path}/scratch/me/autodev/csub.sock AUTODEV_TEMPORAL_VIA_PROXY=1",
        "-m autodev.cli worker",
    ):
        assert piece in worker, piece
    assert worker.startswith(f"cd {tmp_path}/state/autodev &&")
    assert "harness" not in worker
    ((argv, kw),) = schedule_calls(fake)
    assert kw["env"]["MIA_SERVICE"] == "autodev" and kw["env"]["MIA_CONFIG"] == f"{tmp_path}/mia.yaml"
    assert (tmp_path / "state/autodev/logs").is_dir() and (tmp_path / "state/autodev-host/logs").is_dir()


def test_up_mia_data_mounts_harness_and_storage(tmp_path, fake):
    s = make_stack(tmp_path)
    services.service_up(s.services["mia-data"], s, Temporal(s))
    worker = worker_command(fake, "mia-data")
    assert f"--ro {tmp_path}/harness" in worker and f"--rw {tmp_path}/store" in worker
    assert "MIA_DATA_TEMPORAL_VIA_PROXY=1" in worker
    assert "-m mia_data.cli worker" in worker and (tmp_path / "store").is_dir()


def test_up_allows_remote_temporal_host(tmp_path, fake):
    s = make_stack(tmp_path, managed=False, address="temporal.k8s.svc:7233")
    fake.healthy = True
    services.service_up(s.services["autodev"], s, Temporal(s))
    assert "--allow temporal.k8s.svc" in worker_command(fake, "autodev")
    assert [c[c.index("-s") + 1] for c in tmux_calls(fake, "new-session")] == ["autodev"]


def test_up_with_external_temporal_down_starts_nothing(tmp_path, fake):
    s = make_stack(tmp_path, managed=False)
    with pytest.raises(SystemExit, match="unreachable"):
        services.service_up(s.services["autodev"], s, Temporal(s))
    assert not tmux_calls(fake, "new-session")


def test_up_fails_when_the_worker_does_not_start(tmp_path, fake, capsys):
    s = make_stack(tmp_path)
    fake.worker_starts, fake.windows = False, "  broker: alive\n  worker: dead\n"
    assert services.service_up(s.services["autodev"], s, Temporal(s)) == 1
    assert "read -p" not in worker_command(fake, "autodev")  # nothing holds an exited worker's window alive
    err = capsys.readouterr().err
    assert "autodev: NOT RUNNING: its worker exited" in err and "mia logs autodev" in err
    fake.windows = "  broker: alive\n  worker: alive\n"  # alive, but Temporal never saw it poll
    fake.running.discard("autodev")
    assert services.service_up(s.services["autodev"], s, Temporal(s)) == 1
    assert "its worker has not polled Temporal in 90 s" in capsys.readouterr().err
    fake.windows = "  broker: alive\n  worker: dead\n"  # a later `up` on that session says so too
    assert services.service_up(s.services["autodev"], s, Temporal(s)) == 1
    assert "its worker has exited: mia restart autodev" in capsys.readouterr().err


def test_up_when_running_only_reapplies_schedule(tmp_path, fake, capsys):
    s = make_stack(tmp_path)
    fake.running.add("autodev")
    fake.healthy = True
    assert services.service_up(s.services["autodev"], s, Temporal(s)) == 0
    assert not tmux_calls(fake, "new-session") and len(schedule_calls(fake)) == 1
    assert "already running" in capsys.readouterr().out


@pytest.mark.parametrize("missing", ["python", "csub-broker", "sandbox/sandbox-run.sh"])
def test_up_refuses_without_prerequisites(tmp_path, fake, missing):
    s = make_stack(tmp_path)
    (tmp_path / missing).unlink()
    with pytest.raises(SystemExit, match=missing.split("/")[-1]):
        services.service_up(s.services["autodev"], s, Temporal(s))
    assert not tmux_calls(fake, "new-session")


def test_up_refuses_missing_secret(tmp_path, fake):
    s = make_stack(tmp_path)
    svc = s.services["autodev"]
    svc.cfg.github.token_file = None
    with pytest.raises(SystemExit, match="token_file"):
        services.service_up(svc, s, Temporal(s))


# ---- final review fixes


def test_status_never_downloads_the_cli(tmp_path, fake, monkeypatch):
    monkeypatch.setattr(services.shutil, "which", lambda name: None)
    assert Temporal(make_stack(tmp_path)).status() == "stopped"
    assert not [c for c, kw in fake.calls if kw.get("shell")], "a status check must not run curl"
    assert not (tmp_path / "temporal/bin/temporal").exists()


def test_stack_rejects_services_sharing_a_state_dir(tmp_path, fake):
    path = write_mia_yaml(tmp_path)
    own = f"github: {{repo: o/s2}}, paths: {{state_dir: {tmp_path}/state/autodev}}"
    path.write_text(path.read_text().replace("github: {repo: o/s2}", own))
    with pytest.raises(SystemExit, match="'autodev' and 'snippets' share paths.state_dir"):
        Stack(load_manifest(path))


def test_stack_rejects_services_that_name_a_shared_directory_differently(tmp_path, fake):
    path = write_mia_yaml(tmp_path)
    Stack(load_manifest(path))  # as written the services agree
    own = f"mia-data: {{app: mia-data, paths: {{raw_root: {tmp_path}/elsewhere}},"
    path.write_text(path.read_text().replace("mia-data: {app: mia-data,", own))
    with pytest.raises(SystemExit, match="paths.raw_root: mia-data has .*elsewhere and mia-buffers has"):
        Stack(load_manifest(path))


def test_mia_buffers_app_mounts(tmp_path):
    from test_buffers_config import make_cfg

    cfg = make_cfg(tmp_path)
    app = services.APPS["mia-buffers"]
    assert app.module == "mia_buffers.cli"
    assert app.extra_mounts(cfg) == [
        ("--ro", cfg.harness.dir),
        ("--rw", cfg.paths.raw_root),
        ("--ro", cfg.paths.storage_root),
        ("--rw", cfg.paths.staged_root),
        ("--rw", cfg.paths.local_root / "locks"),
    ]


def test_up_mia_buffers_starts_buffer_api_on_the_host_and_lets_the_worker_reach_it(tmp_path, fake):
    s = make_stack(tmp_path)
    services.service_up(s.services["mia-buffers"], s, Temporal(s))
    windows_ = [(c[c.index("-n") + 1], c[c.index("-n") + 2]) for c in tmux_calls(fake, "new-window")]
    assert [name for name, _ in windows_] == ["api", "worker"]
    api = dict(windows_)["api"]
    assert "sandbox-run.sh" not in api
    assert "-m mia_buffers.cli serve" in api and "--state-dir" not in api
    assert f"MIA_SERVICE=mia-buffers MIA_CONFIG={tmp_path}/mia.yaml" in api
    assert f"{tmp_path}/state/mia-buffers-host/logs/api.log" in api
    assert "--allow localhost --allow buffer-host.example.org" in worker_command(fake, "mia-buffers")
    assert s.services["mia-buffers"].logs()["api"] == tmp_path / "state/mia-buffers-host/logs/api.log"


def test_only_mia_buffers_has_an_api_window(tmp_path, fake):
    s = make_stack(tmp_path)
    assert [name for name, svc in s.services.items() if "api" in svc.logs()] == ["mia-buffers"]


@pytest.mark.parametrize("url", ["http://localhost:8765", "http://127.0.0.1:8765"])
def test_up_mia_buffers_refuses_a_loopback_service_url(tmp_path, fake, url):
    """Inside the sandbox localhost is the sandbox's own loopback (the proxy is bypassed for it), so a worker could
    never reach buffer-api there; refuse before anything starts."""
    s = make_stack(tmp_path, url=url)
    with pytest.raises(SystemExit, match="service.url"):
        services.service_up(s.services["mia-buffers"], s, Temporal(s))
    assert not tmux_calls(fake, "new-session")


# ---- mia.yaml as the configuration


def test_stack_builds_each_service_from_its_block(tmp_path, fake):
    s = make_stack(tmp_path)
    assert s.services["mia-data"].cfg.github.data_repo == "o/d"
    assert s.services["mia-data"].state == tmp_path / "state/mia-data"
    assert s.services["snippets"].env() == {"MIA_SERVICE": "snippets", "MIA_CONFIG": str(tmp_path / "mia.yaml")}


def test_a_service_that_names_a_config_file_of_its_own_is_refused(tmp_path, fake):
    path = write_mia_yaml(tmp_path)
    path.write_text(path.read_text().replace("mia-data: {app: mia-data,", "mia-data: {app: mia-data, config: d.yaml,"))
    with pytest.raises(SystemExit, match=r"^mia: services\.mia-data\.config: .*move that file's sections") as refused:
        Stack(load_manifest(path))
    assert "\n" not in str(refused.value)


def test_up_passes_the_service_name_and_mounts_locks_and_token(tmp_path, fake):
    s = make_stack(tmp_path)
    services.service_up(s.services["mia-data"], s, Temporal(s))
    worker = worker_command(fake, "mia-data")
    for piece in (
        f"MIA_SERVICE=mia-data MIA_CONFIG={tmp_path}/mia.yaml",
        f"--ro {tmp_path}/mia.yaml",
        f"--rw {tmp_path}/local/locks",
        f"--ro {tmp_path}/token",
        "--allow localhost --allow buffer-host.example.org",  # its stage writes reach the registry
        "-m mia_data.cli worker",
    ):
        assert piece in worker, piece
    assert worker.count(f"--ro {tmp_path}/token") == 1  # the GitHub secret and the worker token are one file here
    assert (tmp_path / "local/locks").is_dir() and (tmp_path / "local/service").is_dir()
    ((argv, kw),) = schedule_calls(fake)
    assert kw["env"]["MIA_SERVICE"] == "mia-data"


def test_up_refuses_a_network_local_root(tmp_path, fake, monkeypatch):
    s = make_stack(tmp_path)

    def on_nfs(path):
        raise RuntimeError(f"{path} is on nfs, a network filesystem; it must be host-local disk")

    monkeypatch.setattr(services, "require_local_dir", on_nfs)
    with pytest.raises(SystemExit, match="network filesystem"):
        services.service_up(s.services["mia-buffers"], s, Temporal(s))
    assert not tmux_calls(fake, "new-session")


def test_temporal_up_refuses_a_network_state_dir(tmp_path, fake, monkeypatch):
    s = make_stack(tmp_path)

    def on_nfs(path):
        raise RuntimeError(f"{path} is on nfs, a network filesystem; it must be host-local disk")

    monkeypatch.setattr(services, "require_local_dir", on_nfs)
    with pytest.raises(SystemExit, match="temporal.state_dir"):
        Temporal(s).up()
    assert not tmux_calls(fake, "new-session")


def test_kill_waits_for_the_pane_process_group_to_exit(fake, monkeypatch):
    """A restart must not start the next Temporal while the old one is still closing temporal.db."""
    fake.running.add("temporal")
    polls, naps = [], []
    monkeypatch.setattr(
        services.os,
        "killpg",
        lambda pgid, sig: polls.append(pgid) if len(polls) < 2 else (_ for _ in ()).throw(ProcessLookupError()),
    )
    monkeypatch.setattr(services.time, "sleep", naps.append)
    assert services.kill("temporal") == 0
    assert polls == [4242, 4242] and naps == [0.1, 0.1]  # alive twice, then gone


def test_kill_tells_the_worker_to_stop_and_waits_for_it_before_the_session_goes(fake, monkeypatch):
    """A worker that is told to stop hands its running activities back to Temporal; one that dies with its
    session leaves each to its timeout (2026-11-18: twelve job waits for three minutes, four submits for ten).
    So the worker gets SIGTERM, alone of its session, and the session is killed once it has gone."""
    fake.running.add("mia-data")
    fake.workers = "777\n"
    order, polls = [], []

    def signalled(pid, sig):
        order.append(("signal", pid, sig))
        if sig == 0:
            polls.append(pid)
            if len(polls) > 2:  # alive twice, then gone
                raise ProcessLookupError

    monkeypatch.setattr(services.os, "kill", signalled)
    monkeypatch.setattr(services.os, "killpg", lambda pgid, sig: (_ for _ in ()).throw(ProcessLookupError()))
    assert services.kill("mia-data") == 0
    asked = next(argv for argv, _ in fake.calls if argv[0] == "pgrep")
    assert asked[:3] == ["pgrep", "-g", "4242"] and asked[-1] == r"^\S*python\S* -m \S+ worker$"
    assert order[0] == ("signal", 777, services.signal.SIGTERM) and polls == [777, 777, 777]
    calls = [argv[:2] for argv, _ in fake.calls]
    assert calls.index(["pgrep", "-g"]) < calls.index(["tmux", "kill-session"])


def test_a_worker_that_does_not_stop_is_killed_with_its_session(fake, monkeypatch, capsys):
    fake.running.add("mia-data")
    fake.workers = "777\n"
    monkeypatch.setattr(services.os, "kill", lambda pid, sig: None)  # never goes
    monkeypatch.setattr(services.os, "killpg", lambda pgid, sig: (_ for _ in ()).throw(ProcessLookupError()))
    assert services.kill("mia-data") == 0 and tmux_calls(fake, "kill-session")
    assert "has not stopped after 60 s" in capsys.readouterr().err


def test_no_worker_starts_before_buffer_api_answers(tmp_path, fake, capsys):
    """Every worker writes to buffer-api, its own too: the worker window opens once the service takes
    connections, and a service that never does is reported instead."""
    s = make_stack(tmp_path)
    fake.api_starts = False
    assert services.service_up(s.services["mia-buffers"], s, Temporal(s)) == 1
    assert [c[c.index("-n") + 1] for c in tmux_calls(fake, "new-window")] == ["api"]
    assert "buffer-api did not come up" in capsys.readouterr().err


def test_up_refuses_a_missing_local_root_for_data_and_buffers(tmp_path, fake):
    s = make_stack(tmp_path, local_root="")  # the builder omits the key when empty
    with pytest.raises(SystemExit, match="paths.local_root"):
        services.service_up(s.services["mia-data"], s, Temporal(s))
    services.service_up(s.services["autodev"], s, Temporal(s))  # autodev needs none


def test_up_refuses_a_loose_token_file(tmp_path, fake):
    s = make_stack(tmp_path, token_mode=0o644)
    with pytest.raises(SystemExit, match="mode 600"):
        services.service_up(s.services["mia-buffers"], s, Temporal(s))


def test_mia_buffers_app_mounts_include_the_lock_directory(tmp_path, fake):
    s = make_stack(tmp_path)
    cfg = s.services["mia-buffers"].cfg
    assert ("--rw", cfg.paths.local_root / "locks") in services.APPS["mia-buffers"].extra_mounts(cfg)


# ---- the generated policy


def broker_command(fake):
    return next(c for call in tmux_calls(fake, "new-session") if "csub-broker" in (c := call[call.index("-n") + 2]))


def test_up_generates_the_policy_and_starts_the_broker_on_it(tmp_path, fake):
    stack = make_stack(tmp_path)
    services.service_up(stack.service("mia-data"), stack, Temporal(stack))
    policy = tmp_path / "state/csub/broker.toml"
    assert f"--policy {policy} --serve" in broker_command(fake)
    package_hosts = stack.service("mia-buffers").cfg.network.package_hosts
    assert allowed_patterns(policy.parent) == package_hosts  # the base allows none under `broker`
    base = tomllib.loads((tmp_path / ".config/csub/broker.toml").read_text())
    assert {**tomllib.loads(policy.read_text()), "broker": {}} == {**base, "broker": {}}


def ledger_with(stack, rows, imported=True):
    from mia_buffers.ledger import Ledger
    from mia_core.hosts import IMPORTED_KEY

    path = stack.service("mia-buffers").cfg.paths.local_root / "service" / "buffers.sqlite"
    path.parent.mkdir(parents=True)
    ledger = Ledger(path)
    ledger.put_host_approvals(rows)
    if imported:
        ledger.put_kv(IMPORTED_KEY, {"at": "2026-12-11T00:00:00Z"})


def approval_row(host):
    return {
        "host": host,
        "record": "",
        "state": "approved",
        "at": "2026-12-11T00:00:00Z",
        "by": "page",
        "kind": "dataset",
        "number": 1,
        "round": "",
    }


def test_up_reads_the_approved_hosts_from_the_ledger(tmp_path, fake):
    stack = make_stack(tmp_path)
    ledger_with(stack, [approval_row("ledger.example.org")])
    (tmp_path / "state/csub").mkdir(parents=True)
    (tmp_path / "state/csub/approved-hosts.jsonl").write_text('{"host": "file.example.org"}\n')
    services.service_up(stack.service("mia-data"), stack, Temporal(stack))
    allowed = allowed_patterns(tmp_path / "state/csub")
    assert "ledger.example.org" in allowed and "file.example.org" not in allowed


def test_up_reads_the_approvals_file_until_the_upgrade_ran(tmp_path, fake):
    stack = make_stack(tmp_path)
    ledger_with(stack, [approval_row("ledger.example.org")], imported=False)
    (tmp_path / "state/csub").mkdir(parents=True)
    (tmp_path / "state/csub/approved-hosts.jsonl").write_text('{"host": "file.example.org"}\n')
    services.service_up(stack.service("mia-data"), stack, Temporal(stack))
    allowed = allowed_patterns(tmp_path / "state/csub")
    assert "file.example.org" in allowed and "ledger.example.org" not in allowed


def test_up_names_the_ledger_when_it_cannot_read_its_approvals(tmp_path, fake):
    stack = make_stack(tmp_path)
    path = stack.service("mia-buffers").cfg.paths.local_root / "service" / "buffers.sqlite"
    path.parent.mkdir(parents=True)
    path.write_bytes(b"not a database, though it has a name like one" * 100)
    with pytest.raises(SystemExit, match=r"^mia: paths\.local_root: cannot read the approvals in the ledger"):
        services.service_up(stack.service("mia-data"), stack, Temporal(stack))
    assert not tmux_calls(fake, "new-session")


def test_up_refuses_a_ledger_a_worker_can_write(tmp_path, fake):
    stack = make_stack(tmp_path, local_root=f"{tmp_path}/w/local")
    with pytest.raises(SystemExit, match=r"paths\.local_root"):
        services.service_up(stack.service("mia-data"), stack, Temporal(stack))
    assert not tmux_calls(fake, "new-session")


def test_up_refuses_a_policy_dir_outside_home(tmp_path, fake, monkeypatch):
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    outside = tmp_path / "elsewhere/csub"
    stack = make_stack(tmp_path, csub=f"{{policy_dir: {outside}}}")
    with pytest.raises(SystemExit, match=r"csub\.policy_dir.*home"):
        services.service_up(stack.service("mia-data"), stack, Temporal(stack))
    assert not tmux_calls(fake, "new-session") and not outside.exists()


@pytest.mark.parametrize("where", ["state/mia-data", "w", "store", "staged"])
def test_up_refuses_a_policy_dir_a_worker_can_write(tmp_path, fake, where):
    stack = make_stack(tmp_path, csub=f"{{policy_dir: {tmp_path}/{where}/csub}}")
    with pytest.raises(SystemExit, match=r"csub\.policy_dir"):
        services.service_up(stack.service("mia-data"), stack, Temporal(stack))
    assert not tmux_calls(fake, "new-session")


def test_writable_mounts_are_the_rw_binds_of_every_worker(tmp_path, fake):
    stack = make_stack(tmp_path)
    temporal = Temporal(stack)
    for svc in stack.services.values():
        services.service_up(svc, stack, temporal)
    writable = services.writable_mounts(stack)
    commands = [call[call.index("-n") + 2] for call in tmux_calls(fake, "new-window")]
    workers = [command for command in commands if "sandbox-run.sh" in command]
    assert len(workers) == len(stack.services)
    for command in workers:
        words = shlex.split(command)
        rw = [Path(words[i + 1]) for i, word in enumerate(words) if word == "--rw"]
        assert rw and set(rw) <= set(writable)


def test_up_refuses_a_policy_dir_that_holds_the_base_policy(tmp_path, fake):
    base = tmp_path / ".config/csub/broker.toml"
    before = base.read_bytes()
    stack = make_stack(tmp_path, csub=f"{{policy_dir: {tmp_path}/.config/csub}}")
    with pytest.raises(SystemExit, match=r"csub\.policy_dir.*csub\.base_policy|csub\.base_policy.*csub\.policy_dir"):
        services.service_up(stack.service("mia-data"), stack, Temporal(stack))
    assert base.read_bytes() == before and not tmux_calls(fake, "new-session")


def test_up_refuses_a_missing_base_policy(tmp_path, fake):
    (tmp_path / ".config/csub/broker.toml").unlink()
    stack = make_stack(tmp_path)
    with pytest.raises(SystemExit, match=r"csub\.base_policy"):
        services.service_up(stack.service("mia-data"), stack, Temporal(stack))


def test_up_on_a_running_service_regenerates_the_policy(tmp_path, fake):
    stack = make_stack(tmp_path)
    svc = stack.service("mia-data")
    services.service_up(svc, stack, Temporal(stack))
    policy = tmp_path / "state/csub/broker.toml"
    policy.unlink()
    services.service_up(svc, stack, Temporal(stack))
    assert policy.exists()


# ---- the relay and the socket dir


def relay_csub(**kw) -> str:
    """The text of a csub block whose broker is a relay to the submit host."""
    return json.dumps(
        {"broker": "relay", "ssh_host": "submit.example.org", **{key: str(value) for key, value in kw.items()}}
    )


def test_up_relay_runs_csub_relay_on_the_sock_and_probes_it(tmp_path, fake):
    (tmp_path / "csub").write_text("#!/bin/sh\n")
    (tmp_path / "csub").chmod(0o755)
    s = make_stack(tmp_path, csub=relay_csub(ssh_user="svc", run_dir=tmp_path / "run"))
    assert services.service_up(s.services["autodev"], s, Temporal(s)) == 0
    broker_call = tmux_calls(fake, "new-session")[1]
    broker = broker_call[broker_call.index("-n") + 2]
    sock = f"{tmp_path}/run/autodev/csub.sock"
    for piece in (
        "CSUB_TRANSPORT=ssh",
        "CSUB_SSH_HOST=submit.example.org",
        "CSUB_SSH_USER=svc",
        f"CSUB_SSH_KEY={tmp_path}/.ssh/csub_ed25519",
        shlex.quote(f"CSUB_BROKER_CMD={tmp_path}/csub-broker --policy {tmp_path}/state/csub/broker.toml"),
        f"{tmp_path}/csub relay {sock}",
        "broker.log",
    ):
        assert piece in broker, piece
    assert "--serve" not in broker
    probe = [(c, kw) for c, kw in fake.calls if c[-1:] == ["probe"]]
    assert len(probe) == 1 and probe[0][1]["env"]["CSUB_SOCKET"] == sock
    assert probe[0][1]["env"]["CSUB_TRANSPORT"] == "unix"
    worker = worker_command(fake, "autodev")
    assert f"CSUB_SOCKET={sock}" in worker and f"--rw {tmp_path}/run/autodev" in worker


def test_up_relay_fails_when_the_submit_host_does_not_answer(tmp_path, fake, capsys):
    (tmp_path / "csub").write_text("#!/bin/sh\n")
    (tmp_path / "csub").chmod(0o755)
    fake.probe_rc, fake.probe_err = 1, "ssh submit.example.org: Permission denied (publickey)\n"
    s = make_stack(tmp_path, csub=relay_csub())
    assert services.service_up(s.services["autodev"], s, Temporal(s)) == 1
    assert "Permission denied" in capsys.readouterr().err
    assert "autodev" in fake.running  # the session stays: mia logs autodev broker shows why
    assert not any(c[:2] == ["tmux", "new-window"] for c, _ in fake.calls)  # no worker was started


def test_up_relay_removes_the_socket_a_dead_relay_left_before_probing(tmp_path, fake):
    (tmp_path / "csub").write_text("#!/bin/sh\n")
    (tmp_path / "csub").chmod(0o755)
    stale = tmp_path / "run/autodev/csub.sock"
    stale.parent.mkdir(parents=True)
    stale.touch()  # tmux's SIGHUP gave the old relay no chance to unlink it
    s = make_stack(tmp_path, csub=relay_csub(run_dir=tmp_path / "run"))
    assert services.service_up(s.services["autodev"], s, Temporal(s)) == 0
    assert fake.stale_sock is False  # gone before the relay started, so the probe cannot reach the old file


def test_up_relay_needs_the_csub_cli(tmp_path, fake):
    s = make_stack(tmp_path, csub=relay_csub())
    with pytest.raises(SystemExit, match="csub not found"):
        services.service_up(s.services["autodev"], s, Temporal(s))


def test_run_dir_is_host_local(tmp_path, fake, monkeypatch):
    def refuse(path):
        raise RuntimeError(f"{path} is on nfs")

    monkeypatch.setattr(services, "require_local_dir", refuse)
    s = make_stack(tmp_path, csub=f"{{run_dir: {tmp_path}/run}}")
    with pytest.raises(SystemExit, match="csub.run_dir"):
        services.service_up(s.services["autodev"], s, Temporal(s))


GATEWAY = "{url: 'https://gateway.example.org', key_file: /keys/mia/key, claude_code: /programs/cc/claude}"
MODELS = ["sonnet", "opus"]  # what the services of `write_mia_yaml` name


@pytest.fixture
def gated(tmp_path, tmp_path_factory, fake):
    """A stack with a gateway that `mia up` accepts: the key and Claude Code's program, each alone in a directory
    of a share that is outside home and that the base policy lets a job mount."""
    share = tmp_path_factory.mktemp("share")
    key, program = share / "gateway-key" / "key", share / "claude-code" / "claude"
    for path, mode in ((key, 0o600), (program, 0o755)):
        path.parent.mkdir()
        path.write_text("#!/bin/sh\n")
        path.chmod(mode)
    key.parent.chmod(0o700)
    (tmp_path / ".config/csub/broker.toml").write_text(f'[broker]\nallowed_roots = ["{share}"]\n')
    block = f"{{url: 'https://gateway.example.org', key_file: {key}, claude_code: {program}}}"
    return SimpleNamespace(stack=make_stack(tmp_path, gateway=block), share=share, key=key, program=program)


def problems(gated, listed=lambda gateway: MODELS):
    return services.gateway_problems(gated.stack, listed)


def test_a_sound_gateway_has_no_problem(gated):
    assert problems(gated) == []
    assert services.gateway_problems(make_stack(gated.stack.manifest.path.parent)) == []  # and none without one


def _linked(gated):
    gated.key.rename(gated.share / "elsewhere")
    gated.key.symlink_to(gated.share / "elsewhere")


def _policy(gated, more):
    base = gated.stack.manifest.csub.base_policy
    base.write_text(base.read_text() + more)


@pytest.mark.parametrize(
    ("broken", "said"),
    [
        (lambda g: g.key.chmod(0o644), "mode 644"),
        (lambda g: g.key.unlink(), "key_file"),
        (_linked, "regular file"),
        (lambda g: g.key.parent.chmod(0o750), "mode 750"),
        (lambda g: (g.key.parent / "note").write_text("x"), "nothing but the key"),
        (lambda g: g.program.unlink(), "claude_code"),
        (lambda g: g.program.chmod(0o644), "executable"),
        (lambda g: (g.program.parent / "other").write_text("x"), "nothing but the program"),
        (lambda g: (g.share / ".git").write_text("gitdir: elsewhere"), "checkout"),
        (lambda g: _policy(g, '\n[agents]\nclaude = ["api.anthropic.com"]\n'), "[agents]"),
        (lambda g: _policy(g, "\n[queues.big]\nnode_slots = 48\n"), "node_slots"),
        (lambda g: g.stack.manifest.csub.base_policy.write_text('[broker]\nallowed_roots = ["/elsewhere"]\n'), "allowed_roots"),
    ],
)  # fmt: skip
def test_what_mia_up_refuses_about_a_gateway(gated, broken, said):
    broken(gated)
    found = problems(gated)
    assert found and any(said in problem for problem in found), found


def test_a_key_directory_that_hands_its_group_to_new_files_is_closed_all_the_same(gated):
    """A shared file system makes every new directory setgid, so `mkdir` under `umask 077` gives mode 2700:
    nobody but the owner gets in."""
    gated.key.parent.chmod(0o2700)
    assert problems(gated) == []


def test_a_gateway_directory_under_home_is_refused(gated, monkeypatch):
    monkeypatch.setenv("HOME", str(gated.share))
    assert any("home" in problem for problem in problems(gated))


def test_a_gateway_directory_inside_a_directory_jobs_are_given_is_refused(tmp_path, tmp_path_factory, fake):
    work = tmp_path / "w" / "gateway-key"
    work.mkdir(parents=True)
    block = f"{{url: 'https://gateway.example.org', key_file: {work}/key, claude_code: /programs/cc/claude}}"
    found = services.gateway_problems(make_stack(tmp_path, gateway=block), lambda gateway: MODELS)
    assert any("work_root" in problem for problem in found), found


def test_a_model_the_gateway_does_not_list_is_refused_by_its_setting(gated):
    found = problems(gated, lambda gateway: ["opus"])
    assert all("agent.model 'sonnet'" in problem for problem in found), found
    # every service that runs a job on it: the buffers worker's agent runs on the judge's model
    assert [problem.split(":")[0] for problem in found] == ["autodev", "snippets", "mia-data"]


def test_a_named_judges_model_is_one_the_gateway_lists():
    from mia_core.config import JudgeCfg

    judge = JudgeCfg(model="opus", judges={"astra": {"model": "vendor/gpt"}, "second": {"model": "opus"}})
    cfg = SimpleNamespace(agent=SimpleNamespace(model="opus"), judge=judge)
    service = SimpleNamespace(name="mia-data", app=SimpleNamespace(package="mia_data"), cfg=cfg)
    found = services._model_problems(SimpleNamespace(services={"mia-data": service}), ["opus"])
    assert found == ["mia-data: judge.judges.astra.model 'vendor/gpt' is not a model the gateway lists"]


def test_a_key_the_gateway_refuses_stops_mia_up_and_a_gateway_that_is_down_does_not(gated, capsys):
    def refuses(gateway):
        raise GatewayRefused("gateway.example.org answered 401")

    def down(gateway):
        raise GatewayDown("gateway.example.org gave no model list (URLError)")

    assert any("answered 401" in problem for problem in problems(gated, refuses))
    assert problems(gated, down) == [] and "no model list" in capsys.readouterr().err


def test_the_gateway_is_not_asked_while_its_key_file_is_unsound(gated):
    gated.key.chmod(0o644)
    assert problems(gated, lambda gateway: pytest.fail("asked")) != []


def test_up_stops_on_a_gateway_problem_before_anything_starts(gated, fake):
    gated.key.chmod(0o644)
    with pytest.raises(SystemExit, match="mode 644"):
        services.service_up(gated.stack.service("mia-data"), gated.stack, Temporal(gated.stack))
    assert tmux_calls(fake, "new-session") == []


def test_only_the_buffers_worker_is_given_the_key_and_the_gateways_host(gated, fake, monkeypatch):
    monkeypatch.setattr(services, "models", lambda gateway: MODELS)
    for name in ("mia-buffers", "mia-data"):
        assert services.service_up(gated.stack.service(name), gated.stack, Temporal(gated.stack)) == 0
    given = f"--ro {gated.key.parent}"
    assert given in worker_command(fake, "mia-buffers") and "--allow gateway.example.org" in worker_command(
        fake, "mia-buffers"
    )
    assert given not in worker_command(fake, "mia-data") and "gateway.example.org" not in worker_command(
        fake, "mia-data"
    )


def test_up_puts_the_gateways_host_into_the_policy(tmp_path, fake):
    stack = make_stack(tmp_path, gateway=GATEWAY)
    assert all(svc.cfg.gateway.host == "gateway.example.org" for svc in stack.services.values())
    assert allowed_patterns(services.ensure_policy(stack).parent)[-1] == "gateway.example.org"


def test_up_refuses_a_base_policy_that_opens_a_model_host(tmp_path, fake):
    (tmp_path / ".config/csub/broker.toml").write_text('[broker]\nallowed_hosts = ["api.anthropic.com"]\n')
    with pytest.raises(SystemExit, match=r"csub\.base_policy.*api\.anthropic\.com"):
        services.ensure_policy(make_stack(tmp_path, gateway=GATEWAY))
