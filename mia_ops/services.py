"""The services in mia.yaml and how to run them: a Temporal dev server (or an external one), and per app
service one tmux session holding a csub broker and a worker inside agentic-sandbox (mia-buffers adds buffer-api,
which runs on the host like the broker)."""

from __future__ import annotations

import asyncio
import contextlib
import getpass
import importlib
import os
import shlex
import shutil
import signal
import socket
import stat
import subprocess
import sys
import time
import tomllib
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from autodev.config import PROJECT_DIR
from mia_core.config import CsubCfg, GatewayCfg, layouts_disagree, read_manifest
from mia_core.fs import require_local_dir, require_secret_file
from mia_core.gateway import GatewayDown, GatewayRefused, models
from mia_core.hosts import PolicyError, approved_hosts, generate_policy, ledger_hosts, placement_problem
from mia_core.layout import mounts as layout_mounts

from .manifest import Manifest

PY = PROJECT_DIR / ".pixi/envs/default/bin/python"
BROKER = PROJECT_DIR / ".pixi/envs/default/bin/csub-broker"
CSUB = PROJECT_DIR / ".pixi/envs/default/bin/csub"  # `csub relay` and `csub probe`
SCRATCH = Path("/scratch")  # node-local; the csub broker's unix socket lives under it unless csub.run_dir says
TEMPORAL_CLI_URL = "https://temporal.download/cli/archive/latest?platform=linux&arch=amd64"


# ---- tmux


def _tmux(*args: str, **kwargs: Any) -> subprocess.CompletedProcess:
    try:
        return subprocess.run(["tmux", *args], text=True, **kwargs)
    except FileNotFoundError:
        sys.exit("tmux not found on PATH")


def is_running(session: str) -> bool:
    return _tmux("has-session", "-t", f"={session}", capture_output=True).returncode == 0


def _group_alive(pgid: int) -> bool:
    try:
        os.killpg(pgid, 0)
    except ProcessLookupError:
        return False
    return True


DRAIN_WAIT_S = 60  # how long `down` waits for a worker to stop: its DRAIN, and the reports of what it hands back


def _alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True


def worker_pids(groups: list[int]) -> list[int]:
    """The worker processes (`python -m <app> worker`) in these process groups. The sandbox around one, whose
    command line ends the same way, is not one: stopping it would take the proxy the worker reports through."""
    if not groups:
        return []
    listed = subprocess.run(
        ["pgrep", "-g", ",".join(str(pgid) for pgid in groups), "-f", r"^\S*python\S* -m \S+ worker$"],
        capture_output=True,
        text=True,
    )
    return [int(pid) for pid in listed.stdout.split() if pid.isdigit()]


def drain(session: str, groups: list[int]) -> None:
    """Tell the session's worker to stop and wait for it. On SIGTERM a worker takes no new task, lets its
    running activities finish for `mia_core.temporal.DRAIN` and hands the rest back to Temporal, which gives
    them to the next worker at once. A worker that is killed leaves each to its timeout, minutes later."""
    pids = worker_pids(groups)
    for pid in pids:
        with contextlib.suppress(ProcessLookupError):
            os.kill(pid, signal.SIGTERM)
    for _ in range(DRAIN_WAIT_S * 5):
        if not any(_alive(pid) for pid in pids):
            return
        time.sleep(0.2)
    print(f"{session}: its worker has not stopped after {DRAIN_WAIT_S} s; killing it", file=sys.stderr)


def kill(session: str) -> int:
    """Stop the session's worker (`drain`), then kill the session and wait for its processes to exit: tmux only
    delivers SIGHUP, and a Temporal server still closing its SQLite database when `up` starts the next one makes
    that one fail with `database is locked`."""
    if not is_running(session):
        print(f"{session}: not running")
        return 0
    panes = _tmux("list-panes", "-s", "-t", f"={session}", "-F", "#{pane_pid}", capture_output=True).stdout
    groups = [int(pid) for pid in panes.split() if pid.isdigit()]  # each pane's command leads its process group
    drain(session, groups)
    rc = _tmux("kill-session", "-t", f"={session}").returncode
    if rc == 0:
        for _ in range(300):
            if not any(_group_alive(pgid) for pgid in groups):
                break
            time.sleep(0.1)
        else:
            print(f"{session}: still exiting after 30 s", file=sys.stderr)
        print(f"{session}: stopped")
    return rc


def windows(session: str) -> str:
    fmt = "  #{window_name}: #{?pane_dead,dead,alive}"
    return _tmux("list-windows", "-t", f"={session}", "-F", fmt, capture_output=True).stdout


def dead_windows(session: str) -> list[str]:
    """The session's windows whose process has exited; such a window stays, showing the process's last lines."""
    return [line.split(":")[0].strip() for line in windows(session).splitlines() if line.endswith(": dead")]


def last_lines(session: str, window: str, count: int = 15) -> str:
    """The last lines a window's process wrote."""
    target = f"={session}:{window}"
    shown = _tmux("capture-pane", "-p", "-S", "-200", "-t", target, capture_output=True).stdout
    return "\n".join([line for line in shown.splitlines() if line.strip()][-count:])


def attach(session: str) -> int:
    if not is_running(session):
        sys.exit(f"{session} is not running (run `mia up {session}` first)")
    return _tmux("attach", "-t", f"={session}").returncode


KEEP = (";", "set-option", "-w", "remain-on-exit", "on")  # in the same tmux call: a window outlives its process


def new_session(session: str, window: str, command: str, keep: bool = False) -> None:
    """Start a session with one window. `keep`: the window stays when its process exits, marked dead."""
    _tmux("new-session", "-d", "-s", session, "-n", window, command, *(KEEP if keep else ()), check=True)


def new_window(session: str, window: str, command: str) -> None:
    """Add a window that stays when its process exits, marked dead, so `mia ps` can say so."""
    _tmux("new-window", "-t", f"={session}", "-n", window, command, *KEEP, check=True)


def shell(*parts: object) -> str:
    """One shell command line for tmux from argv parts; quoting handles any path, quotes included."""
    return " ".join(shlex.quote(str(p)) for p in parts)


# ---- apps and services


@dataclass(frozen=True)
class App:
    package: str  # `python -m <package>.cli`; `<package>.config.load_config`
    proxy_env: str

    @property
    def module(self) -> str:
        return f"{self.package}.cli"

    @property
    def has_local_root(self) -> bool:  # host-local disk for the lock directory and the service state
        return self.package in ("mia_data", "mia_buffers")

    def load_config(self, path: Path, service: str) -> Any:
        """The app's Config: service `service` of mia.yaml at `path`."""
        return importlib.import_module(f"{self.package}.config").load_config(path, service=service)

    def extra_mounts(self, cfg: Any) -> list[tuple[str, Path]]:
        """What the worker's sandbox binds beside its work root: the roots its application uses (the layout's
        `ACCESS`), the harness checkout, and the lock directory, never the host-local root whole."""
        mounts = layout_mounts(self.package, cfg.paths)
        if self.has_local_root:
            mounts.insert(0, ("--ro", cfg.harness.dir))
            if cfg.paths.locks:
                mounts.append(("--rw", cfg.paths.locks))
        return mounts

    def api_endpoint(self, cfg: Any) -> tuple[str, int] | None:
        """(host, port) of buffer-api from `service.url`: `mia up` runs it beside the broker and lets the worker
        reach that host through the sandbox proxy. None for the apps without a service."""
        if self.package != "mia_buffers":
            return None
        url = urlparse(cfg.service.url)
        return url.hostname or "localhost", url.port


APPS = {
    "autodev": App("autodev", "AUTODEV_TEMPORAL_VIA_PROXY"),
    "mia-data": App("mia_data", "MIA_DATA_TEMPORAL_VIA_PROXY"),
    "mia-buffers": App("mia_buffers", "MIA_BUFFERS_TEMPORAL_VIA_PROXY"),
}


@dataclass
class Service:
    name: str  # also the tmux session
    app: App
    config_path: Path  # the file the worker reads: mia.yaml
    cfg: Any  # the app's validated Config
    run_dir: Path | None = None  # csub.run_dir: where the broker sockets go; None: /scratch/<user>

    def env(self) -> dict[str, str]:
        """The variables that point the app's CLI at its config."""
        return {"MIA_SERVICE": self.name, "MIA_CONFIG": str(self.config_path)}

    @property
    def state(self) -> Path:
        return self.cfg.paths.state_dir

    @property
    def host(self) -> Path:  # host-only files beside the state dir, which the sandbox binds read-write
        return self.state.with_name(self.state.name + "-host")

    @property
    def run(self) -> Path:  # the csub broker's (or relay's) unix socket dir
        return (self.run_dir or SCRATCH / (os.environ.get("USER") or getpass.getuser())) / self.name

    @property
    def secret(self) -> Path | None:
        g = self.cfg.github
        path = g.private_key_path if g.auth == "app" else g.token_file
        return Path(path).expanduser().resolve() if path else None

    @property
    def token_file(self) -> Path | None:  # the buffer-api worker token, for apps that have a `service` section
        path = getattr(getattr(self.cfg, "service", None), "token_file", None)
        return Path(path).expanduser().resolve() if path else None

    def logs(self) -> dict[str, Path]:
        logs = {"worker": self.state / "logs/worker.log", "broker": self.host / "logs/broker.log"}
        if self.app.api_endpoint(self.cfg):
            logs["api"] = self.host / "logs/api.log"
        return logs


class Stack:
    """mia.yaml loaded: every service with its config, and the one Temporal address they share."""

    def __init__(self, manifest: Manifest):
        self.manifest = manifest
        self.services: dict[str, Service] = {}
        for name, block in manifest.services.items():
            app = APPS[block.app]
            cfg = app.load_config(manifest.path, name)
            self.services[name] = Service(name, app, manifest.path, cfg, run_dir=manifest.csub.run_dir)
        # a service's `paths` block may override the shared one: two that share a directory must name the same
        if lines := layouts_disagree(read_manifest(manifest.path)):
            sys.exit("mia: " + "\nmia: ".join(lines))
        addresses = {s.cfg.temporal.address for s in self.services.values()}
        if len(addresses) != 1:
            sys.exit(f"mia: services disagree on temporal.address: {sorted(addresses)}")
        self.temporal_address: str = addresses.pop()
        # Two workers binding one state dir read-write would corrupt each other: the usual slip is copying a
        # service's block and forgetting to change it.
        seen: dict[Path, str] = {}
        for name, svc in self.services.items():
            if svc.state in seen:
                sys.exit(f"mia: services {seen[svc.state]!r} and {name!r} share paths.state_dir {svc.state}")
            seen[svc.state] = name

    def service(self, name: str) -> Service:
        if name not in self.services:
            sys.exit(f"mia: unknown service {name!r}; mia.yaml lists {list(self.services)} (and temporal)")
        return self.services[name]

    def select(self, names: list[str]) -> tuple[bool, list[Service]]:
        """(temporal selected?, app services in manifest order). No names means everything."""
        if not names:
            return True, list(self.services.values())
        for name in names:
            if name != "temporal":
                self.service(name)
        return "temporal" in names, [s for n, s in self.services.items() if n in names]


# ---- temporal


class Temporal:
    SESSION = "temporal"

    def __init__(self, stack: Stack):
        self.managed = stack.manifest.temporal.managed
        self.state = stack.manifest.temporal.state_dir
        self.address = stack.temporal_address
        self.log = self.state / "logs/temporal.log"
        self._reported = False

    @property
    def host(self) -> str:
        return self.address.rsplit(":", 1)[0] if ":" in self.address else self.address

    def cli_if_present(self) -> Path | None:
        """The `temporal` CLI on PATH or already downloaded; None if a managed server would have to download it."""
        if found := shutil.which("temporal"):
            return Path(found)
        if not self.managed:
            sys.exit("mia: the `temporal` CLI must be on PATH when temporal.managed is false")
        target = self.state / "bin/temporal"
        return target if target.exists() else None

    def cli(self) -> Path:
        if present := self.cli_if_present():
            return present
        target = self.state / "bin/temporal"
        target.parent.mkdir(parents=True, exist_ok=True)
        print(f"downloading the temporal CLI to {target}")
        cmd = f"curl -sSL {shlex.quote(TEMPORAL_CLI_URL)} | tar xz -C {shlex.quote(str(target.parent))} temporal"
        subprocess.run(cmd, shell=True, check=True)
        return target

    def _run(self, *args: str, download: bool = True) -> int:
        cli = self.cli() if download else self.cli_if_present()
        if cli is None:  # no CLI and not allowed to fetch one: treat the server as unreachable
            return 1
        return subprocess.run([str(cli), *args, "--address", self.address], capture_output=True).returncode

    def healthy(self, download: bool = True) -> bool:
        return self._run("operator", "cluster", "health", download=download) == 0

    def status(self) -> str:
        """Read-only: never downloads the CLI or writes anything."""
        if self.managed:
            return "running" if is_running(self.SESSION) else "external" if self.healthy(download=False) else "stopped"
        return "external (healthy)" if self.healthy() else "external (unreachable)"

    def up(self) -> None:
        if self.healthy():
            if not self._reported:  # every service_up checks Temporal; report the result once per command
                print(f"temporal: {self.status()} at {self.address}")
            self._reported = True
            return
        if not self.managed:
            sys.exit(f"temporal: unreachable at {self.address} (temporal.managed is false; see your cluster)")
        try:
            require_local_dir(self.state)  # temporal.db is SQLite: its locks do not work on a network filesystem
        except RuntimeError as error:
            sys.exit(f"temporal: {error} (temporal.state_dir)")
        self.log.parent.mkdir(parents=True, exist_ok=True)
        server = shell(self.cli(), "server", "start-dev", "--db-filename", self.state / "temporal.db")
        new_session(self.SESSION, "temporal", f"{server} 2>&1 | tee -a {shell(self.log)}")
        for _ in range(60):
            if self.healthy():
                print(f"temporal: started at {self.address}")
                self._reported = True
                return
            time.sleep(1)
        sys.exit(f"temporal: did not come up; see {self.log}")

    def down(self, explicit: bool) -> int:
        if not self.managed:
            if explicit:
                sys.exit("temporal is external (temporal.managed is false); see your cluster")
            print("temporal: external, left alone")
            return 0
        return kill(self.SESSION)

    def ensure_namespace(self, ns: str) -> None:
        if self._run("operator", "namespace", "describe", "-n", ns) == 0:
            return
        if self._run("operator", "namespace", "create", "-n", ns) != 0:
            sys.exit(f"temporal: could not create namespace {ns!r} at {self.address}")
        for _ in range(30):  # registration is async: the frontend's namespace cache refreshes every ~10 s
            if self._run("workflow", "list", "-n", ns, "--limit", "1") == 0:
                return
            time.sleep(1)


# ---- app services


def _rw_binds(svc: Service) -> list[Path]:
    """What the service's worker sandbox binds with `--rw` (its state dir, the cwd, is bound read-write too)."""
    return [*(p for flag, p in svc.app.extra_mounts(svc.cfg) if flag == "--rw"), svc.cfg.paths.work_root, svc.run]


def writable_mounts(stack: Stack) -> list[Path]:
    """Every path any worker can write: the placement rules keep the generated policy out of all of them."""
    return [path for svc in stack.services.values() for path in (svc.state, *_rw_binds(svc))]


def ensure_policy(stack: Stack) -> Path:
    """Generate mia's csub policy from the operator's base policy and the approved hosts; exit naming the
    mia.yaml key at fault when the placement or the base policy is refused."""
    csub = stack.manifest.csub
    writable = writable_mounts(stack)
    if problem := placement_problem(csub.base_policy, csub.policy_dir, writable):
        sys.exit(f"mia: csub.policy_dir: {problem} (the base policy is csub.base_policy)")
    buffers = next((svc for svc in stack.services.values() if svc.app.package == "mia_buffers"), None)
    ledger_file = buffers.cfg.paths.ledger_file if buffers else None
    if buffers is None or ledger_file is None:
        return _generate(stack, writable, None)
    ledger_dir = ledger_file.parent
    for mount in writable:
        if ledger_dir.resolve().is_relative_to(mount.resolve()) or mount.resolve().is_relative_to(ledger_dir.resolve()):
            sys.exit(f"mia: paths.local_root: {ledger_dir} overlaps {mount}, which a worker sandbox binds read-write")
    package_hosts = list(buffers.cfg.network.package_hosts)
    ledger_file = ledger_dir / "buffers.sqlite"

    def approved() -> list[str]:
        try:
            hosts = ledger_hosts(ledger_file)
        except PolicyError as error:  # the ledger is at fault, not the base policy `_generate` would name
            sys.exit(f"mia: paths.local_root: {error}")
        return [*(approved_hosts(csub.policy_dir) if hosts is None else hosts), *package_hosts]

    return _generate(stack, writable, approved)


def _generate(stack: Stack, writable: list[Path], approved: Callable[[], list[str]] | None) -> Path:
    """Generate the policy, exiting naming `csub.base_policy` when it is refused."""
    csub, gateway = stack.manifest.csub, stack.manifest.gateway
    try:
        return generate_policy(
            csub.base_policy, csub.policy_dir, writable, approved, gateway=gateway.host if gateway else None
        )
    except PolicyError as error:
        sys.exit(f"mia: csub.base_policy: {error}")


# ---- the model gateway


def _key_problems(key: Path) -> list[str]:
    """What is wrong with the gateway's key file: it is this account's regular file of mode 600 and no link, alone
    in a directory of mode 700."""
    try:
        held, folder = os.lstat(key), os.lstat(key.parent)
        beside = sorted(set(os.listdir(key.parent)) - {key.name})
    except OSError as error:
        return [f"gateway.key_file: {key} cannot be read ({error.strerror}); write it with `umask 077; cat > {key}`"]
    found = []
    if not stat.S_ISREG(held.st_mode):
        found.append(f"gateway.key_file: {key} is not a regular file (a link is refused)")
    elif held.st_uid != os.getuid():
        found.append(f"gateway.key_file: {key} is not this account's file")
    elif stat.S_IMODE(held.st_mode) != 0o600:
        found.append(f"gateway.key_file: {key} has mode {stat.S_IMODE(held.st_mode):o}; it must be 600")
    if not stat.S_ISDIR(folder.st_mode):
        found.append(f"gateway.key_file: {key.parent} is not a directory (a link is refused)")
    elif folder.st_mode & 0o777 != 0o700:  # the setgid bit a shared file system gives a directory lets nobody in
        found.append(
            f"gateway.key_file: its directory {key.parent} has mode {stat.S_IMODE(folder.st_mode):o}; it must be 700"
        )
    if beside:
        found.append(
            f"gateway.key_file: its directory {key.parent} must hold nothing but the key: an agent job is given "
            f"the directory; it also holds {', '.join(beside)}"
        )
    return found


def _program_problems(program: Path) -> list[str]:
    """What is wrong with Claude Code's program: an executable regular file, alone in its directory."""
    try:
        held = os.lstat(program)
        beside = sorted(set(os.listdir(program.parent)) - {program.name})
    except OSError as error:
        return [f"gateway.claude_code: {program} cannot be read ({error.strerror})"]
    found = []
    if not stat.S_ISREG(held.st_mode):
        found.append(f"gateway.claude_code: {program} is not a regular file (a job is given its directory alone)")
    elif not os.access(program, os.X_OK):
        found.append(f"gateway.claude_code: {program} is not executable")
    if beside:
        found.append(
            f"gateway.claude_code: its directory {program.parent} must hold nothing but the program: an agent job "
            f"is given the directory; it also holds {', '.join(beside)}"
        )
    return found


def _place_problems(stack: Stack, setting: str, folder: Path, allowed_roots: list[str]) -> list[str]:
    """What is wrong with where a directory an agent job is given lies: csub can mount it (outside home, under one
    of the policy's allowed roots), and it is apart from every directory of the layout and from every checkout."""
    real, found = folder.resolve(), []
    if real.is_relative_to(Path.home().resolve()):
        found.append(f"{setting}: {folder} is under the home directory, of which csub mounts nothing")
    if not any(real.is_relative_to(Path(root).expanduser().resolve()) for root in allowed_roots):
        found.append(f"{setting}: {folder} is under no allowed_roots of csub.base_policy, so no job can mount it")
    layout = {(name, path) for svc in stack.services.values() for name, path in svc.cfg.paths.directories().items()}
    for name, path in sorted(layout):
        if real.is_relative_to(path.resolve()) or path.resolve().is_relative_to(real):
            found.append(f"{setting}: {folder} overlaps paths.{name} ({path}), which workers and jobs are given")
    # a checkout's `.git` is a directory with a HEAD, or in a worktree a file
    if any((parent / ".git" / "HEAD").exists() or (parent / ".git").is_file() for parent in (real, *real.parents)):
        found.append(f"{setting}: {folder} is inside a git checkout")
    return found


def _model_problems(stack: Stack, listed: list[str]) -> list[str]:
    """Each model a service runs a job on that the gateway does not list. The buffers worker runs its diagnosing
    agent on the judge's model and no job on `agent.model`."""
    found = []
    for svc in stack.services.values():
        for block in ("judge",) if svc.app.package == "mia_buffers" else ("agent", "judge"):
            name = getattr(getattr(svc.cfg, block, None), "model", None)
            if name is not None and name not in listed:
                found.append(f"{svc.name}: {block}.model {name!r} is not a model the gateway lists")
        for judge, named in getattr(getattr(svc.cfg, "judge", None), "judges", {}).items():
            if named.model not in listed:
                found.append(f"{svc.name}: judge.judges.{judge}.model {named.model!r} is not a model the gateway lists")
    return found


def gateway_problems(stack: Stack, listed: Callable[[GatewayCfg], list[str]] | None = None) -> list[str]:
    """What stops `mia up` about the model gateway, a sentence each; none with no `gateway` block. The key file
    and Claude Code's program, where their directories lie, the two things the base policy may not hold (an
    agent mode, which binds the account's Claude login into a job, and a queue of multi-node jobs, which run
    outside the sandbox's proxy), and what the gateway answers when it is asked for its models with the key
    (`listed`, by default `mia_core.gateway.models`). A gateway that does not answer is a warning: the repair
    agent finds it."""
    gateway = stack.manifest.gateway
    if gateway is None:
        return []
    base_policy = stack.manifest.csub.base_policy
    try:
        base = tomllib.loads(base_policy.read_text())
    except (OSError, tomllib.TOMLDecodeError) as error:
        return [f"csub.base_policy: {base_policy} cannot be read ({error})"]
    found = key_problems = _key_problems(gateway.key_file)
    found = found + _program_problems(gateway.claude_code)
    roots = [root for root in (base.get("broker") or {}).get("allowed_roots") or [] if isinstance(root, str)]
    for setting, folder in (
        ("gateway.key_file", gateway.key_file.parent),
        ("gateway.claude_code", gateway.claude_code.parent),
    ):
        found += _place_problems(stack, setting, folder, roots)
    if agents := sorted(base.get("agents") or {}):
        found.append(
            f"csub.base_policy: its [agents] table holds {', '.join(agents)}; with a gateway it is empty: an agent "
            "mode binds the account's Claude login into a job"
        )
    for name, queue in sorted((base.get("queues") or {}).items()):
        if isinstance(queue, dict) and "node_slots" in queue:
            found.append(
                f"csub.base_policy: queue {name} takes multi-node jobs (node_slots), which run outside the "
                "sandbox's proxy; with a gateway no queue takes them"
            )
    if key_problems:
        return found  # a key that anyone could have read or replaced is not sent
    try:
        found += _model_problems(stack, (listed or models)(gateway))
    except GatewayRefused as error:
        found.append(f"gateway.key_file: the gateway does not take the key ({error})")
    except GatewayDown as error:
        print(f"mia: warning: the model gateway does not answer ({error}); no agent job can run", file=sys.stderr)
    return found


def broker_command(svc: Service, csub: CsubCfg, policy: Path, sock: Path) -> str:
    """The broker window's command line: `csub-broker --serve` on this host, or with `csub.broker: relay` a
    `csub relay` on the same socket that forwards each request over ssh to this checkout's csub-broker on the
    submit host, on the same generated policy (the home directory is shared with it)."""
    log = svc.host / "logs/broker.log"
    if csub.broker == "local":
        command = shell(BROKER, "--policy", policy, "--serve", sock)
    else:
        env = ["CSUB_TRANSPORT=ssh", f"CSUB_SSH_HOST={csub.ssh_host}"]
        if csub.ssh_user:
            env.append(f"CSUB_SSH_USER={csub.ssh_user}")
        env += [f"CSUB_SSH_KEY={csub.ssh_key}", f"CSUB_BROKER_CMD={BROKER} --policy {policy}"]
        command = shell("env", *env, CSUB, "relay", sock)
    return f"{command} 2>&1 | tee -a {shell(log)}"


BROKER_START_S = 15  # how long `mia up` waits for a relay's socket before probing the broker through it


def broker_answers(sock: Path) -> str | None:
    """Ask the broker behind `sock` what it allows (`csub probe`) once the socket is there: None when it answers,
    else the last line of what csub said, so a key the submit host refuses is found at start, not at the first job."""
    for _ in range(BROKER_START_S * 5):
        if sock.exists():
            break
        time.sleep(0.2)
    else:
        return f"relay: no socket at {sock} after {BROKER_START_S} s"
    env = {**os.environ, "CSUB_TRANSPORT": "unix", "CSUB_SOCKET": str(sock)}
    done = subprocess.run([str(CSUB), "probe"], env=env, capture_output=True, text=True)
    if done.returncode == 0:
        return None
    lines = (done.stderr or done.stdout).strip().splitlines()
    return lines[-1] if lines else f"csub probe exited {done.returncode}"


WORKER_START_S = 90  # how long `mia up` waits for a new worker's first poll
API_START_S = 30  # ... and for buffer-api to take connections, before any worker that writes to it starts


def api_started(svc: Service, endpoint: tuple[str, int]) -> bool:
    """Wait until buffer-api takes connections. False when its window dies first or `API_START_S` pass."""
    for _ in range(API_START_S * 5):
        if "api" in dead_windows(svc.name):
            return False
        try:
            socket.create_connection(endpoint, timeout=1).close()
        except OSError:
            time.sleep(0.2)
        else:
            return True
    return False


async def _polls_since(svc: Service, since: float) -> bool:
    from autodev.cli import _client
    from mia_core.temporal import last_poll

    client = await _client(svc.cfg)
    for _ in range(WORKER_START_S):
        if dead_windows(svc.name):
            return False
        polled = await last_poll(client, svc.cfg.temporal.namespace, svc.cfg.task_queue)
        # ponytail: this host's clock against Temporal's; a server more than ~30 s behind fails a good start
        if polled is not None and polled >= since:
            return True
        await asyncio.sleep(1)
    return False


def worker_started(svc: Service, since: float) -> bool:
    """Wait for the service's worker to poll its task queue after `since` (Unix seconds). False when a window of
    the service dies first, or `WORKER_START_S` pass without a poll."""
    return asyncio.run(_polls_since(svc, since))


def service_up(svc: Service, stack: Stack, temporal: Temporal) -> int:
    """Start one app service: broker + sandboxed worker in tmux (buffer-api before the worker, which starts once
    it answers), then apply its poll schedule, then wait for the worker's first poll: 1 when it never comes. Temporal is started (managed) or verified (external) first.
    Re-running on a live session only re-applies the schedule, so a run that failed partway is repaired by
    running it again; a session with a dead window is reported, not repaired."""
    cfg = svc.cfg
    if not svc.secret:  # the sandbox masks .env and tmux passes no env, so the GitHub secret must be a file
        sys.exit(f"{svc.name}: set github.token_file (auth: token) or github.private_key_path (auth: app)")
    sandbox = stack.manifest.sandbox_dir / "sandbox-run.sh"
    csub = stack.manifest.csub
    prerequisites = [
        (PY, "run `pixi install`"),
        (BROKER, "run `pixi install`"),
        (sandbox, "set sandbox_dir in mia.yaml"),
    ]
    if csub.broker == "relay":
        prerequisites.append((CSUB, "run `pixi install`"))
    for path, hint in prerequisites:
        if not os.access(path, os.X_OK):
            sys.exit(f"{svc.name}: {path} not found ({hint})")
    endpoint = svc.app.api_endpoint(cfg)
    if endpoint and endpoint[0] in ("localhost", "127.0.0.1", "::1"):  # the sandbox bypasses its proxy for these
        sys.exit(f"{svc.name}: service.url must name this host, not {endpoint[0]}: inside the sandbox that is the "
                 "sandbox's own loopback, where nothing listens")  # fmt: skip
    if svc.app.has_local_root:
        local_root = cfg.paths.local_root
        if local_root is None:
            sys.exit(f"{svc.name}: set paths.local_root in mia.yaml (host-local disk for the lock directory and the "
                     "service state)")  # fmt: skip
        try:
            require_local_dir(local_root)
        except RuntimeError as error:
            sys.exit(f"{svc.name}: {error}")
        for d in (cfg.paths.locks, cfg.paths.ledger_file.parent):
            d.mkdir(parents=True, exist_ok=True)
    token_file = svc.token_file
    if svc.app.package == "mia_buffers" and token_file is None:
        sys.exit(f"{svc.name}: set service.token_file in mia.yaml and run `mia init-token`")
    if token_file is not None:
        try:
            require_secret_file(token_file)
        except RuntimeError as error:
            sys.exit(f"{svc.name}: {error}")
    if problems := gateway_problems(stack):
        sys.exit("mia: " + "\nmia: ".join(problems))
    policy = ensure_policy(stack)
    try:
        require_local_dir(svc.run)  # the socket dir: host-local, like local_root
    except RuntimeError as error:
        sys.exit(f"{svc.name}: csub.run_dir: {error}")
    for d in (svc.state / "logs", svc.host / "logs", *_rw_binds(svc)):
        d.mkdir(parents=True, exist_ok=True)

    temporal.up()
    temporal.ensure_namespace(cfg.temporal.namespace)

    schedule = [str(PY), "-m", svc.app.module, "schedule", "apply"]
    env = {**os.environ, **svc.env()}
    if is_running(svc.name):
        subprocess.run(schedule, env=env, check=True)
        if dead := dead_windows(svc.name):
            print(f"{svc.name}: its {', '.join(dead)} has exited: mia restart {svc.name}", file=sys.stderr)
            return 1
        print(f"{svc.name}: already running (tmux attach -t {svc.name})")
        return 0

    sock = svc.run / "csub.sock"
    sock.unlink(missing_ok=True)  # a broker killed with its session left its socket; the probe must not reach it
    new_session(svc.name, "broker", broker_command(svc, csub, policy, sock), keep=True)
    if csub.broker == "relay" and (problem := broker_answers(sock)) is not None:
        print(f"{svc.name}: NOT RUNNING: the relay cannot reach the broker: {problem}", file=sys.stderr)
        print(f"{svc.name}: see `mia logs {svc.name} broker`; then `mia restart {svc.name}`", file=sys.stderr)
        return 1
    allow = ["github.com", "api.github.com", temporal.host]
    if (service := getattr(cfg, "service", None)) and (host := urlparse(service.url).hostname):
        allow.append(host)  # every worker with a `service` block writes the registry (mia-data's dataset rows too)
    if endpoint:  # buffer-api: on the host, unsandboxed like the broker
        env_pairs = [f"{name}={value}" for name, value in svc.env().items()]
        api = shell("env", *env_pairs, PY, "-m", svc.app.module, "serve")
        new_window(svc.name, "api", f"{api} 2>&1 | tee -a {shell(svc.host / 'logs/api.log')}")
        if not api_started(svc, endpoint):  # no worker starts on a registry that does not answer
            print(
                f"{svc.name}: NOT RUNNING: buffer-api did not come up in {API_START_S} s. Its last lines:",
                file=sys.stderr,
            )
            print(last_lines(svc.name, "api"), file=sys.stderr)
            print(f"{svc.name}: see `mia logs {svc.name} api`; then `mia restart {svc.name}`", file=sys.stderr)
            return 1
    # cwd = the state dir, which sandbox-run.sh binds read-write; the repo (code + pixi env), config and secret
    # are read-only. The worker reaches Temporal through the sandbox's allowlist proxy.
    mounts: list[object] = ["--ro", PROJECT_DIR, "--ro", svc.config_path, "--ro", svc.secret]
    if token_file is not None and token_file != svc.secret:
        mounts += ["--ro", token_file]
    for flag, path in svc.app.extra_mounts(cfg):
        if flag == "--ro":
            mounts += [flag, path]
    gateway = stack.manifest.gateway
    if gateway is not None and svc.app.package == "mia_buffers":  # its repair agent asks the gateway for its models
        mounts += ["--ro", gateway.key_file.parent]
        allow.append(gateway.host)
    for path in _rw_binds(svc):
        mounts += ["--rw", path]
    worker = shell(
        sandbox, *mounts, *(a for h in allow for a in ("--allow", h)), "--",
        "env", *(f"{key}={value}" for key, value in svc.env().items()), "CSUB_TRANSPORT=unix", f"CSUB_SOCKET={sock}",
        f"{svc.app.proxy_env}=1", PY, "-m", svc.app.module, "worker",
    )  # fmt: skip
    since = time.time()
    new_window(svc.name, "worker", f"cd {shell(svc.state)} && {worker}")
    subprocess.run(schedule, env=env, check=True)
    if not worker_started(svc, since):
        dead = dead_windows(svc.name)
        what = f"its {', '.join(dead)} exited" if dead else f"its worker has not polled Temporal in {WORKER_START_S} s"
        print(f"{svc.name}: NOT RUNNING: {what}. Its last lines:", file=sys.stderr)
        print(last_lines(svc.name, dead[0] if dead else "worker"), file=sys.stderr)
        print(f"{svc.name}: see `mia attach {svc.name}` and `mia logs {svc.name}`", file=sys.stderr)
        return 1
    print(f"{svc.name}: started (attach: mia attach {svc.name}; logs: mia logs {svc.name} -f)")
    return 0
