"""Configuration shared by every MIA application: the common models, .env loading and the mia.yaml merge.

`mia.yaml` holds the sections every service shares plus a `services` map; `service_config` turns it into the
one-service dict an application's own config model validates.
"""

from __future__ import annotations

import copy
import os
import re
import sys
from pathlib import Path
from typing import Literal, overload
from urllib.parse import urlparse

import yaml
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from .hosts import is_ip_literal
from .layout import Layout

PROJECT_DIR = Path(__file__).resolve().parent.parent

MANIFEST_ONLY = frozenset({"host", "sandbox_dir", "services"})  # top-level keys no service config receives
TEMPORAL_MANIFEST_ONLY = frozenset({"managed", "state_dir"})  # temporal keys read by the ops CLI, not by services


class TemporalCfg(BaseModel):
    address: str = "localhost:7233"
    namespace: str = "default"
    ui_url: str | None = None  # the Temporal web UI; the buffers page links each dataset's workflow when set
    via_https_proxy: bool = False  # inside agentic-sandbox: reach Temporal through the allowlist proxy
    poll_minutes: int = 2
    max_activities: int = Field(default=32, ge=1)  # activities a worker runs at once on its main queue
    max_awaits: int = Field(default=100, ge=1)  # cluster jobs a worker waits for at once (its await queue)
    max_turns: int = Field(default=100, ge=1)  # buffer rounds a worker waits with for their turn (its turns queue)


class ServiceCfg(BaseModel):
    url: str  # buffer-api base URL, reachable from the worker; buffer-api listens on its host and port
    public_url: str | None = None  # where a person opens the page, e.g. https behind a proxy; unset: `url`
    token_file: Path | None = None  # the worker token the service checks; comes out expanded and absolute

    @property
    def page_url(self) -> str:
        """The page's address as a person opens it, with no trailing slash: every link to the page starts with it."""
        return (self.public_url or self.url).rstrip("/")

    @field_validator("token_file")
    @classmethod
    def _expand(cls, token_file: Path | None) -> Path | None:
        return token_file.expanduser().absolute() if token_file else None  # not resolve(): follow no symlink

    @field_validator("url")
    @classmethod
    def _has_port(cls, url: str) -> str:
        """An explicit port, so `serve` and `mia up` read the same one from the URL."""
        if urlparse(url).port is None:
            raise ValueError("service.url needs an explicit port, e.g. http://host.example.org:8765")
        return url


class GatewayCfg(BaseModel):
    """The model gateway every agent job and judge of the installation goes through, in place of the Claude Code
    login: its address, the file that holds the installation's key and nothing else, and Claude Code's program.
    Each of the two files is alone in its directory, which is what a job is given."""

    url: str  # https and a host name, no path: `/v1/...` is appended by whoever calls
    key_file: Path  # comes out expanded and absolute
    claude_code: Path  # the program, named `claude`: its directory is put on a job's PATH

    @property
    def host(self) -> str:
        """The gateway's host name, as a job's request and the csub policy name it."""
        return (urlparse(self.url).hostname or "").lower()

    @field_validator("key_file", "claude_code")
    @classmethod
    def _expand(cls, path: Path) -> Path:
        return path.expanduser().absolute()  # not resolve(): follow no symlink

    @field_validator("url")
    @classmethod
    def _address(cls, url: str) -> str:
        parsed = urlparse(url)
        host = parsed.hostname or ""
        if parsed.scheme != "https" or not host or parsed.path not in ("", "/") or parsed.query or parsed.username:
            raise ValueError("gateway.url is https://<host>[:port], with no path: the routes are appended to it")
        if is_ip_literal(host):
            raise ValueError("gateway.url names a host, never an IP address")
        return url.rstrip("/")

    @field_validator("claude_code")
    @classmethod
    def _named_claude(cls, path: Path) -> Path:
        if path.name != "claude":
            raise ValueError("gateway.claude_code is a file named `claude`: its directory joins a job's PATH")
        return path


class CsubCfg(BaseModel):
    """The csub block: the operator's policy (read, never written), the directory where mia keeps the policy it
    generates, where the broker runs (`local`: csub-broker on this host; `relay`: csub relay to a csub-broker on
    `ssh_host`, reached with `ssh_key`) and the host-local directory of the broker sockets. Paths come out expanded
    and absolute."""

    base_policy: Path = Path("~/.config/csub/broker.toml")
    policy_dir: Path = Path("~/.local/state/csub")
    broker: Literal["local", "relay"] = "local"
    ssh_host: str | None = None  # relay only: the submit host
    ssh_user: str | None = None  # relay only: default, this user
    ssh_key: Path = Path("~/.ssh/csub_ed25519")  # relay only
    run_dir: Path | None = None  # the broker sockets, host-local; None: /scratch/<user>

    @model_validator(mode="after")
    def _expand(self) -> CsubCfg:
        self.base_policy = self.base_policy.expanduser().absolute()
        self.policy_dir = self.policy_dir.expanduser().absolute()
        self.ssh_key = self.ssh_key.expanduser().absolute()
        if self.run_dir is not None:
            self.run_dir = self.run_dir.expanduser().absolute()
        if self.broker == "relay" and not self.ssh_host:
            raise ValueError("csub.ssh_host: required when csub.broker is relay")
        return self


class KeeperCfg(BaseModel):
    minutes: int = Field(default=30, ge=1)  # SQLite backup cadence of buffer-api
    catalog_sync_hours: int = Field(default=24, ge=1)


class QuotaCfg(BaseModel):
    """Per disk root: how much the shared raw and staged caches may hold; the keeper evicts free assets to stay
    under. Per job is `LimitsCfg` (mia_data.config); per request is `AutonomyCfg`."""

    raw_bytes: float = Field(default=0, ge=0)  # 0 = unlimited
    staged_bytes: float = Field(default=0, ge=0)
    headroom_bytes: float = Field(default=200e9, ge=0)
    hold_hours: float = Field(default=48, ge=0)  # an asset unused this long is evictable


class RootBudgetCfg(BaseModel):
    """What one root request (a buffer, prep or dataset issue) may spend in all (spec autonomous-gates §8)."""

    max_usd: float = Field(default=100, ge=0)
    max_fetch_bytes: float = Field(default=500e9, ge=0)
    max_jobs: int = Field(default=200, ge=1)
    max_concurrent_jobs: int = Field(default=20, ge=1)
    max_days: float = Field(default=14, gt=0)


class AutonomyCfg(BaseModel):
    """Per request, and the operator's switches over the autonomous gates: the pause, the quarantine hold and the
    `root` caps that add up every job one issue causes. Per job is `LimitsCfg`; per disk root is `QuotaCfg`."""

    pause: bool = False  # `mia pause` flips it; every workflow stops at its next job while it is set
    quarantine_days: float = Field(default=30, ge=0)  # a revoked artifact is held this long before eviction
    root: RootBudgetCfg = RootBudgetCfg()
    # What this installation pays for a dollar Claude Code counts (it counts list price): a budget books an
    # agent job's reservation and its cost times this, so `max_usd` is money paid.
    price_factor: float = Field(default=1.0, gt=0)

    @overload
    def booked(self, usd: float) -> float: ...
    @overload
    def booked(self, usd: None) -> None: ...
    def booked(self, usd: float | None) -> float | None:
        """What a budget books for `usd` dollars as Claude Code or the gateway counts them: that times
        `price_factor`, the one place it is applied. None, a cost nobody read, stays None."""
        return None if usd is None else usd * self.price_factor

    def caps(self) -> dict[str, float]:
        """The root caps as the `caps` dict buffer-api's reserve route takes."""
        return dict(self.root.model_dump())


class GateCfg(BaseModel):
    """One judged gate (spec autonomous-gates §9): `off` runs no judge, `shadow` records the verdict beside the human's and
    decides nothing, `active` lets the judge decide: an approve authorizes, and at the crops gate a set with a
    `suspect` or `bad` crop is sent back to the developer (spec judge-decides §3). `max_reworks` is how often the
    judge may send one dataset's sets back before a person is asked (§4.3)."""

    mode: Literal["off", "shadow", "active"] = "off"
    max_reworks: int = Field(default=1, ge=0)
    by: str | None = None  # a name under `judge.judges`; none: the judge of the block, a Claude Code job

    @model_validator(mode="before")
    @classmethod
    def _no_suspect_cap(cls, data: object) -> object:
        """Refuse a config that still sets the suspect cap, saying what took its place."""
        if isinstance(data, dict) and "max_suspect" in data:
            raise ValueError("max_suspect is gone: one suspect finding sends a set back; max_reworks bounds how often")
        return data

    @field_validator("mode", mode="before")
    @classmethod
    def _bare_off(cls, value: object) -> object:
        """YAML reads a bare `off` as false; take it as the mode it was meant to be."""
        return "off" if value is False else value


class NamedJudgeCfg(BaseModel):
    """A judge that is one request with the whole evidence, sent by the judge program (`mia_core/judge/request.py`)
    to a model of the gateway. An entry sets the model and nothing else: the budget, the walltime and the least
    confidence are the block's."""

    model_config = ConfigDict(extra="forbid")

    model: str


class JudgeCfg(BaseModel):
    """The judge job (spec autonomous-gates §4): the model (a different one from the authors' is a precaution, not
    a rule), what one run may cost and run for, the confidence under which it abstains, and the mode of each gate."""

    model: str = "opus"
    max_budget_usd: float = Field(default=2.0, gt=0)
    walltime_min: int = Field(default=30, gt=0)
    min_confidence: float = Field(default=0.6, ge=0, le=1)
    crops: GateCfg = GateCfg()
    review: GateCfg = GateCfg()
    judges: dict[str, NamedJudgeCfg] = {}

    @model_validator(mode="after")
    def _named(self) -> JudgeCfg:
        """A named judge has a name a job can be given, `crops.by` names one, and the review judge is the block's."""
        for name in self.judges:
            if name == "current" or not re.fullmatch(r"[a-z0-9][a-z0-9._-]{0,63}", name):
                raise ValueError(
                    f"judge.judges: {name!r} is no judge's name (lower-case letters, digits, . _ -; "
                    "`current` is the judge of the block)"
                )
        if self.crops.by is not None and self.crops.by not in self.judges:
            raise ValueError(f"judge.crops.by {self.crops.by!r} is not one of judge.judges")
        if self.review.by is not None:
            raise ValueError(
                "judge.review.by is not available: the review judge reads a checkout, as a Claude Code job"
            )
        return self

    @field_validator("review")
    @classmethod
    def _review_grants_nothing(cls, gate: GateCfg) -> GateCfg:
        """Nothing merges on the review judge's verdict, so `active` there would only post a false "approved
        automatically"."""
        if gate.mode == "active":
            raise ValueError("judge.review.mode: active is not available (nothing grants on its verdict); use shadow")
        return gate

    def _gates(self) -> dict[str, GateCfg]:
        return {"crops": self.crops, "review": self.review}

    def on_gates(self) -> frozenset[str]:
        """The gates whose judge runs at all (shadow or active)."""
        return frozenset(gate for gate, cfg in self._gates().items() if cfg.mode != "off")

    def enabled_gates(self) -> frozenset[str]:
        """The gates whose judge verdict authorizes (`authorized(enabled_gates=...)`)."""
        return frozenset(gate for gate, cfg in self._gates().items() if cfg.mode == "active")


def csub_config(manifest: dict) -> CsubCfg:
    """The manifest's csub block; `policy_dir` defaults to `<paths.state_root>/csub` when that is set."""
    values = dict(manifest.get("csub") or {})
    state_root = (manifest.get("paths") or {}).get("state_root")
    if state_root is not None and "policy_dir" not in values:
        values["policy_dir"] = str(Path(state_root) / "csub")
    return CsubCfg(**values)


def load_dotenv(path: Path = PROJECT_DIR / ".env") -> None:
    """Minimal .env loader: KEY=VALUE lines; variables already in the environment win."""
    if not path.is_file():
        return
    for line in path.read_text().splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.removeprefix("export ").partition("=")
        os.environ.setdefault(key.strip(), value.strip().strip("'\""))


def manifest_path(path: str | os.PathLike | None = None) -> Path:
    """The manifest to read: `path`, else $MIA_CONFIG, else mia.yaml in the project directory."""
    return Path(path or os.environ.get("MIA_CONFIG") or PROJECT_DIR / "mia.yaml")


def read_manifest(path: Path) -> dict:
    """Parse the manifest, exiting with a one-line message if it is missing, not YAML, or not a mapping."""
    if not path.is_file():
        sys.exit(f"mia: config not found at {path} (copy mia.yaml.example, or set $MIA_CONFIG)")
    try:
        data = yaml.safe_load(path.read_text())
    except yaml.YAMLError as err:
        sys.exit(f"mia: invalid config {path}: {err}")
    if not isinstance(data, dict):
        sys.exit(f"mia: invalid config {path}: expected a mapping at the top level")
    return data


def _app_of(block: object) -> str | None:
    return block.get("app") if isinstance(block, dict) else None


# the namespace each application's Config works in when mia.yaml names none for it
APP_NAMESPACE = {"autodev": "default", "mia-data": "mia-data", "mia-buffers": "mia-buffers"}


def _namespace(services: dict, shared: object, name: str) -> str:
    """The Temporal namespace service `name` works in, by the rule its application's Config follows: the one its
    block names, else the one the shared section names, else its application's default."""
    block = services[name] if isinstance(services[name], dict) else {}
    for section in (block.get("temporal"), shared):
        if isinstance(section, dict) and "namespace" in section:
            return str(section["namespace"])
    return APP_NAMESPACE.get(str(block.get("app")), "default")


def service_config(manifest: dict, name: str) -> dict:
    """Merge the shared sections with service `name`'s block (one level deep); the input is not modified."""
    services = manifest.get("services")
    if not isinstance(services, dict) or name not in services:
        known = sorted(services) if isinstance(services, dict) else []
        raise ValueError(f"no service {name!r} in mia.yaml; services: {known}")
    block = services[name]
    if not isinstance(block, dict) or not isinstance(block.get("app"), str):
        raise ValueError(f"services.{name}: needs app: autodev | mia-data | mia-buffers")
    if "config" in block:  # a file name is no section, and nothing would read the file
        raise ValueError(
            f"services.{name}.config: a service reads its block of mia.yaml and no file of its own; "
            f"move that file's sections into services.{name}"
        )
    result = copy.deepcopy({key: value for key, value in manifest.items() if key not in MANIFEST_ONLY})
    if isinstance(result.get("temporal"), dict):
        result["temporal"] = {k: v for k, v in result["temporal"].items() if k not in TEMPORAL_MANIFEST_ONLY}
    for key, value in block.items():
        if key == "app":
            continue
        if key == "gateway":  # `mia up` checks one gateway: its key, its program, the models it lists
            raise ValueError(
                f"services.{name}.gateway: the gateway is the installation's; set `gateway` at the top of mia.yaml"
            )
        if not isinstance(value, dict):
            raise ValueError(f"services.{name}.{key}: a service block holds sections; {key!r} is not a mapping")
        shared = result.get(key) or {}
        if not isinstance(shared, dict):
            raise ValueError(f"{key}: the shared section must be a mapping")
        result[key] = {**shared, **copy.deepcopy(value)}
    result["deployment"] = name
    result["csub"] = csub_config(manifest).model_dump(mode="json")
    if block["app"] == "mia-buffers":
        # buffer-api starts and signals mia-data's workflows: tell it their namespace and task queue (the task
        # queue is the service's name). A manifest without such a service leaves the model's default.
        shared = manifest.get("temporal")
        data_name = next((key for key, other in services.items() if _app_of(other) == "mia-data"), None)
        if data_name is not None:
            namespace = _namespace(services, shared, data_name)
            result["datasets_pipeline"] = {"namespace": namespace, "task_queue": data_name}
        # and its /health says whether a worker polls each service's task queue: every service, by namespace
        result["workers"] = {other: _namespace(services, shared, other) for other in services}
        # and it serves the job records of the service that runs autodev on the snippets repo, when that service
        # works under a root of its own
        github = result.get("github")
        snippets_repo = github.get("snippets_repo") if isinstance(github, dict) else None
        for other in services.values():
            theirs, paths = (other.get("github"), other.get("paths")) if isinstance(other, dict) else (None, None)
            if _app_of(other) == "autodev" and isinstance(theirs, dict) and isinstance(paths, dict):
                if snippets_repo and theirs.get("repo") == snippets_repo and isinstance(paths.get("work_root"), str):
                    result["snippets_paths"] = service_config(manifest, _name_of(services, other))["paths"]
    paths = result.get("paths")
    if isinstance(paths, dict) and "state_root" in paths:
        state_root = paths.pop("state_root")
        if not isinstance(state_root, str):
            raise ValueError("paths.state_root must be a path string")
        paths.setdefault("state_dir", str(Path(state_root) / name))
    return result


def _name_of(services: dict, block: object) -> str:
    return next(name for name, other in services.items() if other is block)


# the directories two services both use, by the apps of the two: each must name the same one
SHARED_ROOTS = ("raw_root", "storage_root", "inputs_root", "evidence_root", "records_root")


def _named(config: dict, root: str) -> str | None:
    """Where service config `config` has `root`, as its layout resolves it; None when it has none."""
    paths = config.get("paths") or {}
    value = getattr(Layout(**{"state_dir": "/", **paths}), root) if root in Layout.model_fields else paths.get(root)
    value = value.get("path") if isinstance(value, dict) else value
    return os.path.normpath(os.path.expanduser(str(value))) if value else None


def layouts_disagree(manifest: dict) -> list[str]:
    """A sentence for each directory that two services of `manifest` share and name differently: a service's
    `paths` block may override the shared one, and two services with two raw caches would each be right alone.
    Of the autodev services only the one on mia-data's snippets repo is asked, and only where it names its
    evidence itself: one that names none looks for none."""
    services = manifest.get("services")
    services = services if isinstance(services, dict) else {}
    asked = [name for name, block in services.items() if isinstance(block, dict)]
    configs = {name: service_config(manifest, name) for name in asked}
    by_app = {app: [name for name in asked if _app_of(services[name]) == app] for app in APP_NAMESPACE}
    pairs = [
        (first, other, root) for first in by_app["mia-data"] for other in by_app["mia-buffers"] for root in SHARED_ROOTS
    ]
    for other in by_app["autodev"]:
        agent, theirs = configs[other].get("agent") or {}, configs[other].get("paths") or {}
        if old := agent.get("evidence_dir"):
            configs[other] = {
                **configs[other],
                "paths": {**theirs, "evidence_root": theirs.get("evidence_root") or old},
            }
        repo = (configs[other].get("github") or {}).get("repo")
        if repo and (old or theirs.get("evidence_root")):
            pairs += [
                (first, other, "evidence_root")
                for first in by_app["mia-data"]
                if (configs[first].get("github") or {}).get("snippets_repo") == repo
            ]
    lines = []
    for first, other, root in pairs:
        ours, theirs = _named(configs[first], root), _named(configs[other], root)
        if ours != theirs:
            lines.append(f"paths.{root}: {first} has {ours} and {other} has {theirs}; they share that directory")
    return lines


def load_service_config(name: str | None = None, path: str | os.PathLike | None = None) -> dict:
    """`service_config` of service `name` (else $MIA_SERVICE) of the manifest on disk, exiting with a readable
    message instead of raising."""
    name = name or os.environ.get("MIA_SERVICE")
    if not name:
        sys.exit("mia: no service is named: run `mia exec <service> ...`, or set $MIA_SERVICE to a service of mia.yaml")
    try:
        return service_config(read_manifest(manifest_path(path)), name)
    except ValueError as err:
        sys.exit(f"mia: {err}")
