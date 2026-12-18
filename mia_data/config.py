"""mia-data configuration: the service's block of mia.yaml, with a few environment-variable overrides.

mia-data names three GitHub repositories: the data repo (its name is in the dataset workflows' ids and budget
roots; nothing is written there), the snippets repo (mia-snippets, the loader code) and the catalog repo
(mia-agentic-search, the dataset records and download state). Secrets come only from the environment,
./.env and key files, never from the YAML.
"""

from __future__ import annotations

import math
import os
import re
import sys
from collections.abc import Mapping
from pathlib import Path
from typing import ClassVar, Literal
from urllib.parse import quote

import yaml
from pydantic import BaseModel, Field, ValidationError, model_validator

from autodev.config import PROJECT_DIR, AgentCfg, TemporalCfg, is_github_host, load_dotenv
from mia_core.config import AutonomyCfg, JudgeCfg, ServiceCfg, load_service_config, manifest_path

_ENV_OVERRIDES = {
    "TEMPORAL_ADDRESS": ("temporal", "address"),
    "MIA_DATA_TEMPORAL_VIA_PROXY": ("temporal", "via_https_proxy"),
}

# stage -> (label color, description); labels are `data:<stage>`
STAGES = {
    "new": ("ededed", "mia-data: nothing has run yet"),
    "matching": ("fbca04", "mia-data: matching the dataset to a snippet"),
    "developing": ("fbca04", "mia-data: agent writing a snippet"),
    "testing": ("fbca04", "mia-data: making the crops to review"),
    "review": ("1d76db", "mia-data: waiting for review"),
    "merging": ("1d76db", "mia-data: crops approved; autodev is merging the snippet PR"),
    "debugging": (
        "fbca04",
        "mia-data: a round stopped and is run again; the new round's debugging agent reads why first",
    ),
    "done": ("5319e7", "mia-data: crops saved"),
    "failed": ("d93f0b", "mia-data: a step failed; running it again may pass"),
    "blocked": ("b60205", "mia-data: stopped until a person decides or changes something"),
    "cancelled": ("cccccc", "mia-data: the round was cancelled"),
}
HUMAN_LABELS = {  # the actions a person takes
    "go": ("0e8a16", "Start (or restart) a mia-data round"),
    "resume": ("0e8a16", "Resume the round: every step that finished is kept, on the same pins"),
    "approve": (
        "0e8a16",
        "Approve the crops under review: they are saved to the dataset's folder (a snippet PR merges first)",
    ),
    "reject": (
        "d93f0b",
        "Reject the crops under review: your feedback goes to the agent fixing the snippet",
    ),
    "revoke": (
        "b60205",
        "Revoke this dataset's saved crops: buffers that drew from it are degraded, nothing is deleted",
    ),
}
# what a round does at a stage: none has run, one is in progress, one is open and waits for a person's answer,
# none is open short of the lifecycle's end, the end (spec overview §3.1). A worker decides by it; the status a
# person reads is buffer-api's, from the phase, the subject's hold and the repair agent's case about it.
PHASES = ("not started", "working", "waiting", "stopped", "done")
# stage -> (phase, the actions it accepts); "working" means a round is in progress, and a round in progress
# accepts only `cancel` (spec webapp-actions §5.1). `debugging` is between two rounds, so it also takes the `go`
# that runs the next one: the one the stopped round asks for as `debugger`, or a person's who does not want to wait. A verdict is
# taken at `review`, about the set under review, and at `done` as a `reject` of the saved set (spec
# judge-decides §5.2). buffer-api refuses any other action and a verdict about another set; the page offers only
# these. The workflow stays the code that carries a round out. `resume` (spec resume-restart §4.3) goes on with a round that
# stopped or waits for its verdict: not where nothing has run, nothing is missing, or the debugger's own run
# follows.
STAGE_ACTIONS: dict[str, tuple[str, frozenset[str]]] = {
    "new": ("not started", frozenset({"go"})),
    "matching": ("working", frozenset({"cancel", "stop"})),
    "developing": ("working", frozenset({"cancel", "stop"})),
    "testing": ("working", frozenset({"cancel", "stop"})),
    # go: start over, the set is dropped; resume: the set stays, and is judged if the judge never looked
    "review": ("waiting", frozenset({"approve", "reject", "go", "resume", "cancel"})),
    "merging": ("working", frozenset({"cancel", "stop"})),
    "debugging": ("working", frozenset({"go", "cancel", "stop"})),
    "done": ("done", frozenset({"go", "reject", "revoke"})),
    "failed": ("stopped", frozenset({"go", "resume", "revoke"})),
    "blocked": ("stopped", frozenset({"go", "resume", "revoke"})),
    "cancelled": ("done", frozenset({"go", "resume", "revoke"})),
}


# What a round is doing at each stage it works or waits at: the sentence of the stage's start entry when the round
# has nothing more specific to say.
STAGE_SENTENCES = {
    "matching": "An agent looks for an existing reader snippet that fits the dataset's files.",
    "developing": "autodev writes a reader snippet for the dataset; each head of its pull request is tested here.",
    "testing": "The worker makes the sample crops a reviewer will look at.",
    "review": "The sample crops are ready and wait for a reviewer to approve or reject them.",
    "merging": "The crops are approved; the reader's pull request is being merged.",
    "debugging": "The round stopped and is run again shortly; the new round's debugging agent reads why first.",
}


def stage_word(stage: str) -> str:
    """`stage` as it is called now. A dataset once had a stage `needs-human`, a stop that did not say whether the
    round failed or was blocked: a run that carries it, or still writes it, means `failed` (spec overview §3.3).
    It goes once no such run can be open."""
    return "failed" if stage == "needs-human" else stage


def round_open(stage: str | None) -> bool:
    """Whether a dataset at `stage` has a round open: working, or waiting for its review. This is what code asks
    (the keeper before it evicts a raw cache, the planner before it offers a dataset for preparation)."""
    return STAGE_ACTIONS.get(stage or "", ("",))[0] in ("working", "waiting")


def dataset_state(stage: str, saved: bool) -> str:
    """What a dataset's registry row says of the data at `stage`: `in-progress` while a round is open (working,
    or waiting at `review`), `prepared` once a round ended `done` with its crops saved, `stopped` when a round
    ended and the dataset is not prepared. It never says who has to act: the subject's status does."""
    if round_open(stage):
        return "in-progress"
    return "prepared" if stage == "done" and saved else "stopped"


def row_state(state: str, stage: str | None) -> str:
    """A dataset row's `state` as it is called now, `stage` being the row's stage: a worker that runs the code
    of before the rename still writes `needs-human` for a round that waits at `review` or has ended. It goes
    with `stage_word`."""
    if state != "needs-human":
        return state
    return "in-progress" if round_open(stage) else "stopped"


EXTRA_LABELS = {  # the plain labels `init-labels` creates beside the stage labels
    "has-labels": ("c5def5", "Dataset ships labels or annotations"),
}


class GitHubCfg(BaseModel):
    data_repo: str
    snippets_repo: str
    catalog_repo: str
    # whether a fix the debugger leaves for a dataset's record is filed as a pull request against the catalog;
    # off, the round says what it would have proposed. On needs the App installed on the catalog repository.
    catalog_fixes: bool = False
    snippets_git_url: str | None = None  # clone URL override for the snippet mirror (default: GitHub https)
    # the org a new snippet's name carries, `<what-it-reads>-<org>-<K>`, where the snippets repo is a fork whose
    # snippets may reach another repo's main; unset, the name ends in `-i<K>`
    snippet_org: str | None = Field(default=None, pattern=r"^[a-z0-9]+$")
    auth: Literal["token", "app"] = "token"
    token_env: str = "GITHUB_TOKEN"
    token_file: Path | None = None
    app_id: int | None = None
    installation_id: int | None = None
    private_key_path: Path | None = None
    api_url: str = "https://api.github.com"


class PathsCfg(BaseModel):
    """`work_root` and `storage_root` take a path, or `{path, url}` where `url` is where a browser (Fileglancer)
    shows that folder; issue comments then link the folders they mention."""

    ROOTS: ClassVar[tuple[str, ...]] = ("work_root", "storage_root")  # the roots that take `{path, url}`

    state_dir: Path = Path("~/.local/state/mia-data")
    work_root: Path
    work_root_url: str | None = None
    storage_root: Path
    storage_root_url: str | None = None
    local_root: Path | None = None  # a host-local directory; no `url`, so it is not one of ROOTS

    @model_validator(mode="before")
    @classmethod
    def _flatten(cls, data):
        """Accept `{path, url}` for a root and split it into the `<root>` and `<root>_url` fields."""
        if isinstance(data, dict):
            data = dict(data)
            for key in cls.ROOTS:
                if isinstance(value := data.get(key), dict):
                    data[key], data[f"{key}_url"] = value.get("path"), value.get("url")
        return data

    def link(self, path: Path) -> str | None:
        """The browse URL of `path`, from the url of the root it is under; None when that root has none."""
        for name in self.ROOTS:
            root, url = getattr(self, name), getattr(self, f"{name}_url")
            if url and path.is_relative_to(root):
                rel = path.relative_to(root)
                return url.rstrip("/") + ("" if rel == Path() else "/" + quote(rel.as_posix()))
        return None


class CropsCfg(BaseModel):
    size: int = 256
    per_round: int = 16
    test_per_round: int = 4


class LimitsCfg(BaseModel):
    """Per job: what one csub job may read, write and run for (plus one agent run's cost and one round's PR
    revisions). Per disk root is `QuotaCfg`; per request is `AutonomyCfg` (mia_core.config)."""

    job_bytes: float = 5e9
    job_walltime_min: int = 120
    agent_max_budget_usd: float = 5
    max_pr_revisions: int = 5
    debug_cycles: int = 1  # how often a round that stopped is run again by itself before it rests; 0 = never
    debug_wait_min: int = 5  # how long a round that stopped waits before its new round starts
    autodev_quiet_hours: float = (
        2  # a round waiting for a snippet ends `blocked` after this long without autodev at work
    )


class HarnessCfg(BaseModel):
    """`dir` takes a path, or `{path, url}` where `url` is where a browser (Fileglancer) shows that checkout; a
    job's page then links it."""

    dir: Path  # a checkout of the harness repo with its pixi environment installed
    dir_url: str | None = None

    @model_validator(mode="before")
    @classmethod
    def _flatten(cls, data):
        """Accept `{path, url}` for `dir` and split it into the `dir` and `dir_url` fields."""
        if isinstance(data, dict) and isinstance(value := data.get("dir"), dict):
            data = {**data, "dir": value.get("path"), "dir_url": value.get("url")}
        return data


class HostSlotsCfg(BaseModel):
    """How many jobs may read from one host at once: every job that reads a dataset's files holds a slot on each
    host it is given, in one count that buffer-api keeps."""

    start: int = Field(default=3, ge=1)  # a host's limit before the ledger says more
    max: int = Field(default=12, ge=1)  # no host gets more jobs than this
    learn: bool = False  # true: a host's learned limit is the one enforced; false: it is shown, and `start` holds

    @model_validator(mode="after")
    def _max_is_not_under_start(self) -> HostSlotsCfg:
        if self.max < self.start:
            raise ValueError(f"network.host_slots: max {self.max} is under start {self.start}")
        return self


class NetworkCfg(BaseModel):
    package_hosts: list[str] = ["pypi.org", "files.pythonhosted.org", "conda.anaconda.org", "repo.prefix.dev"]
    # buffer-api approves the exact host names a dataset needs, for that dataset, without waiting for a person
    auto_approve: bool = False
    host_slots: HostSlotsCfg = HostSlotsCfg()


class EvaluateCfg(BaseModel):
    enabled: bool = False  # the evaluate job after cropping; a switch only, no job is built yet


class Config(BaseModel):
    """The whole mia_data.yaml, validated, plus the derived names (labels, markers, queues) built from it."""

    deployment: str = "mia-data"
    github: GitHubCfg
    temporal: TemporalCfg = TemporalCfg(namespace="mia-data")
    autonomy: AutonomyCfg = AutonomyCfg()
    judge: JudgeCfg = JudgeCfg()
    paths: PathsCfg
    crops: CropsCfg = CropsCfg()
    limits: LimitsCfg = LimitsCfg()
    agent: AgentCfg = AgentCfg()
    harness: HarnessCfg
    network: NetworkCfg = NetworkCfg()
    service: ServiceCfg | None = None
    evaluate: EvaluateCfg = EvaluateCfg()

    @model_validator(mode="after")
    def _finish(self) -> Config:
        """Cross-field checks and path normalization that pydantic's per-field validation cannot do."""
        if not re.fullmatch(r"[a-z][a-z0-9-]{1,30}", self.deployment):
            raise ValueError(f"deployment {self.deployment!r}: use 2-31 chars of a-z, 0-9, '-'")
        if "namespace" not in self.temporal.model_fields_set:  # mia.yaml's shared temporal section has no namespace
            self.temporal.namespace = type(self).model_fields["temporal"].default.namespace
        self._check_github()
        self._resolve_paths()
        self._check_limits()
        self._check_agent()
        self._check_network()
        return self

    def _check_github(self) -> None:
        github = self.github
        if github.auth == "app" and not (github.app_id and github.installation_id and github.private_key_path):
            raise ValueError("github.auth=app needs github.app_id, installation_id and private_key_path")
        for attr in ("private_key_path", "token_file"):
            if getattr(github, attr):
                setattr(github, attr, getattr(github, attr).expanduser())

    def _resolve_paths(self) -> None:
        """Make every path absolute, and keep state_dir (secrets, never mounted) apart from the mounted roots.
        The roots are canonical, as csub wants a job's mounts. `local_root` stays as written, links unfollowed:
        `mia up` binds its lock directory into the worker's sandbox at this path and the worker reads the config
        again in there, where a link of the host (an image-mode /opt -> var/opt) does not exist. It goes to no job."""
        paths = self.paths
        for section in (paths, self.harness):
            for name, value in vars(section).items():
                if isinstance(value, Path):
                    value = value.expanduser()
                    setattr(section, name, Path(os.path.abspath(value)) if name == "local_root" else value.resolve())
        for other in (paths.work_root, paths.storage_root):
            if paths.state_dir == other or paths.state_dir in other.parents or other in paths.state_dir.parents:
                raise ValueError(f"paths.state_dir {paths.state_dir} overlaps {other}")

    def _check_limits(self) -> None:
        for name, value in vars(self.limits).items():
            if not (math.isfinite(value) and value > 0):
                raise ValueError(f"limits.{name} must be finite and positive")

    def _check_agent(self) -> None:
        """The agent section is autodev's; mia-data's jobs never read these fields, so setting them is a mistake."""
        for name in ("allow_hosts", "extra_mounts", "api_key_env"):
            if getattr(self.agent, name):
                raise ValueError(
                    f"agent.{name} is not used by mia-data (job hosts come from the binding and network.*, "
                    "mounts from the job builders); remove it"
                )

    def _check_network(self) -> None:
        """No GitHub host may be allowed to a job."""
        for host in self.network.package_hosts:
            if is_github_host(host):
                raise ValueError(f"network: {host!r} is a GitHub host")

    @property
    def task_queue(self) -> str:
        return self.deployment

    @property
    def await_queue(self) -> str:
        """The task queue for the long-running job waits, kept apart from the short activities."""
        return self.deployment + "-await"

    @property
    def mirror_queue(self) -> str:
        """The task queue of the mirror's passes, kept apart from the rounds' activities: a pass waits on
        GitHub, and no round waits for a pass."""
        return self.deployment + "-mirror"

    def label(self, stage: str) -> str:
        return f"data:{stage}"

    def workflow_id(self, issue: int) -> str:
        return f"mia-data/{self.github.data_repo}/issue-{issue}"

    def root_of(self, issue: int) -> str:
        """The root request id a round of this issue is charged to: `<issue repo>#<issue>` (mia-buffers inherits
        it with its own issue repo in `data_repo`)."""
        return f"{self.github.data_repo}#{issue}"

    def marker(self, text: str) -> str:
        """The HTML comment hidden in our own GitHub comments so we can find them again."""
        return f"<!-- mia-data: {text} -->"


def load_config(
    path: str | os.PathLike | None = None,
    *,
    cls: type[Config] = Config,
    env_var: str = "MIA_DATA_CONFIG",
    default_name: str = "mia_data.yaml",
    prog: str = "mia-data",
    overrides: Mapping[str, tuple[str, ...]] = _ENV_OVERRIDES,
    service: str | None = None,
) -> Config:
    """Load and validate the config file, exiting with a readable message if it is missing or invalid.

    With a service name (or $MIA_SERVICE) the config is that service's block of mia.yaml instead of the file.
    mia_buffers loads its `Config` subclass through the same function (`cls`, its own env var and file name)."""
    load_dotenv()
    service = service or os.environ.get("MIA_SERVICE")
    source: str | Path
    if service:
        source = f"{manifest_path(path)} (service {service})"
        data = load_service_config(service, path)
    else:
        path = Path(path or os.environ.get(env_var) or PROJECT_DIR / default_name)
        if not path.is_file():
            sys.exit(
                f"{prog}: config not found at {path} (copy mia.yaml.example to mia.yaml and set MIA_SERVICE, or set ${env_var})"
            )
        source = path
        data = yaml.safe_load(path.read_text()) or {}
    for env_name, key_path in overrides.items():
        if os.environ.get(env_name):
            node = data
            for key in key_path[:-1]:
                if node.get(key) is None:  # a bare `temporal:` in YAML parses as None
                    node[key] = {}
                node = node[key]
            node[key_path[-1]] = os.environ[env_name]
    try:
        return cls(**data)
    except ValidationError as err:
        sys.exit(f"{prog}: invalid config {source}:\n{err}")
