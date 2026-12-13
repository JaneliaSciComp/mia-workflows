"""mia-buffers configuration: mia_buffers.yaml, mia-data's sections plus the buffer roots and the service.

The buffer worker reuses mia-data's job machinery, so its config is mia-data's `Config` with a different issue
repo (`github.buffers_repo`), two more roots (`raw_root` for the shared raw cache, `staged_root` for the pyramids),
the buffer-api address and the sourcing knobs. `storage_root` is mia-data's: the approved bindings are read from
`<storage_root>/<dataset folder>/binding.yaml` (spec §3, §6.1).
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any, ClassVar, Literal

from pydantic import BaseModel, Field, model_validator

from autodev.config import TemporalCfg
from mia_core.config import CsubCfg, KeeperCfg, QuotaCfg, ServiceCfg
from mia_data import config as mia_data_config

# stage -> (label color, description); labels are `buffer:<stage>` (spec §1)
STAGES = {
    "new": ("ededed", "mia-buffers: spec saved, nothing has run yet"),
    "planning": ("fbca04", "mia-buffers: resolving the spec against the catalog"),
    "plan-review": ("1d76db", "mia-buffers: plan posted, waiting for Run on the page"),
    "sourcing": ("fbca04", "mia-buffers: staging datasets"),
    "staged": ("1d76db", "mia-buffers: staged, waiting for Approve on the page"),
    "serving": ("5319e7", "mia-buffers: the service is serving this buffer"),
    "retired": ("cccccc", "mia-buffers: staged data released"),
    "stopped": ("d93f0b", "mia-buffers: the round stopped"),
    "cancelled": ("cccccc", "mia-buffers: the round was cancelled"),
}
HUMAN_LABELS = {  # the actions a person takes, each the workflow signal of the same name
    "go": (
        "0e8a16",
        "Plan and stage this buffer, then wait for an approve (or run it again after editing the spec)",
    ),
    "plan": ("0e8a16", "Plan this buffer and wait for approval before staging"),
    "approve": ("0e8a16", "Approve the plan; start sourcing"),
    "retire": ("b60205", "Retire this buffer: release its staged data"),
    "revoke": ("b60205", "Revoke the records the action names: their volumes leave"),
}
# a preparation request's stages and its one action; its issue's stage label is `prep:<stage>`
PREP_STAGES = {
    "requested": ("fbca04", "mia-buffers: the request's datasets are handed to mia-data"),
    "done": ("5319e7", "mia-buffers: every requested dataset is settled"),
    "stopped": ("d93f0b", "mia-buffers: the request's round stopped"),
    "cancelled": ("cccccc", "mia-buffers: the request was cancelled"),
}
PREP_HUMAN_LABELS = {
    "go": ("0e8a16", "Prepare the datasets this request names, each from scratch"),
    "resume": ("0e8a16", "Prepare the datasets this request names: each runs what it has left"),
}
# stage -> (phase, the actions it accepts), as `mia_data.config.STAGE_ACTIONS` (spec webapp-actions §5.1).
# A round in progress (`working`) accepts `cancel`, `retire` (which ends the round as a cancel does, then
# releases every version the buffer still has), what feeds it (`dropped`) and the force stop; a new go or a
# revoke waits until it has ended or been cancelled. `retire` is accepted at every stage but `retired` (spec
# retire-anywhere): it always ends there, also with nothing to release. `serving` takes `dropped` too: a dataset
# that waited for its files at the approve keeps its place and joins when they land. The workflow stays the code
# that carries a round out, and two things a stage does not say stay its refusal: a `staged` buffer whose late
# datasets still have a job running refuses a go, and a `serving` buffer rebuilding a lost volume abandons the
# rebuild on a go or retire. `edit` replaces the definition text where the buffer rests: no round is open and it
# does not serve. buffer-api settles it itself, so the workflow hears of none.
STAGE_ACTIONS: dict[str, tuple[str, frozenset[str]]] = {
    "new": ("not started", frozenset({"edit", "go", "retire"})),
    "planning": ("working", frozenset({"cancel", "retire", "stop"})),
    "plan-review": ("waiting", frozenset({"approve", "go", "cancel", "retire", "stop"})),
    "sourcing": ("working", frozenset({"cancel", "dropped", "retire", "stop"})),
    "staged": ("waiting", frozenset({"approve", "go", "dropped", "cancel", "retire", "stop"})),
    "serving": ("done", frozenset({"go", "revoke", "retire", "dropped", "stop"})),
    "retired": ("done", frozenset({"edit", "go"})),
    "stopped": ("stopped", frozenset({"edit", "go", "retire"})),
    "cancelled": ("done", frozenset({"edit", "go", "retire"})),
}
# The states of a version of a buffer, in the order a round passes them: the kind of the version's newest event
# (spec buffer-states §3.1). A version hands out crops in `serving` and in no other. A buffer's stage is one of
# these words while its workflow holds a round or a version, written with the version's event by one stage write;
# `new` and `cancelled` are stages no version has. `retired` is written by the retire of a version, not by a
# stage write.
VERSION_STATES = ("planning", "plan-review", "sourcing", "staged", "serving", "stopped", "retired")
# The word a buffer's or a request's stage `stopped`, and a version's event `stopped`, had before (spec overview
# §3.3).
OLD_STOPPED = "needs-human"
# The words a buffer's stage and a version's event had before (spec buffer-states §3.1), each with the word it
# is now. A run that began before a rename still sends the old word and carries it in its state, so every write
# of a stage or an event takes it and stores the new one. A word goes once no such run can be open.
OLD_WORDS = {
    OLD_STOPPED: "stopped",
    "ready": "serving",
    "idle": "serving",
    "approved": "serving",
    "created": "planning",
    "planned": "plan-review",
}
OLD_STAGES = (OLD_STOPPED, "ready", "idle")  # those of them that were a buffer's stage, with a label of their own


def stage_word(stage: str) -> str:
    """A buffer's or a request's stage, or a version's event, as it is called now: the new word for an old one,
    anything else as it is."""
    return OLD_WORDS.get(stage, stage)


CANCELLABLE = ("planning", "plan-review", "sourcing", "staged")  # the buffer stages `cancel` ends a round at
PREP_STAGE_ACTIONS: dict[str, tuple[str, frozenset[str]]] = {
    "new": ("not started", frozenset({"go"})),  # a request has no `new` label: a subject before its first stage
    "requested": ("working", frozenset({"cancel", "stop"})),
    # go: every dataset of the request starts over; resume: each runs what it has left (spec resume-restart §5)
    "done": ("done", frozenset({"go", "resume"})),
    "stopped": ("stopped", frozenset({"go", "resume", "recheck"})),  # recheck: look at its datasets again
    "cancelled": ("done", frozenset({"go", "resume"})),
}
# What a round is doing at each stage it works or waits at: the sentence of the stage's start entry when the round
# has nothing more specific to say.
STAGE_SENTENCES = {
    "planning": "The spec is resolved against the catalog into a plan: the pool of datasets and their weights.",
    "plan-review": "The plan is in the timeline; the round waits here for an approve, and no job has run yet.",
    "sourcing": "The pool's datasets are staged and registered with the buffer, several at a time.",
    "staged": (
        "Enough has finished to decide; the round waits for an approve. "
        "The board in the timeline says what is on disk and what is still being staged."
    ),
}
PREP_STAGE_SENTENCES = {
    "requested": "The request's datasets are handed to mia-data; the request follows them until each has settled.",
}


def stage_pass(stage: str | None, table: dict[str, tuple[str, frozenset[str]]] = STAGE_ACTIONS) -> bool:
    """Whether `stage` is one a round works or waits at, by `table` (a buffer spec's stages; a request's with
    `PREP_STAGE_ACTIONS`). Such a stage is a pass: it writes a start entry and a result entry. Any other stage is
    where the subject rests, written by the result of the pass that ended there (spec job-records §3.6)."""
    return table.get(stage or "", ("",))[0] in ("working", "waiting")


_ENV_OVERRIDES = {
    "TEMPORAL_ADDRESS": ("temporal", "address"),
    "MIA_BUFFERS_TEMPORAL_VIA_PROXY": ("temporal", "via_https_proxy"),
}


class GitHubCfg(mia_data_config.GitHubCfg):
    """mia-data's GitHub section with the issue repo named `buffers_repo` in the YAML (it stays `data_repo` on
    the object so mia-data's helpers, which post to `data_repo`, work unchanged) and mia-data's own issue repo as
    `datasets_repo`, where a dataset without a binding gets its `data:go` (spec §3 step 1)."""

    data_repo: str = Field(alias="buffers_repo")
    datasets_repo: str  # mia-data's issue repo (mia_data.yaml `data_repo`)
    catalog_git_url: str | None = None  # clone URL override for the catalog mirror (default: GitHub https)

    @property
    def buffers_repo(self) -> str:
        return self.data_repo


class PathsCfg(mia_data_config.PathsCfg):
    """mia-data's roots plus the raw cache and the staged pyramids; each takes a path or `{path, url}`."""

    ROOTS: ClassVar[tuple[str, ...]] = ("work_root", "storage_root", "raw_root", "staged_root")

    raw_root: Path  # unset: mia-data's cache, <work_root>/_cache, so a file a reader took whole is cached once for both
    raw_root_url: str | None = None
    staged_root: Path
    staged_root_url: str | None = None

    @model_validator(mode="before")
    @classmethod
    def _default_raw_root(cls, data):
        if isinstance(data, dict) and not data.get("raw_root") and data.get("work_root"):
            work = data["work_root"]
            url = work.get("url") if isinstance(work, dict) else data.get("work_root_url")  # before or after _flatten
            work = work.get("path") if isinstance(work, dict) else work
            if isinstance(work, str):
                data = {**data, "raw_root": str(Path(work) / "_cache")}
                if url and not data.get("raw_root_url"):  # browsable wherever work_root is
                    data["raw_root_url"] = str(url).rstrip("/") + "/_cache"
        return data


class SourcingCfg(BaseModel):
    parallel: int = Field(default=20, ge=1)  # stage jobs in flight per buffer
    per_source: int = Field(default=1, ge=1)  # of those, on any one host a dataset's files are on
    # must exist under <harness.dir>/tensorizers/; a round whose harness stages plane crops only gets muvit-2d
    tensorizer: str = "muvit-nd"


class RepairCfg(BaseModel):
    """The repair agent (spec cleaner §4.10): what counts as stuck, how long it waits, and how much it may do."""

    mode: Literal["off", "report", "act"] = "report"  # report: cases say what would be done; nothing is done
    minutes: int = Field(default=10, ge=1)  # how often MiaRepair runs
    quiet_minutes: int = Field(default=30, ge=1)  # a working subject with nothing going on for this long
    stopped_minutes: int = Field(default=30, ge=0)  # a stopped subject is looked at after this long
    retry_hours: float = Field(default=2, gt=0)  # before a stop with a passing cause is run again
    leftover_days: float = Field(default=3, gt=0)  # a resting dataset's open snippet work is closed after this
    # how long a record's fix may wait for the catalog: for an answer on its pull request, then for the download
    fix_days: float = Field(default=14, gt=0)
    pend_hours: float = Field(default=6, gt=0)  # a job pending in the cluster queue this long is a finding
    hands_off_hours: float = Field(default=2, ge=0)  # after a person acted on a subject
    max_remedies: int = Field(default=3, ge=0)  # remedies that start work, per subject in seven days
    max_parallel: int = Field(default=3, ge=1)  # cases in work at once
    max_usd_per_day: float = Field(default=20, ge=0)  # the diagnosis jobs' budget
    defects_repo: str | None = None  # owner/name: where a defect the diagnosis finds is filed (unset: on its case)


class PipelineCfg(BaseModel):
    """Where another pipeline's workflows run: buffer-api starts and signals them (spec webapp-actions §5)."""

    namespace: str
    task_queue: str


class Config(mia_data_config.Config):
    """The whole mia_buffers.yaml, validated."""

    deployment: str = "mia-buffers"
    github: GitHubCfg
    temporal: TemporalCfg = TemporalCfg(namespace="mia-buffers")
    # mia-data's namespace and task queue; the mia.yaml loader fills it from the service whose app is mia-data
    datasets_pipeline: PipelineCfg = PipelineCfg(namespace="mia-data", task_queue="mia-data")
    # every service of mia.yaml, task queue (the service's name) -> namespace: the workers /health watches
    workers: dict[str, str] = {}
    # the work root of the service that runs autodev on the snippets repo (the mia.yaml loader fills it when that
    # service has a root of its own): buffer-api serves its job records beside the rounds'
    snippets_work_root: Path | None = None
    paths: PathsCfg
    service: ServiceCfg
    quota: QuotaCfg = QuotaCfg()
    keeper: KeeperCfg = KeeperCfg()
    repair: RepairCfg = RepairCfg()
    csub: CsubCfg = CsubCfg()
    sourcing: SourcingCfg = SourcingCfg()

    @model_validator(mode="before")
    @classmethod
    def _repair_block(cls, data: Any) -> Any:
        """The repair agent's settings are the block `repair:`. A key no model names is ignored, so settings left
        under `cleaner:` would run the agent on its defaults (`report` where the file says `act`) without a word:
        the file is refused."""
        if isinstance(data, dict) and "cleaner" in data:
            raise ValueError("the block `cleaner:` is called `repair:`: rename it")
        return data

    def label(self, stage: str) -> str:
        return f"buffer:{stage}"

    def workflow_id(self, issue: int) -> str:
        return f"mia-buffers/{self.github.buffers_repo}/issue-{issue}"

    def prep_label(self, stage: str) -> str:
        return f"prep:{stage}"

    def prep_workflow_id(self, issue: int) -> str:
        return f"mia-buffers/{self.github.buffers_repo}/prep-{issue}"

    def marker(self, text: str) -> str:
        return f"<!-- mia-buffers: {text} -->"


def load_config(path: str | os.PathLike | None = None, *, service: str | None = None) -> Config:
    """Load and validate mia_buffers.yaml ($MIA_BUFFERS_CONFIG), exiting with a readable message on failure."""
    cfg = mia_data_config.load_config(
        path,
        cls=Config,
        env_var="MIA_BUFFERS_CONFIG",
        default_name="mia_buffers.yaml",
        prog="mia-buffers",
        overrides=_ENV_OVERRIDES,
        service=service,
    )
    assert isinstance(cfg, Config)  # `cls` built it
    return cfg
