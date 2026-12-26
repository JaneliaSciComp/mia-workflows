# Developing in this repository

How to set up a checkout, run the checks, record a replay fixture, open a pull request and build the packages.
Agents start from [`AGENTS.md`](../AGENTS.md), which is the short version of the rules.

## Where the documentation is

What the system does is documented in the page itself, under its **Docs** tab, and nowhere else. The four documents
are files of the page, served by buffer-api and changed with the code they describe:

| document | file | for |
|---|---|---|
| User guide | [`mia_buffers/ui/guide.html`](../mia_buffers/ui/guide.html) | preparing datasets, defining and serving a buffer, training from one |
| Developer guide | [`mia_buffers/ui/architecture.html`](../mia_buffers/ui/architecture.html) | how the system is built and how to change it safely |
| Administrator guide | [`mia_buffers/ui/admin.html`](../mia_buffers/ui/admin.html) | configuring an installation, starting and stopping it, its caches and the keeper, serving a buffer by hand, recovery |
| Reference | [`mia_buffers/ui/reference.html`](../mia_buffers/ui/reference.html) | the rules, the registry and its routes, a buffer round, hosts, sourcing, the cache, serving, preparation requests, the repair agent and the page |

A change to a rule, a route, a stage or a setting changes the guide that describes it in the same commit. A
dataset's round is walked through in [`mia-data-workflow.md`](mia-data-workflow.md); installing, the relay and a
release are in [`deployment.md`](deployment.md); dated specs and plans under `specs/` and `plans/` record why.

## Setup

Everything runs through [pixi](https://pixi.sh). `pixi install` creates the environment (Python 3.12, Temporal
SDK, httpx, pydantic, csub, and the test and lint tools). No GitHub token, LSF or Temporal server is needed for the
checks below; they are only needed to run a deployment ([`docs/autodev-local-setup.md`](autodev-local-setup.md)).

The settings of `mia.yaml` are described in the Administrator guide (Configure an installation) and in
`mia.yaml.example`.

## The four checks

Run all of these before pushing. CI runs the last three in this order on every pull request and push to main.

| command | what it does |
|---|---|
| `pixi run fmt` | formats with ruff and applies its safe autofixes; Biome does the same for the page's modules |
| `pixi run lint` | `ruff check` plus a formatting check, and Biome's lint and formatting check of the page's modules; fails on drift |
| `pixi run typecheck` | mypy over `autodev/`, `mia_core/`, `mia_data/`, `mia_ops/` and `mia_buffers/` with `check_untyped_defs`; `tests/` and `scripts/` are not checked |
| `pixi run test` | pytest over `tests/`, including the Temporal replay tests |

Configuration for all four is in `pyproject.toml`, and Biome's in `biome.jsonc`. Keep them clean rather than
suppressing: a `type: ignore` or `noqa` comment needs a reason next to it, and so does a rule turned off in
`biome.jsonc`.

## Layout

| path | |
|---|---|
| `mia_core/` | what every package shares: the `mia.yaml` loader and shared config models (`config.py`), the host-local-disk and secret-file checks (`fs.py`), the lock directory (`locks.py`), the worker-side client of buffer-api's registry (`registry.py`), the untrusted-output helpers (`untrusted.py`), the record every job leaves and its transfer rows (`jobrecord.py`, `transfers.py`), the generated csub policy (`hosts.py`), the pause switch (`autonomy.py`), what a worker says of its code and how it stops (`checkout.py`, `temporal.py`), and the judge (`judge/`: the acceptance policy, the verdict schema, the evidence builder, the prompts, the comment, the judge program). Imports no application package; every package may import it |
| `autodev/` | the issue → PR loop. Also home to the pieces the others reuse: the GitHub client (`github.py`), auth (`auth.py`), the csub job runner (`jobs.py`), git operations (`gitops.py`), and the Temporal connection and logging (`cli.py`) |
| `mia_data/` | the dataset → crops loop (`MiaDataDataset`) and the poll of snippet PRs. Imports from `autodev`, never the other way round |
| `mia_buffers/` | training buffers: the `MiaBuffer` workflow (a spec → plan → sourcing → staged → serving), `MiaPrep` (a preparation request), `MiaCacheKeeper` and `MiaRepair` (the repair agent: `sweep.py`, `repair.py`, `diagnose.py`); the planner (`mia-buffers plan`); buffer-api (`mia-buffers serve`: the sampler, the SQLite ledger, the registry, the action routes and the page under `ui/`); `mia-buffers register` (plan + staged volumes → a buffer); and `mia_buffers.client.BufferDataset` (a MuViT dataset over a buffer). Imports from `mia_data` and `autodev`, never the other way round |
| `mia_ops/` | `pixi run mia`: the services manifest (`mia.yaml`), the Temporal and app-service recipes under tmux and agentic-sandbox, and `mia exec` for app commands |
| `tests/` | `test_<package>_<module>.py` for a module, and a file of its own for a rule that spans modules (`test_layout.py`, `test_activity_arguments.py`, `test_buffers_ui.py`, `test_properties.py`); `autodev_helpers.py` and `mia_helpers.py` build configs and fake repos, `temporal_helpers.py` waits for a workflow, `layout_helpers.py` builds a layout, `conftest.py` keeps every test off the live `mia.yaml`; `fixtures/` holds recorded workflow histories and sample catalog data |
| `docs/` | setup guides, [the mia-data workflow overview](mia-data-workflow.md), this page, `autodev-runbook.md` (operations and known gaps), `agentic-dev-infrastructure.md` (why); `specs/` and `plans/` are dated records of design decisions and describe the code as it was planned when they were written |

Within each package the split is the same: `workflows.py` (deterministic Temporal code, no I/O), `activities.py`
(everything that touches the registry, GitHub, the filesystem or the cluster), `models.py` (the dataclasses that
cross between them), `config.py` (pydantic models for the YAML), `cli.py`.

## Replay fixtures

**Activity results are wire format.** The dataclasses in `models.py` that activities *return* (`PrSnapshot`,
`VerifyResult`, `MatchResult`, ...) are serialized into Temporal workflow histories. Renaming or removing a field
breaks replay of every in-flight workflow and fails the replay tests. Add fields with defaults; never rename.
Activity *inputs* (`JobArgs`, `StageInput`, ...) are not replayed, so they can change when worker and workflow are
deployed together. `VerifyResult.n` is the standing example of a name kept for this reason.

**Workflow code must stay deterministic, and the replay tests enforce it.** `tests/fixtures/` holds recorded
histories of the workflows (`*history*.json`: one for autodev, the others under `mia/` and `buffers/`), each
replayed by one `test_replay_*`. If a change alters the sequence of commands a workflow issues, such a test fails.
When the change is intentional, guard the new behaviour with `workflow.patched()` so a running workflow keeps the
path it started on, and add a replay test with a fixture of its own for the new path (`<name>` below), recorded
by the new test's node id:

```
MIA_DATA_RECORD_HISTORY=1 pixi run pytest tests/test_mia_workflows.py::test_replay_dataset_history_<name>
MIA_BUFFERS_RECORD_HISTORY=1 pixi run pytest tests/test_buffers_workflows.py::test_replay_buffer_history_<name>
AUTODEV_RECORD_HISTORY=1 pixi run pytest tests/test_autodev_workflows.py::test_replay_recorded_history_<name>
```

A fixture already there is the history of a run that started before the change, and it is what shows that such a
run still replays: never record it again. `-k replay` with a record variable set records every fixture of the file
over with the commands the code issues now, and every test still passes.

## Property tests

`tests/test_properties.py` checks what must hold of a pure decision function for every input, where the other
tests check chosen examples: a cut gives every voxel of a volume to one split, a candidate a cut accepts stays
inside its split, a status follows from the phase, the hold and the case, a person's verdict outranks a judge's
whatever the order, a plan kept of an agent's answer holds only steps of the menu, and a host a dataset's job is
given is one the generated policy allows. A small domain is gone through whole (`itertools.product`); a large one
is drawn `CASES` times, each case from `random.Random(seed)`, inside one test (`every_seed`): a failure ends with
`seed 461 of a_volume`, and `a_volume(461)` is that case alone. Nothing here needs a package beyond pytest.

A function that decides something from plain values gets its property here when it is written:

- Say what the function must answer, worked out another way, and not only what it must never answer: a function
  that always refuses passes every "never".
- Build an input as its reader takes it. A descriptor is read by the harness, so the test reads one as
  `Pyramid.locate` does, from the descriptor's own fields, not from the buffer's.
- Draw small inputs: small numbers reach the edges often.
- Break the function by hand, once to always answer no and once at each rule, and see the property fail.

A defect a property finds also gets a test of its own beside the module's others, so that it stays covered whatever
the draws are.

## Before committing

**No real paths or hostnames in tracked files.** Configs use placeholders; the real `mia.yaml` is git-ignored.
Before committing, `git diff | grep -n 'rokickik\|/nrs/\|/groups/'` should find nothing.

## Style

- Descriptive names everywhere except loop variables; no single-letter instance attributes.
- A one-line module docstring saying what the module is for, a sentence or two per class, and a short plain-language
  note on any method whose purpose is not clear from its name. Not full docstrings: this is not a public API.
- Comments and docs say what the code does. They do not say what it replaced or how it once worked.
- Type hints on parameters that take objects (`Config`, `GitHub`, `Pins`, ...). Import them under `TYPE_CHECKING`
  when a runtime import would create a cycle.
- Line length 120, enforced by the formatter. Long-line errors are ignored by ruff; keep lines readable by eye.
- A deliberate shortcut with a known ceiling gets a `# ponytail:` comment naming the ceiling and the upgrade path.
  `grep -rn "ponytail:" autodev mia_core mia_data mia_buffers` lists them.

## Pull requests

Work is committed on the branch `dev`, which the dev installation's checkout is on, and reaches `main` as one pull
request when it is ready for prod ([`AGENTS.md`](../AGENTS.md), Where work goes): no pull request per topic and
no stacked pull requests. Let CI run on that pull request. Workflows run for days, so its description says
whether a change to activity or workflow behaviour affects in-flight workflows and what happens to them on
deploy. The autodev bot opens PRs here too; review them like any other. What a worker loads (`autodev/`,
`mia_core/`, `mia_data/`, `mia_buffers/` but for the page) is built on a branch in a worktree, merged onto `dev`
and followed by `mia restart`: a worker keeps the code it loaded and reads `workflows.py` again for each run.

mia-snippets has a `dev` branch too, for harness work and snippets written by hand. Dev's `github.snippets_repo`
is a fork of prod's, and dev's harness checkout is a clone of the fork: to run a harness change, `dev` is merged
into the fork's `main` and pulled into the harness checkout, where a dev round pins it. For prod, `dev` is opened
as one pull request against the prod repository, merged with a merge commit (never a squash, so the same commit
is on both sides) and pulled into prod's harness checkout before any release of this repository that needs it.
The fork's `main` also holds the snippets dev's autodev wrote, so it is never sent to the prod repository whole:
one of them goes there by being picked onto `dev`.

## The packages on PyPI

Two packages make a buffer readable without a checkout of either repository.
`mia-harness` is the harness (mia-snippets `harness/`) with the repository's `tensorizers/` and `WITHDRAWN.yaml`
copied in beside its modules where the release is built; it depends on what reading a staged pyramid needs, and
its extra `stage` on what the `harness` command and the snippets need. `mia-buffers` is `client/pyproject.toml`
here: a wheel of `mia_buffers/__init__.py` and `mia_buffers/client.py` alone, which depends on `mia-harness` and
httpx. So those two modules import nothing else of this repository (`test_the_package_on_pypi_stands_alone`),
and the package is never installed into an environment that runs this repository: its `mia_buffers` would hide
the checkout's. In each repository `pixi run pypi-build` builds the package and `pixi run pypi-upload` uploads it
with twine, under the version its `pyproject.toml` names (here `client/pyproject.toml`, in mia-snippets
`harness/pyproject.toml`): the release's tag without the `v`. `client/README.md` is the page a trainer reads on PyPI.

## Releases

A release of this repository, what it owes an installation by hand and the order in which the harness and the
packages go out are in [`deployment.md`](deployment.md) (Releases).
