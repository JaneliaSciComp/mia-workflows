# Agentic workflows for MIAAI

A prototype for running agentic workflows for MIA on the Janelia cluster, built on Temporal for orchestration and LSF
for compute. autodev is driven from GitHub issues and pull requests; mia-data and mia-buffers are driven from a web
page. Three workflows so far: **autodev** turns a labelled GitHub issue into a PR written by Claude Code, revises it on
request, and merges it after human approval; **mia-data** turns a dataset in the MIA catalog into an approved reader
binding and reviewed crops, each set approved by a person or by the crop judge before it is saved; **mia-buffers** turns
a training-buffer spec into staged OME-Zarr pyramids and a service that hands multi-resolution crops to training jobs.
The three meet in **buffer-api**'s registry and its web page, where a person starts, approves and cancels rounds. Setup:
[`docs/autodev-local-setup.md`](docs/autodev-local-setup.md). Running it under a bot identity:
[`docs/github-app.md`](docs/github-app.md). Installations, releases and the relay:
[`docs/deployment.md`](docs/deployment.md). How to use, administer and change mia-data and mia-buffers is in the
page itself, under **Docs**: a user guide, an administrator guide, a developer guide and a reference, which are
the files `guide.html`, `admin.html`, `architecture.html` and `reference.html` of
[`mia_buffers/ui/`](mia_buffers/ui/).

## autodev

autodev is an issue → PR → review → merge loop. A person with write access adds the `autodev:go` label to an issue.
autodev runs Claude Code on the cluster, which implements the issue and opens a PR. The reviewer can request changes
(a review, or a `/revise <what>` comment) and autodev runs another round on the same branch. When a human approves,
autodev squash-merges that exact commit and closes the issue. Anything it can't handle gets the
`autodev:needs-human` label and a comment explaining why.

Humans stay in control. Only people with write access can trigger, approve or steer it, agent commits touching
`.github/` are refused, and branch protection on `main` is the real merge gate. Details, trust boundaries and
known gaps: [`docs/autodev-runbook.md`](docs/autodev-runbook.md). Design rationale:
[`docs/agentic-dev-infrastructure.md`](docs/agentic-dev-infrastructure.md).

## mia-data

mia-data is a dataset → binding → crops → human approval → saved crops loop. Each dataset that
[mia-agentic-search](https://github.com/AI-HHMI/mia-agentic-search) has catalogued is started from the buffers
page (*Start*), where its timeline is kept. On *Start*, a Claude agent in a cluster
sandbox matches the dataset to a reader snippet from [mia-snippets](https://github.com/JaneliaSciComp/mia-snippets)
and writes a binding; plain harness jobs check it, cut the round's crops, verify them and show them on the
dataset's page.
A human approves on the dataset's page (*Approve*), and those crops are saved to shared storage; or rejects (*Reject*) with feedback, which goes to the agent fixing the snippet (a new
snippet's PR, which autodev writes, is merged only when its crops are approved). Every verdict is recorded as an
assessment, and *Revoke*
withdraws a prepared dataset later: nothing is deleted, the buffers that drew from it are degraded. A **judge**
(a second model, read-only, over the same gallery) can look at every set before the human does: in shadow mode its
verdict is recorded beside the human's and decides nothing, and the buffers page's Decisions tab shows how often
they agree; with the crop gate active, the judge decides: a set it finds in order is saved, a set it doubts
goes back to the developer once (which fixes the reader, or answers that the crops are right as they are), and
a person sees what is left. A saved set can be rejected later, which revokes it and starts the rework.

A round on a dataset that has been run before starts with the **debugger**: an agent that reads the dataset's
timeline and what the jobs of its last rounds left, looks at the data, and writes the match agent's briefing, or
says that no round can pass until a person changes something. A round that fails, or whose match stops on a
question, is run again once by itself, and the new round's debugger reads why the last one stopped; nobody is
asked for advice. What an agent can change is the snippet and the binding, never the harness: the harness holds
only what every dataset needs (which pixels are read, what is written, the checks, the limits and generic
transport), and one format's, dataset's or host's quirks go to the snippet. Every
stage is an entry in the dataset's timeline, with links to the folders involved. The whole flow, with a diagram and the component for each
step: [`docs/mia-data-workflow.md`](docs/mia-data-workflow.md). Design: [`docs/specs/2026-10-12-mia-crops.md`](docs/specs/2026-10-12-mia-crops.md).

## mia-buffers

mia-buffers is a buffer spec → plan → staged pyramids → served crops loop, with no agent in it. A spec (which
datasets by catalog fields, the crop's size along each axis and its pyramid levels, splits, weighting, how many
crops the buffer holds) is created and run on the buffers page (*Create buffer*, *Run*). On *Run* the worker plans it
against the catalog at a pinned commit and the registry's **prepared** datasets, then sources every dataset of the
pool in parallel: a harness job reads from the source what the planned samples touch (a file its reader must
take whole lands in a shared raw cache, one writer per record) and
stages one **sparse OME-Zarr 0.6 pyramid per volume**, holding only the chunks that cover the planned samples, kept
in Zarr v3 shards, with the derivation (source bytes, code commits, plan, voxel size, verification) recorded in the Zarr itself and
checked against the 0.6 schemas before it is saved. Each volume is registered with buffer-api as it becomes
servable; a round started from the page stops at its plan (*Plan*, then *Run*) and is staged before a human approves
it (*Approve*), after which the buffer is `serving`: the one state in which a version hands out crops. A staged
artifact is addressed by its recipe, so a later buffer with the same binding, levels and plan reuses it instead of
staging again. After that the version serves until it is retired, also while no consumer draws from it: the keeper
retires one that went unused for the spec's `idle.hours` and then `retire_after_days`. *Revoke* withdraws single
records. *Retire* releases every version it references and works from
any state: it ends a round in progress first, and a buffer with nothing to release is still marked retired.
A round in progress otherwise takes only *Cancel*. A keeper evicts unreferenced caches under the configured
quotas and is the only code that deletes.
A repair agent looks every few minutes for rounds that read "in progress" with nothing running, rounds that stopped
for a reason with a known remedy, and jobs, issues and pull requests a round left behind; it says what is wrong
with the installation, resolves what it can through the same actions the page's buttons send, and leaves the
rest under *Needs human* on the Overview page with what it takes. A stage job that failed on a prepared dataset
is a case too: a read-only agent diagnoses it, and where the dataset's data is the cause the dataset is prepared
again with that diagnosis as its note; any other cause is recorded and asks nobody.

**A buffer is sourced on demand.** Nothing is downloaded ahead of a stage, and a dataset's size upstream decides
nothing: a record of terabytes costs what its few hundred planned crops touch. The stage job is online, and the
dataset's reader decides what crosses the network: it reads by HTTP range, in 1 MiB blocks kept in the job's own
workspace, and takes a file whole only where ranges will not do (a server that ignores Range, a compressed zip
member). Only a file taken whole lands in the raw cache, where later jobs find it. One job transfers at most
`limits.job_bytes`; the raw quota is where staging waits while the cache is over it, never a charge for the
record; and a dataset whose files a person placed by hand is staged from the cache with no network. The path of
one record, the caps and what a rebuild reads: the Reference, Sourcing on demand.

**A buffer keeps trying for its data.** A stage job that gives up on a host that did not answer (a dropped
connection, a timeout, a server error, a rate limit that outlasts the job) does not fail its dataset. The round
stages the dataset again by itself: after an hour, then 6 hours, a day, 3 days, and every 7 days from then on, for
as long as the version lives. Each attempt goes on from the blocks the last one read. The version is approved and
serves meanwhile, and the dataset joins it when it lands. A host whose jobs keep giving up on it rests: it gets
one job at a time until a job is served again. A dataset that failed for another reason is staged again from the
page (*Try again*) once the cause is over. The Reference, A dataset that is staged again.

**A crop has a size along every axis of its data.** The catalog's dimensionalities are 2D, 2D+t, 3D and 3D+t, and
a spec names a patch block for each it selects: `3D: {z: 32, y: 256, x: 256}` gives crops 32 planes deep,
`3D+t: {t: 8, z: 32, y: 256, x: 256}` crops of 8 consecutive frames, and a block that names neither gives planes,
taken from any plane of any frame. One writer stages them all: a plane crop is a crop one voxel deep, and time is
an axis as z is, except that a level scales z with y and x and never scales time, so a crop holds the same frames
at every level. A time series is read as one array with a time axis, a frame at a time. A volume is cut once into
one range per split, along the axis with the most room (runs of frames of a long series, runs of planes of a deep
stack, bands of rows of a single image), so no two splits share a voxel. A buffer may hold several
dimensionalities; every sample has the buffer's axes, a shallower crop being one voxel along the axis it lacks,
and a trainer draws one dimensionality at a time. What each dimensionality stages, as a table: the Developer
guide, Storage layout and performance.

**A stage reads and writes little.** Crops are placed at random, each by itself, and a stage job reads from the
source the box of each crop at each level and no more; a staged chunk (one plane of patch × patch voxels) holds the
source where crops cover it. Where the source is a file per plane or per frame, so that any read costs the whole
file, the crops of a split are taken from as few planes or frames as hold them, at random places inside those.
Every coarse level is averaged from the full-resolution box by the harness, the same way for every dataset; a spec
can ask instead for the levels a source's own pyramid already stores (`sampling.use_source_multiscales`), which
reads a fraction of the box and gives the source's downsampling. A reader can send many reads at once. The chunks
of a level are kept in shards, files of up to 1,024 chunks that the stage job writes by appending, so a crop of
256 × 256 × 256 voxels is 4 to 20 files per level and channel, where a file per chunk would be up to 1,024, and
a trainer reads about three times as many deep samples a second. The whole list, with what was measured, is in
the same chapter.

A dataset that is not prepared is out of the pool. A preparation request (*Prepare these datasets* on the page)
hands its records to mia-data, each with a `go` sent through buffer-api and charged to the request, and follows
them through the registry until each is prepared, so buffering
never asks an agent anything. Design: the [training buffers](docs/specs/2026-10-21-training-buffers.md),
[prep and buffering](docs/specs/2026-10-25-prep-and-buffering.md),
[sparse OME-Zarr 0.6 staging](docs/specs/2026-11-01-sparse-ome-zarr-0.6-staging.md),
[crops of every dimensionality](docs/specs/2026-12-08-crop-dimensions.md),
[crops along time](docs/specs/2026-12-15-crops-along-time.md),
[sharded staging](docs/specs/2026-12-15-sharded-staging.md),
[crop placement](docs/specs/2026-12-15-crop-placement.md) and
[source pyramid levels](docs/specs/2026-12-15-source-pyramid-levels.md) specs under `docs/specs/`.

**buffer-api** (`mia-buffers serve`) is the one sampler and ledger: it picks each crop by the spec's weights and
splits from the planned samples (train with replacement, val and test from frozen lists), records every draw so a
run can be replayed, and keeps the registry: catalog facts at synced commits, each dataset's preparation state,
what is on disk and which buffers use it. Training code uses `mia_buffers.client.BufferDataset`, a MuViT dataset
that pulls crop descriptors and tensorises them locally with the mia-snippets harness, so no pixel crosses the
service; `pip install mia-buffers` installs it with the harness and nothing else of this repository
([`client/README.md`](client/README.md)). Routes that write what a workflow found need the worker token; consumers can only name their split; the
page's buttons call action routes, which are checked against the stage table and can only ask a workflow to act.

## Why durable workflows

These workflows mostly wait: for a reviewer, for CI, for an approval, for a cluster job, often for days. Each issue,
dataset and buffer spec gets one long-lived [Temporal](https://temporal.io) workflow that holds its state and
receives GitHub events or a person's actions as signals. That gives us:

- **Survival of restarts.** If a worker or host dies mid-run, the workflow resumes where it was. Job submission is
  idempotent and polling reattaches to the same LSF job, so nothing is run twice.
- **Cheap waiting.** A workflow waiting on a human costs nothing while idle, and durable timers replace cron-style
  bookkeeping.
- **Retries instead of glue code.** Transient GitHub, git and cluster errors are retried by policy; permanent ones
  stop the round and escalate to a human.
- **One object per issue/PR.** Workflow IDs make duplicates impossible, and the Temporal UI shows exactly what
  happened in each run, which is the main debugging surface.

The tradeoff is that workflow code must be deterministic, so changing it can break in-flight runs. Workflows are
kept thin (behaviour lives in activities), and a replay test against a recorded history guards the rest. See the
runbook's known gaps.

## How agents run on the cluster

Agents are untrusted code driven by text from issues, so they never run on the host directly.

- The **orchestrator** (Temporal dev server and worker) runs inside [agentic-sandbox](https://github.com/JaneliaSciComp/agentic-sandbox),
  which gives it read-only access to the code and config, read-write access only to its own state and work
  directories, and a network allowlist (GitHub and Temporal only).
- Each agent round is submitted to LSF as a job through [csub](https://github.com/saalfeldlab/csub). The job runs
  Claude Code in its own sandbox, bound read-write to just its round directory, with a network allowlist limited
  to the model's host and the hosts the round was given. It never gets a GitHub credential or the worker's token.
- An agent job reaches its **model** in one of two ways, which the installation chooses. On the account's Claude
  Code login (`csub submit --agent claude`), csub binds the login into the job and lets it reach Anthropic's
  hosts. Through a **model gateway** (the `gateway` block of `mia.yaml`), a server that holds the vendors' keys
  and answers for a key of its own, the job holds nothing of the login: it reads the gateway's key from a file in
  a read-only directory and reaches the gateway's host and no vendor's. The key is in no job request, no
  environment a job is submitted with and no command line. Setting one up: the Administrator guide, Run agents on
  a gateway's key.
- A **csub broker** on the host, running with the user's policy (`broker.toml`: allowed hosts, allowed roots,
  the agent modes it permits), is what actually submits the jobs. The sandboxed worker can only ask it. `mia up` starts each
  broker on a policy it generates (`csub.policy_dir/broker.toml`): the operator's file plus every host approved in
  buffer-api's ledger (the operator's file is never written). A host is approved for one dataset or for all
  datasets, on the page or, where the installation turns it on, automatically for one dataset; a dataset's jobs
  are given only the hosts approved for that dataset, and an approval is withdrawn on the page.
- The **worker**, not the agent, does all GitHub and git pushes, and pushes only to the deployment's own
  `autodev/issue-N` branches.

## Repository layout

| path | |
|---|---|
| `mia_core/` | what every package shares: the `mia.yaml` loader, host-local-disk and secret-file checks, the lock directory, the worker-side registry client, untrusted-output helpers, the job record and its transfer rows, the generated csub policy, the judge |
| `autodev/` | autodev: workflows, activities, CLI; GitHub client and csub job runner shared with the others |
| `mia_data/` | mia-data: workflows, activities, harness job specs, CLI (`pixi run mia exec mia-data ...`) |
| `mia_buffers/` | mia-buffers: the `MiaBuffer` and `MiaPrep` workflows, the planner, stage job specs, the cache keeper, the repair agent, buffer-api with its ledger, registry and page, and the `BufferDataset` client |
| `mia_ops/` | `pixi run mia`: starts, stops and inspects every service in `mia.yaml` (Temporal, autodev, snippets, mia-data, mia-buffers, buffer-api), and `mia exec <service> <cmd>` runs an app command with that service's config; `mia pause` / `mia resume` stop and release every workflow at its next job |
| `docs/` | setup guides, the [mia-data workflow overview](docs/mia-data-workflow.md) and [how to run the checks](docs/development.md); design notes, the runbook, `specs/` and `plans/` |
| `tests/` | unit tests (`pixi run test`); no GitHub, LSF or Temporal server needed. `pixi run lint` runs ruff, `pixi run typecheck` runs mypy |
