# Developing in this repository

How to change the code here without breaking what is running. The README explains what autodev, mia-data and
mia-buffers do; this page is about working on them. Agents start from [`AGENTS.md`](../AGENTS.md), which is the short
version.

## Setup

Everything runs through [pixi](https://pixi.sh). `pixi install` creates the environment (Python 3.12, Temporal
SDK, httpx, pydantic, csub, and the test and lint tools). No GitHub token, LSF or Temporal server is needed for the
checks below; they are only needed to run a deployment ([`docs/autodev-local-setup.md`](autodev-local-setup.md)).

## Configuration

One file configures every deployment: `mia.yaml` (copy `mia.yaml.example`; `MIA_CONFIG` names another file). Its
top-level sections are shared; each block under `services` overlays them for one service, and the service name is its
`deployment`. Run an application by hand with `MIA_SERVICE=<name> <app> check`; through `mia`, `mia exec <service> check`
sets `MIA_SERVICE` for you.

- **`paths.local_root`** is needed by the mia-data and mia-buffers services and must be host-local disk, not NFS
  (`mia up` refuses otherwise). It holds `locks/` and buffer-api's SQLite ledger,
  `<local_root>/service/buffers.sqlite`, which is backed up on a timer under `<state_dir>/backups/`. The path is
  used as written, links unfollowed (on an image-mode host `/opt` is a link to `var/opt`): `mia up` binds
  `locks/` into each worker's sandbox at that path, the same directory for every worker, and a worker that finds
  no `locks/` there refuses to take a lock.
- **`service`** names buffer-api (`url`). mia-data and mia-buffers both need it: every stage, timeline entry and
  action of a round lives there, and a worker without it refuses to start.
- **`service.token_file`** (mode 600; `mia init-token` creates it) holds the buffer-api worker token and is mounted
  read-only into the workers. mia-buffers needs it; `mia up` refuses to start it without.
- **Three blocks bound three scopes.** `limits` is per job (one csub job's bytes, walltime and attempts, one agent
  run's cost, one round's PR revisions). `quota` is per disk root (the shared caches' size, kept by the keeper's
  evictions). `autonomy` is per request (what every job of one root adds up to) plus the operator's switches:
  `pause` (`mia pause` and `mia resume` edit it in place, comments kept; every worker re-reads the file before each
  job), `quarantine_days`, and the `root` caps a request may spend in all (`max_usd`, `max_fetch_bytes`, `max_jobs`,
  `max_concurrent_jobs`, `max_days`). `max_usd` is money paid: an agent job is reserved at its per-run cap and
  settled at the cost Claude Code reports for it (`JobDone.cost_usd`, list price), both times
  `autonomy.price_factor`; a job whose cost nobody read keeps its reservation as its cost.
- **A worker's own limits are in `temporal`.** `max_activities` is how many activities a worker runs at once on
  its main queue, and `max_awaits` how many cluster jobs it waits for at once on its await queue; a service's block
  may set its own. A worker that waits for fewer jobs than its requests may run together (`max_concurrent_jobs` for
  each request in work) leaves slots reserved and idle, and one with few places for activities lets a slow one (a
  job submit) hold up every round's next step.

## The four checks

Run all of these before pushing. CI runs the last three in this order on every pull request and push to main.

| command | what it does |
|---|---|
| `pixi run fmt` | formats with ruff and applies its safe autofixes; Biome does the same for the page's modules |
| `pixi run lint` | `ruff check` plus a formatting check, and Biome's lint and formatting check of the page's modules; fails on drift |
| `pixi run typecheck` | mypy over `autodev/`, `mia_core/`, `mia_data/`, `mia_ops/` and `mia_buffers/` with `check_untyped_defs` |
| `pixi run test` | pytest over `tests/`, including the Temporal replay tests |

Configuration for all four is in `pyproject.toml`, and Biome's in `biome.jsonc`. Keep them clean rather than
suppressing: a `type: ignore` or `noqa` comment needs a reason next to it, and so does a rule turned off in
`biome.jsonc`.

## Layout

| path | |
|---|---|
| `mia_core/` | what every package shares: the `mia.yaml` loader and shared config models (`config.py`), the host-local-disk and secret-file checks (`fs.py`), the lock directory (`locks.py`), the worker-side client of buffer-api's registry (`registry.py`), the untrusted-output helpers (`untrusted.py`), the record every job leaves and its transfer rows (`jobrecord.py`, `transfers.py`), the generated csub policy (`hosts.py`), the pause switch (`autonomy.py`), what a worker says of its code and how it stops (`checkout.py`, `temporal.py`), and the judge (`judge/`: the acceptance policy, the verdict schema, the evidence builder, the prompts, the comment, `mia judge eval`). Imports no application package; every package may import it |
| `autodev/` | the issue → PR loop. Also home to the pieces the others reuse: the GitHub client (`github.py`), auth (`auth.py`), the csub job runner (`jobs.py`), git operations (`gitops.py`), and the Temporal connection and logging (`cli.py`) |
| `mia_data/` | the dataset → crops loop (`MiaDataDataset`), the poll of snippet PRs, and the mirror that copied timelines to GitHub issues (`mirror.py`, switched off). Imports from `autodev`, never the other way round |
| `mia_buffers/` | training buffers: the `MiaBuffer` workflow (a spec → plan → sourcing → staged → serving), `MiaPrep` (a preparation request), `MiaCacheKeeper` and `MiaRepair` (the repair agent: `sweep.py`, `repair.py`, `diagnose.py`); the planner (`mia-buffers plan`); buffer-api (`mia-buffers serve`: the sampler, the SQLite ledger, the registry, the action routes and the page under `ui/`); `mia-buffers register` (plan + staged volumes → a buffer); and `mia_buffers.client.BufferDataset` (a MuViT dataset over a buffer). Imports from `mia_data` and `autodev`, never the other way round |
| `mia_ops/` | `pixi run mia`: the services manifest (`mia.yaml`), the Temporal and app-service recipes under tmux and agentic-sandbox, and `mia exec` for app commands |
| `tests/` | one `test_<package>_<module>.py` per module; `autodev_helpers.py` and `mia_helpers.py` build configs and fake repos; `fixtures/` holds recorded workflow histories and sample catalog data |
| `docs/` | setup guides, [the mia-data workflow overview](mia-data-workflow.md), this page, `autodev-runbook.md` (operations and known gaps), `agentic-dev-infrastructure.md` (why); `specs/` and `plans/` are dated records of design decisions and describe the code as it was planned when they were written |

Within each package the split is the same: `workflows.py` (deterministic Temporal code, no I/O), `activities.py`
(everything that touches the registry, GitHub, the filesystem or the cluster), `models.py` (the dataclasses that
cross between them), `config.py` (pydantic models for the YAML), `cli.py`.

## Rules that are not obvious from the code

**Activity results are wire format.** The dataclasses in `models.py` that activities *return* (`PrSnapshot`,
`VerifyResult`, `MatchResult`, ...) are serialized into Temporal workflow histories. Renaming or removing a field
breaks replay of every in-flight workflow and fails the replay tests. Add fields with defaults; never rename.
Activity *inputs* (`JobArgs`, `StageInput`, ...) are not replayed, so they can change when worker and workflow are
deployed together. `VerifyResult.n` is the standing example of a name kept for this reason.

**Workflow code must stay deterministic, and the replay tests enforce it.** `tests/fixtures/*history.json` are
recorded histories of the workflows. If a change alters the sequence of commands a workflow issues,
`test_replay_*` fails. When the change is intentional, guard the new behaviour with `workflow.patched()` so a
running workflow keeps the path it started on, then re-record:

```
AUTODEV_RECORD_HISTORY=1 pixi run pytest tests/test_autodev_workflows.py -k recorded_history
MIA_DATA_RECORD_HISTORY=1 pixi run pytest tests/test_mia_workflows.py -k replay
MIA_BUFFERS_RECORD_HISTORY=1 pixi run pytest tests/test_buffers_workflows.py -k replay
```

**Keep the workflows thin.** Decisions that only need data in hand (`decide.py`, `crop_test.judge`) are plain
functions, tested directly. Everything with a side effect is an activity, called by name so the workflow module
never imports the activity implementations.

**No real paths or hostnames in tracked files.** Configs use placeholders; the real `mia.yaml` is git-ignored.
Before committing, `git diff | grep -n 'rokickik\|/nrs/'` should find nothing.

**Anything a sandboxed job wrote is untrusted.** Read it through `read_untrusted` (size-limited, no symlinks),
reduce it to a small typed result before it enters workflow history, and run it through `neutralize` before
posting it to GitHub.

**The stage tables are the state machine.** `STAGE_ACTIONS` beside each `STAGES` (`mia_data/config.py`,
`mia_buffers/config.py`) says which actions a stage accepts and whether a round is in progress there. buffer-api
refuses any other action and the page offers only these; a round in progress accepts only `cancel` and, for a
run that cannot answer one, the force stop `stop` (a dataset at `debugging` also the `go` of its next round; a
buffer's also `retire`, which ends the round as a cancel does, and at `sourcing` and `staged` what feeds it,
`dropped`). A new stage or action goes into the table first.

**Resume and Restart.** A dataset and a preparation request are run again in one of two ways (spec
`2026-11-18-resume-restart.md`). **Restart** is the action `go`: the round's state is wiped, it is pinned anew
(catalog, readers, harness) and every step runs. **Resume** is the action `resume`: the round keeps its id, its
pins and every result on its state, and goes on from the first step with none, which `resume_step`
(`mia_data/models.py`) names: the match, the crops, the judge, the save, or the reader's pull request as it is
now. A step that failed, was refused, cancelled or skipped has no result and runs; a step that finished is kept
whatever changed since. So a step that failed because of a fault in the pinned harness or reader fails again on
Resume, and the fix is picked up by Restart. `resume` is taken at `failed`, `blocked`, `cancelled`
and `review`, and never by a dataset whose saved crops were revoked. The resumed round is charged to whoever
asked for it, runs its steps as a new attempt (`DatasetState.attempt`: its own job keys, workspaces, test ids
and markers), and says in its first entry what it kept. A round's results are in its workflow's state: a force
stop ends the workflow, and a Resume after one starts from the beginning.

**Shelving is beside the stage tables** (spec `docs/specs/2026-11-14-shelved-subjects.md`). A person sets a
subject of any kind aside with a reason: `shelve`, with the reason in `note`, is accepted whenever the subject's
phase is `not started`, `stopped` or `done` and no action is waiting for its workflow's answer; `unshelve` takes it
back. A subject whose round waits for a verdict (`waiting`, and its stage takes `cancel`: a dataset at `review`, a
buffer at `plan-review` or `staged`) takes it too, and that shelve sends the round a `cancel` first, as an action
of its own: a cancel that is not delivered shelves nothing. One function gives a subject its phase and its actions (`BufferService._rules`): the stage's, and `unshelve`
alone for a shelved one. buffer-api carries both actions out itself (`_hold`): the row of
the ledger's `shelved` table, the action and its timeline entry are one transaction, and nothing but that cancel
is sent to Temporal. `_hold` writes neither the stage (a cancelled round writes its own `cancelled`) nor the
dataset's stored row. What reads the hold:

- `GET /subjects` gives a shelved subject the status `shelved`, so it is in no other status's list;
  `?status=shelved` lists them.
- `Ledger.dataset` and `Ledger.datasets` give a shelved dataset `state: shelved` and the hold's reason (a row is
  made up for one that never ran), so `POST /plan`, the `plan` activity and the Datasets list need no rule of
  their own; `shelved` is not a state a worker can write.
- A preparation request sends a shelved dataset no `go` and follows it as `shelved` (`prep_nudge`,
  `_followed_state`): the request is `done` when each of its datasets is prepared or shelved. A request resting
  at `stopped` gets a `recheck` from buffer-api when a dataset it names is shelved or written `prepared`
  (`_recheck_requests`), reads its datasets again and moves itself to `done` if that now holds; buffer-api
  tells every resting request the same when it starts (`recheck_resting`), for one that was not told. The
  Designer's *to prepare* list leaves a shelved dataset out.

**Every stage write is awaited.** `set_stage` writes the subject's stage, its timeline entry and the dataset's
registry row, and the workflow waits for it: the registry's stage is what buffer-api checks an action against and
what the page shows as waiting on a person, so it may not lag the round. With buffer-api away the activity fails
and Temporal retries it.

**A round writes the registry, never its issue; nothing reads an issue.** Stages, comments and refusals are
timeline entries (`Activities._post`), and nothing copies them to GitHub (the mirror is off, below). No label, comment, body,
close or reopen of a data or buffers issue is input, and a new feature gets an action route and a button, never a
label. autodev and the snippets repo stay on GitHub.

**The page holds no token.** Its buttons call `action` routes: no token, JSON only, this origin only, checked
against the stage table. Every other route the page needs is a read route (`tests/test_buffers_ui.py` enforces
it). An action can ask a workflow to do something; it cannot write what a workflow found, which stays behind the
worker token.

**Serving is authorized, never inferred.** `BufferService._serving` is an allowlist: a consumer draws only while
the version's state is `serving` (One list of states, below). `retired` is 410; a round before its approve is `409
buffer not approved`; `stopped` is `409 buffer stopped`; no event at all is `409 buffer has no approved
event`. Nothing serves because no one said no, so a new event kind is unservable until it is added to `SERVING` on
purpose. `mia-buffers register` writes `serving` itself; running it again with the same arguments
re-puts the config and volumes (frozen lists survive under the same artifact) and writes the event again. The
client's `BufferNotApproved` message repeats the service's reason.

**One list of states.** A buffer's version is in one state: the kind of its newest event (`VERSION_STATES` in
`mia_buffers/config.py`: `planning`, `plan-review`, `sourcing`, `staged`, `serving`, `stopped`, `retired`). A
buffer's stage is one of the same words while its workflow holds a round or a version, plus `new` and
`cancelled`, which no version has. A stage write writes the version's event under the same word (`set_stage`),
and the page shows a state as it is stored: nothing maps one word to another. Every place that asks whether a
version serves reads its state (`SERVING` in `mia_buffers/api.py`), and the keeper watches the versions that are
`serving` or `staged`. Several versions of a buffer may serve at once: a go from `serving` plans a new version
and leaves the one that serves as it is, and a buffer's row names the newest of them (`serving`). A run that began
while a state had another word still writes that word and carries it in its state: every stage and event write
takes it and stores the word of now (`OLD_WORDS`, `stage_word`), buffer-api renames the rows it stored when it
starts, and the mirror takes the old stage labels off an issue.

**A lost lock kills the job.** `heartbeat_through` raises `LockLost` when the raw lock lapsed or changed hands;
`CsubJobs.wait` kills the job (`csub kill`) before the error propagates, and both `await_job` activities turn it
into a non-retryable `ApplicationError` of type `LockLost`, which the workflows route to `stopped` or a failed
dataset. The job is killed even when the loss shows on the terminal poll: a workspace whose lock was lost is never
read from.

**Shared helpers take a `Deployment`, not a `Config`.** autodev's auth, Temporal connection, logging and ops
helpers are annotated with the `Deployment` protocol in `autodev/config.py`, which every package's config
satisfies. If a helper needs a new config field, add it to the protocol and to the configs.

**Budgets attach to the root request.** Every round is charged to one root, `<repo>#<number>`, pinned at
admission: the subject that caused it. A dataset round that a buffer or a preparation request started is charged
to that requester, whose root travels in the `go` it sent. Before every job the workflow asks `paused`, then
`reserve` (the job key is the reservation id, so a retry charges once) against the caps in `autonomy.root`; after
the job, `settle` records what it cost and fetched (a job whose cost is unknown is charged its reservation). A
refusal names the root, the cap and the usage and ends the round (mia-data) or fails that dataset alone
(mia-buffers); the concurrency cap alone makes the job wait (`poll_minutes`, doubling to 30) and ask again, and
the budget row notes the job in `waiting` with the time of the refusal until it is reserved. The
caps bound an episode of work: a root with nothing running whose budget is older than `max_days` starts a fresh
epoch at its next job, while one busy for `max_days` straight is stopped. `mia pause` stops every round at its
next job with "paused by the operator"; a buffer round met mid-sourcing leaves its datasets `pending`, not failed.
An autodev round is stopped by its submit activity, which refuses to start a job while the pause is set: the
issue gets the failure comment and `needs-human`, and a review judge is skipped with a comment.

**Approvals are assessments, authorization is a function.** Every human verdict is written to buffer-api's
`assessments` table (`by: human:<who>`, gate `crops` for a crop set or PR head, `staged` for an artifact) before
anything acts on it. A dataset verdict carries `action`, the id of the action it came from, and `/decisions` reads
the note the person wrote from that action. The action is allowed only when
`mia_core.judge.policy.authorized()` says so over
everything written about that subject: `publish_crops` and the `/approve <head>` comment in mia-data, the
approve at the staged gate in mia-buffers (one assessment per staged artifact; a refused artifact's volumes are
unregistered and its dataset fails, the buffer serves at its floor or goes `stopped`). A staged pyramid is never
reused (`_reuse`) while its newest assessment is a reject. `plan.auto_approve` writes no assessment.

**A judge sees evidence, never the author's reasoning.** A judge job (`mia_core/judge`) is `claude -p` with
`Read,Glob,Grep` only, no hosts of its own, over an evidence directory the worker builds (`evidence.build`): the
gate's question (`prompts/<gate>.md`, versioned by its hash), the artifacts under judgement and the deterministic
facts about them, listed with sha256 in `evidence.json`. Nothing from the author's workspace enters unless the
caller names that exact file (`IndependenceError` otherwise); the binding goes in without its `reasons`,
agent-written text is fenced and labelled as data. Its final message is one JSON verdict (`schema.parse_verdict`);
policy (`schema.effective_verdict`) turns a `reject` without a `bad` finding into an approve with notes and a
confidence under `judge.min_confidence` into an escalate; at the crops gate one `suspect` finding rejects too
(`suspect_rejects`), since a doubted set is sent back for rework, and the result is an assessment `by: judge` with the
evidence digest, model and prompt version. A `judge.model` other than `agent.model` is a precaution, not a rule.

**An active crop judge decides, and a person can overturn it** (spec `2026-11-17-judge-decides.md`). With
`judge.crops.mode: active`, `read_judge` asks `authorized()` (with the gate enabled) about the judge's approve and
returns `JudgeResult.authorized` and `worst` (the worst finding). Every crop `ok`: the round goes on as after a
person's approve (`_judge_grants` in `mia_data/workflows.py`): it saves a matched binding's set, or comments
`/approve <head>` on the snippet PR. A `suspect` or a `bad` crop: the set is sent back (`_sends_back`,
`_send_back`): its findings go to the developer as a person's reject would (`crop_test.rework_request`: a snippets
issue superseding the binding's reader, or `/revise` on the pull request), and the judge's evidence is copied to
`<work_root>/_evidence/issue-<snippets issue>/` (`share_evidence`), which autodev mounts read-only into that
issue's agent job (`agent.evidence_dir`). The judge sends a dataset's sets back `judge.crops.max_reworks` times
(default 1) since a person last acted; after that a doubted set waits at `review`. An escalate, a judge that did
not run, and any verdict, go or revoke queued while it looked leave the set to a person.
`judge.review.mode: active` is refused by the config: nothing grants on the review judge's verdict.

**"The crops are right as they are" is an outcome the developer states and autodev validates.** A request for
rework names itself (`Request: <set id>#<n>`) and lists its findings. The agent that finds nothing to change
makes no commits and writes `no_change.json` in its checkout, answering every finding; autodev accepts it only
for that request, from a run that ended by itself (`agent.read_no_change`), posts the answers under the marker
`no-change <request>`, and ends a first round `answered` (a stage label) where it would otherwise stop. The
round reads the marker (`AutodevLook.no_change`, `_answered`): a set the judge doubted (`suspect` only) is
approved by `policy:developer` and saved; a set with a `bad` finding, and any set a person rejected, goes back
to `review` with the answer. A round of autodev's with no commits and no such marker says nothing about the
crops; on a pull request it still brings a person's own revision request back to them.

**Sets outlive their round, and a verdict names its set.** `DatasetState.held` is the set that was sent back
(by the judge or a person) and not yet superseded by an approved one; `DatasetState.saved` is the saved set.
Each is a `CropSet`: the round, the test, the pins, the binding. The stage write puts the set under review and
the saved one into the subject's `data.sets` (`models.sets_view`), which the page reads. A verdict is about
the set under review. The held set takes none: it is what the developer's answer is about, and when that
answer brings it back to `review` its round becomes the state's again (`_switch_to`). A reject that names the
saved set (`rework_events`, `_rework_saved`) revokes it and starts a round of its own that asks the developer
for a fix. For one set a person's newest verdict decides:
`authorized()` leaves out what `MACHINE_AUTHORS` (the judge, `policy:developer`) wrote once a person has spoken.

**A person's verdict never waits for the crop judge.** The judge runs as a task beside the round's (`_judged`,
patch `verdict-first`): the round waits for its verdict or for a label, whichever comes first. A label is acted on
at once; the judge's job runs on, its verdict is read as shadow whatever the mode (so it grants nothing after a
person decided), and its assessment and entry are written. The round closes when they are (`_guard`), so a `go`
sent before that starts its round then; a cancel kills the judge's job with the round's (`_cancel_round`), and no
run rolls over while a judge looks (`_roll_due`).

**Shadow never blocks.** With `judge.<gate>.mode: shadow` the judge runs on every live round (the crop judge after
a passing set, the review judge after a pushed head), its assessment and comment are written, and the round goes
on to the human gate: `authorized()` ignores a judge's approve for a gate that is not `active`, and a judge job
that fails or writes garbage is an `escalate` on record plus a comment, never the round's end. Only the operator's
switches (the pause, the root budget) outrank it. The Decisions tab pairs each judge verdict with the newest human
verdict on the same subject (`Ledger.agreement`); `mia judge eval <gate> <dir>` scores a judge over an evaluation
set (`mia exec mia-data collect-judge-set <dir>` builds the crops set from human-reviewed rounds on disk).

**Revocation deletes nothing and stops everything.** `revoke` on a dataset (the page's *Revoke*) is accepted once
the dataset has saved crops: the activity looks for `manifest.json` in the dataset folder, and a dataset with
none has the action refused. The `revoke_dataset` activity writes a `reject` assessment superseding the
dataset's approve and one per staged artifact of the record, marks those artifact rows `quarantined`
(`quarantined_at`, `quarantined_by`), flips the dataset row to `revoked` (`sync_datasets` never merges over it)
and writes `revoked.json` beside the manifest last, so the folder is not prepared whatever else is on disk; the
dataset ends in `blocked` naming the artifacts and the buffers that drew from the record. From that moment
buffer-api draws nothing from a quarantined volume and counts it out of `servable` (`Ledger.live_volumes`),
whatever the buffer's workflow or the keeper have done yet. The keeper holds a quarantined asset for
`autonomy.quarantine_days` after its references are gone and, for a serving version whose status lists
quarantined volumes, sends the `revoked` signal: the buffer unregisters those volumes, fails the dataset with the
reason and serves on at its floor, or ends in `stopped` below it (*Retire* stops it altogether). A board approve
never writes over an artifact whose newest assessment is a reject: only a repair supersedes a revocation. A new
`go` on the dataset that saves its crops removes `revoked.json`, and the next stage write makes the row
prepared again. The save repairs by recipe: a quarantined artifact that was staged from the binding the save
wrote (the asset's `binding_hash`) gets a `policy:repair` approve and its quarantine mark cleared; an artifact
of any other binding was read by the recipe that was rejected, stays quarantined, and the record is staged
anew. From the buffer side, `revoke` on a serving buffer carries the `records` to withdraw (the
page's *Revoke* on the datasets checked under *Included datasets*; records not in the buffer are ignored),
rejects and quarantines those records' artifacts and takes the keeper's `revoked` path at once.

**A stage pass writes its start and its result.** A round is a series of stage passes: every stage whose word in
its stage table is `working` or `waiting` (`mia_data.config.round_open`, `mia_buffers.config.stage_pass`). A
pass's start entry is the stage line and one sentence (the round's own detail, else the stage's from
`STAGE_SENTENCES`); its result entry, `**Result:** …`, says what happened and links the record of every job the
pass submitted (`render_jobs`). A job whose finding has an entry of its own is linked there, in the same
`**Jobs:**` line, and not by the pass (`own_entry` of `_job`: the crop judge's). The workflow keeps the open pass in its state (`pass_stage`, `passes`, `pass_jobs`, `result`):
`_found` sets what it found, a job's workspace is added when its submit returns, and the stage activity, which
gets the state with every write, writes the open pass's result before the next stage's start
(`mia_data.status.stage_entries`). A stage the subject rests at is written by the open pass's result itself:
`**failed**: <why>` under `Result: data:testing`, ending "The dataset rests at `data:failed`", so a pass that
fails or is cancelled reports itself and no stage ends silently; with no pass open the resting stage has an entry
of its own. Where a pass ends and no stage write follows (a PR head whose crops failed, a round started over a
pass still open), `_flush` writes the result through `stage_result`. A buffer round's passes are `planning`,
`plan-review`, `sourcing` (its result counts the pool's datasets by status and links the stage jobs) and
`staged`; a request's one pass is `requested`. Entries an activity writes by itself (the plan, the
staged board, a request's outcomes table, per-dataset notices, a judge's verdict) stay entries of their own. All
of it is behind `workflow.patched("stage-results")`; a run that takes the patch mid-round has no pass open and
writes plain stage entries until its next pass starts.

**Every job leaves a record.** `CsubJobs`, given the service's `work_root`, writes
`<work_root>/_jobs/<workspace relative to work_root>.json.gz` (`mia_core/jobrecord.py`): at submit the request
(`env` as names only) and csub's answer; when the wait sees the job end, the outcome (with LSF's own reason
when LSF ended the job, `exit_reason`), what LSF says it used (both from csub's last status of the job, left
out when csub has none), the last 64 kB of stdout and stderr, and for an agent job
(`JobSpec.transcript_file`) its prompt and its conversation: text, thinking and tool calls, no tool output,
credentials scrubbed. The agent commands print `--output-format stream-json --verbose` to `claude.jsonl`, and
`keep_result` copies the stream's last line, the result object, to the file the result is read from. Writing a
record is best effort; a job whose workspace is not under `work_root` leaves none; `CsubJobs` refuses a job that
would get `_jobs` writable; nothing deletes a record. buffer-api serves the file as it is (`GET /jobs/<address>`,
gzip passed through) and the page renders it at `#job/<address>`. It looks under its own `work_root` and then
under that of the service that runs autodev on the snippets repo (`snippets_work_root`, which the `mia.yaml`
loader fills when that service has a root of its own), whose addresses begin with `<owner>__<repo>/`.

**What a job asked of a host.** `CsubJobs.submit` sets `MIA_HARNESS_TRANSFERS_DIR` to `<workspace>/transfers` for every
job, and the harness writes one line per host and clock minute to a `.jsonl` file there: requests, connection
seconds, peak connections, bytes, the answers by status code or kind, the answers that recovered and the ones that
ended a call, and the seconds spent waiting. When the wait sees the job end, `mia_core.transfers.collect` reads the
files with `read_untrusted` (at most 256 files, 8 MiB and 20,000 rows), reduces each line to a typed row with bounded
numbers, keeps only rows of hosts in the request's `allow_hosts` and of minutes not after the read and not more than 7
days before it, and adds up the rows of one host and minute. The record holds them as `transfers`, the lines it
dropped as `transfers_dropped`, and `transfers_refused` (with the reason) in place of rows for a job over a limit, a
record with no first half (no `request`, so no `allow_hosts`; an empty list is not refused) or files that could not be
read. A later end of the same job leaves what a record holds of these as it is. The same rows go to the ledger through
`CsubJobs.transfers_sink`, which each worker's `Activities` sets to `Registry.put_transfers` (autodev with no `service`
block has no registry and sets none). Both are best effort and fail no wait. A worker that starts puts the rows of every
record of its work root that ended in the last 7 days (`mia_core.registry.put_transfers_again`, inside the start-up
report, one record at a time); the ledger replaces row by row (a row put again replaces itself, and rows absent from a
later put stay), so this repeats nothing. One number is read back from a record: a crop job that ended before it
wrote `crops/report.json` (LSF killed it) is settled with the bytes of its record's transfers
(`jobrecord.transferred_bytes`), and its result entry says the same. A buffer's stage job that left no report
counts as 0.

**The harness keeps promises to every dataset; a snippet knows one source** (mia-snippets SPEC §0; spec
`docs/specs/2026-12-05-harness-boundary.md`). The harness is the one part no agent can write or repair, so it
holds only what every dataset needs: which pixels are needed, what is written, the independent checks, the limits
and generic transport. A format's variants, one dataset's files and one host's quirks go to the snippet, the
binding, a rerun or the debugger's briefing. A harness change is proposed only when every dataset needs it,
nothing outside the harness can do it, and it is small and testable without a real host; a harness defect is the
harness breaking one of its own promises (asking a reader for more than it needs, reporting what it did not
check, letting a limit through), not a file it cannot read. The debugger's prompts say so (`advise.md` and
`debug.md` under `mia_data/prompts/`), and the match agent's sends it to the snippet first (`match.md`): a
snippet that is given a param its file does not fit says what the file offers in the error of `harness smoke`,
and `harness describe` is where the agent looks when the snippet does not.

**A new snippet is named after its issue.** `<what-it-reads>-i<K>`, K being the mia-snippets issue its pull
request is for (`snippet_suffix` in `mia_data/activities.py`): one issue has one pull request, which adds one
snippet, so no two pull requests add the same name. An installation whose `github.snippets_repo` is a fork sets
`github.snippet_org` (lowercase letters and digits), and its snippets are named `<what-it-reads>-<org>-<K>`: the
fork counts its own issues, and a snippet taken from it into the repository it was forked from meets no name
there. The snippets issue asks for the name, `adopt_pr_binding` fails an open pull request's head whose snippet
is named otherwise, and a merged snippet keeps the name it has. Nothing reads a name for more than identity.

**The debugger starts every round on a dataset run before** (spec `docs/specs/2026-12-04-advice-step.md`; `_advise` in
`mia_data/workflows.py`, `prompts/advise.md`). It reads the dataset's timeline and its last rounds' job files, looks at
the data and writes the match agent's one briefing, whoever started the round; a note on a go is history it reads. A
round that failed, or whose match stopped `blocked` on a question, is run again once by itself (`limits.debug_cycles`),
and the new round's debugger reads the stop: no agent runs where a round stopped, and nothing asks a person for advice.
The match agent says with its `blocked` whether one more look could lift it (`answerable` in its outcome,
`MatchResult.answerable`): a stop it calls unanswerable (a record that names no URL to read, files that are not there)
rests at once and is not run again. Anything new that should tell the next round something writes it to the timeline; a
new stop an agent could lift passes `question` to `_finish`. The walk-through is
[`mia-data-workflow.md`](mia-data-workflow.md), The debugger.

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

## The registry

buffer-api's ledger (`<local_root>/service/buffers.sqlite`) is the registry both pipelines share. It holds:

- one row per **dataset**: state `in-progress`, `stopped`, `prepared` or `revoked`, with the folder, binding
  hash and crop count of its saved crops. The state says what holds of the data and nothing more, and the stage
  decides it (`mia_data.config.dataset_state`): `in-progress` while a round is open (working, or waiting at
  `review`), `stopped` when a round ended and the dataset is not prepared (`failed`, `blocked`, `cancelled`, or a
  `done` round whose folder has no binding with a matching manifest, with the row's `reason` saying so),
  `prepared` after a `done` round with its crops saved. A new round on a prepared dataset takes it out of
  `prepared` until that round ends `done`. Who has to act is the dataset's status, which buffer-api gives with
  the row it serves (`status`, for a dataset that has a subject): a preparation request settles on it, and the
  Datasets list, its filter, a buffer's Datasets and Prepare steps and the counts show `prepared`, `revoked`,
  `shelved` and `unprepared` as they are and the status for every other dataset (`explore.shown_state`). Code
  that asks whether a round is open reads the stage (`round_open`: the keeper before it evicts a raw cache, the
  list of datasets a request could prepare), never the state; the planner's pool is the `prepared` rows. mia-data
  writes the row
  as its stages change (`mia_core.registry.Registry`); `datasets sync` rebuilds the prepared rows from
  `storage_root` for records whose last round ended `done` or that have none, gives the others the folder's
  facts only, never merges over a `revoked` row and reports it as `revoked_kept`;
- the **catalog** records of each synced commit: `records` holds a commit's ids and paths and names each body
  by the hash of its text, and `record_bodies` holds a body once however many commits contain it;
- the **assets** (raw caches and staged artifacts), the **buffers** with their volumes, events, boards, consumers
  and draws;
- the **subjects**, their **timelines** and the **actions** sent to them;
- the **host approvals** (`host_approvals`: one row per host and dataset, or for all datasets) and, per dataset,
  the hosts its jobs were refused (the `kv` entry `refused_hosts`), described under A buffer round, Hosts;
- **assessments** and **budgets**.

**Capability levels**, enforced per route (`ROUTES` in `mia_buffers/api.py`). Consumer routes (register a
consumer, `next`, `split`, `status`) and read routes (every other `GET`, and `POST /plan`) are open. Action routes
are the page's buttons: no token, `application/json` only, and a request whose `Origin` is another site's is
refused. Worker routes (every other `PUT`, `POST`, `DELETE`) need `Authorization: Bearer <contents of
service.token_file>`, else `401 {"error": "unauthorized"}`; use `mia_core.registry.Registry`, never a bare httpx
call. Consumer routes answer `409` unless the version's state is `serving`.

**Assessments and budgets.** Every gate decision is an append-only assessment, shaped by
`mia_core.judge.policy.new_assessment`: `PUT /assessments/<id>` (worker; the body's `id` must be the path's, and
`gate`, `subject.kind` and `verdict` must be in the policy's tuples; a repeated id is ignored, so a retry is
harmless), `GET /assessments/<id>` and `GET /assessments?subject_kind=&subject_ref=&gate=&limit=` (read, newest
first). Jobs are charged to their root request: `POST /budgets/<root>/reserve` (worker; `{reservation_id, kind,
usd, caps}` → `{ok, reason, usage}`, atomic against the caps `max_days`, `max_usd`, `max_fetch_bytes`,
`max_concurrent_jobs`, `max_jobs`; a known reservation id answers `ok` without charging again),
`POST /budgets/<root>/settle` (worker; `{reservation_id, usd, fetched_bytes, staged_bytes}`; a closed or unknown
reservation is a no-op), `GET /budgets/<root>` and `GET /budgets` (read). A budget row is `{root, since,
reserved_usd, spent_usd, fetched_bytes, staged_bytes, jobs, running, open: {id: {kind, usd, at}}, closed: [id]}`.
A volume leaves a buffer with `DELETE /buffers/<b>/volumes/<vid>` (worker; drops its frozen rows and a staged
reference no other volume needs); `GET /buffers/<b>/volumes` (read) lists `{id, artifact, record, missing}` rows,
and `GET /buffers/<b>/status` names the `quarantined` volumes (those whose artifact row is quarantined).

**Hosts.** `PUT /transfers/<job address>` (worker; `{service, rows}`) stores the rows of that job row by row (table
`transfers`, key host, minute and job): a row put again replaces itself, and rows absent from a later put stay.
`GET /hosts?days=7` lists every host with an approval row, named exactly by the base policy or waited for by a dataset
that was run; a host that only carried something is not listed. Each says how it is approved for all datasets
(`scope`: `base`, `system`, `datasets`, `waiting` or null), the system row that approves it, its approved and withdrawn
rows, how many datasets of the newest catalog need it, which datasets that were run wait for it and why, and its
`summary` over the window (minutes with load, bytes, bytes per second, requests, the answers, the last minute seen; a
pattern's adds up the hosts under its domain); `base_read` is false when the base policy cannot be read.
`GET /hosts/<host>?days=7` gives the same host by load level, that entry as `approval`, and each dataset that needs it
or holds a row for it with why, how it is approved for that dataset and the dataset's status;
`GET /hosts/<host>/minutes?from=&to=` its minutes added over jobs (`from` and `to` in unix seconds, `to` by default now
and `from` a day before `to`, a span of at most 7 days; all read; the arithmetic is in `mia_buffers/throughput.py`). The
routes compute and label nothing. A minute's level is its mean connections open (`connection_seconds / 60`, rounded), so
three connections open for twenty seconds and one open for the whole minute are both level 1, and `peak` added over jobs
is only an upper bound. The levels are the loads that rounds ran at; a host's limit is found by raising
`sourcing.per_source` for a while. A job the installation kills itself (a cancelled round, the repair agent's kill, a
lost raw-cache lock) leaves no rows, and neither does a job whose record kept none (`transfers_refused`), one that ran
on a harness without the files, or one under an autodev with no `service` block. A job whose delivery to the ledger
failed is missing until its worker next starts. Rows can be missing without a sign in the routes: the minutes such jobs
shared with others show less load than there was, and the job records say which jobs these are.

**Sync commands**, for a service with an empty ledger or one that missed writes:

```
mia exec mia-buffers catalog sync [--ref <catalog sha>]   # load the catalog records of a commit
mia exec mia-buffers datasets sync                        # rebuild the prepared rows from storage_root
```

**Subjects.** A dataset, a buffer spec and a preparation request are each a *subject*: `{kind, number, key, stage,
revision, issue, data}`. Three words say how it stands (spec `docs/specs/2026-11-19-overview-and-needs-human.md` §3).
Its **stage** is where it is in its lifecycle. Its **phase** is what a round does at that stage (`not started`,
`working`, `waiting` for an answer only a person gives, `stopped`, `done`), read with the actions the stage accepts
from one table per kind (`STAGE_ACTIONS` in `mia_data/config.py`, `STAGE_ACTIONS` and `PREP_STAGE_ACTIONS` in
`mia_buffers/config.py`); every worker decision reads the phase and the hold (`mia_buffers.repair.standing`),
but for a preparation request, which stops following a dataset whose status says a human is needed. Its
**status** is who moves it next, the one word a person reads and the only thing that says a human is needed:
`shelved`, `needs catalog`, `in repair`, `needs human`, `done`, `not started` or `working`. buffer-api computes
it for each view (`status_of`) from the phase, the hold and `repair`, the repair agent's case about the subject
as it stands: a case in work while the agent acts (its last sweep reported in `act` mode, and that report is
not overdue by three of its periods) makes it `in repair`, or `needs catalog` while the case waits for the
catalog to take a fix of the subject's record (the case's `awaits`): the person who has to act is outside this
system. One the agent gave up on makes it `needs human` until the
subject's revision moves, and a phase of `waiting` or `stopped` with neither is `needs human`. One subject that
waits is not waiting for a person: a dataset at `review` whose set an active crop judge is still looking at reads
`working` (`judge_looks`). Its round names that set in the subject's data, `sets.judging`, with the stage write
that puts it under review, and writes the sets again, alone, before it waits for a person; a verdict of the judge
that takes the round on (an approval, a set sent back) is said by the stage write that follows.
A view whose status is `needs human` carries `stage_entry`, the body of the newest timeline entry that set the
subject's stage: the page says in its words why a person is needed (`whyOf` in `subjects.js`).
`GET /subjects/<kind>/<key>` reads one,
`GET /subjects/<kind>` lists a kind, `GET /subjects?status=` lists the subjects of every kind with one status
(`needs human` when none is named), with every kind's count by status and the actions of the last day that did not
reach Temporal; it builds a view only for the subjects it lists, `GET /lookup?q=` finds subjects from an issue number, an issue URL or a
key, and `GET /stream` is a server-sent event per change (`{kind, number}`; the reader fetches the subject again;
the answer carries `X-Accel-Buffering: no`, so an nginx in front passes each event on as it is written).
A subject's number comes from the clock (whole seconds since 2026-01-01; action ids are milliseconds since the
epoch), so a ledger restored from a backup issues no id twice.

**The timeline and the mirror.** `set_stage`, `comment`, `comment_plan`, `comment_prep`, `comment_drop` and
`refuse_label` write the subject's stage and a *timeline entry* to the registry (`POST /timeline/<kind>/<number>`,
worker; body `{body, marker, round, stage, data}`): an entry is appended once per marker, a stage always becomes
the subject's and raises its `revision`, and each key of `data` replaces that key of the subject's data. Data may
be written alone (`write_sets`): that moves nothing, so the revision stays and an action that was asked is still
unanswered. `GET /timeline/<kind>/<number>` (read) answers `{subject, entries, actions, cases}`: the subject's actions, and
every repair case about it, whatever its state, with its job records.

**The mirror is off.** buffer-api kicks no mirror, and each worker runs `mirror_off` on its mirror queue in place
of `Mirror.mirror`: a pass posts nothing and reaches no GitHub repository, a `MiaMirror` run that is still open
ends, and no issue is opened, commented on or labelled. The rest of this paragraph is what the code does once a
worker registers `Mirror.mirror` and buffer-api's `_changed` kicks again. Every write kicks the subject's
**mirror**: buffer-api starts the `MiaMirror` workflow (id
`mirror/<kind>/<number>`), or signals it when it runs. The mirror opens the subject's GitHub issue when it has
none, posts each entry not yet posted as a comment, in order, once (the entry's marker is in the comment, so a
pass that died before its write-back, `PUT /timeline/<kind>/<number>/<seq>`, finds its comment again), then
leaves the subject's stage as the issue's only stage label. It retries without limit, so GitHub being slow or
away only delays the issue; nothing reads the issue back. mia-data's worker runs the mirror for datasets,
mia-buffers' for buffers and requests. The pass (the `mirror` activity) runs on a task queue of its own,
`<task queue>-mirror`, whose worker takes one pass at a time (`mirror_worker`), through a GitHub client of its
own that sends one write every `WRITE_GAP_S` (9 s: 400 an hour, under GitHub's 500 content-creating requests an
hour). A rate-limit answer holds every request of that client for as long as GitHub says, else a minute that
doubles with each such answer in a row up to 15. So a burst of entries reaches GitHub over hours, and the
rounds' activities never wait behind a pass. buffer-api therefore needs to reach Temporal: it uses `temporal.address`
of its own service block, its own namespace and task queue for buffers and requests, and for datasets the
namespace and name of the service whose `app` is `mia-data`. It connects on first use, so it starts and serves
with Temporal away; a kick that fails is logged, and a start kicks every subject that has an entry not yet
posted. `init-labels` of each app creates the stage labels the mirror sets.

**Actions.** A button on the page is a `POST` to an action route; for a dataset,
`POST /datasets/<record>/actions` with `{action, key, revision, note}`. With `curl`:

```
curl -X POST -H 'Content-Type: application/json' -d '{"action": "go"}' <service>/datasets/<record>/actions
```

In one request the service: checks the action against the subject's stage table (`409` with what the stage does
take); for `approve` and `reject`, compares `revision` with the subject's (`409` when the subject moved on since
the page showed it); records the action (`pending`), whose id is the workflow's event id; starts the kind's
workflow with the action as its signal (`cancel` is a plain signal to the running workflow); marks it `sent` and
appends it to the timeline, or marks it `failed` and answers `503`. Nothing retries in the background: a `key`
sent again is the same action sent again under its id, which the workflow drops if it already handled it, and the
page's *Retry* does exactly that. A `key` sent again within two minutes of its click is not checked twice; later,
a Retry of an undelivered action is checked against the stage table like a new click. A first `go` on a record of
the synced catalog creates its subject. A worker may send an action with the token and name its `actor` and the
`root` the round is charged to.

A round reads the registry: `admit` takes the record from the subject and the root from the action,
`read_feedback` returns the reject's note, `refuse_label` marks the action `refused` (`PUT /actions/<id>`) with
the reason.

| subject | routes | actions |
|---|---|---|
| dataset (`#datasets/<record>`) | `POST /datasets/<record>/actions` | `go` (*Start*, *Restart*, at `debugging` *Restart now*), `resume` (*Resume*), `approve`, `reject` with `note` (*Reject…* opens a dialog for it), `revoke`, `cancel` |
| buffer (`#buffer/<key>`) | `POST /specs`, `POST /specs/<key>/actions` | `edit` with `spec`, `go` (*Continue* on the Prepare step, *Plan a new version*), `approve` (*Run* at the plan, *Approve and serve* at `staged`), `retire`, `revoke` with `records`, `dropped` with `record` (*Files are in place*), `cancel` (also the way back from the Plan and Source steps), `stop` |
| preparation request (`#requests/<key>`) | `POST /prep`, `POST /prep/<number>/actions` | `go` (*Restart*), `resume` (*Resume*), `cancel`, `stop` |

`POST /specs` with `{spec}` saves a buffer as a new subject, every time, at `new`: the `name` in its definition
(the text the code calls its spec) is a label and need not be unique (the first subject of a name has it as its
key, a later one `buffer-<number>`; the subject's view carries `name`). With `action: go` it also runs it, and
`plan_first: true` makes it a round that waits at the plan (the workflow's `plan` signal).

The definition changes in two ways. `edit` (with `spec`) replaces it where the buffer rests (`new`, `retired`,
`stopped`, `cancelled`: the stage table says so): buffer-api stores the text and its name, raises the
subject's revision and writes the timeline entry itself, and no workflow hears of it. A `go` to
`/specs/<key>/actions` runs the text the buffer holds, or a changed `spec` sent with it, which is stored once the
stage takes the go; a buffer that serves (`serving`) is fixed, and a changed text there is a 409. The page
reads a definition into its controls through `POST /specs/parse` (the spec as the service parses it, defaults
filled in). The page always sends `plan_first`, so a round a person starts stops at its plan and the approve there
is the button *Run*. The go's payload is the spec text, the round runs exactly that (`admit` reads the action),
and its timeline entry shows it.

`POST /prep` with `{spec}` files a preparation request as a new subject `prep-<number>` and runs it. With
`buffer: <number>` (a buffer's Prepare step) the request's data names that buffer, and `GET
/subjects/prep?buffer=<number>` lists a buffer's requests; `MiaPrep` and the request's budget are the same either
way. `GET /subjects/buffer` and a buffer's own row add `serving`: the id of the version consumers draw from now, or
null.

- `cancel` ends a round in progress (`planning`, `plan-review`, `sourcing`, `staged`; a request at `requested`; a
  dataset from `matching` to `merging`): its dataset tasks are cancelled, every cluster job it waits on is killed by
  id, locks are released, reservations settled, a buffer round's buffer is retired, and the stage is `cancelled`.
  A buffer that is `serving` has no round in progress: the route refuses the cancel, and the workflow refuses one
  that crossed. A buffer's `retire` ends a round the same way and then rests at `retired` (While it serves).
  Cancelling a request also cancels the dataset rounds it started (`prep_cancel`: the datasets whose
  latest go this request sent and that are still in a round), no others. If the registry says a round is in
  progress and Temporal has no run for it, the cancel route writes `cancelled` itself.
- `stop` is the force stop for a run that does not answer a cancel: the route terminates the workflow (a
  terminate needs no replay), retires the spec's buffers with their `retired` events and sets `retired` (`done`
  for a request). It does not kill a cluster job already running, nor a request's dataset rounds; its entry says
  so.
- `dropped` sends the workflow's `dropped(record)` signal. It is refused while `<raw_root>/<record>/incoming/` is
  empty or holds a file modified in the last minute: the workflow takes any non-empty file and records its hash,
  so a click during a copy would record a truncated file.

**Between a click and the workflow's answer.** A sent action changes no stage: its workflow does, a moment later.
Until then a subject's view carries `asked` (`{id, action, at, wait_s}`): the action that was sent and that the
workflow has not answered. Any stage or entry the workflow writes, a refusal, or `ASKED_WAIT_S` (60 s, so a
worker that is away cannot hold the buttons) ends it; a cancel or a stop the service settles itself is never
asked. The page disables every action button of a subject that has `asked` and marks the one that was pressed.
It is kept in memory (`BufferService._asked`), and the stage table is not bent: `actions` lists what the stage
accepts.

**How a cancel ends a round** (all three workflows; `_guard`, `_cancel_round`, `_act`). The round runs as a task
beside the workflow's main coroutine. When a cancel arrives, the round starts no new activity: `_act` stops the
task there. An activity already in flight is left to answer (up to `CANCEL_PATIENCE`), so a job it submitted, a
lock it took or a reservation it opened is known to the code that undoes it. A task that is waiting (a job, a
lock, quota, a drop, a verdict, a snippet PR) is cancelled at its wait. The job is killed first (`kill_job`),
then its reservation is settled and its raw lock released: the one-writer rule holds until the job is dead. A
job that cannot be killed ends the round in `failed` (a dataset) or `stopped` (a buffer, a request) naming
it, never in `cancelled`. A round that reached
its end while the cancel was on its way keeps its stage and the cancel is refused. Clean-up activities pass
`cleanup=True`; anything a best-effort `except ActivityError` wraps cannot swallow a cancel, because the cancel
is raised as `asyncio.CancelledError`. A queued cancel is never rolled over (`_roll_due`).

**Health.** `GET /health` says whether Temporal answers and whether a worker polls the task queue of each service
in `mia.yaml` (a queue carries its service's name). The page asks every minute and keeps a line at its top for as
long as one is away, with the `mia restart` that brings it back. Temporal remembers a poller for about five minutes,
so a worker that stops is reported that long after; one that never started is reported at once.
`GET /run/<kind>/<number>` is the Temporal status of a subject's latest run.

**Restarts.** `mia restart` restarts the services and leaves Temporal running unless it is named. `mia down` stops
the service that runs buffer-api last; `mia up` starts it first, and its worker only once buffer-api takes
connections (`api_started`), so no worker runs against a registry that does not answer. A worker is stopped, not
killed: `mia down` sends its process SIGTERM and waits for it (`drain`). The worker's task queues stop together
(`mia_core.temporal.until_stopped`), a running activity gets `DRAIN` (10 s) to finish, and one still running then
is cancelled and handed back to Temporal, which gives it to the next worker at once. A worker that dies any other
way leaves each running activity to its timeout: a job wait three minutes (its heartbeat), a job submit two
(`heartbeats`, `BEAT_TIMEOUT`), any other its `seconds`. The jobs on the cluster run on through all of it: a wait
finds its job again by id, and a submit is at most once per key. An activity that a workflow gives a heartbeat
timeout (`beats=True` in `_act`) carries `@heartbeats`; `tests/test_core_temporal.py` holds the two together.

**Planning from outside.** `POST /plan` plans a spec against the synced catalog and the registry; datasets that
are not `prepared` are out of the pool with the rule `not prepared`. The body is `{"spec": "<yaml text>"}`; read
the spec from a file:

```
python -c 'import json,sys; print(json.dumps({"spec": open(sys.argv[1]).read()}))' spec.yaml |
  curl -s -XPOST http://host.example.org:8765/plan --data-binary @-
```

**Restart order.** buffer-api first, then the workers: `BufferConfig` is strict, so a worker that sends a config
key the running service does not know gets 422 on `PUT /buffers/<id>`.

## A dataset round

[`mia-data-workflow.md`](mia-data-workflow.md) walks through a dataset's round: match, crops, review,
saving, and the snippet PR loop.

## A buffer round

The deployment reads its `mia-buffers` block of `mia.yaml` (`mia.yaml.example`; `buffers_repo` is the repo of the
mirrored issues, `storage_root` is mia-data's, `raw_root` defaults to mia-data's `<work_root>/_cache` so a file
either pipeline's reader took whole is cached once for both). `mia up mia-buffers` starts the broker (on the generated csub policy, below), buffer-api (`mia-buffers
serve` on the host, bound to the host and port of `service.url`, log `mia logs mia-buffers api`) and the sandboxed
worker, which may reach that host through the sandbox proxy. `service.url` must name the host (not `localhost`: the
sandbox bypasses its proxy for loopback names, and inside it they point at the sandbox's own empty loopback). Where a
proxy serves the page under another address (https on 443), `service.public_url` names it: every link to the page
(timeline entries, the mirrored issues, a job's record) and the URL a consumer is shown start with it, while buffer-api
listens on `service.url` and the workers call it there. By hand:
`mia-buffers init-labels`, `mia-buffers serve`, `mia-buffers worker`, `mia-buffers schedule apply`.

**Hosts.** Every broker `mia up` starts runs `csub-broker --policy <csub.policy_dir>/broker.toml`. With
`csub.broker: relay` (a host that cannot `bsub`; see [`deployment.md`](deployment.md)) the broker window runs
`csub relay` on the same socket and the broker is this checkout's `csub-broker` on `csub.ssh_host`, reading the same
generated policy through the shared home directory; the sockets live under `csub.run_dir`, host-local disk. The broker
checks every job against that one file, so it cannot keep a host to one dataset: the file holds every host that is
approved for any dataset, and the worker decides which of them a job gets.

**An approval** is a row of buffer-api's ledger (table `host_approvals`, one row per host and dataset): the host (an
exact name or a pattern `*.<domain>`), the record it is for (empty for all datasets), its state (`approved` or
`withdrawn`), when it last changed and who changed it (`page`, `auto`, or the actor of a start), the dataset, request or
buffer it was made on (`kind`, `number`) and the round that was refused the host, where there is one. Only buffer-api
writes the table. A host is approved for a dataset (`HostCheck.approved_as`) when the base policy or the package hosts
(`network.package_hosts`) allow it, which needs no row (`base`); when a row for all datasets names it, a pattern it is
under, or a pattern whose bare domain it is (`system`); or when a row of the dataset does (`dataset`). The policy holds
an approved pattern's domain beside it, and a job given the pattern names the domain to csub, so a pattern's row
approves its domain for the same datasets. `raw.githubusercontent.com` is approved by a row of the dataset alone.
Nothing approves a GitHub host other than `raw.githubusercontent.com`, an IP address, or the deployment's own host, a
domain above it or a pattern over it (`HostCheck.never_approved`: the hosts of `service.url`,
`service.public_url`, Temporal's addresses and the machine's full name). csub lets a job that is given a name reach
every name under it, so approving a domain above buffer-api's host would open its action routes, which take no token.

**The policy file** is generated by `mia_core.hosts.generate_policy` from the operator's `csub.base_policy`, every host
the table holds as `approved` (for a dataset or for all) and the package hosts; a pattern adds itself and its domain,
which is what a job names to csub. buffer-api generates it when it starts and after every change to the table, and a
change whose policy cannot be written keeps no row and is answered with 503. `mia up` generates it before buffer-api
starts, reading the ledger file without writing it (`ledger_hosts`; a ledger that buffer-api has not upgraded yet is
described in [`deployment.md`](deployment.md), Host approvals). Each generation reads the approvals again after it
writes and writes again if they changed, so two generations at once leave the newest list. A broker loads its policy
file on every request, so an approved host needs no restart: the next job sees it. Every generation checks that
`policy_dir` is under home, apart from every read-write sandbox mount, and that its `broker.toml` is not the base policy
file; `mia up` also refuses a ledger directory (`<local_root>/service`) that a worker sandbox binds read-write, since
the ledger decides what the policy holds.

**What a dataset needs** is the hosts its catalog record's URLs name and the hosts its jobs were refused, without the
hosts that are never approved, and with a pattern in place of the names under it (`HostCheck.for_records`). A host
nobody could name before the run, a redirect target mostly, is learned from the refusal. A dataset job that the harness
refuses a host (`host_not_allowed` in `smoke.json` or the crop job's `report.json`, or `hosts` in a match or debug
agent's `outcome.json`) has it noted for its dataset (`PUT /datasets/<record>/hosts`, worker token, with the round; the
`kv` row `refused_hosts`), and the answer says which of the reported hosts are new to the dataset and which are approved
for it now. `GET /datasets/<record>/hosts?ask=a.org,b.org` (read) answers `hosts` (the refused hosts), `approved` (the
hosts of the dataset's own approved rows), `usable` (which of the refused hosts and of those asked about are approved
for the dataset, a name under an approved pattern given as the pattern) and `needs`: one entry per host the dataset
needs other than the package hosts, which every dataset reaches, with `why` (`record`, `refused` or both), `state`
(`base`, `system`, `dataset` or `waiting`) and `approval`, the row that makes it so. `usable` and `needs` are null when
the base policy cannot be read. A dataset's subject view carries `hosts` (refused and not approved for it) and
`hosts_approved` (refused and approved for it, never a host that is never approved), which requests and the repair
agent read.

**Which hosts a job gets.** Before it submits a dataset's job, the worker asks buffer-api which of the job's hosts, and
`raw.githubusercontent.com`, are usable for the job's dataset (`Registry.dataset_hosts`, asking about the hosts of the
record or binding the job uses rather than buffer-api's copy of the catalog). A host of the job's own that is not usable
stops the round with `HostsNotAllowed` (`check_usable`), after the host is noted as refused so the dataset's page lists
it; every usable host joins the job (`with_hosts`, `usable_hosts`). A buffer round asks the same when it reads the
dataset's binding (`read_binding`), and a binding with a host that is not usable is staged offline from files a person
dropped. When buffer-api cannot say, the activity fails and is retried: the worker never falls back on the policy file,
which holds every dataset's hosts, and never takes "could not ask" for "not approved". A fresh `csub probe` remains the
last check (`check_hosts_allowed`). csub's sandbox lets a job that is given a name reach every name under it, so a
dataset with `example.org` approved also reaches `data.example.org`, whichever dataset that name is approved for. A job
that works on no dataset (a judge, the repair agent's diagnosis) keeps the hosts its configuration names.

**Approving and withdrawing.** `POST /hosts/actions` (an action route) approves or withdraws hosts for the named
datasets (`records`) or for all (`all: true`) and starts nothing:

```
{"action": "approve",  "hosts": ["storage.example.org"], "records": ["rec-a"]}
{"action": "withdraw", "hosts": ["zenodo.example.org"], "all": true}
```

An approve writes a row for each host and dataset (or for all) that has no approved one yet and regenerates the policy.
It is refused with 422 for a name that is neither an exact host nor a pattern, a host that is never approved,
`raw.githubusercontent.com` for all datasets, and, with `records`, a host that one of them does not need. With `all` any
other host or pattern is accepted, whether or not a dataset needs it, and the datasets' own rows stay, so withdrawing
the approval for all later leaves them as they were. Approving what is approved changes nothing. Each named dataset that
has a subject gets a timeline entry `**Hosts approved:** … for this dataset`; an approval for all writes one, ending
`for all datasets`, to each dataset that waited for the host. A withdraw sets the approved rows to `withdrawn`, keeping
when and by whom, regenerates the policy and writes `**Hosts withdrawn:**` to each named dataset; a withdrawal for all
writes no entry, since one host can be needed by dozens of datasets. A host that the base policy or the package hosts
allow has no row and cannot be withdrawn. A withdrawal reaches the jobs whose hosts are chosen after it: a stage job of
a buffer round that read its binding before, and a reader's job whose issue was written before, keep the hosts they were
given while another approval keeps the host in the policy.

Before a run starts, the page posts to `/hosts/missing` (read) and lists, for each dataset of the run, the hosts it
needs that are not approved for it and that automatic approval would not approve: the hosts of a dataset round's or a
request's records and the hosts their jobs were refused, or for a buffer at `plan-review` the hosts its saved bindings
name that its catalog records also name (over its round's `plan.json` pool); `raw.githubusercontent.com` comes marked
`per_dataset`. Checked hosts travel as `approve_hosts`, with `approve_for` (`datasets`, the default: each dataset of the
run that needs the host; or `all`), on the actions that start jobs: a dataset's `go`, `resume` and the `reject` of its
saved crops, filing a request (`POST /prep`) and a request's `go` and `resume`, and a buffer's `approve` at
`plan-review`. `raw.githubusercontent.com` is approved for its datasets whatever the choice. Any other action carrying a
non-empty `approve_hosts` (a buffer's `go` too) is refused with 422.

**Automatic approval.** With `network.auto_approve: true` (off by default; `/meta` says which), buffer-api approves
hosts for a dataset by itself, recorded as by `auto` (`_auto_approve`), at two moments: when one of the actions above
that start jobs is accepted, for each dataset of the run, whoever sent it (the page, a request or the repair agent); and
when a worker reports a host that a job of the dataset was refused, in the same call, so the answer's `usable` already
holds it. It approves the exact names the dataset waits for (`HostCheck.auto_hosts`) and leaves to a person a pattern
and the names under a pattern the dataset needs, `raw.githubusercontent.com`, a host that a withdrawn row of the
dataset or of all datasets names, and a domain above a withdrawn host, which would open it again. Of the hosts the
dataset's jobs were refused that its record does not name, it approves at most five (`AUTO_LIMIT`, counting the
dataset's rows of such hosts that are approved by `auto` or withdrawn, whoever approved the withdrawn one, so a person's
withdrawal frees no place); the record's own hosts do not count, because the catalog is reviewed input. A start
approves for all its datasets with one write and one policy generation. Each approval writes a timeline entry
`**Hosts approved:** … for this dataset, automatically` in the round. When the policy cannot be written nothing is
approved, and the hosts wait for a person. A job can write only to its workspace and its own dataset's directories (the
tests named `test_a_job_writes_only_to_its_workspace_and_its_datasets_directories` keep it so), so a host approved this
way can be sent that dataset's files and nothing else; an agent job that writes a reader also reads the directories of
`agent.extra_mounts`, which the operator keeps free of anything that should not leave the installation.

**After a refusal.** A match that is refused hosts which are usable for its dataset by the time its outcome is read, one
of them new to the dataset, runs again in its round, at most twice (`MATCH_AGAIN` in `mia_data/workflows.py`). Any other
stop over hosts ends the round `blocked`, and its stage write puts the hosts it stopped on into the dataset's data as
`host_stop` (the hosts a blocked match or debugger listed, a refused host a test or crop job reported, the hosts of
`HostsNotAllowed` and `NoReachableFiles`; an empty list for any other stop). The repair agent resumes such a dataset on
its next pass once each of those hosts is approved for it (the rule `host approved since`), without its usual waits, and
once per round and set of hosts; while one of them waits, the rule `host not approved` names them and the dataset's
Hosts card. A stop whose data has no `host_stop` is read by its text (`HOSTS_RE` in `mia_buffers/repair.py`). A request
sends no `go` to a stopped dataset that waits for a host.

A host that names a server per download (`uc<random>.dl.example.org`, another name for each link) is approved as a
family. The match agent, refused a host a redirect led to, runs the command once more, and when the second name differs
from the first in its first label alone it lists the pattern `*.dl.example.org` in its `blocked` answer's `hosts`: the
round that met the host asks for the family. A refusal no agent saw (a reader's test job, a stage job) is the next
round's debugger's to read, which asks the same way. `PUT /datasets/<record>/hosts` keeps a pattern only when the
dataset's noted names hold one directly under its domain (`asked_for`) and the pattern could be approved
(`HostCheck.never_approved`). A kept pattern is one of the dataset's noted hosts: `/hosts/missing` and the Hosts card
list it in place of the names it covers, an approval writes a row for it, and the generated policy gets the pattern and
its domain. `usable` hands it to the dataset's jobs as it is: `MIA_HARNESS_ALLOWED_HOSTS` holds the pattern, which the
harness matches by suffix, and the csub request holds the domain (`csub_hosts` in `CsubJobs.submit`), under which the
sandbox proxy lets every host through. `missing_hosts` counts a pattern as allowed only when its domain is too.

No job reaches GitHub: a GitHub host among a record's or a binding's URLs is left out of the job's hosts
(`network_hosts`). The one exception is `raw.githubusercontent.com` (file contents, read only), approved for one dataset
at a time by a row of that dataset; the start dialog and the Hosts card offer it for the dataset alone. The worker gives
it to the jobs of a dataset it is approved for, and names it in that dataset's snippets issue, so the job that writes
its reader gets it too and no other issue's does. No job gets another GitHub host.

`mia exec <service> ...` goes through the service's broker when it is running. An autodev agent job names its
`agent.allow_hosts` plus the hosts its issue names, where the policy allows them (`autodev.agent.agent_hosts`); a job
that would need more than csub's 64 is not started and its round fails saying so. An issue names hosts with
`<!-- autodev: hosts a.org b.org -->` in its body (`hosts_marker`), and only when a bot of `github.trusted_bots` opened
it: a dataset round writes there the hosts that are usable for its dataset, those of its record's files first
(`_reach_line`), so a reader's job reaches its own dataset's files and no host approved for another dataset alone. An
open issue of an earlier round gets that line written again when a round comes back to it (`open_snippet_issue`, and
`ask_autodev` on a resume), so a host approved after the issue was opened reaches its next agent job. autodev grants no
GitHub host but `raw.githubusercontent.com`, and that one only to an issue that names it. When no host is usable for the
dataset, the reader's job could read no file of the record: the record's hosts are noted as refused, so the dataset's
Hosts card lists them, autodev is not asked, and the round ends `blocked` naming the hosts to approve
(`NoReachableFiles`).

The page shows all of this in two places. A dataset's page has a Hosts card, filled from `needs`: each host the dataset
needs, why, how it is approved and by which row, with buttons that approve it for this dataset or for all and withdraw
the dataset's own approval. The Hosts tab and a host's page are described under The page.

1. **The go.** A `go` action carries the spec text (the page's *Plan*). With `plan_first` the round waits at its
   plan; without it the round stages first and asks once, at `staged`.
2. **Planning.** The worker pins the round (`state_dir/rounds/<round>/`: `spec.yaml`, `pins.json`), archives the catalog
   at `catalog.ref` under `work_root/_catalog/<ref>/` and builds the plan from the catalog's records and the registry's
   prepared datasets, so the plan, the page and the worker agree on "prepared" (one row per record selection admitted,
   the rest as a count per rule under `excluded`; a record that fits but is not prepared is out with the rule `not
   prepared`). A record is fitted twice: its largest raw array must hold the coarsest footprint, and so must one of the
   arrays its binding reads, which may be smaller ones (a prepared dataset's row carries them as `raw_shapes`: what the
   crop job measured, saved as `shapes.json` beside `manifest.json` with the sha256 of the binding they were read with,
   `mia_data.publish.prepared_row`). A row without `raw_shapes` is fitted on the record alone. The row also says what a
   read of each of those arrays cost the crop job (`raw_access`: `chunk`, `plane`, `frame` or `file`, as the opened
   array reported it), and the rule of a dataset names the arrays to gather (`gather`, by their place in the binding):
   those a read of costs a plane and that hold several (`plan.gathered`), and under `gather_frames` those a read of
   costs a frame of a time series (`plan.gathered_frames`). A row without `raw_access` names none. Where the
   reader offers the coarser scales its source stores, the row holds those the crop job checked against each array and
   its labels (`raw_scales`: the factor per axis of each), for a buffer whose definition asks for the source's
   levels (`sampling.use_source_multiscales`): the rule of such a dataset then says `use_source_multiscales`. Under a
   `labelled` filter one of those arrays must also have a label (the row's `raw_labels`: how many labels the binding
   pairs with each array it reads), or the record is out with `filter labelled: …`: no draw of it could pass. What a
   dataset's row or its record already says is checked here, in `plan.fit`, and never left for the stage job to find;
   the designer's plan runs the same checks before a round exists. When the registry has never seen the round's catalog
   ref, the activity syncs it first. `plan.md` and `plan.json` land in the round directory and in the browsable
   `work_root/issue-<n>/<round>/`. Everything sourcing needs is checked here: a record mia-data could not place (no
   modality family, the rule behind `<dataset folder>`; a record without one organism is filed under `unknown`, one of
   modality `other` under the family `other`) or whose voxel size is unknown stays out of the pool with that reason, and
   each pool row's voxel size travels to its stage job (1 nm for the plane axis a 2D stack keeps). The plan is posted to
   the timeline (pool table, cut at 60k characters); an invalid plan, or no `tensorizers/<name>` in the harness
   checkout, ends in `stopped`. The plan's hash (sha256 of the `plan.json` text) goes to the buffer. The plan names, at
   its top, the buffer's axes, its size along those beyond y and x and its tensorizer, and everything after it reads
   them there (Crop sizes, below).
3. **The plan gate** (a `plan_first` round). The stage is `plan-review`. `approve` (the page's *Run*) starts
   sourcing; a new `go` with an edited spec plans again.
4. **Sourcing.** The buffer is created in buffer-api (id = round id, `i<number>-e<action id>`). Per dataset, in
   parallel (`sourcing.parallel` stage jobs at a time, `sourcing.per_source` of them on one host, heaviest
   first): the binding is read from
   `<storage_root>/<dataset folder>/binding.yaml`, prepared only with the `manifest.json` mia-data saved for
   it (`mia_data.publish.prepared_row`, the registry's rule too); the quota is waited for and the pyramid staged,
   its job reading from the source what the planned crops touch (see "Sourcing on demand" and "The cache"); then
   every volume is registered. `read_stage` registers what the job left with the registry
   (`PUT assets/staged/<staged dir>` with the binding hash it was built from, `PUT assets/raw/<record>` from
   `files.json`), and registering a volume references both for the buffer (`refs`); `read_binding` asks the
   registry first, and a pyramid staged earlier under the same artifact id and still on disk is re-read and
   registered without a job. A dataset whose hosts are not allowed to jobs, or whose binding uses `manual://`
   URLs, waits instead: a timeline entry lists `incoming/<name>` ← url pairs, a person places the files under
   `raw_root/<record>/incoming/` and presses *Files are in place*, and the worker verifies them (regular,
   non-empty files), moves them into the cache under the harness's key and lists them in
   `raw_root/<record>/files.json`, which the harness reads instead of a HEAD request. A dataset with no prepared
   binding fails with "not prepared". Each dataset ends `servable`, `failed` or `dropped`, with an entry.
5. **Staged, then serving.** Sourcing runs until the finished datasets (servable, failed or dropped) carry
   `ready.finished_weight` (default 0.9) of the sampling weight in play. In play is every dataset that waits for
   nothing outside the round: one waiting on a drop, quota, a lock or its dataset is on neither side of the share,
   so a plan larger than the disk opens on what can run now. At 1 the gate opens when no dataset has a job left.
   With something servable the stage is `staged` and the board is posted: each
   dataset's outcome (a failure with its `stage.json` error), each weighting group against `ready.min_fraction`,
   volumes per split, bytes, who is waiting, and while jobs still run the datasets they are for and the shares of
   the weight in play that are servable, failed and unfinished. A dataset that lands at the gate gets a fresh
   board, and joins the serving version when it lands after the approve; a `go` is refused (busy) while a stage
   job runs, a `cancel` kills what runs. `approve` serves the buffer as it is: each group's servable fraction
   becomes its floor (`accepted` in the state, what a later degraded rebuild is judged against), the stage is
   `serving` and its entry holds the `BufferDataset` cell, with a short group named there. No job runs between
   the approve and `serving` but the stage jobs already running. buffer-api answers consumers `409 buffer not approved` until that stage write,
   which writes the version's `serving` event. A waiting dataset keeps its place and joins when it lands (a new board
   entry follows); the day limit (`sourcing.dataset_timeout_days`, default 14) drops waiters only until the
   approve. `plan.auto_approve` approves the board without a person when every group meets the fraction. A `go`
   at the gate starts a new round and retires the staged buffer; the keeper retires a staged buffer nobody
   approves for `retire_after_days`. Nothing servable once the day limit has dropped the waiters is
   `stopped`.

**The status board and events.** The workflow writes one row per dataset on every status change
(`PUT /buffers/<id>/datasets/<record>`, `GET /buffers/<id>/datasets`; the `DatasetStatus` values; a row that is
`servable`, `failed` or `dropped` has in `job` the address of the record of the dataset's last job; the row's `at`
is when the workflow scheduled the write, and the board keeps the row scheduled last, since the writes of one
dataset start in any order; a write that does not reach buffer-api is run again for ten minutes and keeps its
time; and buffer-api at its start tells each buffer whose workflow runs to write its whole board again,
`write_board`, which is one `mark_board` activity of the rows as the run holds them), and each stage
writes the version's event under its own word (`POST`/`GET /buffers/<id>/events`; kinds `planning`,
`plan-review`, `sourcing`, `staged`, `serving`, `stopped`, `retired`). Events need no buffer config: `planning`
and `plan-review` precede registration.
`GET /records?ref=` serves the catalog's records (default: the latest synced ref).

**The recipe pin.** `PUT /buffers/<id>` carries `recipe` (tensorizer, params, `harness_commit`, `env_digest`) and
`plan_hash`. `BufferDataset` compares the recipe's `harness_commit` with its checkout (`MIA_HARNESS_COMMIT`, else
`git rev-parse HEAD` in the tensorizers directory) and raises on a difference.
`BufferDataset(..., allow_recipe_mismatch=True)` warns instead and records the checkout's commit in each sample's
`meta["harness_commit"]`. A dataset given no `tensorizers` reads with those of the installed harness, a release
that is at no commit: it compares none, and refuses a buffer whose tensorizer that harness does not hold.

**The split policy.** Each pool row of the plan carries `split = {policy, fractions, seed}`. A volume is cut
once, along the axis that holds the most whole footprints of its record's crop (the box the coarsest level reads;
of equal ones the first of t, z, y, x), into one range per split: runs of whole footprints shared by the
fractions (largest remainder; a split left with none takes one from the largest), in an order shuffled by
`splits.seed` and the volume id, with what is left after the last whole footprint in the last range. A volume
with fewer footprints than splits along every axis goes whole to one split, picked by fraction, and `holdout` (a
record in `splits.holdout_ids`) puts the whole volume in test. Splits are taken in the order of their names, so
the order a definition writes its fractions in changes nothing. The stage job places every level of a crop
inside its split's range, so no two splits share a voxel of the source. `register._split_ranges` is the
harness's `plan.split_ranges`, byte for byte, and both repositories pin its output. Registration writes the cut
into the volume (`cut`: the axis and each split's range) and buffer-api refuses a candidate that reads, at any
level, outside the volume or its split's range (`sampler.misplaced`). A row without a `split` gets the spec's
fractions and seed with a logged warning. A non-empty `splits.stratify_by` is a plan error.

**Crop sizes.** A patch block names a crop's voxels along the axes of its dimensionality (`3D: {z: 32, y: 256,
x: 256}`), and the blocks of the dimensionalities a definition selects name one number per axis
(`spec.shape_errors`, asked where a definition is saved and where it is planned; the loader never asks, so a
round's copy always loads). A record's crop is its dimensionality's block, one voxel along an axis the block
leaves out; the buffer's axes are y and x, and z when a selected block is deeper than a plane, whatever records
fit. A pool may hold several dimensionalities. A record's rule carries its crop's `size` (`{"z": 32}`; no key
for a plane crop, so a plane rule keeps its digest), and its levels key names it (`p256-z32-l1-2-4`): a plane
record of a buffer that also holds deeper crops shares its pyramid with a buffer of planes. A level scales z as
it scales y and x where the crop is deeper than a plane, and never time; a record under the footprint along any
axis is out of the plan (`footprint z 128 exceeds 96`). Chunks are one plane of one frame, kept in shards: a shard
is one file of 64 planes by 4 × 4 chunks of one channel (of a series without z, 64 frames; of one with z, the
planes of one frame), so a crop of 256 planes lies in 4 to 20 files per level and channel and a plane crop
in 1, 2 or 4. A shard's index says which of its chunks were staged. A chunk holds the source in the parts of it
that crops cover and the fill value beside them, so only a planned sample's region is the source: the reader
takes it from the starts the sample's descriptor names.

**Time.** A time series is one array with a `t` axis, which a reader is asked for one frame at a time. A block
that names `t` (`3D+t: {t: 8, z: 32, y: 256, x: 256}`) gives crops of that many consecutive frames, the same
frames at every level; the rule's size carries it (`{"t": 8, "z": 32}`), the levels key names it
(`p256-t8-z32-l1`) and the buffer's axes have t first. A block with time that names no `t` gives crops of one
frame, from any frame: such a rule has no size along t, and the sample's `plane` names its frame. Along t the
plan asks the dataset's binding, never its record, which may say 450 frames while the binding reads one: the
footprint is the crop's frames, held against the bound arrays' extents (`raw_shapes`; one frame for an array
without t and for a row without shapes: `footprint t 8 exceeds 1`), a record with time is weighed on its bound
arrays, each once, as frames by footprints deep by footprints across, and the estimates multiply by the crop's
frames. A dataset that is not prepared is not asked for frames. A long series is cut along t, into runs of
frames per split. A dataset prepared as one time point serves that time point until a Restart binds it as a
series, which is a new binding and so a new artifact.

**The pin says what a round can be asked.** A round pins its harness, and with it a staging version, when it is
admitted. One pinned to a harness that stages plane crops only (`jobspec.plane_round`) is a plane round at every
step: no rule has a size, the axes are y, x, the tensorizer is `muvit-2d`, and registration deals each volume's
planes to the splits (`register._split_planes`) as that harness did. Any other round gets `sourcing.tensorizer`,
which must take the buffer's axes (`axes` among its manifest's `params`) when the buffer has a size. One pinned
to a harness that reads whole chunks around a crop (`jobspec.parts_round` says no) has no rule that gathers and
is estimated to read those chunks. The pin also names the axes the harness's readers may present
(`BufferPins.axes`, from the `AXES` file beside the harness's `api.py`; c, z, y and x for a harness without the
file): a round whose harness reads no time (`jobspec.time_round` says no) leaves a dataset whose row has a t out
of its plan (`the round's harness reads no time axis`), gives no rule a size along t, and `read_binding` refuses
such a row when the round stages, since the dataset may have been bound again after the plan.

**One ticker.** Lock and quota waits share one timer per round: it ticks every `poll_minutes`, doubling while no
dataset changes status, to at most 30 minutes, and runs only while someone waits. mia-data keeps its own backoff.

## Staging by dimensionality

One writer stages every record. A plane crop is a crop one voxel deep, and time is an axis as z is, except that no
level scales it. So the four dimensionalities of the catalog (`dims`) differ in three things only: the axes a crop has
a size along, the files a level's chunks fall into, and the axis a volume is cut along. The rules are under Crop
sizes, Time and The split policy above and under Staging in "The cache"; the staged layout is the harness's
(mia-snippets SPEC §7).

| | `2D` | `2D+t` | `3D` | `3D+t` |
|---|---|---|---|---|
| The bound array's axes, beside c | y, x | t, y, x | z, y, x | t, z, y, x |
| Its patch block, for a patch of 256 | `{y: 256, x: 256}` | the same, or with `t: 8` | the same, or with `z: 32` | the same, or with `z: 32`, `t: 8` or both |
| A crop of a block without `t` and `z` | a region of the image | a region of one frame, from any frame | a region of one plane, from any plane | a region of one plane of one frame, from any plane of any frame |
| A crop of a block with them | | 8 consecutive frames | 32 planes deep | 32 planes deep, 8 consecutive frames, or both |
| A level scales | y, x | y, x | y, x, and z under a block with `z` | y, x, and z under a block with `z` |
| A shard: one file, of one channel | 4 × 4 chunks | 64 frames by 4 × 4 chunks | 64 planes by 4 × 4 chunks | 64 planes of one frame by 4 × 4 chunks |
| The files of a crop, per level and channel | 1, 2 or 4 | 1, 2 or 4; 1 to 8 with `t: 8` | 1, 2 or 4; 1 to 8 at 32 planes, 4 to 20 at 256 | those of the 3D crop, for each of its frames |
| Its crops are gathered | never: a volume is one plane | into few frames, where a read costs a frame's file | into few planes, where a read costs a plane's file | into few planes of few frames, or into few frames where a read costs a time point's file |

What holds for all four:

- **A chunk is one plane of patch × patch voxels, of one channel and one frame.** The staged arrays keep the axes
  the bound array has, of t, c, z, y, x in that order. Only the chunks a planned crop touches are written, each
  holding the source in the parts crops cover, and a shard none of whose chunks was planned has no file.
- **Crops are placed at random, each by itself**, and may overlap. Gathering chooses the planes or frames they fall
  in, never where they lie inside one, and only for an array whose prepared row says a read of it costs the plane
  or the frame (`raw_access`).
- **A volume is cut once, along the axis that holds the most whole footprints** (of equal ones the first of t, z, y,
  x): a long series into runs of frames, a deep stack into runs of planes, a single image or a thin volume into bands
  of rows or columns.
- **Along t the plan asks the binding.** A dataset bound to one time point serves crops of that time point, and is
  out of the plan under a block that names `t`, until a Restart binds the series whole.

A sample has the buffer's axes, which follow the blocks its definition selects and not the records that fit; a
record whose crop is shallower is one voxel along the axis it lacks. `L` levels, `C` channels, `T` frames, `D`
planes, `P` the patch:

| The selected blocks name | The buffer's axes | `img` | `label/<name>` | `bbox`, `pixel_size` |
|---|---|---|---|---|
| neither `t` nor `z` | y, x | `(L, C, P, P)` | `(L, P, P)` | `(L, 2, 2)`, `(L, 2)` |
| `z` | z, y, x | `(L, C, D, P, P)` | `(L, D, P, P)` | `(L, 2, 3)`, `(L, 3)` |
| `t` | t, y, x | `(L, C, T, P, P)` | `(L, T, P, P)` | `(L, 2, 3)`, `(L, 3)` |
| `t` and `z` | t, z, y, x | `(L, C, T, D, P, P)` | `(L, T, D, P, P)` | `(L, 2, 4)`, `(L, 4)` |

`bbox` and `pixel_size` are in nanometres along the axes of space and in frames along t. Samples of two
dimensionalities of one buffer differ in size and do not stack, so a trainer opens one `BufferDataset` for each
(`dims=["3D"]`).

## What keeps a round fast

Each of these is described where it lives; this is the list of them. The numbers are from the live checks on the
development installation that the specs record.

**Reading the source**

- **Nothing is transferred ahead of a read.** A reader reads by range, in 1 MiB blocks kept in the job's workspace,
  and takes a file whole only where ranges will not do; only such a file lands in the raw cache, which mia-data's
  crop jobs and the stage jobs share ("Sourcing on demand").
- **A stage reads its crops' own voxels**: the box of each crop at each level and no more, where a crop placed at
  random lies across four chunks on every plane. A record of 256-plane crops is 516 MB on disk where whole chunks
  are 853 MB, and its job transfers 1.59 GB where they cost 1.81 GB
  ([crop placement](specs/2026-12-15-crop-placement.md), §8). Voxels that two crops share are transferred once: the
  second read is served from the job's blocks, which the byte cap does not count.
- **Crops are gathered where a read costs a file.** Of an array stored a file per plane or per frame, the crops of a
  split come from as few planes or frames as hold them: the 64, 8 and 8 crops of a stack of 721 plane files lie on
  2, 1 and 1 planes where crops placed one by one lie on 76, and the job fetches 16 MB (the same spec, §8). The
  planes come in one order per volume, so a larger count draws from the planes of a smaller one, and what one round
  left in the raw cache serves the next. A dataset whose prepared row holds no `raw_access` is not gathered until it
  is prepared again.
- **A coarse level can be the source's own**, where the definition asks (`sampling.use_source_multiscales`) and the
  source stores a scale of exactly the level's factors. The harness otherwise reads, for a level of factor 4, 16
  source voxels for each voxel it writes, and 64 for a crop deeper than a plane. The harness checks each scale
  against the array on the first crops it keeps and drops one that is not where it says
  ([source pyramid levels](specs/2026-12-15-source-pyramid-levels.md)). Such a level holds the source's
  downsampling, which is why a buffer asks for it or does not.
- **Several reads go out at once.** A reader of a format that keeps a file per chunk, or several chunks in a file,
  asks for every chunk under a box in one call (`io.read_many`): the reads share the job's four connections, which
  are kept between requests, reads in one block are one request, and a block the job holds costs nothing.
- **The plan says what a stage will read** (`est. read` per dataset) and warns of one over `limits.job_bytes`
  before a job runs. A job that meets the cap all the same writes the crops it kept.

**Writing the pyramid**

- **Chunks are kept in shards**, up to 1,024 of them to a file. The record of 256-plane crops is 77 files where a
  file per chunk makes 26,519, and a record of 32-plane crops is staged from the same cached files in 59 s where
  a file per chunk takes 81 s ([sharded staging](specs/2026-12-15-sharded-staging.md), §8).
- **A shard is written by appending.** Each chunk goes to the end of its shard's file as it is ready and the index
  is written once, so nothing is read back or rewritten and no chunk is held in memory. A shard's file stays open
  while chunks go into it (64 files at most for an array): on a network filesystem every open and close is a
  round trip.

**Not doing it twice**

- **A pyramid on disk under the same artifact id is registered with no job** and nothing read from the source
  ("An artifact id is a recipe hash"). A harness commit that leaves the staging version alone restages nothing.
- **A file taken whole is cached once** for both pipelines, until the keeper evicts it.

**A round's jobs**

- **`sourcing.parallel` stage jobs run at a time**, `sourcing.per_source` of them against one host, the heaviest
  datasets first. A dataset that waits for a lock or for quota holds no slot.
- **The staged gate opens at `ready.finished_weight`** of the sampling weight in play, so a buffer is served without
  its slowest datasets, which join when they land.

**A trainer's reads**

- **No pixel crosses the service.** buffer-api answers a draw with descriptors, 64 to a request, and the training
  process reads the shards itself. A draw of 8 crops takes buffer-api about 6 ms, and page traffic does not delay it.
- **A deep crop is a few files, and the check that its chunks were staged is one read per shard** (the index, its
  last 16 KB), not a look at the file system per chunk. One process over the shared file system, samples per
  second, beside the same volumes laid out a file per chunk
  ([sharded staging](specs/2026-12-15-sharded-staging.md), §8.1):

  | crops | a file per chunk | shards |
  |---|---|---|
  | planes, three levels, three channels and a label | 28 to 30 | 29 to 32 |
  | 32 planes, two levels, a label | 3.0 to 4.0 | 11.7 |
  | 256 planes, one level, five labels | 0.33 to 0.42 | 1.2 |

**The page**

- **buffer-api is one process over one SQLite file.** Its listener queues 128 connections, a status list builds the
  views of the page it returns, an asset list reads its references in one query, a case's job records are looked up
  when the case is opened, a host is checked against the rows that can approve it, and the Overview loads once at a
  time ([page responsiveness](specs/2026-12-16-page-responsiveness.md), §5). Over a ledger of 1,900 subjects the
  Overview has its last answer half a second after a click, Datasets and Hosts after about one, and every other
  view sooner (§6 there); `/hosts` alone takes about a second, most of it summing a week of transfer rows.
- **A request over half a second leaves a line** in buffer-api's log ([`deployment.md`](deployment.md), When the page
  is slow).

## Sourcing on demand

A buffer holds a few hundred crops of each dataset, so a round transfers what those crops touch and nothing more.
No job of a round downloads a record, or one of its files, ahead of its reads: a round has no fetch step, and a
record's size upstream decides nothing (the plan row keeps it as `bytes`, for the page to show). A record of
terabytes whose planned crops touch a few hundred megabytes costs those megabytes.

**One record, from its plan row to its volumes** (`_source_cached`, `_source_slot_first` and `_stage_held` in
`mia_buffers/workflows.py`). A dataset holds nothing while it waits: no stage slot behind a lock or a full cache,
no lock behind a slot.

1. **Binding.** `read_binding` copies the prepared binding into the round and names the hosts its job gets: the
   hosts of the binding's urls and every other host approved for the dataset, as buffer-api answers (`usable`). A
   pyramid already saved under the same artifact id is registered as it is, with no job and nothing read from the
   source: it skips the quota wait, takes a stage slot of no source, and is registered under the record's lock (step 4),
   which the keeper takes before it evicts one. A pyramid the keeper evicted before the lock was taken is staged as any
   other. A record whose files no job may reach waits here for a person to place them (below).
2. **Quota wait.** While the raw cache is over `quota.raw_bytes` the dataset is `blocked`, with no stage slot and
   no lock held. The check is about what the cache holds now; the record is charged nothing.
3. **Stage slot.** One of `sourcing.parallel` in all, and one of `sourcing.per_source` on each host the binding's
   files are on (`BindingInfo.sources`, the hosts of its URLs), so one archive is asked by few jobs at a time
   while the datasets of other archives go on (`StageSlots` in `mia_buffers/workflows.py`). A job that stages
   dropped files reads the cache alone and counts against no source.
4. **Lock.** With the slot in hand the worker tries `locks/raw/<record>` once. A lock another owner holds gives
   the slot back: the dataset is `waiting-lock` until its next try. Once taken, the lock is held until the
   volumes are registered, and the binding is read again: a pyramid the other owner saved meanwhile is registered
   as it is. A dataset that had to wait for its slot or its lock is checked against the quota once more, and
   gives both back to wait when the cache filled meanwhile. The registration renews the lease before and after
   it writes the volumes (`register_dataset`): one that finds the lock gone or another owner's settles nothing,
   and the dataset is `waiting-lock` until it takes the lock and looks at the disk again.
5. **Stage job.** `harness stage`, then `harness check-stage`, with the binding's hosts and the record's raw cache
   read-write. The job opens the binding's arrays and reads the planned regions; each read goes where its reader
   sends it (the table below).
6. **Report.** `read_stage` saves the pyramid by rename, writes the raw row from the cache as the job left it, and
   the job's reservation is settled with the `bytes_fetched` of its `stage.json`.
7. **Register**, then release the lock and the slot.

**What a read transfers.** The dataset's reader snippet decides, file by file, through the harness's `IO`
(`harness/src/mia_harness/io.py` in mia-snippets); mia-data's crop jobs read the same way.

| the reader calls | what crosses the network | where it lands | after the job |
|---|---|---|---|
| `io.open(url)` | the 1 MiB blocks its reads touch, by range request | the job's workspace | not reused: a rebuild, and a later buffer of the record, read the source again |
| `io.fetch(url)` | the whole file, or a whole zip member (inflated and CRC-checked) | the record's raw cache, `raw_root/<record>/`, listed in `files.json` | a hit for every later job, until the keeper evicts it |

A reader opens by range first and takes a file whole only when the harness answers `NeedsFetch`: a server that
ignores Range or gives no length, a deflated zip member, a format with no random access. A file the raw cache
already holds whole is read from there and costs nothing.

**What bounds it.**

- **One job's transfer: `limits.job_bytes`** (`MIA_HARNESS_JOB_BYTES`), ranges and whole files together. A stage
  that meets it ends its draws there and writes the crops it kept; one that kept none fails its dataset with the
  harness's message, which names the cap and what was fetched. So a file its reader must take whole and that is
  larger than the cap cannot be staged; raising the limit is the remedy.
- **The raw cache: `quota.raw_bytes`**, which is where staging waits and the keeper evicts, not a ceiling. A stage
  job writes the raw cache only when a reader takes a file whole, so jobs that passed the check together, and
  mia-data's crop jobs, which ask nothing, can each take the cache past the quota by up to `limits.job_bytes`; the
  keeper brings it back under on its next pass, as far as rows are free.
- **The round's budget: `max_fetch_bytes`** of its root, which counts what stage jobs reported as `bytes_fetched`
  (a failed stage's report too). A job that left no report counts as 0.

**A record whose files a person dropped** (a `manual://` url, or a host that is not approved for the dataset) is staged
offline: no hosts, the raw cache read-only, no quota wait, since it adds nothing to the cache. Its files exist
nowhere else, so its drop is marked just used (`verify_drop`) and the keeper's hold rule spares it while the
record waits for its slot.

**A rebuild** of a pyramid that vanished ("While it serves", Degraded) goes the same way and reads the source again,
so it works only while the source still answers. For a record staged offline it first asks whether the raw cache
still holds the binding's files (`raw_ready`) and fails with `pyramid missing and raw cache gone` when not.

**Where to see what a stage transferred.** The `stage.json` beside the pyramid and the staged asset's row
(`GET /assets/staged?record=`) carry `bytes_fetched`; `mia-buffers raw <raw_root>/<record id>` lists the files a
reader took whole, and the Cache tab sums the raw cache. `harness fetch`, which downloads every url of a binding, is for a person
filling a record's cache by hand: no workflow runs it.

## The cache

**The raw lock.** No job writes a record's raw cache unless its worker holds `<local_root>/locks/raw/<record>`, a file
with `{owner, taken_at, heartbeat_at, ttl_s}` (TTL 900 s). Every `await_job` poll heartbeats it; a stale file is renamed
aside as `<key>.stale-<time>`. A wait whose heartbeat finds the lock gone (`mia_core.locks.LockLost`) kills its job
(`csub kill`) and fails the round; a stale lease is never evidence that its writer stopped. mia-data takes it around
trusted crop jobs (owner `mia-data <round> crop`); mia-buffers once the record's stage slot is its own, through the
stage and the registration (owner `mia-buffers <round> <record>`), so a dataset that waits for a slot or for quota holds
no lock; the keeper takes it (owner `keeper`) before evicting a record's assets and skips a held record. A round that
reuses a pyramid on disk registers it under the same lock, so the keeper evicts none between a round's look and its
reference: whichever takes the lock first decides, and a round that finds the pyramid gone stages it. Snapshot
extraction uses `snapshot/<sha>`. `GET /locks` lists the holders. A worker waiting for a lock (or for quota) polls after
`poll_minutes`, doubling each try up to 30 minutes. A buffer round that finds the lock held gives its stage slot back
until its next try. Hand-run harness commands bypass all of this: run them only on records no round is touching. `assets
sync` on a host other than the workers' sees none of their locks, so there it refuses to run without `--dry-run`.

**The quota wait.** Before its stage slot a dataset waits while the raw cache is over `quota.raw_bytes` (`check_quota`:
the registry's total, nothing charged for the record, nothing written on its row), holding neither a slot nor its
record's lock; once it has waited for a slot or a lock the quota is asked again with both in hand, and over means back
to waiting without them. A record whose files a person dropped has no quota wait. The quota is where staging waits and
the keeper evicts, not a ceiling: a stage job writes the raw cache only when a reader takes a file whole, at most
`limits.job_bytes` of it, and jobs that passed the check together, or mia-data's crop jobs, which ask nothing, can take
the cache past the quota by that much each. The binding is re-read under the lock: if the previous holder built the
artifact, it is reused ("staged by <holder> while this buffer waited"). `mia-buffers check` verifies the harness
checkout has `harness stage`.

**What a raw cache holds.** `mia_core.assets.cache_missing` says whether a cache holds a binding's urls, which
`raw_ready` asks before a dropped record is staged again: a plain file counts when `files.json` lists it and its
entry is on disk, as a HEAD lists a file before a byte of it is kept and a read by range keeps none; a
`<zip>::<member or glob>` url counts once `harness fetch` has every matching member in the cache and lists it
(source `members`); the zip's own entry proves nothing about members.

**Reading a raw cache by hand.** A cache entry is the upstream file's own bytes (a zip member inflated and
CRC-checked) under a hash of its URL and validators. `mia-buffers raw <raw_root>/<record id>` prints each entry
with the name it had upstream (`<zip name>/<member path>` for a member), and `--to <folder>` makes that folder with
a symlink per file, which any viewer opens by its own name. With `--copy` the folder holds copies instead: they
outlast an eviction and open over a share that does not follow links.

**Staging.** The stage job runs `harness stage`, then `harness check-stage`; what it reads, and from where, is "Sourcing
on demand". It writes one sparse OME-Zarr 0.6 pyramid per volume, holding only the chunks the planned samples touch,
with its derivation recorded in the Zarr's attributes; `check-stage` verifies it against the 0.6 schemas. The job's
reservation is settled once, after its report is read, with the report's `bytes_fetched` (a failed report's too) and
with 0 when there is no report. One byte cap reaches the job: `MIA_HARNESS_JOB_BYTES` (`limits.job_bytes`) on what it
transfers from the source. The stage job reads what writing a kept crop will read as soon as the crop is kept, so the job's byte cap is met on a draw: the volume's draws end there, the crops kept are written, and
the volume's `selection` says `ended: byte_cap`; a stage that kept nothing before the cap fails naming it. A stage reads
from the source the box of each crop at every level, (patch × factor)² raw pixels per plane, and no more; an array read
by whole planes is asked for the box that spans its crops on a plane. The harness reduces every coarse level from
that box itself, a block mean for an image and the nearest sample for a label, so that a level is made the same
way for every dataset. A definition with `sampling.use_source_multiscales: true` asks otherwise: under a rule with
`use_source_multiscales` a level is the scale the reader offers at exactly the level's factors (mia-snippets SPEC §2),
with the voxels as the source stores them, which reads a fraction of the box and holds the source's own
downsampling; a level no scale has is reduced from the array as before, and no scale is reduced further. The
harness checks each such scale against the array on the first crops it keeps and drops one that is not where it
says, or that a crop holds fewer than 16 voxels of along y or x. stage.json says per level which scale it is
(`read_from`), and the line that says a record is servable repeats it (`register.scales_read`). The round's plan
estimates the boxes per dataset (`est. read`, uncompressed, beside `est. bytes` for what is written, a crop's own
voxels at each level) and warns of a dataset estimated over `limits.job_bytes`. For a round pinned to a harness that
reads and writes whole chunks (`jobspec.parts_round`) both estimates count the up to 2 × 2 chunks a crop lies in per
plane. Under a definition that asks for the source's levels and a pinned harness that reads scales
(`jobspec.reads_scales`, kept in the pins), the rule of a dataset whose prepared row holds scales says
`use_source_multiscales`, and a level's box counts as the voxels of the scale it is taken from, by the harness's own
choice (`plan.read_share`); every other rule has no such key, keeps its digest, and its levels count as the array's.

**How many crops, and where.** The spec's `sampling.crops` is the buffer's distinct crops per split. A dataset's count
in a split is its weight's share of that, at least 1, rounded up to a power of two and at most
`sampling.max_crops_per_dataset` (`plan.crops_for`; the count is the plan rule's `samples`). The stage job shares the
record's count among its volumes in proportion to the room each holds in the split (the footprints of its range times
those across the other axes), and places every crop at random: a position whose coarsest footprint lies inside the
volume and, along the volume's cut axis, inside the split's range. Crops of a split may overlap, but a position drawn
twice is one crop, so a small volume gives fewer crops than its share, and its `selection` in `stage.json` says so; two
splits never share a voxel. Of an array the rule gathers (`gather`: a read of it costs the plane it lies in) the crops
of a split are taken from as few planes as hold them: the starts along z come in one order per volume, a split goes
through those in its range, each giving as many crops as footprints fit side by side in it, at random places along y and
x, and through them again while crops are owed. A volume that drew no crop, or is smaller than the footprint, is not
staged. The plan table shows each dataset's crops and its coverage (its crops over the crops it holds side by side:
above 1× they overlap). Val and test crops are the candidates the frozen lists are drawn from: a list is as long as
`sampling.crops` of its split, or holds every candidate when there are fewer.

**Filters.** A definition's `sampling.filters` names what a crop must hold: `{name: content}` (not blank, not one value:
the crop job's test) and `{name: labelled}` (a nonzero pixel, a single point being enough, in a label paired with its
raw; a raw without labels fails every draw, so the plan leaves out a dataset whose binding pairs no label with an array
that holds the footprint). A `min_fraction` on `labelled` is read and ignored with a warning. The list is kept in name
order and enters the plan rule only when it is not empty, so a definition without filters keeps its plan digests. Only
the stage job can test a crop: it tests each draw, the labels over its whole footprint (the coarsest level's box, so
annotation anywhere in the crop counts and its finest level may hold none) before the raw's full-resolution box, and
draws again until the split's count is kept, 2000 draws in a row were rejected (`plan.GIVE_UP` in the harness; a
repeated position is one) or the job's byte cap is reached. So with filters a dataset's planned crops are the most it
can stage, and the plan says `up to`. Rejected draws are read within `limits.job_bytes` like every other read of the
job. `stage.json` gives each volume's `selection` (per split: wanted, staged, draws, rejected by reason, and `ended`
where the draws ended early) and lists a raw that kept nothing under `unstaged`, with its planes; it is not written, and
its planes still count when registration shares the record's weight among its volumes. A record that kept nothing at all
fails its stage job, naming the filters. A volume without filters has a `selection` when it kept fewer crops than it was
owed or its crops were gathered (`units`: the planes a split drew from). Registration multiplies a volume's weight by
staged / wanted (`register.staged_share`), so a crop of a short volume is served about as often as any other, and the
timeline line that says a record is servable names what came up short and what ended the draws (`register.shortfall`).
Nothing is handed to another volume or record.

**An artifact id is a recipe hash** (`jobspec.artifact_id`): binding hash, levels key, voxel size, the harness's
staging version and plan digest. A pyramid on disk is reused only when all of them match. The staging version is
the content of `harness/src/mia_harness/STAGE_VERSION` at the commit a round pins (`BufferPins.stage_version`,
read from the commit's snapshot at admission): the harness changes it when its stage job would write other
arrays, levels or layout for the same inputs, and a test of the harness compares what it stages for a fixture
with a digest recorded for the version. So a harness commit that leaves the version alone restages nothing; the
round's jobs still run from the pinned commit, and the staged row and the volume's provenance keep the commit and
env digest of the job that wrote it. A round pinned to a harness that names no staging version identifies its
volumes by commit and env digest. Changing how the harness
derives samples changes plan digests, so every volume restages; a buffer that re-registers a volume under a new
artifact loses its frozen eval lists by design. A definition's filters are part of the plan rule, so setting,
changing or dropping one does the same. The plan digest holds the record's crop count, which follows its
weight: the rounding to a power of two keeps it still while the pool changes a little, and a record whose share
crosses a doubling restages.

**Save by rename.** A stage job writes `<staged root>/<levels key>/<record>/.building-<artifact>-<job key>`,
never the final directory. When `stage.json` says `ok`, the worker checks that its `artifact` block (written by
the harness: every input the artifact id hashes) names this job's artifact id, refuses a build with no block or a
foreign id, then renames the build to `<artifact>`. The saved directory is never written again. A rebuild
lands under the same id through the same rename; a retry that finds the final directory reuses it.

**Dataset statuses** during sourcing: `pending`, `waiting-dataset`, `waiting-lock`, `staging`,
`blocked` (quota), `waiting-drop`, `servable`, `failed`, `dropped`. `blocked` and `waiting-drop` are dropped at
`sourcing.dataset_timeout_days`, `waiting-lock` is not. A blocked dataset reads "raw cache over its quota by N
bytes": it waits on what the cache holds, never on the record's size upstream, and stays blocked while too little
of the cache is free to evict.

**Asset rows.** A staged row's `state` is one of `staging`, `ready`, `partial` (a failed build), `missing`,
`evicted`; a raw row's is `waiting-drop`, `ready` (at rest on disk, whatever jobs left in it), `missing` or
`evicted`. A raw row is written when a stage's or a crop job's report is read (`mia_core.assets.raw_asset`) and
by the scan, which also makes `ready` a raw row it finds at `partial` or `fetching`; while a job writes a raw cache the record's lock, not the row, keeps the
keeper off. Rows also carry `bytes`, `job`, `last_used` and `scanned_at`, and raw rows `files`; a revoked staged row carries `quarantined`, `quarantined_at` and `quarantined_by`.
`PUT /assets/<kind>/<key>` merges fields into the row. `GET /assets/<kind>?state=&record=` filters and adds a
`bytes` total. `POST /sync/assets` (worker token) scans the roots, skips a missing or empty root, lists
`.building-*` directories (staged builds and eviction asides in both roots) and sets staged `last_used` from the
draws; a row without `last_used` gets its first scan's time. `raw_ready` and a reusable staged find touch
`last_used`.

**The keeper.** `MiaCacheKeeper` runs on the schedule `<deployment>-keeper` every `keeper.minutes`
(`mia-buffers schedule`, which `mia up` runs). One pass:

1. datasets sync and assets sync (each with a 10-minute timeout);
2. stale builds: a `staging` row whose csub job is gone becomes `missing`;
3. `.building-*` directories older than `quota.hold_hours` are removed (a build whose artifact row says `staging`
   is spared, whatever its age), and so are empty raw directories (a job's mount point that never received a file;
   the scan does not register one, and drops the row of one it had);
4. eviction per root until usage is under `quota.<kind>_bytes - quota.headroom_bytes`, oldest `last_used` first,
   free assets only: no refs, `ready`, unused for `hold_hours`, not within its quarantine hold, and for raw no
   mia-data round in progress on the record and the record's lock not held. An evicted row keeps `state: evicted`,
   `bytes: 0`. A directory is renamed to `.building-evicted-*` before removal, so a half-removed artifact is
   never reused;
5. the lifecycle signals of serving and staged versions (see "While it serves");
6. a catalog sync of `main` when older than `keeper.catalog_sync_hours` (mark file
   `<state_dir>/keeper/catalog-synced-at`).

The activity heartbeats every minute from a background task, whatever step it is in. Its report goes to the
registry (`PUT /keeper`) and the Cache tab shows it.

`quota.*_bytes: 0` means unlimited (the default). When nothing is evictable and a root is still over quota, the
report says by how much. Only the buffers worker's keeper deletes under the roots; buffer-api never does. Keep
`quota.hold_hours` above the queue wait plus the stage walltime, for a build whose row write was lost.

```
mia exec mia-buffers assets sync --dry-run   # report what a pass would do
mia exec mia-buffers assets sync             # a pass by hand; refused on a host without <local_root>/locks
```

`--dry-run` still runs the two syncs (reads and idempotent writes) and the catalog sync with its mark, but deletes
nothing and writes no eviction, stale-build or over-quota state.

## While it serves

**Unused, then retired.** A version that no training run draws from stays `serving`: nothing asks a person about
it, and the Serve step says when a consumer last drew. The keeper reads `GET /buffers` for each serving version
of a round (one buffer's failure, such as buffer-api refusing its status, is an error entry; the others are still
watched). A version is unused since the later of its newest event and the last consumer seen; once that is longer
ago than `idle.hours` (spec, default 72) plus `retire_after_days` (spec, default 365) the keeper signals
`retire`, which is about that one version, whether it is the one the workflow holds or one a newer round left
serving. Retire calls `DELETE /buffers/<id>/refs`:
the buffer's refs are released (the keeper may evict the data once the quota asks) and its draws are gzipped to
`<state_dir>/archive/<buffer>.draws.jsonl.gz`, from a read-only connection outside the service's lock, then
deleted up to the last seq seen at the start (a draw recorded meanwhile stays for the next retire). The worker
then writes the `retired` event, after which `next`, `split` and `POST consumers` answer `410 buffer retired`.
Volumes and the config stay for the page. Both thresholds travel in the buffer config.
`mia exec mia-buffers retire <buffer>` does it by hand (refs, archive, then the `retired` event, so consumers get
410; the spec's stage stays as it is) and exits 1 when buffer-api refuses.

**A person's retire.** The `retire` action is accepted at every stage but `retired`, also from a shelved buffer, and
always ends at `retired`. The workflow keeps it in a queue of its own (`retire_events`), so no step of a round refuses
it, and acts on it where the buffer is: a round in progress or at a gate is ended as a `cancel` ends it (`_guard`,
`_cancel_round`), and so is the tail of a round whose late datasets still source behind a `serving` buffer
(`_round_open`); a buffer that serves abandons a rebuild, whose running job is not killed; one that rests has nothing
to end. Then `_retire_all` reads from the registry which versions of the buffer are still registered (`live_buffers`:
the buffers whose id names the subject and whose latest event is not `retired`), retires each, and writes `retired`
with who retired it and what was released, or that nothing was registered. It reads the registry and not its state, so
a run that began with the retire releases what earlier runs registered. A round whose job could not be killed ends
`stopped` saying so, and a retire sent there finishes it. A retire of a buffer that is `retired` is refused, and
one whose event the workflow handled before is dropped where it arrives. A run with no round writes the sentence as an
entry of its own. When `retired` is written, buffer-api ends the buffer's hold in the same transaction, with an entry
(`Ledger.append_entry`), whoever wrote the stage. The signal handler decides by `workflow.patched("retire-anywhere")`:
a run whose history already holds a person's retire as a lifecycle signal keeps handling them that way (acted on
while it serves, refused elsewhere) until it rolls over.

**Which versions stay.** A new go after a `stopped` or cancelled round retires that round's version
before planning (refs released, `retired` event, an entry); a go at a gate retires the staged version. A go from
`serving` leaves the version that serves as it is, so a training run that names it keeps drawing. The page's
menu lists a buffer's versions newest first, each with its state. `GET /buffers` lists each buffer with its
latest event, volume and `missing` counts, servable volumes per split, the newest consumer `last_seen` and
today's draws.

**Degraded.** `GET /buffers/<id>/status` stats each volume's pyramid directory (when the service has a staged
root) and lists the missing ones, which `draw`, `next` and `split` skip. The keeper signals `degraded(records,
reason, buffer)`. The workflow asks buffer-api which of those records are still missing (`missing_records`; a
re-send for one rebuilt, rebuilding or failed is ignored) and stages them again as a round does, reading the
source ("Sourcing on demand"), under the same artifact id, with a job key and build directory of their own; the
save sets the broken final directory aside as `.building-stale-*`. The rebuild runs alongside the serving loop: a
`go` or a retire abandons it. The spec goes `stopped` only if a weighting group falls below its floor; a
record whose files a person dropped fails when its raw cache no longer holds them.

**Whose signal.** The keeper's `retire`, `degraded` and `revoked` name the version they are about; the workflow
ignores one about another version, but for one a newer round left serving: a `go` from `serving` records the
version it leaves registered in `BufferState.superseded`, and the keeper's `retire` of it releases it (entry
"superseded buffer `<id>` retired: refs released"). A `revoke` that reaches the workflow while it holds no
serving version is refused at once: while datasets source with "N datasets still sourcing; ask for
`<action>` again once they settle", otherwise with "this buffer has no serving version".

**Runs from before the one list.** `MiaBuffer` still has the signals `idle` and `keep`, which the keeper and the
page no longer send: an `idle` is dropped where it is read and a `keep` is refused. Two patches hold what such a
run did (`workflow.patched` in `mia_buffers/workflows.py`). Under `serving-state` a run writes no `approved`
event before `serving` and no `idle` stage; a run whose history holds one of those replays it and keeps that
path until it rolls over, and what it writes under an old word buffer-api stores under the new one. Under
`keeper-retires-serving`, asked only where the keeper's retire reaches a version the run never saw idle, the run
retires it; a run from before takes that patch too the first time such a retire arrives, since the keeper says
nothing first. The fixtures `buffer_history_r.json` and `buffer_history_d.json` are runs of the path before and
are replayed, never recorded again; `buffer_history_serving.json` is a run under both patches.

**Rebuilds of a shared artifact.** Two buffers whose datasets share an artifact both see it degraded; the first
to take the raw lock rebuilds it. The second asks buffer-api again under the lock and registers the rebuilt
pyramid as it is. A failed build next to a saved artifact (not a rebuild of it) leaves that artifact's row
`ready`.

## Preparation requests

A buffer never asks mia-data for a dataset; a preparation request does. The page files one (`POST /prep`) for the
datasets checked on the Datasets list or the ones a new buffer's plan needs. Its spec is YAML, with `records` or
`select` (exactly one):

```yaml
schema_version: 1
kind: preparation
catalog: {repo: <owner/catalog>, ref: <40-hex commit>}
records: [<record id>, ...]     # an explicit list, or
select: {...}                   # the buffer spec's select block, run over the git catalog snapshot at catalog.ref
again: false                    # optional; true also gives a new round to datasets that are prepared or at review
timeout_days: 14                # optional, default 14
max_records: 25                 # optional; a request for more records must say so here (each is an agent run)
```

A `select` only selects: no fit, no weights; it reads the catalog's records at `ref`, not the registry.
`PrepSpec` in `mia_buffers/spec.py` is the model. An id that is not in the catalog at `ref`, a `select` that
admits nothing, more records than `max_records` (default 25), or more than 200 (`MAX_PREP_RECORDS`, a
`# ponytail:`: split a larger request) ends the request in `stopped` at once. Admission reads the spec its
action carries, once.

**Stages.** `requested`: the records are admitted and handed to mia-data. `done`: every record is `prepared`.
`stopped`: the request stopped, and its entry names the records that did not settle, each with its last
registry state. `cancelled`: a person cancelled it.

**What it does.** Per record, `prep_nudge` reads the registry first: a row that is `prepared` or shelved settles
the record. How the round runs its datasets is `PrepPins.again`: the text's `restart` (a stored request's
`again` reads the same) for the request's first round; after that the action decides, a `resume` resuming them
and a `go` restarting each. A round that resumes sends a dataset that never ran a `go`, and one that stopped or
whose crops wait for a review a `resume`, which keeps what its round has. A round that restarts sends every
dataset a `go`, a prepared one and one at review too. A dataset that is sent something has its row set to
`in-progress` at once, so the request follows the round instead of settling on what the last one left; one
resumed at review keeps its row, a round open there. A stopped
dataset whose jobs were refused a host that is not approved for it yet is sent nothing (its note names the hosts,
which its page's Hosts card offers to approve). Otherwise the dataset's subject says where it stands: one in a round
is left to it (`in-progress`), one at `done` whose folder has no binding with a matching manifest is
`done-unpublished`, and any other is sent its action through buffer-api with the worker token (`Registry.send_action`): actor
`prep:<number>`, the request's root (who is charged), and the key `<round id>/<record>`, so a retried activity
sends no second go. The outcome is `opened` for a dataset started for the first time and `nudged` otherwise, and
`unknown` for a go that failed (its error is the note). One entry lists each record with its outcome. A failed go
and a `done-unpublished` record settle as `needs human` at once (a person must act either way); the others are
followed. The workflow then polls `GET /datasets` on a backoff (`poll_minutes` doubling to 30 minutes) and reads
one word for each record (`_followed_state`): what its row says of the data (`prepared`, `shelved`, `revoked`,
`unprepared`), else its status. A record settles when it is `prepared` or `shelved`, when its status is `needs
human` (its crops wait for a person's verdict, or its round stopped and nobody is repairing it), or when its
round was ended by a person (its row says `stopped` and its status asks for nobody). A dataset that is `working`,
`in repair` or `needs catalog` is followed, and so is one whose set the crop judge is looking at. A row that says `in-progress`
before its round wrote a stage is followed too: the go has not been answered yet. The request ends `done` when
each record is prepared or shelved. Otherwise it ends `stopped`, but only once every record has settled or
`timeout_days` have passed: a record that needs a human is reported then, not when it turns so. Before it ends
either way the request looks at every record once more: one that needed a human and is prepared or shelved since
counts as that, and one that was prepared and is not any more (its saved set was rejected) is followed again.

Workflow id `mia-buffers/<buffers repo>/prep-<number>`, round id `p<number>-e<action id>`. A buffer round hands
nothing to mia-data: a dataset that was prepared when the plan was made and is not when it is sourced fails with
"not prepared".

**`evaluate.enabled`.** mia-data's config has `evaluate: {enabled: false}`. It is a switch only: no evaluate job
exists.

## The repair agent

`MiaRepair` runs on the schedule `<deployment>-repair` every `repair.minutes` (`mia-buffers schedule`; the
schedule is deleted while `repair.mode` is `off`). Before it creates that schedule the command deletes a
`<deployment>-cleaner` schedule and terminates every open run of `MiaCleaner`, a workflow type no worker
registers: its `sweep` activity would be carried out beside the repair agent's own. A `mia.yaml` that holds a
`cleaner:` block is refused. Its one activity, `sweep` (`mia_buffers/sweep.py`), is a pass
over the whole installation; the rules it applies are pure functions in `mia_buffers/repair.py`. Specs:
`docs/specs/2026-11-15-cleaner.md`, `docs/specs/2026-11-19-overview-and-needs-human.md` (the statuses) and
`docs/specs/2026-12-06-stage-failure-repair.md` (a failed stage).

**What a pass does.**

1. **The installation first.** `service_findings` reads `GET /health` (Temporal, a worker per task queue),
   `GET /workers` (what each worker said it started on: `mia_core.checkout.code_digest`, a digest of the
   packages as committed, against the checkout's now; a commit that touches only docs, tests or the page's
   files changes nothing; every worker reports when it starts, the mia-data and mia-buffers ones and each
   autodev deployment's, `mia_core.registry.report_worker`: a worker that does not is one the repair agent cannot
   see),
   `GET /schedules` and `autonomy.pause`. Each finding names the subject kinds behind it, and those are left
   alone for the pass: a worker that is down or runs old code is said once, never "fixed" by cancelling what waits
   on it. Findings that only show across subjects (`evidence_findings`: workflow tasks failing on more than one
   run of a kind, a service refusing several rounds, jobs pending in the cluster queue) are added after step 2.
   They are the report's `findings`: the page's banner and Overview's System section show them.
2. **Evidence.** For every subject that has been `working` for `quiet_minutes` or `stopped` for `stopped_minutes`
   and has no case of its present revision: its timeline and actions, its run (`GET /run/<kind>/<number>?detail=1`: run
   id, a workflow task that keeps failing, pending activities), the jobs of its round whose record has no end
   (`mia_core.jobrecord.open_records`, each asked of the cluster by id), the party it waits for (the snippets issue
   of a dataset in the develop path, a request's datasets), and for a dataset when its request's budget last told a
   job of the round to wait for a slot (`waiting` in the budget rows): such a round has no job and no activity, and
   its quiet time starts when its next ask was due. A stopped subject whose last case gave up is read once more
   when its worker runs a commit none of its cases was opened or looked at under (`_given_up`; a case keeps the worker's
   commit as `commit`, a second look as `looked`): a new case is opened only where the stop was the worker's own and the
   worker's code is newer than the stop (the rule `fixed since`), so a fault the agent could not repair is run again
   once its fix is deployed. A stop is the worker's own when the dataset rests at `failed` and its round says so: a
   round that an activity's error ended writes the error's class into the subject's data (`error`, `error_class` in
   `mia_data/workflows.py`) with the stage it rests at, and every other stage write empties it. An error name that a
   stop's text quotes says nothing. The same write says what outside a round the stop waits for (`waits_for`,
   `WAITS_FOR` in `mia_data/models.py`), when the round knows: `record` for a match that stopped `blocked` and named no
   host, and for a debugger that ended the round and said so in its `outcome.json`. A stop with `record` is the rule
   `record gap`: no diagnosis, and the dataset is run again once its record changes (`_record_changed`).
   **A record's fix.** The debugger may leave a fix of the record beside its outcome: `record.fixed.yaml`, an
   edit of `record.catalog.yaml` (the record's text as the catalog holds it, line for line), and a
   `record_fix` list in `outcome.json` with a reason and the evidence for each changed field. The round then
   runs `propose_fix`, which checks the fix (`mia_data/fix.py`, `check_fix`: one mapping, a reason for every
   changed field, the record's identity and its file's place untouched, no comment, anchor, alias or key
   given twice, no name of this installation's directories, hosts or round, the record unchanged in the
   catalog since the round read it) against the copy the round kept in its own directory, and files it:
   one branch `mia/fix/<record>` and so one open pull request per record, the commit the debugger's bytes.
   An installation with `github.catalog_fixes` off checks and says what it would have proposed. A stop
   of that round that waits for the record, the debugger's own or its match's, then names the pull request
   in the subject's data (`fix_pr`), and its `record
   gap` case waits for the catalog instead of a person: `await_fix` until the pull request is merged, then
   `await_download` until the copy a round reads holds the fix (a downloaded dataset is read at the commit it
   was downloaded at), then a `go`. Each of the two looks at the catalog once a pass and ends the case for a
   person when the catalog declined, a check failed, or `repair.fix_days` (14) passed in silence. A case
   whose next step is one of them holds no place among the cases in work, and its dataset reads `needs
   catalog`.
   A stop whose round names a host that still waits for an approval is `host not approved` first: no round passes
   without the host, whatever else it waits for. A dataset whose case gave up waiting for hosts (`host not approved`) is
   resumed once, in the pass that finds each host its round stopped on (the case's `hosts`, from the round's
   `host_stop`) approved for the dataset (the rule `host approved since`, `_hosts_approved`); a case from a stop with no
   `host_stop`, read by its text, is resumed once none of the hosts its jobs were refused waits and at least one is
   approved for it. What a later stop says never opens that case: a stop that names an approved host is read by the
   other rules. A stop that names a pull request with the record's fix (`fix_pr`) is `host not approved` while one of
   its hosts waits; one whose hosts are all approved when the repair agent looks at it is not resumed at once but is the
   `record gap` that waits for the catalog (`approved_stop`): a round resumed before the catalog took the fix would stop
   on the record again.
   A stop on a snippets issue where autodev stopped before a pull request is one of three. `autodev's run failed`:
   its agent job failed; autodev is asked once more (`snippets:go`), the case waits until autodev has taken it (the
   `needs-human` label gone, or a comment of autodev's since the ask: a round may begin and stop again within one
   pass) and resumes the dataset. `time limit`: its agent job was ended at its time limit, where the same job
   ends again. `no reader written`: its agent ended a round with no commit, so its summary is an answer (a reader
   merged after the round's pin fits, the files cannot be read) that asking again would only repeat (`answered`
   in `_snippets`, read as `autodev_said` reads it). The last two are diagnosed, and a diagnosis's `go` starts a
   round on today's readers.
3. **Sightings and cases.** `sighting` says whether the subject is quiet or stopped and which rule covers it;
   `plan_for` turns the rule into steps. A request is sighted only for what is wrong with its own run (none, a
   frozen one, an activity that keeps failing) and, at `stopped`, for datasets that are all prepared or shelved
   without its having noticed. Otherwise it waits for its datasets, each a subject with a status and cases of
   its own, and buffer-api tells it when one settles: no request is diagnosed for what a dataset lacks, and one
   that the agent ran again and that came to rest at `stopped` is `resolved`. A case (ledger table `cases`, routes
   `POST /cases`, `PUT /cases/<id>`,
   `GET /cases`) holds what was seen, the revision and run it was seen at, the steps done and the steps left.
   `GET /cases/<id>` gives one case with its `jobs`: the addresses of the job records of the round it saw, of
   autodev's jobs on the snippets issue it is about, and of the repair agent's own jobs for it
   (`repair/case-<id>/diagnose-<n>`), which the case links on Overview once it is opened. The records are found
   on disk, a directory listing per case, so the list (`GET /cases`) leaves them out.
   Leftovers get cases of their own kind: `run` (an open run of a workflow type in no worker, `WORKFLOW_TYPES`),
   `job` (alive after its round ended), `snippets` (an open issue or pull request of ours nobody follows).
   A job slot of a request that is still held `SLOT_ENDED_S` after its job's record ended gets no case: the
   pass closes the reservation (`_left_slots`) and says so in its report.
4. **Carrying cases on.** In `act` mode each open case does its remaining steps in order until one has to wait
   (it returns None and is tried at the next pass), one is refused (the case ends `gave-up` and says what it takes), or
   none is left (`waiting` for the outcome when a step started work, else `resolved`). `report` mode opens cases
   and does nothing; at most `max_parallel` cases are in work. A case whose next step waits for a clock or the
   catalog, or only says what a person has to do, holds none of those places (`PLACELESS` in
   `mia_buffers/sweep.py`), and takes one when the step after it is the agent's own to do. An open case about a
   quiet round is checked against the round's evidence once more when a place is free, and ends `resolved`
   where the round is at work. A case
   records a repair and nothing more: it ends
   `resolved`, `dropped` (somebody acted) or `gave-up`, and a `gave-up` case about a subject records the revision
   the subject stood at (`ended_revision`), which is how long buffer-api shows it as the subject's `repair`. A
   left-over thing the agent gave up on is resolved once it is gone. A case that gives up while the subject has
   not yet answered the agent's own last action (a cancel whose stage write is still to come) stays in work
   until it has, so that it ends at the revision the answer leaves. A round the agent ended (`cancel`, `stop`)
   with nothing run after it ends its case `gave-up`: nobody decided that, so the subject needs a human. A failed
   stage's case that ran nothing ends `dropped` or `resolved` instead: a refused step, one that kept failing and a
   `go` nothing took up drop it, with an entry that nothing was run.

**What keeps a remedy on the round it was decided about.** Before a step the subject is read again; a person's
action since the case opened drops the case, and so does a subject that moved before the case did anything. An
action goes to buffer-api as the actor `repair` with the revision just read (buffer-api refuses any action whose
`revision` is not the subject's), the key `repair/<case>/<step>` and, for a `stop`, the run id the sweep saw
(`run`). A subject is run again with a `resume`; a `go` stays for a buffer, and where the remedy needs more
than the round's pins hold (a changed record, a pull request the plan closed, a run with the diagnosing
agent's advice). Either, after a `cancel` that found no run or after a `stop`, waits for `kill_jobs`: every job
of the ended round is killed and seen dead first, since such a round kills none itself and its raw lock lapses
while a job may still write. A dataset's `resume` after a command to autodev waits until the snippets issue has
lost `snippets:needs-human` (`await_autodev`). A request gets no `go` from the repair agent, and a `resume` only when
that runs no dataset round (`_request_may_go`). At most `max_remedies` steps that start work per subject in seven days. The repair agent never
sends a `stop` to a buffer spec (it retires the spec's buffers), kills a left-over job only where no job of the
round can be wanted any more (never at a person's turn or at `serving`), acts on a snippets issue only when its
first line names the dataset and the bot wrote it, and judges a remedy's outcome only once the subject has moved
since the remedy's last action.

**The diagnosis.** A case no rule covers, or whose remedy did not help, gets one diagnosis
(`mia_buffers/diagnose.py`): a read-only agent job (the judge's command, no host, no mount but its workspace
`<work_root>/repair/case-<id>/diagnose-<n>/`) over the evidence the worker wrote. Its answer is read as
untrusted text and reduced by `reduce_outcome` to steps of the menu, with the issue and pull request of the
case's own evidence; anything else is dropped. Its cost is reserved against the root `repair-<date>` under
`max_usd_per_day`. A `go` it asks for with a note is sent as the actor `repair-advice`: mia-data hands the note
to the match agent and matches before it resumes an open snippet PR (`ADVISERS` in `mia_data/models.py`). A cause
in this installation's code is a `report_defect` step: an issue in `repair.defects_repo`, one per defect.

**A failed stage.** A row of a buffer's board whose stage job failed on a prepared dataset at rest is a sighting too
(`stage_sighting`, rule `stage failed`), when the buffer's newest version is `staged` or `serving`, the job exited
non-zero, the dataset is at `done`, not shelved and prepared under the binding the version holds, the row is under
`CASE_DAYS` old, and no weekly limit or active case or recent action of a person defers it. A case holds the failed
job's record address (`job`) and the artifact (`artifact`): a job a case holds is never sighted again, and a new failed
job of the same artifact is looked at unless an earlier case of it was left (`left`) with a cause other than `passing`
or `service`;
a case that ended before it had a diagnosis does not keep a new failed job of the artifact from being looked at. It is
always diagnosed (`STAGE_QUESTION`, `write_stage_evidence`, `reduce_stage_outcome`); the board is read again before the
diagnosis and before a `go`, which goes only for the cause `data`, with a note. The `leave` step ends a case that runs
nothing: `resolved` for the causes `passing` and `definition`, else `dropped`, so a dataset at `done` never reads
`needs human` for it; a `go` nothing took up in 2 h drops the case, and a `go` whose round started and stopped ends the
case `gave-up`. The round that `go` starts is the rework: its debugger finds the repair agent's entry in the
timeline, reproduces the failed read with the binding as it is before it briefs, and hands the match agent the
same probe to run on its binding (`prompts/advise.md`, `prompts/match.md`).

**A new rule** is a pattern or a condition in `stop_rule` or `_quiet`, its steps in `plan_for`, and a test in
`tests/test_buffers_repair.py` named after the incident it comes from; a new step is a branch of `Sweep._do`
that returns what it did, None while it has to wait, or raises `Refused`.

## Serving a buffer by hand

The `MiaBuffer` workflow runs these steps for a round; each can also be run by hand.

1. **Plan.** `mia-buffers plan docs/specs/buffer-2d-gray.example.yaml --catalog-dir <catalog checkout> --json
   plan.json` writes the data pool with a weight, a voxel size (documented or assumed) and a channel recipe per
   record.
2. **Stage** each dataset you want to serve with the mia-snippets harness (see that repo's `SPEC.md` §7):
   `harness stage binding.yaml --snippets <snippets dir> --record record.yaml --plan plan-rule.json
   --voxel-size voxel_size.json --out <staged root>/<record id>/`. The output holds `stage.json` and one sparse
   OME-Zarr 0.6 image `v<i>.zarr` per raw volume, with only the chunks of the planned samples written. The worker
   path (`prepare_stage`) writes `plan-rule.json` and `voxel_size.json` next to the job; for a manual stage write
   them by hand:

   ```
   plan-rule.json    {"artifact_id": "<artifact id>", "levels_key": "<levels key>", "harness_commit": "<sha>",
                      "env_digest": "<digest>", "rule": {<the plan row's plan_rule>}}
   voxel_size.json   {"x": {"nm": 8.0, "source": "record"}, "y": {...}, "z": {"nm": 8.0, "source": "assumed",
                      "basis": "<why>"}}      # source: record | assumed | synthetic | file; basis is optional
   ```

   `file` is the harness's own (it reads the size from the image file); the worker never writes it.
3. **Serve.** `mia-buffers serve` runs buffer-api from the configuration: host and port from `service.url`, the
   ledger at `<local_root>/service/buffers.sqlite`, backups under `<state_dir>/backups/` every `keeper.minutes`,
   and every worker write needs the token from `service.token_file`. It holds no GitHub credential and never
   reads pixels.
4. **Register.** `mia-buffers register plan.json <spec> --staged-root <staged root> --url http://host:8765
   --buffer <id> --config mia.yaml [--plan-hash <hash>]` creates the buffer and
   registers every pooled, staged volume. Each volume is cut by its plan row's `split` policy and rule (The
   split policy, above). The buffer pins its recipe (tensorizer, params, the harness commit and env digest read from the
   configuration's harness pin) and the plan's hash (default: sha256 of the plan file's text). Unstaged records
   are listed as skipped, volumes the coarsest crop does not fit as refused. It then writes the `serving`
   event, without which buffer-api refuses consumers.
5. **Consume.** In an environment of the trainer's own, with torch and muvit for training, where buffer-api
   and the staged root are reachable: `pip install mia-buffers` brings the client and the harness with its
   tensorizers (The packages on PyPI, below).

   ```python
   from mia_buffers.client import BufferDataset

   URL = "http://host:8765"
   train_ds = BufferDataset(URL, "<id>", "train", n_samples=4000)
   val_ds = BufferDataset(URL, "<id>", "val")
   ```

   To read with a harness checkout (a tensorizer in work, a harness ahead of its release), run in the
   mia-snippets `harness/` pixi env with this repository on `PYTHONPATH` and name the checkout:
   `BufferDataset(..., tensorizers="<mia-snippets checkout>")`, or export `MIA_BUFFERS_TENSORIZERS`.

   `MuViTMAE2d(in_channels=train_ds.n_channels, levels=train_ds.levels, ...)` takes it as it is; the `DataLoader`
   takes `collate_fn=BufferDataset.collate`, because a buffer mixes datasets whose label layers differ and
   torch's default collate needs identical samples (the batch keeps the keys every sample has, `meta` as a list).
   Train is a stream of crops (`idx` only has to be under `len`, which is `n_samples`); val and test replay a frozen list that is
   identical every epoch. Each DataLoader worker registers its own consumer. `GET /buffers/<id>/status` shows
   servable volumes per split, draws per volume and consumers.

   Every sample of a buffer has the buffer's axes (`train_ds.ndim` of them): in a buffer whose axes are z, y, x
   a 3D crop is `img (L, C, 32, P, P)` and a plane `img (L, C, 1, P, P)`, with `bbox` 0 to 0 and `pixel_size` 0
   along z. The two do not stack, so a consumer names the dimensionalities it draws and a trainer that wants
   both opens one dataset for each: `BufferDataset(URL, "<id>", "train", n_samples=4000, dims=["3D"])`. Train
   then draws by weight among the volumes of those records, and a frozen list is read in its order with the
   others left out (`?dims=2D,3D` on `next` and `split/<name>`). `collate` says so when it is handed two sizes.

**The packages on PyPI.** Two packages make a buffer readable without a checkout of either repository.
`mia-harness` is the harness (mia-snippets `harness/`) with the repository's `tensorizers/` and `WITHDRAWN.yaml`
copied in beside its modules where the release is built; it depends on what reading a staged pyramid needs, and
its extra `stage` on what the `harness` command and the snippets need. `mia-buffers` is `client/pyproject.toml`
here: a wheel of `mia_buffers/__init__.py` and `mia_buffers/client.py` alone, which depends on `mia-harness` and
httpx. So those two modules import nothing else of this repository (`test_the_package_on_pypi_stands_alone`),
and the package is never installed into an environment that runs this repository: its `mia_buffers` would hide
the checkout's. In each repository `pixi run pypi-build` builds the package and `pixi run pypi-upload` uploads it
with twine, under the version its `pyproject.toml` names (here `client/pyproject.toml`, in mia-snippets
`harness/pyproject.toml`): the release's tag without the `v`. `client/README.md` is the page a trainer reads on PyPI.

**Samples.** A volume's `samples` (from `stage.json`) register as candidates. Train draws a candidate by weight;
val and test lists are drawn from the candidates without replacement, so a list can run out: the response says
`exhausted` and `size` is capped by the candidates available.

**Normalisation statistics.** `harness stage` records, per raw volume and channel, a sorted sample of up to 4,096
level-0 values from 8 written level-0 chunks per channel (`stage.json` → `volumes[].intensity_sample`). At
registration, for `sampling.normalize.scope: volume`, each volume body carries `normalize: {lo: [per channel],
hi: [per channel]}` at the spec's percentile range from its own sample; for `scope: dataset` the samples of the
record's volumes are pooled first; for `scope: patch` (the default) the field is `null`. Descriptors carry the
volume's `normalize`, `BufferDataset` passes it to the tensorizer as `stats` (with `scope` from the buffer
config), and the tensorizer then scales by those bounds instead of the patch's own percentiles
(`meta.normalize_scope` says which). A staged directory without a sample has its volumes refused at registration
under a non-`patch` scope, with a reason that says to re-stage.

**A peek.** `GET /buffers/<id>/peek?split=train|val|test` (a read route) answers one crop for a person to look
at: the descriptor a consumer would have been handed (without `seq`), the tensorizer's `img` and each label
layer as one PNG per level (base64), each level's pixel size and the dataset's facts from the newest catalog.
buffer-api reads no array itself: `mia_buffers.peek.Peeker` runs the `harness.dir` checkout's
`harness tensorize --png` with the harness environment's python, the parameters `BufferDataset` passes, one BLAS
thread, a 60 s limit and one process at a time, and reads the pictures back with `read_untrusted`. The process
gets `PATH`, `HOME`, `TMPDIR` and `LANG` of the service's environment and nothing else, so no token. A peek waits
5 s for the one before it and is then refused (`503`), so no queue of processes builds up. A harness that
fails is a `502` with the end of its stderr; a service started without a harness (a test) answers `503`. The
buffer keeps no trace of a peek: the draw has a generator of its own, no consumer is registered, no draw or
empty answer is counted, the version does not count as used, and a `val` or `test` crop is one of the split's
candidates, not a row of its frozen list (`tests/test_buffers_peek.py`). It runs the checkout as it stands, not
the snapshot the buffer's round pinned. The page shows it on the serve step, under the two lines a training run
writes: a split, **Previous crop**, **Next crop**, and nothing asked until Next crop is pressed. A crop that is
drawn asks for the one after it of the same split (`ahead` in `peek.js`), so the next press shows a crop without
waiting for a process. Going back is the page's alone: the panel keeps the last 50 crops it showed (`seen`),
Previous crop steps back through them and Next crop forward again, asking the service only past the last one or
when another split is chosen.

## The page

buffer-api serves one page at `/` on `service.url` (static files under `/ui/`). It holds no token: it fetches
read routes (and `POST /plan`, which carries the spec text and writes nothing), and its buttons call the action
routes. `tests/test_buffers_ui.py` fails if the page requests a route that does not exist or is a worker route,
uses an `Authorization` header, or calls a host other than github.com and Google Fonts.

The page is plain files under `mia_buffers/ui/`, with no build step: `index.html` (the shell), `app.css`, the two
documents of the Docs view, and ES modules that the browser loads as they are. A module imports only modules
above it in this table, never in a circle:

| module | |
|---|---|
| `spec.js` | the YAML the page writes (a buffer's definition, a preparation request) and reads back into the controls; no DOM |
| `steps.js` | a buffer's five steps: which step a stage is, which step an address may show, how far a version's steps go, the list's words; no DOM |
| `dom.js` | nodes built from text (never parsed HTML), numbers and times, links and addresses, pills, the tooltip, cards, a lifecycle's line |
| `api.js` | the page's one `fetch`, the banner its errors go to, and what the service said at boot |
| `table.js` | a table paged by the server, and what the shared column names mean |
| `markdown.js` | a timeline entry's markdown as DOM nodes, and its gist as one line |
| `actions.js` | what each button says and does, the dialogs before a send, a subject's action bar, the Prepare button |
| `job.js` | a job's record, every value of it inserted as text |
| `hosts.js` | the hosts a dataset needs, how each stands, and the buttons that approve or withdraw them; the Hosts view and a host's page; imports `dom.js`, `api.js` and `job.js` only |
| `designer.js`, `buffers.js`, `datasets.js`, `operations.js`, `subjects.js` | the views; `designer.js` is step 1 of a buffer (its definition and that definition's plan) |
| `peek.js` | the serve step's peek: one crop as the tensorizer returns it, its levels side by side; imports `dom.js` and `api.js` only |
| `overview.js` | Overview, the landing page: the system, the counts by status, what needs a human, what waits for the catalog, what is in repair, what is working, the week's repairs and what is shelved, each a section that folds |
| `flow.js` | a buffer's page: its heading with the menu of its versions, the strip of steps, the step shown with its way back and forward, the steps after the first, the timeline |
| `app.js` | the Docs view, health, the stream, hash routing and boot |

Every file is sent with `Cache-Control: no-cache`, so a browser never runs the modules of two deployments
together. `tests/test_buffers_ui.py` imports the modules under node (a test dependency in `pyproject.toml`) over a
small fake DOM, and reads all the files as one text for the rules about the page as a whole; a rule about the
code is compared without whitespace (`has()`, `count()`), so it holds however Biome lays the code out.
`ui/package.json` only tells node that the files are modules; the service does not serve it.

Every help text shows in the page's one tooltip (`dom.js`): the pointer brings up the nearest node's own lines
(`tipOn`: a pill, a crop) or its `title`, so a new control needs only a `title` and the browser's own box never
shows. Every button has one (`BUTTON_HELP` and `ACTION_HELP` in `actions.js`) and so has every column: its own
`title` where its meaning is its table's, else `COLUMN_HELP` in `table.js` by its label. A test fails a column or
a button that has none.

Each tab is one kind of thing, and each thing has one page:

- **Overview**, the landing page, is sections that fold and stay as the viewer left them (`overview.js`): *System* (the
  last sweep's findings, left-behind things the repair agent could not remove and, beside them in a wide window, every
  kind's subjects counted by status), *Needs human* (`/subjects`: the subjects with that status, why, and the
  buttons that answer it; also the actions that were not delivered), *In repair* and *Repairs in the last week*
  (`/cases`), *Working* and *Shelved* (`/subjects?status=`). *Shelve…* on a row (or on the subject's page) takes it out
  of *Needs human* with a reason; *Shelved* lists those, each with its reason and *Unshelve*. Overview follows the
  stream at most once in ten seconds, and a refresh nobody asked for starts no load while one is under way: it runs
  once after it. Once a minute Overview is refreshed whatever the stream said, its cases loaded anew, because a repair
  report grows overdue by time alone and a new one announces nothing; a refresh the stream asked for uses the cases
  last loaded while they are under a minute old. A health check's answer draws *System* again from what the page
  holds and asks for nothing. A redraw keeps the sections and leaves a table or a case list alone while a fold in it
  is open. A case is one row until it is opened: its detail is built, and its job records asked for, then.
- **Datasets** reads `/catalog/datasets`: every record of the newest catalog joined with its preparation row, raw
  download, staged artifacts and buffers. A row's `state` is `prepared`, `revoked`, `shelved` or `unprepared`, and
  for any other dataset its status (`working`, `in repair`, `needs catalog`, `needs human`, `done`). It filters by state, modality, dims, licence and what the record lacks
  (`lacks`: `data URL`, `array shape`, `voxel size`, `readable record`, `anything` or `nothing`; `record_row` names them,
  whatever buffer asks, and the row shows each as a pill). Every row has a check (the
  header's checks the page that is showing). While something is checked, a box says how many datasets are
  selected and offers *Prepare* and *Create buffer* (`chosenBox`). The checked are prepared in one request (one
  `POST /prep` that says `again`, so a prepared dataset and one at review get a new round), or opened in New buffer as a definition that
  selects exactly them (`specFromDatasets`: one `*/<id>.yaml` glob per dataset in `select.paths`). `#datasets?state=<state>` opens the list with a filter set.
- **A dataset's page** (`#datasets/<record>`) reads `/catalog/datasets/<record>`, `/subjects/dataset/<record>`,
  its timeline, `/decisions?record=`, `/assets/staged?record=`, `/buffers?record=` and `/datasets/<record>/hosts`:
  its record, preparation, crops, decisions, cache, buffers, hosts (the Hosts card, at every stage), buttons and
  timeline.
- **Preparation requests** (`#preparation`, a link on the Datasets view; it has no tab) reads `/subjects/prep`. A
  request's page lists its datasets (`/catalog/datasets?request=<number>`: the records its stored spec names).
- **Buffers** reads `/subjects/buffer`: one row per buffer, with its step, what it is doing and the id it serves.
- **A buffer's page** (`#buffer/<key>`, `#buffer/<key>/<step>`; `#buffers/new` for one that is not saved yet; an old
  `#specs/<key>` redirects) is `flow.js`: a heading (name, stage, the menu of its versions, *More* for what is not
  a step), the strip of five steps, the step shown, and the timeline. `steps.js` says which step a stage is: a stage
  a round works or waits at is the step of that work, and every stage a buffer rests at is Prepare. An address may
  ask for a step already passed, never one ahead. Each step draws a footer with the one way back and the one way
  forward.
  - The page shows one version of the buffer (`versionShown`), and Plan, Source and Serve are about it. The menu
    in the heading lists the buffer's versions newest first (`/buffers?spec=<number>`), each with its id, its
    newest event as a state and when that happened; picking one opens `#buffer/<key>/<version>[/<step>]`. An
    address that names none shows the version the buffer's stage is about (a round's while it is in progress,
    else the one being served), then the one being served, then the newest. Only the version the stage is about
    carries the round's buttons (*Run*, *Approve and serve*, the cancel, *Files are in place*, *Revoke*, *Plan a
    new version*). Any other opens as far as its own state reached (`versionReach`): Serve when it serves,
    Source when it was registered, else Plan. A buffer with no version has no menu.
  - *Define* is `designer.js`: the definition, and under it that definition's plan. The definition is one text: what the controls write
    (`toSpecYaml`), or, while the YAML tab holds a text the controls did not write, that text (`TEXT`), read back
    into the controls by `POST /specs/parse`; what it holds that no control shows (`specDiff`) makes the controls
    read-only. It is run through `POST /plan` with `page` (debounced 300 ms) for the numbers, the charts and one
    page of rows, which the pane under the definition shows on two tabs: *Summary* (the tiles and the four
    charts) and *Datasets that fit* (the table). The shares it shows (a row's `share`, the heaviest datasets, the share
    by modality) are an estimate: the definition's weighting over every dataset that fits, as if all were
    prepared (`estimated_shares`), where a plan weighs the prepared ones alone. The table is the rows that fit, which is the number the summary counts,
    and nothing on the step narrows it, so its numbers are those of the buffer that is saved. The rows the
    selection admits
    but the patch does not fit are counted under *Where datasets leave* and not listed; those the planner could
    not place because of their record (`RECORD_LACKS_GROUPS`) are also counted as `summary.record_lacks`, with a
    link to `#datasets?lacks=anything`. Unchecking a
    dataset in the table adds its id to `select.exclude.ids` of the text. The step's button saves a new
    buffer (`POST /specs`, no action); leaving the step of a saved buffer with a changed definition sends
    `edit` with the revision the page read. A redraw (the stream, the 30 s poll) never replaces a definition
    someone is changing (`ensureDefinition`).
  - *Prepare* lists the plan's rows that fit as the Datasets list lists datasets: the same
    columns (`datasetCols`; `plan_view` gives a row those fields), a check per row, and the box of the checked
    (`chosenBox`), whose *Resume* and *Restart* file the request with `buffer`. Toggle buttons narrow the list
    to the unprepared, those being prepared or the prepared (`page.preparation`, rows only: the numbers above
    stay the plan's). *Check all N unprepared* checks every unprepared row of the plan, whatever page lists it
    (`unpreparedIds`), and *Uncheck all* empties the checks. It also lists the buffer's requests. Its way
    forward is the one `go` a buffer gets from the page (`planRound`). The bar of a step's buttons at the
    window's lower edge brings up no tooltip (`foot`): a button there keeps its help as `aria-description`.
  - *Plan* shows the plan entry of the version's round, found by its marker and round (`roundPlan`), and says so
    when that round has none; *Source* says how many of the version's datasets are on disk and counts the others
    by what they do (`restLine`), over a bar of the datasets on disk and, in the warning colour, the failed ones,
    then lists the version's datasets (`poolTable`, also on the version's page), a settled row linking its job's
    record, and offers *Files are in place*; *Serve* its buttons, then the version's id, the line a training
    script pastes and the version's included datasets (`includedCard`: `/buffers/<id>/datasets?included=1`, the
    rows that are servable or that a `revoke` of the buffer named, each with its plan row's size, splits and
    notes and the bytes of its raw cache and its pyramid; the box of the checked holds *Revoke*). The way back
    from Plan and Source is a `cancel`.
  - Beside the name the heading says the buffer's stage only while it has no version: the menu, at the right
    before *More*, says the state of the version shown. The timeline under
    the steps (`bufferTimeline`) says how many datasets an entry concerns, never which: an entry about one
    dataset is left out, and the plan, the staged board and a result are shown without their table, their fold
    of jobs and their list of datasets. The registry and the issue on GitHub hold the entries whole.
- **A version's page** (`#buffers/<id>`: one round's buffer) reads `/buffers/<id>/status`, `/events`,
  `/datasets`, `/volumes`, `/consumers` and `/usage/<id>`.
- **A lifecycle** tops the page of a dataset, a request and a version: the kind's stages as boxes and arrows
  with the current one filled. The stages are `lines` of `/meta`, which is each stage table in its own order
  without the stages a round can end in from any step (`failed`, `blocked`, `stopped`, `cancelled`); those
  hang under the step the round stopped at. Under it one line says what the newest timeline entry says and
  when (`latestLine`; `gist` in `markdown.js`: the entry's sentence, at most 220 characters, cut between words),
  and ends in a link that scrolls to the timeline, where that entry is the first. A buffer's page has the same
  line under its heading, about the newest entry its timeline shows. While somebody has to act on a dataset or
  a request, a line before it says what it takes (`needsLine`): for the status `needs human` what the repair
  agent wrote when it gave up, else what the entry that put the subject at its stage says (the view's
  `stage_entry`: how the pass ended where a round wrote that, the paragraph `**<stage>**: …` of a result, else
  the entry's sentence; `whyOf`, which Overview's *why* column shows too); for `needs catalog` the pull request
  that fixes the record (`fix_pr`). Its link goes to the entry of the timeline that says so, and the line about the newest
  entry is left out when that is the same entry.
- **A timeline** (`timelineCard` in `subjects.js`, on every subject's page) shows rounds, newest first, each a
  fold under one line: when it began, its id, the stage it left the subject at and what its newest pass said.
  The newest round is open; another opens on a click and stays as a person left it while the page redraws. In
  a round a stage pass is one row (`rowsOf`): its start, its result and the action that started it, with the
  note of its resume, read as `<when> · <stage> (<action> by <actor>) → <where it went> after <how long>` over
  the result, the start under the fold *how it started*. The row stands where its newest entry does and says
  when that was written, so what was written while the pass ran is under it. A result of more than 700
  characters is shown as its lead (`leadOf` in `markdown.js`: the paragraph a round labels `**What it needs:**`,
  else its first) over the fold *the rest of the result*, and a round's line says the lead. What the repair
  agent wrote about one case (`repair <case> …`) is one row as well, where the newest of it stands: the
  problem and the status as Overview words them (`caseRows`), what its diagnosis found, what the agent did to
  the subject and what it takes, and the
  case's full description (`caseDetail`) under the fold *the whole case*. The cases come with the timeline's
  answer; entries of a case that answer does not hold stay rows of their own. Which entries are one pass is read from their markers
  (`stage <round> <stage> [n]`, `result <round> <stage> <n>`, `resume <round> <action>`, `action <id>`) and the
  subject's actions, never from a body; an action that starts no pass, and every other entry, is a row of its
  own.
- **A job's record** (`#job/<address>`) reads `/jobs/<address>`. The address is the job's workspace relative to
  `paths.work_root`, slashes included, and buffer-api answers with the file `<work_root>/_jobs/<address>.json.gz`
  as it is on disk (`Content-Encoding: gzip`; the browser inflates it). Every segment of the address is a plain
  name, no symlink is followed, and a file over 16 MB is refused. The view shows how the job ended and what it
  used, what it fetched from each host (the record's transfer rows: a row per host with its rates, the host's
  minutes folded), an agent's prompt and conversation (the prompt, the thinking and each tool call folded), the
  script, the directories the job was given and csub's own of the job (one under a root or the harness
  checkout, where `/meta` gives it a place and a browser URL, is a link into the file browser), what the cluster was asked and what csub
  answered, and the ends of stdout and stderr; a finished job that printed nothing says so. A record holds
  what a job printed, so all of it is text: none is read as HTML or as markdown. A job without a record is a
  404, and the view says so; no tab lists jobs.
- **Cache** reads `/assets/raw|staged`, `/locks`, `/keeper` and the quotas from `/meta`.
- **Hosts** reads `/hosts`: a field that approves any host or pattern for all datasets, and four tables (waiting for
  approval, approved for all datasets, approved for single datasets, withdrawn), each with its buttons on
  `/hosts/actions`; its first line says whether hosts are approved automatically (`auto_approve` of `/meta`). A host's
  page (`#hosts/<host>`) reads `/hosts/<host>`: its approval and buttons, the window in total and by load level, and
  its datasets.
- **Decisions** reads `/decisions` (newest first, by gate, with the judge/human agreement); a human approve that a
  later reject overrules is marked by the server.
- **Docs** is static: the user guide (`#docs`) and the Developer guide (`#docs/architecture`). Chapter links
  use `#docs/guide/N` and `#docs/architecture/N`. Keep the chapter IDs stable when editing either guide. Each is a file
  of the page (`ui/guide.html`, `ui/architecture.html`), read when it is first shown.

The page opens `GET /stream` and refetches what an event names.

**Every table is paged by the server**, except the tables of the Hosts page, which list every row of `GET /hosts`
(a `ponytail:` in `hosts.js` names the ceiling). A list route called with `limit` answers one page: `limit` (1–200),
`offset`, `sort` (a column the route names; an unknown one is a 422), `dir` (`asc`|`desc`), `q` (searched in the
row's text), plus the route's own filters; the answer is the route's usual envelope with its list cut to the
page, and `total`. Without `limit` the route answers its whole list, which is what the workers call: keep it so.
`mia_buffers/explore.py` holds the paging (`page_query`, `paged`), the dataset join (`dataset_row`) and the
plan's summary (`plan_view`); a new list gets a `*_SORTS` table in `api.py` and one `paged(...)` call. The page's
one component is `pagedTable` (sort on a header click, a search box, a pager; its state lasts the session, per
table id), fed by `pageOf(path, rowsKey, filters)`.

**How a table names a dataset.** The dataset is the first column: its id links to its page and is the default
sort. Then `issue` (a GitHub mark linking the issue; empty without one), then `artifact` where there is one, then
`files`. A registry number is never shown as `#<number>`: the thing's name links to its page.

**A link to GitHub is the GitHub mark.** `link()` puts the mark before the text of any `https://github.com/` link
(the catalog record, a link in a timeline entry), and `ghIcon` is an issue: the mark
alone in a table, the mark and `#<issue>` on the subject's own page, with a tooltip saying that the issue is a
copy of the timeline. No link to GitHub is spelled out in words.

**A subject's page says where it stands with its lifecycle.** Under the name comes one row with the links to what the
workflows made (its GitHub issue, its workflow in Temporal, its round's crops), then the line of stages; the step a
round is working at is marked (`subject.phase === "working"`). A subject's own page shows no status word: the
line of stages and the buttons say whose turn it is. Overview groups the subjects by status and the Buffers list
shows it; every other table shows the stage as a pill.

**A button with more to enter ends in an ellipsis.** *Reject…* opens a dialog for the feedback and sends nothing
until some is typed; the dialog hangs off the body, so a redraw of the view behind it keeps what was typed.

**A dataset's page lists every address of its catalog record in its Links card.** The row under the name has only
what the workflows made: the GitHub issue, the workflow in Temporal, the round's crops and the saved crops. The
Links card has the dataset's own page (`landing_url`), its DOI, each paper (`publications`), the download
(`data.download_url`), baseline code, the record in the catalog repository and the catalog PR, then the sample
files, evidence and inspected addresses, each address once. Only an `http(s)` address is a link; any other is
shown as text. The catalog PR is a search for the pull requests opened from the record's branch
(`claude/dataset/<id>`, the catalog agents' convention); a record that came into the catalog another way finds
none.

With an empty registry the views say so ("No catalog synced; run `mia-buffers catalog sync`.").

**Health line.** `empty / (requests + empty)` over the last hour (`requests` counts `next` calls that served
draws, one `ts` each; a successful `split` call is not counted), against the buffer's
`health.max_empty_fraction`; nothing acts on it. The empty count of the last hour is in memory, so a buffer-api
restart resets it.
