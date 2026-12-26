# Working in this repository

Four Python packages hold the applications: `mia_core/` (what every package shares: the `mia.yaml` loader, filesystem
checks, untrusted-output helpers, the job record), `autodev/` (GitHub issue → PR by Claude Code) and `mia_data/`
(dataset → saved crops), both Temporal workflows with activities that talk to GitHub and the LSF cluster via csub, and
`mia_buffers/` (training buffers: the `MiaBuffer` and `MiaPrep` workflows, the planner, the cache keeper, the repair
agent, the buffer-api service with its ledger, registry and page, and the `BufferDataset` client). `mia_data` imports
from `autodev`, `mia_buffers` from both, never the reverse; every package may import `mia_core`, which imports none of
them. A fifth, `mia_ops/`, is the `mia` command that starts, stops and releases the services. What the system does
is documented in the page's Docs tab and nowhere else: four documents that are files of the page: guides for users
(`mia_buffers/ui/guide.html`), developers (`architecture.html`: how it is built) and administrators
(`admin.html`), and the reference (`reference.html`: the rules, routes, stages and files), each changed in the
commit that changes what it describes. Running the checks,
replay fixtures and packaging: [`docs/development.md`](docs/development.md); what each part is for: the
[README](README.md).

How the pieces meet: mia-data prepares a dataset (approved binding, reviewed crops) and writes its row to buffer-api's
registry; a buffer plans over prepared rows only and stages one **sparse
OME-Zarr 0.6 pyramid per volume** (only the chunks of the planned samples; provenance under `attributes.mia`; the
stage job runs `harness stage` then `harness check-stage`, reading from the source what the samples touch; a file
its reader takes whole lands in the shared raw cache), registers the volumes, and buffer-api serves planned
samples by weight and split. The harness (writer, reader, planner, tensorizer) lives in mia-snippets at `harness.dir`;
a round pins its HEAD, so the harness deploys first. Dated specs and plans are under `docs/specs/` and `docs/plans/`;
`notes/` is local scratch and is not tracked.

## Where work goes

- **Work lands on `dev`.** The dev installation runs from its working checkout, and that checkout is on the
  branch `dev`. Every change is committed there, one logical change per commit. A change gets no pull request of
  its own, and pull requests are never stacked.
- **What a worker loads changes on a branch.** A worker keeps the code it loaded and reads `workflows.py` again
  for each run, and the repair agent reports services whose checkout moved under them (`mia_core.checkout`). So
  a change under `autodev/`, `mia_core/`, `mia_data/` or `mia_buffers/` (the page aside) is built on a branch in
  a worktree, merged onto `dev` when it is done, and followed by `mia restart`. Docs, tests and the page are
  committed on `dev` as they are written. Several worktrees at once are fine: each is merged onto `dev`.
- **One pull request goes to `main`.** When `dev` is ready for prod it is opened as a single pull request against
  `main`, merged with a merge commit, tagged and released (`docs/deployment.md`, Releases). `dev` then goes on
  from `main`.
- **mia-snippets has a `dev` branch too.** Its working checkout is on `dev`, which holds the harness work and
  the snippets written by hand, and one pull request takes `dev` to the prod repository's `main` (below: A
  harness change reaches prod through dev's fork). The harness deploys first.

## Before you push

```
pixi run fmt        # format + safe autofixes (ruff; Biome for the page's modules)
pixi run lint       # ruff check + format check, Biome's lint + format check
pixi run typecheck  # mypy
pixi run test       # pytest, incl. Temporal replay tests; needs no GitHub, LSF or Temporal server
```

CI runs lint, typecheck and test. Keep them clean; do not add `type: ignore` or `noqa` without a reason.

## Rules that will bite you

- **Activity result dataclasses in `models.py` are wire format.** They live in recorded Temporal histories. Add
  fields with defaults; never rename or remove one. (`VerifyResult.n` keeps its name for this reason.)
- **Workflow code is deterministic.** If `test_replay_*` fails, your change alters the commands a workflow issues
  and will break in-flight runs. Guard with `workflow.patched()` and add a replay test with a fixture of its own
  for the new path; a fixture already there is never recorded again (`docs/development.md`, Replay fixtures).
- **A worker is stopped, never killed, and every activity can run again.** `mia down` sends the worker SIGTERM
  and waits; the worker hands its running activities back to Temporal (`mia_core.temporal`: `DRAIN`,
  `until_stopped`), which gives them to the next worker at once. So an activity starts what it starts at most
  once per key and finds what it waits for by id. One that a workflow gives a heartbeat timeout (`beats=True`
  in `_act`) carries `@heartbeats`, never one without the other. buffer-api stops last and starts first, and
  `mia restart` leaves Temporal alone unless it is named.
- **No real paths or hostnames in tracked files.** `git diff | grep -n 'rokickik\|/nrs/\|/groups/'` must be empty.
- **One config file.** Deployments read their block of `mia.yaml` (`MIA_SERVICE`, `MIA_CONFIG`) and no other
  file. `paths.local_root` and a managed `temporal.state_dir` must be host-local disk.
- **Worker routes of buffer-api take the bearer token.** Every PUT/POST/DELETE other than the consumer and action
  routes needs `Authorization: Bearer <service.token_file>`; use `mia_core.registry.Registry`, never a bare httpx
  call.
- **The stage tables are the state machine.** `STAGE_ACTIONS` beside each `STAGES` (`mia_data/config.py`,
  `mia_buffers/config.py`) says which actions a stage accepts and whether a round is in progress there.
  buffer-api refuses any other action and the page offers only these; a round in progress accepts only `cancel`
  and, for a run that cannot answer one, `stop` (a dataset at `debugging` also the `go` of its next round; a
  buffer's also `retire`, which ends the round as a cancel does, and what is about one dataset of the round:
  `dropped` and `retry`). A
  dataset's verdict names its `set`, and buffer-api refuses one for a set the stage does not let it be about
  (`_names_its_set`: at `review` the set under review, at `done` a `reject` of the saved set). Any
  action may name the `revision` it was decided at and is refused once the subject moved. A buffer's `edit`
  (a changed definition, where the buffer rests) is in the table too, and buffer-api carries it out itself.
  A new stage or action goes into the table first. Every stage write is awaited, so the registry's stage is the
  workflow's.
- **A buffer and its versions have one list of states.** A version's state is the kind of its newest event
  (`VERSION_STATES` in `mia_buffers/config.py`), a buffer's stage is one of the same words plus `new` and
  `cancelled`, and a stage write writes the version's event under the same word. A version hands out crops in
  the state `serving` and in no other (`SERVING` in `mia_buffers/api.py`); one nobody draws from stays `serving`
  until the keeper or a person retires it, and several versions of a buffer may serve at once. The page shows a
  state as it is stored. A new state goes into that list and the stage table, never into a second vocabulary;
  a renamed one goes into `OLD_WORDS`, so that what an open run still writes or carries is stored and read
  under the word of now.
- **A buffer is retired from wherever it is.** `retire` is in every buffer stage but `retired`, and a person's
  retire always ends there. The workflow keeps it in `retire_events`, beside `cancel_events`: a round is ended
  as a cancel ends it, a serving or resting buffer has nothing to end, and `_retire_all` then releases every
  version the registry still holds for the subject (`live_buffers`), not only the one in the workflow's state.
  A new place where a buffer's workflow waits counts `retire_events` as queued, so a continue-as-new cannot
  drop one. The keeper's retire is about one version and stays a lifecycle signal.
- **A round is resumed or restarted.** A dataset and a request take two actions that run them again. `go`
  (*Restart*) wipes the round's state and pins anew. `resume` (*Resume*) keeps the round id, the pins and every
  result on the state, and starts at the first step with none (`resume_step` in `mia_data/models.py`, the one
  place that decides it); it is accepted where a round stopped or waits for its verdict, never after a revoke.
  A step that runs again takes the next attempt (`DatasetState.attempt`), which names its job key, workspace,
  test id and timeline markers: the ledger keeps one body per marker. So a new step of a round records its
  result on the state and gets a line in `resume_step`, and builds its keys and markers through `_job`,
  `_test_id` and `_marker`. The round's results live in its workflow: a force stop loses them, and a resume
  after one starts from the beginning. A request passes the choice to each dataset (`_nudge`), and the repair agent
  resumes; it sends a `go` only where the remedy needs more than the round's pins hold, and never to a request.
- **Only a subject's status says that a human is needed.** A stage table gives each stage a phase (`not started`,
  `working`, `waiting`, `stopped`, `done`: what a round does there). buffer-api alone computes the status a person
  reads (`status_of` in `mia_buffers/api.py`: `shelved`, `needs catalog`, `in repair`, `needs human`, `done`,
  `not started`, `working`) from the phase, the hold and the repair agent's case about the subject as it stands;
  `needs catalog` is read from a case that waits for the catalog (`awaits`), where the person who has to act is
  outside this system. A dataset at
  `review` reads `working` while an active crop judge owes its verdict on the set under review: the round says
  so in the subject's `sets.judging`, with the stage write that puts the set there, and unsays it before it
  waits for a person (`_judge_owes`, `_tell_look` in `mia_data/workflows.py`). A buffer at `staged` reads
  `working` while its round still has datasets to stage, which buffer-api reads from the board of the version
  at `staged` (`Ledger.still_staging`: a row that is `pending`, `staging` or `waiting-slot`). A worker decides
  by the phase and the hold (`mia_buffers.repair.standing`), never by the status, with one exception: a request
  stops following a dataset whose status is `needs human` (`_followed_state`). A dataset's registry row says what
  holds of the data (`in-progress`, `stopped`, `prepared`, `revoked`), never who has to act; buffer-api gives the
  status with the row, and a list shows the status of a dataset that is neither prepared, revoked, shelved nor
  unprepared (`explore.shown_state`). A case records a repair and ends
  `resolved`, `dropped` or `gave-up`; no case state is a call for attention. Anything new that wants a person's
  attention moves the subject to a stage whose phase is `waiting` or `stopped`: it adds no flag, state or list of
  its own.
- **Shelving is beside the stage tables, and only buffer-api writes it.** A subject with no round open also takes
  `shelve` (with a reason); a shelved one reads the status `shelved` and takes `unshelve` alone (`_rules` in
  `mia_buffers/api.py`), a buffer also `retire`: writing `retired` ends its hold. The subject's workflow hears
  of neither, except that a shelve of a subject whose round
  waits for a verdict (a dataset at `review`) sends that round a `cancel` first; a request resting at `stopped` is told to
  look again (`recheck`) when a dataset it names is shelved or prepared and when buffer-api starts, and is `done`
  when each is one of the two. The hold is a row of the ledger's `shelved` table; a shelved dataset reads `state: shelved` from
  `Ledger.dataset(s)` while its stored row stays, so no plan and no request takes it. Anything new that selects
  or starts datasets reads their state through those two.
- **A stage pass writes its start and its result.** A stage a round works or waits at (`STAGE_ACTIONS`) writes
  a start entry and, when it ends, a result entry that says what happened and links its jobs' records (each
  record once, as a `**Jobs:**` line: a job with an entry of its own, the crop judge's, is linked there). The
  workflow keeps the open pass in its state (`pass_stage`, `passes`, `pass_jobs`, `result`) and the stage write
  carries its result out (`mia_data.status.stage_entries`); a failed or cancelled pass's result is also the entry
  that moves the subject to the stage it rests at, so no stage ends without saying how. A new ending or a new
  stage sets the result (`_found`) before its stage write, or calls `_flush` where none follows.
- **One module names every directory.** A service's `cfg.paths` is a `Layout` (`mia_core/layout.py`): it
  answers for a directory by name or by the id that names it (`raw(record)`, `round(number, round_id)`,
  `record_file(address)`, `state("rounds")`), and each root is a setting of the `paths` block whose default is
  its place in the work root. No other module joins a fixed name onto a root: `test_layout.py` reads every
  module and fails on one. A new directory is a function of the layout; a new root is a setting there, a row of
  `ACCESS` for each worker that uses it (the sandbox binds and the start checks come from that table), and a
  line of the Reference (Directories). `mia up` refuses services that name a shared directory differently.
- **Every job leaves a record, and only the job runner writes it.** `CsubJobs` writes
  `<records_root>/<workspace relative to work_root>.json.gz` (`mia_core.jobrecord`): the request with `env` as
  names only, csub's answer, the outcome, LSF usage, log ends, and for an agent its prompt and conversation with
  tool output dropped and credentials scrubbed. No job gets the records root writable (`CsubJobs` refuses the mount),
  nothing deletes a record, buffer-api serves the file as it is (`GET /jobs/<address>`) and the page shows it at
  `#job/<address>`. Writing one is best effort and never fails a submit or a wait. An agent command prints
  `stream-json` to `claude.jsonl` and `keep_result` copies its last line to the file the result is read from.
  The job runner also reads `<workspace>/transfers` into the record and, where the worker has a registry (an
  autodev with no `service` block has none), into the ledger's `transfers`; nothing stored names what an answer
  meant.
- **The debugger starts every round on a dataset run before, and nobody else briefs it.** It reads the dataset's
  timeline and its last rounds' job files, looks at the data, and writes the match agent's one briefing
  (`_advise` in `mia_data/workflows.py`, `prompts/advise.md`), whoever started the round: a note on a go is
  history it reads. It also answers what a record leaves open, from the deposit's documents and files, with the
  evidence it relied on. A round that failed, or whose match stopped `blocked` on a question, is run again once
  by itself (`limits.debug_cycles`) and the new round's debugger reads the stop: no agent runs where a round
  stopped, and a stop only a person can lift (a host to approve, the debugger's own `blocked`) rests. Anything
  new that should tell the next round something writes it to the timeline; a new stop an agent could lift
  passes `question` to `_finish`, and nothing asks a person for advice.
- **A broken record is fixed in the catalog, never here.** Only the debugger writes a fix of a dataset's record:
  an edit of the record's text as the catalog holds it, with a reason and the evidence for each field it changes
  (`prompts/advise.md`). The worker commits the debugger's bytes once `check_fix` passed (`mia_data/fix.py`,
  `Activities.propose_fix`) and never rewrites a record's file: the check is against the copy the round kept in
  its own directory, never one in a job's workspace. One branch `mia/fix/<record>` and one open pull request per
  record; a later fix adds a commit to it. The pull request is public: `check_fix` refuses a record that names a
  directory, a host or the round of this installation (`Activities._private`) and leaves such words out of the
  reasons, and a job's words there notify nobody and refer to no issue. Only a fix's writes use the tokens of
  the App's installation on the catalog (`catalog_writer`): every read of the catalog works without it. A round never reads a correction the catalog has not merged: the stop names the pull
  request (`fix_pr` in the subject's data), and the repair agent's case waits for the merge and, for a downloaded
  dataset, for the download to hold it (`OUTSIDE_STEPS` in `mia_buffers/repair.py`), each a step with a look a
  pass and a limit (`repair.fix_days`), before its `go`. Such a case holds no place among the cases in work. An
  installation files fixes only with `github.catalog_fixes` on; off, it says what it would have proposed.
- **A round's wait on autodev is timed.** While a dataset round waits for a snippet PR, a new head or a merge it
  looks at the snippets issue itself every 15 minutes (`autodev_look`, `_look` in `mia_data/workflows.py`) and
  ends `blocked` when autodev stopped or `limits.autodev_quiet_hours` passed with no agent round running; the
  poller's `pr_update` only makes it faster. autodev says a stop with the `needs-human` label, never a comment
  alone. A reviewer's revision request that autodev answers with a round of no commits brings no new head: the
  look takes the dataset back to `review` with autodev's answer as the pass's result (`_answered`). That a
  round made no commits never says the crops are right: only autodev's validated `no-change <request>` marker
  does (`read_no_change`), and only that answers the crop judge's findings or a request on an issue with no
  pull request. A round that ends because autodev stopped quotes why (`autodev_said`): what the agent wrote
  when its round made no commits, else autodev's last comment. An agent
  job Claude Code itself cut off (a lapsed login, an API error) is run once more by autodev before it stops.
  A new wait on something outside the round gets the same: a look and a limit.
- **A new snippet is named after its issue.** `<what-it-reads>-i<K>`, K being the mia-snippets issue its pull
  request is for: one issue has one pull request, which adds one snippet, so no two pull requests can add the
  same name and a snippet PR cannot conflict with main. An installation whose snippets repo is a fork sets
  `github.snippet_org`, and its snippets are named `<what-it-reads>-<org>-<K>` (`snippet_suffix`): the fork
  counts its own issues, and a snippet taken from it into the repo it was forked from meets no name of that
  repo's. `adopt_pr_binding` fails an open PR's head whose snippet is named otherwise, and the developer renames
  it; a merged snippet keeps the name it has. Nothing reads a name for more than identity: lineage is
  `supersedes`.
- **A person outranks the judge, and a verdict names its set.** An active crop judge approves a set or sends it
  back to the developer (`judge.crops.max_reworks` times since a person last acted). A person's verdict is
  about the set under review, or at `done` a reject of the saved set (`DatasetState.saved`), which revokes it
  and starts its rework. The set that was sent back (`DatasetState.held`) is kept for the developer's answer:
  no verdict names it.
  `authorized()` ignores what the judge and `policy:developer` wrote about a set once a person gave a verdict
  on it, whenever each was written. Anything new that approves or rejects crops names the set and writes an
  assessment; it never infers approval from silence.
- **The repair agent asks, like anyone, and service problems come first.** `MiaRepair` (the buffers worker's `sweep`;
  rules in `mia_buffers/repair.py`) names what is wrong with the installation before it looks at a subject, and
  leaves alone every subject behind a finding: it never cancels or re-runs what waits on a worker that is down or
  on old code. What it does to a subject goes through the action routes as the actor `repair`, with the
  revision it just read, a key per step and for a `stop` the run it saw; it writes no stage. It sends no `go`
  while a job of a round it ended is alive, none to a subject a person acted on since the case opened, and
  none to a request that would start a dataset round. It repairs datasets, and a request follows
  them: a request gets a case only for its own run (none, frozen, an activity that keeps failing) or for
  datasets it has not noticed, never for what a dataset waits for. Its diagnosing agent is read-only and proposes;
  `reduce_outcome` keeps only steps of the menu. A failed stage job of a prepared dataset at rest is a case about the
  dataset (`stage_sighting`): always diagnosed, answered by a `go` with a note for the cause `data` or by a
  `retry` to its buffer for the causes `passing` and `service`, and never a `needs human` on a dataset at `done`.
  A new remedy is a rule with a test named after its incident.
- **A round writes the registry, never its issue.** Stages, comments and refusals are timeline entries
  (`Activities._post`): nothing opens or writes an issue of a dataset, a buffer or a request.
- **Nothing reads a data or buffers issue.** No label, comment, body, close or reopen is input: nothing polls
  those repos, and a new feature gets an action route and a button, never a label. autodev and the snippets repo
  stay on GitHub.
- **One writer per raw cache.** No job writes a record's raw cache unless its worker holds
  `<local_root>/locks/raw/<record>` (`mia_core.locks`; TTL 900 s, heartbeat with every `await_job` poll). A wait
  whose heartbeat finds the lock gone kills its job (`csub kill`) and fails the round; a stale lease is never
  evidence that its writer stopped. A buffer round's dataset takes the lock once, when its job starts and with its
  reservation in hand, and gives the reservation back when another owner holds it: it waits with neither
  (`start_stage` in `mia_buffers/activities.py`). Hand-run harness commands bypass it.
- **A job takes a slot on each host it reads and waits with nothing in hand.** buffer-api counts one slot
  per job and host over every round (`host_slots` in the ledger), and a reservation names the job's hosts and the
  address of its record (`Registry.reserve`): the budget and every slot are taken together or not at all. A root
  gets no slot on a host while another root waits there that holds fewer, or as many and was given its last
  one earlier, and the look answers what the reservation would (`Ledger._slots_for`, the one place that decides
  who may have a slot). A job is given no host its reservation holds no slot on (`JobArgs.slot_hosts`). A host's
  limit is `network.host_slots.start` until `adaptive` is on; the learned limit (`mia_buffers/hostlimits.py`) is
  computed from the slots and the transfers and stored nowhere. So is a host's rest (`mia_buffers/hostrest.py`):
  a host whose three newest jobs that asked it each gave up on it takes one job at a time and none before a
  wait, with `adaptive` on or off, and the refusal says the rest as data (`rest`, a turn's `rests`), which is
  what a round tells such a wait by. Anything new that holds a host's jobs back goes into `_slots_for` and
  says itself as data in the refusal. The repair agent closes a reservation left open
  by the record it names, and one whose record has no end once the cluster no longer knows its job
  (`_left_slots`).
- **A dataset round and a snippet round reserve last, look before they ask again, and are woken.** A known
  reservation id answers `ok` and takes nothing, so the reservation is the last thing such a job takes and is only
  settled after that. A job that is told to wait holds no lock: a dataset round gives the record's lock back
  (`_crop` in `mia_data/workflows.py`), and a snippet round submits nothing (`JobRef.waits`). The round looks for
  room before it asks again (`POST /budgets/<root>/room`, after five minutes and then less often, up to every
  twenty: `slot_wait` in `mia_core/temporal.py`, which keeps a wait of weeks within the round's history), and
  each look says which jobs wait for which hosts, which the ledger notes as waiting: the repair agent reads those
  notes, and a round with a fresh one waits and is not quiet. A note also names the round that wrote it
  (`this_round` in `mia_core/temporal.py`), and whatever changes who may take a slot on a host (a settle that
  frees one, a reservation that takes one, a wait that is given up) tells the round that comes next there to look
  now (`_wake` in `mia_buffers/api.py`, the rounds' signal `slot_freed`): the slot is not kept for it, and the
  timed look stays for a wake that is lost. A round that stops waiting gives up its wait (a cancelled dataset
  round settles the job it never started). Anything new of this kind that submits a job which reads a host
  reserves with the job's hosts as the last thing before the submit, names its round in the wait, looks when it
  is told `slot_freed`, and gives up the wait when it stops.
- **A buffer round's dataset waits on a list in the ledger and takes its reservation first.** The round writes
  the datasets it has to stage to its waiting list (`open_turns`, `POST /budgets/<root>/turns`) and one activity
  asks for the round's turn every 30 seconds (`await_turn`, on the worker's turns queue): buffer-api gives the
  list's jobs their reservations heaviest first, each as `reserve` would, and notes the rest as waiting, which
  the repair agent reads. A dataset whose lock is held or whose stage the quota keeps is not asked for. A dataset
  that waits holds nothing and is `waiting-slot`, `waiting-lock` or `blocked`; one that waits for a slot has no
  job and is unfinished weight in play at the staged gate (`_outside` in `mia_buffers/workflows.py`). A list has
  a generation the workflow raises with every write: the ledger answers a lower one `stale` and gives it
  nothing, so the workflow never cancels an `await_turn`, and a pass that ends closes its list, which releases
  what was given and never started. `start_stage` looks for a job under the dataset's key before it checks
  anything, then that the reservation is open, then the pause, the lock, the binding and the quota; kept, it
  releases the lock and gives the reservation back as never used (`Registry.release`), and the dataset joins the
  list under its next try. A wait in a buffer round adds no activity, timer or signal to the workflow's history:
  anything new that makes a dataset of a buffer round wait is a reason `await_turn` skips it or the ledger
  refuses it, never a loop in the workflow.
- **A dataset whose host did not answer is staged again, and waits outside the round.** A stage job that failed on a
  request its host never served (`StageResult.unserved`) is followed by another attempt, in a round whose pinned
  harness keeps blocks (`BufferState.retries`, from the recorded pin: no patch asks it). The dataset then holds
  nothing and its row is `waiting-retry` (due at a time: `RETRY_WAITS`, an hour to a week, with no last attempt) or
  `waiting-host` (its host rests), the two words of `PARKED`. They are outside the staged gate, the day limit spares
  them (`spared` on the row), the serving loop works them as it works a rebuild, and a retire, a cancel and a new go
  abandon them. The time is the waiting list's (`Waiter.due`, passed over by `Ledger.turn`): a wait is no timer and no
  activity of the workflow. An attempt (`DatasetStatus.attempts`, never set back in a round) names its job key, its
  reservation, its workspace, its build directory and its entry (`job_key`, `turn_key`, `_stage_workspace`,
  `failed_marker`), and stages only the binding the round read (`REBOUND`). A cap that ends a root's work does not
  fail a row with an attempt behind it (`_wait_out`). A board row names the host its dataset waits for (`host`): the
  page links it from there. A failed dataset is sent back by the buffer's `retry` action (the page's *Try again*, the
  repair agent for the causes `passing` and `service`), which names the record and the job that failed: buffer-api and
  the workflow (`_send_back`) both refuse one whose job is not the failed row's, since a board row does not move the
  buffer's revision. Anything new that fails a stage decides in `_stage_failed` whether another attempt could pass;
  anything new that names a stage job takes the attempt; a new place where a round waits or ends says what becomes of
  the parked rows.
- **A buffer round's progress is its state, and a run holds one round.** Temporal ends a run whose history holds
  51,200 events. A dataset's row (`DatasetStatus.step`, `tries`, `job_id`) says what it holds, and the next step
  follows from the row alone (`_step` in `mia_buffers/workflows.py`): `read_bindings`, `reuse_stages`,
  `await_turn`, `start_stage`, `await_job`, `finish_stage`, each of which can run again as a whole and writes
  the board row and the entry of what it changed. A run hands its round to a new run at 10,000 events or 10 MB
  (`_hand_due`, `_hand_over`), wherever a round waits and without waiting for a job, and the new run works each
  dataset from its row. Every `go` begins its round in a new run (`own_go`), and the actions a run has read and
  not answered go on in its state (`_hand_on`, the one place a `MiaBuffer` run continues as new). So a new step
  of a round is an activity that can run twice, records what the dataset holds on its row before the next is
  issued, and is parked while a run hands over (`_unless_handing`); a new queue or flag a round needs across a
  handover is a field of `BufferState`, and a new place where a round waits asks `_hand_due`. A patch that a
  later round of the same run must be asked anew names the round in its id (`round-steps <round id>`): Temporal
  answers a patch once for a run. The state is one payload whose size follows the number of datasets and
  nothing a round does: the plan refuses a pool over `MAX_POOL` datasets, and a row says what comes next and
  holds no text and no history. The board's row has the reason and the job (a whole-board write names statuses
  only, and buffer-api keeps the reason and job of a row that has the status), the timeline every entry, and
  what the round decides by is the typed `DatasetStatus.why`, never the words of a reason. A row names its one
  job until the result of its pass linked it (`in_pass`). Anything new
  that a row would keep per job, try or rebuild goes to the board or the timeline. A round that reads its pool
  from its plan (`write_plan`, `read_pool`) names no dataset where its state leaves the workflow (`_out`: a
  handover, a stage write, the status query): the rows are numbers by position (`pack`, `unpack`), only a
  dataset that holds a reservation or a job is there in full, and a run that takes the round over watches
  those jobs before it reads the pool (`_load`). A new field of a row gets a number at the end of the row, a
  new word the next number of its table, and anything new the state names datasets or groups by is a list of
  positions. Such a round's activities take and answer positions wherever a call can name more than a page of
  datasets (`mark_positions`, `write_turns`, `await_turns`, `assess_pool`, `fail_positions`, `revoke_positions`,
  `missing_places`), and a text about many datasets or groups names the first 20 and counts the rest
  (`status.listed`). Every collection that crosses Temporal (a field of the state, an argument or an answer of
  an activity the round calls, a signal, the query) is in the list of `tests/test_buffers_state.py` with what
  bounds it and is held under 1 MiB for 10,000 datasets: a new one is added there, by position or by page, and
  an activity that a round from before still calls keeps its shape while the new shape gets a new name. A round
  that holds no
  version retires the versions a lost run left at `sourcing` or `staged` before it plans.
- **A buffer reads what its crops touch.** No job of a buffer round downloads a record or a file ahead of its reads: the
  stage job is online and its readers decide (`io.open` by range, `io.fetch` whole), within `limits.job_bytes`: what
  writing a kept crop reads is read when the crop is kept, so a stage that reaches the cap writes the crops it kept and
  never fails for it. The plan estimates what a stage writes and never what it transfers, which follows the
  dataset's reader and its source's compression: anything new that predicts a transfer measures it from the
  dataset's job records. Every coarse level is reduced by the harness from the array the
  binding names, the same way for every dataset, unless the definition asks for the source's levels
  (`sampling.use_source_multiscales`): the rule of a dataset whose prepared row holds scales (`raw_scales`) then says
  `use_source_multiscales`, the harness takes a level from the scale the source stores at exactly the level's factors,
  as stored, and never reduces a scale further. Anything new that takes voxels
  the source made in place of the harness's is asked for by the definition and is in the rule, so its artifacts are
  apart from the others'. `check_quota` looks at what the raw cache holds, never at a record's size upstream, and the
  raw quota is where staging waits and the keeper evicts, not a ceiling (one record's path and the caps:
  the Reference, Sourcing on demand). A raw cache on disk is `ready` whatever it holds (`raw_asset`): the
  record's lock, not the row, says a job is writing. Anything new that transfers data is sized by what the planned crops
  touch; the one read beyond them is a filter's test of a draw it rejects, within the same cap.
- **A chunk holds what its crops cover, and the rule says which arrays are gathered.** A stage reads from the
  source the box of each crop at each level and writes a chunk once, with the parts of it that crops cover and
  the fill value beside them: only a planned sample's region is the source, and the reader takes it from the
  starts the descriptor names, never from its centre. Crops are placed at random, each by itself, and may
  overlap: nothing places them on a grid. Where a read costs a plane, the crops of a volume come from as few
  planes as hold them, and where it costs a frame of a time series, from as few frames. That is decided by the
  rule (`gather` and `gather_frames`, from the prepared row's `raw_access`, in `plan.gathered` and
  `plan.gathered_frames`), never by the access an opened array reports in a job: a reader may report another in
  the next one, and two jobs of one artifact must place their crops alike. A round pinned to a harness that reads
  whole chunks gets neither (`jobspec.parts_round`). Anything new that reads a staged volume reads planned
  samples; anything new that decides where crops fall puts what it decides by into the rule.
- **Only the keeper deletes.** The buffers worker's `MiaCacheKeeper` is the only code that removes anything under
  `raw_root` or `staged_root` (and takes the record's lock first); buffer-api never deletes. The one exception: a
  stage's worker removes its own job's `.building-*` directory when another job saved the same artifact first, a
  directory nothing else can name. A round registers a pyramid, one it staged or one it found on disk, under the
  same lock (`_stage_held`), and `register_dataset` renews the lease before and after it writes: a pyramid is
  never evicted between a round's look and its reference. Anything new that references a staged artifact holds
  the record's lock while it does. A buffer references the pyramids it serves from and never a record's raw
  cache: only a stage reads one, so it is free for the keeper as soon as its record has a pyramid, however
  lately it was used (`free_assets` in `mia_buffers/keeper.py`), and a later stage reads the source again. A
  raw cache that holds a file a person placed is never evicted. Anything new that needs a record's download to
  stay takes the record's lock or keeps a round open on it: it adds no reference.
- **A copy that jobs read is given out by the function that makes it.** The snippets, their catalog, the harness
  and the dataset catalog are extracted once per commit (`Layout.copies()` names the four directories). The
  functions that return one (`snapshot`, `snippets.catalog`, `harness_snapshot`, `catalog_snapshot`) note the use
  on the copy's directory (`kept` in `mia_data/jobspec.py`) and make a copy that is missing, and the keeper
  removes one that was given to nothing for `COPY_DAYS`, under the commit's lock, and none before uses were
  noted for that long. So nothing mounts or reads a
  copy by its path alone: anything new that needs one asks the function, each time it submits a job or reads.
- **A staged artifact is saved by the worker's rename and never written again.** Stage jobs write
  `.building-<artifact>-<job key>`; a rebuild lands under the same id through the same rename. A rebuild may hold
  other crops than the build before it (its draws end at the job's byte cap), so an artifact has one list of
  candidates: the registration of a volume gives it to every buffer that holds the artifact and removes their
  frozen lists in the same write (`Ledger.put_volume`).
- **An artifact id is a recipe hash.** Binding, levels key, voxel size, the harness's staging version and plan
  digest. The levels key is a record's, and names its crop's size beyond y and x (`p256-z32-l1-2-4`). The staging
  version is one value in the harness (`STAGE_VERSION` beside `stage.py`), which a round
  pins with the commit: a harness commit that leaves it alone restages nothing, and a volume's commit and env
  digest only record what wrote it. A harness change that makes `harness stage` write other arrays, levels or
  layout for the same inputs changes the staging version, and its guard test (`test_stage_version.py` in the
  harness) fails until it does; every volume then restages.
  Changing how the harness derives samples (`plan.py`) changes plan digests, so every volume restages; a buffer that
  re-registers a volume under a new artifact loses its frozen eval lists by design. The plan digest holds the
  record's crop count, its weight's share of `sampling.crops` rounded up to a power of two (`plan.crops_for`):
  change that rounding and every pool change restages every record. A definition's `sampling.filters` are in
  the rule only when it has some, and a crop's `size` only when it is deeper than a plane: never write an empty
  `filters` or `size` key, or every buffer restages.
- **A crop has a size per axis, a volume one cut, and a round's plan says the buffer's shape.** A record's crop
  is the patch block of its dimensionality (`Spec.crop_size`), and the blocks a definition selects name one
  number per axis (`spec.shape_errors`, asked where a definition is saved and planned, never by the loader). A
  pool may hold several dimensionalities, and every sample has the buffer's axes (`Spec.axes`: they follow the
  selection, never the records that fit). The plan names the axes, the sizes and the tensorizer at its top, and
  `create_buffer`, the levels keys and the artifact ids read the plan, never the definition or the live
  configuration. A volume is cut once into one range per split (`register._split_ranges`, byte for byte the
  harness's `plan.split_ranges`: change one and the other, and the outputs both repositories pin), and
  buffer-api refuses a candidate that reads outside its split's range at any level (`sampler.misplaced`). A
  round pinned to a harness that stages plane crops only is a plane round at every step
  (`jobspec.plane_round`): anything new that depends on what the harness can stage asks that function, never
  the time of a restart. Levels scale z where a crop is deeper than a plane, and never time.
- **Time is an axis, and along it the plan reads the binding, never the record.** A time series is one array
  with a `t` axis, read a frame at a time; a block that names `t` gives crops of that many frames, the same
  frames at every level, and one that names none gives crops of one frame from any frame (the frame is in the
  sample's `plane`). What frames a dataset serves is what its binding reads: the fit, the weight and the
  estimates along t come from the prepared row's `raw_shapes`, one frame where a bound array has no t or the row
  holds no shapes, whatever the record says (`plan.fit`, `plan.positions`). A dataset bound to one time point
  stays prepared and serves that time point; a Restart binds it as a series (`prompts/match.md`,
  `prompts/advise.md`), under a new binding hash. A round's pin names the axes its harness reads
  (`BufferPins.axes`, from the harness's `AXES` file): one whose harness reads no time (`jobspec.time_round`)
  plans no dataset whose row has a t and no size along t, and `read_binding` refuses such a row again when the
  round stages. Anything new that depends on a time axis asks `time_round`; anything new that counts frames
  counts the bound arrays'.
- **The plan refuses what is already known; only the stage job knows what a filter keeps.** A dataset that its
  record or its registry row says cannot be staged under the definition is out of the plan with the reason
  (`plan.fit`: no array that holds the footprint, no voxel size, under a `labelled` filter no label on such an
  array), and the designer's plan says the same before a round exists. A record that gives no array shape can
  still be started, and is planned from the shapes its prepared row holds (`plan.with_measured`). A new check
  of that kind goes there, with the fact it needs on the prepared row (`mia_data.publish.prepared_row`), never
  into sourcing.
  `sampling.filters` (`content`, `labelled`) are tested by the stage job on each draw, the labels over its whole
  footprint (the coarsest level's box) before the raw's full-resolution box; a rejected draw is drawn again until
  the count, 2000 rejections in a row or the job's byte cap. The plan's crops are then an upper bound (`up to`),
  stage.json's `selection` says what was kept and what ended the draws (`ended: byte_cap`), registration scales a
  short volume's weight by staged / wanted, and the record's servable line names the shortfall. A new filter is a function in the harness's `filters.py` and an
  entry of the grammar (`mia_buffers/spec.py`); it adds no planner estimate and hands no share to another volume.
- **A buffer never asks mia-data for a dataset; a preparation request does.** `MiaBuffer` fails an unprepared
  record; `MiaPrep` sends each dataset a `go` through buffer-api (worker token, the request's root, a key per
  round and record) and follows it through the registry. Nothing opens or labels an issue in the datasets repo.
- **The page holds no token.** Its buttons call `action` routes: no token, JSON only, this origin only, checked
  against the stage table. Every other route the page needs is a read route (`tests/test_buffers_ui.py` enforces
  it). An action can ask a workflow to do something; it cannot write what a workflow found, which stays behind the
  worker token.
- **The page has no build step.** `mia_buffers/ui/` is `index.html`, `app.css` and ES modules the browser loads as
  they are. A module imports only modules above it in the table of the Reference (The page), never in a
  circle; the tests import the modules under node, so a module must not touch the DOM when it is imported beyond
  what `dom.js` does. What a job or a record wrote is inserted as text, never parsed as HTML.
- **A host is approved for one dataset or for all.** An approval is a row of the ledger's `host_approvals`: a host or a
  pattern, the dataset it is for or none (for all datasets), who approved it, when, and on which dataset, request or
  buffer. Only buffer-api writes the table; a withdrawn approval stays as a row whose state is `withdrawn`. Brokers read
  `<csub.policy_dir>/broker.toml`, generated from the operator's `csub.base_policy`, every approved row and the package
  hosts (by buffer-api after each change, and by `mia up`, which reads the ledger and never writes it); nothing writes
  the operator's `broker.toml`. The broker checks every job against the same list, so the worker keeps a dataset to its
  own hosts: a dataset's job gets a host only when buffer-api answers that it is `usable` for the job's dataset (allowed
  by the base policy, a package host, or approved by a row for all or by the dataset's own), and a worker that cannot
  ask buffer-api fails and is retried, never falling back on the policy file. csub lets a job that is given a name reach
  every name under it. A person approves a host on a dataset's Hosts card, on the Hosts page or in the dialog of a
  start, for the dataset or for all, and may approve any host or pattern for all datasets, needed or not; nobody
  approves an IP, or the deployment's own host or a domain above it (`HostCheck.never_approved`). With `network.auto_approve`, buffer-api approves for one dataset the exact names it
  needs, when a run of it starts and when one of its jobs is refused a host. Of the refused hosts that the dataset's
  record does not name it approves at most five, counting such hosts approved by `auto` or withdrawn (the record's own
  hosts do not count, and a withdrawal frees no place), and it never approves a pattern, a
  host a person withdrew for the dataset or for all, or a domain above one. A host that names a server per
  download is approved as a pattern `*.<domain>`: the agent that is refused (the match agent, else the next round's
  debugger) asks for it, buffer-api keeps it only for a dataset whose jobs were refused a name directly under that
  domain, the generated policy holds the pattern and its domain, and a job gets the pattern for the harness and the
  domain for csub (`csub_hosts`). A job that is refused a host notes it for its dataset, and a round that stops over
  hosts writes them as `host_stop` in the dataset's data. The repair agent resumes the dataset once each of those hosts
  is approved for the dataset, never merely because none waits; until then a request sends that dataset no `go` once it
  has stopped. A GitHub host is a host like any other. autodev grants a host only to the reader's job of an issue
  that names it, and a round names on its snippets issue only hosts that are `usable` for its dataset. A round asks for no reader whose job could reach none of its
  record's files: it ends `blocked` naming the host to approve (`NoReachableFiles`, raised where the issue's host line
  is written). `policy_dir` is under home, apart from every directory a worker sandbox binds read-write, and its
  `broker.toml` is not the base policy file; `mia up` also refuses a ledger directory that a worker sandbox binds
  read-write.
- **The buffer client is a package of its own on PyPI.** `mia-buffers` (`client/pyproject.toml`) is
  `mia_buffers/__init__.py` and `mia_buffers/client.py` alone, with the harness (`mia-harness`) as its
  dependency: neither module imports another of this repository, and what a trainer's environment needs is a
  dependency there, never one of the server's. `pixi run pypi-build` and `pixi run pypi-upload` publish it.
- **A model key is a file in a directory of its own, never a job's environment.** An installation with a
  `gateway` block gives its agent jobs every model through the gateway: the job runner alone adds the key's
  directory and Claude Code's, read-only, and the gateway's host, last in the request (`through_gateway` in
  `autodev/jobs.py`), and the job's command reads the key from the file. csub writes a request's `env` onto
  command lines that every account on a node can list, so no secret goes there. No other job is given the key
  or the gateway's host, no job is given a vendor's host, and the policy permits no agent mode
  (`mia up` checks all of it: `gateway_problems`, and the policy it generates refuses a base policy that opens
  such a host). Anything new that needs a model is an agent job and gets it
  this way; anything new that needs another secret gets a file in a directory of its own.
- **Output of sandboxed jobs is untrusted.** Read it with `read_untrusted`, reduce it to a small typed result,
  `neutralize` it before posting to GitHub.
- **The harness keeps promises to every dataset; a snippet knows one source** (mia-snippets SPEC §0). No agent can
  repair the harness, so it holds only what every dataset needs: which pixels are needed, what is written, the
  independent checks, the limits and generic transport. A format's variants, one dataset's files and one host's
  quirks go to the snippet, the binding, a rerun or the debugging round's advice, never into the harness. A harness
  change is proposed only when every dataset needs it, nothing outside the harness can do it, and it is small and
  testable without a real host. A harness defect is the harness breaking one of its own promises (asking a reader
  for more than it needs, reporting what it did not check, letting a limit through), not a file it cannot read.
- **A harness change reaches prod through dev's fork.** Dev's `github.snippets_repo` is a fork of prod's
  mia-snippets, and dev's harness checkout is a clone of the fork. Harness work, and a snippet written by hand,
  is committed on the branch `dev` of the snippets working checkout, which starts from the prod repo's `main`.
  To run it, `dev` is merged into the fork's `main` and that is pulled into dev's harness checkout: a dev round
  pins it and tests it. When it is ready for prod, `dev` is opened as one pull request against the prod repo,
  merged, and pulled into prod's harness checkout, before any release of this repository that needs it. Merges
  are merge commits, never squashes, so the same commit is on both sides, and the prod repo's `main` is merged
  into `dev` and into the fork's `main` after each. The fork's `main` also holds the snippets dev's autodev
  wrote, so it is never sent to the prod repo whole: one of them goes to prod by being picked onto `dev`. This
  repository has no fork: its work is on `dev`, which dev's checkout is on (Where work goes).

## Style

Descriptive names (no single-letter attributes), a plain-language line on each module, class and non-obvious
method, type hints on object parameters, line length 120. Mark deliberate shortcuts with a `# ponytail:` comment
naming the ceiling and the upgrade path. Comments and docs say what the code does, never what it replaced or how
it once worked; dated specs and plans are the record of that.
