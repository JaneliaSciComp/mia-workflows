# MIA: a buffer round whose history follows its jobs and is renewed while it runs — Spec

**Status:** v0.6 · 2026-12-24 · approved 2026-12-24 with the defaults of §10; steps 1 to 6 of §9 are built
(§12), the check on dev (step 7) is owed. v0.6 took in a review of the build: the state says what comes next
and holds no text and no history (§13). v0.3 took in a review of v0.2, whose five
findings were each checked against the code and hold, and its rule that every round begins in a run of its
own, whatever the history's length (§5.6). The findings: a start that runs again must find its job before it
checks anything, and the ledger must say whether a reservation is open (§5.4); an `await_turn` that outlived
its run must be refused (§5.3); the waits get a queue of their own (§5.3); the waiting list is the ledger's
and is never sent whole twice (§5.3); and the plan refuses a pool its state cannot hold (§5.10). v0.2 took in a
second design, read on
the user's word (2026-12-24): a round's progress is kept in the workflow's state and the round goes on in a
new run whenever its history is long, so no pool is too large for a history; the child workflows and batches
of v0.1 go, and with them every message between runs. From v0.1 stay the coarse steps, the wait as an activity
that asks, and the single limit for jobs at once. The direction is the user's (2026-12-23): a real fix, no
held connection for the wait. What is marked *call* is the author's, and §10 lists the decisions that are the
user's to make. Rests on the [host slots](2026-12-18-host-slots.md) spec, whose §5.2 (who may take a slot)
stays as it is and whose §5.3 (waiting) this spec replaces for buffer rounds, and on the
[finished weight](2026-12-06-finished-weight.md) spec (the staged gate opens while jobs run).

## 1. Intent

A buffer's workflow runs every step of every dataset of a round in one Temporal run. Temporal records each
step in the run's history and ends a run whose history holds 51,200 events or 50 MB. A round over 299 datasets
wrote 45,800 events, so the next round in the same run ended it, with every job in flight.

Three things are wrong, and each gets its own fix:

- **A dataset costs far more history than the work it does.** One stage job is 16 recorded steps, and a
  dataset that is told to wait for a slot repeats nine of them. So: a dataset is a few coarse steps, and its
  wait is one activity that asks buffer-api until the answer is yes.
- **A round cannot leave its run.** Where each dataset stands is held by a running coroutine, which no new run
  can take over. So: where a dataset stands is written in the workflow's state, and the next step follows from
  the state alone.
- **A history is used up and never renewed while a round runs.** So: a round goes on in a new run whenever its
  history is long, at any point, without waiting for a job to end.

The design holds to one sentence: neither the size of a buffer's pool nor how long a round takes decides
whether the round fits in a Temporal history.

## 2. What happened

On the production installation, 2026-12-21 to 2026-12-23, one buffer of 299 datasets:

- The round of 2026-12-21 ran 299 stage jobs and wrote about 45,800 events, 17,016 of them in its first hour.
  It rested at `staged`.
- On 2026-12-23 a Restart (`go`) at the gate started the next round. A run goes on in a new history only when
  nothing is queued, and the `go` that ends a round is itself queued, so the round began in the old run. It
  wrote 5,399 events in 90 seconds and Temporal terminated the run at 51,202: "Workflow history count exceeds
  limit."
- The buffer sat at `sourcing` with no run for 2.1 hours until the repair agent started the round again. The
  version the terminated run had created stayed at `sourcing` with 187 volumes registered; nothing retires it.

Where the 51,202 events went:

| What | Count | Events |
| --- | --- | --- |
| activities | 11,072 | about 33,100 |
| workflow tasks (the run waking to act on a result) | 5,726 | about 17,200 |
| timers, signals, markers | | about 900 |

That is 37 activities for each job that ran. By kind: `mark_dataset` 2,537, `read_binding` 1,396,
`check_quota` 1,066, `take_lock` 809, `release_lock` 751, `paused` 689, `prepare_stage` 687, `reserve` 687,
`comment` 447, `read_stage` 405, `slot_room` 364, and 299 each of `submit`, `await_job` and `settle`.

- **The straight path of one dataset is 16 activities:** binding, quota, lock, binding again, board, workspace,
  pause switch, reservation, submit, the wait for the job, the job's report, settle, registration, lock
  release, board, timeline entry.
- **A refused reservation repeats nine of them.** The reservation is asked for last (host slots §5.2), so a
  dataset that is told to wait has checked the quota, taken the lock, read the binding, written the board
  twice, prepared the workspace and read the pause switch. 388 of 687 reservations were refused.
- **339 of the 388 refusals were the round against its own limit.** The round lets `limits.parallel` datasets
  through at once (60 on that installation) and the root's budget allows `max_concurrent_jobs` (20). 49
  refusals named a host.
- **A wait is recorded step by step.** 364 looks for room and 244 `slot_freed` signals, about 11 events each.
- **The wait for a job costs nothing.** 299 `await_job` activities waited for hours each, were handed to a new
  worker 40 times, and are 897 events. Such a wait finds its job by the job's id, and ending it leaves the job
  running.

The second design measured today's workflow against Temporal's test server, with activities that do nothing
and 20 stage slots (its figures, not repeated here):

| 100 datasets | Activities | Events |
| --- | --- | --- |
| all staged | 1,790 | 6,306 |
| all with a pyramid on disk | 1,010 | 3,642 |
| all waiting on a full host, none staged | 1,188 | 4,216 |

So about 800 datasets fill a history with no contention at all, and the note in the code that a sourcing pass
is good for 2,000 does not hold.

## 3. Goals, non-goals, anti-goals

Goals:

1. A round's history follows the jobs it runs, never how long or how often something waited: at most four
   activities for a dataset that is staged, and one for every 50 datasets whose pyramid is on disk.
2. A round goes on in a new run at any point of its life: while it sources, at the staged gate, while
   stragglers finish after the approve, while it rebuilds. Going on stops no job and waits for none.
3. Every round begins in a run of its own. A `go`, an approve, a cancel and a retire at any time end no run
   and are never lost, also not at the moment a run hands over.
4. One limit says how many jobs of a round run at once: the root's `max_concurrent_jobs`, in the ledger.
5. A slot that frees is taken within the time between two asks (30 seconds), with no signal.
6. Restarts lose nothing: every new activity can run again as a whole, and one that runs late or twice does
   nothing its round no longer wants.
7. A pool that is too large for a round is refused when it is planned, with the number, never after it began.

Non-goals:

- Who may take a slot, a host's limit and how it is learned (host slots §5.2, §5.5): unchanged.
- The waits of dataset rounds and snippet rounds: unchanged here (§10, decision 5).
- What a stage job does, what an artifact is, what the board and the page show.

Anti-goals:

- No run waits for its jobs to end before it hands over.
- No child workflow, and no message between runs.
- No held connection between a worker and buffer-api (web socket, long poll).
- No second place that decides who gets a slot, and no slot count kept by a workflow.

## 4. Approaches

- **Continue as new inside a round, with today's steps** (built on 2026-12-23 and removed the same day on the
  user's word; also step 2 of the second design as it was written). A run hands over only once nothing is in
  flight, so it stops giving out stage slots and waits for its longest job, which can be hours. At the 150
  events a dataset cost in §2 and a threshold of 10,000 events that is a stall every 65 datasets. It also
  keeps every refused try, look and wake in the history.
- **Coarse steps and the wait as an activity, in one run** (v0.1 without its batches). About 24 events a
  dataset, so a round of some 1,500 datasets fits and a larger one does not.
- **Child workflows, one per dataset or per batch** (v0.1). The buffer's run still grows with the pool, and
  the shared gate, the day limit, cancel and retire each need messages between the runs. Both designs came to
  the same view: not worth what it costs.
- **Chosen:** the state says where each dataset stands (§5.1), a dataset is a few coarse activities (§5.2),
  its wait is one activity that asks (§5.3), and the round hands over to a new run without draining (§5.5).
  The coarse steps are what makes the state small enough to write down: a dataset holds nothing, a
  reservation or a job.

## 5. Design

### 5.1 Where a dataset stands is in the state

A dataset's row in the workflow's state (`DatasetStatus`) says what the dataset holds, beside its status:

| The dataset holds | Its row says | What the round does next |
| --- | --- | --- |
| nothing, and its binding is not read | status `pending` | reads it (`read_bindings`) |
| nothing, and its pyramid is on disk | the kind of its binding | registers it (`reuse_stages`) |
| nothing, and it is to be staged | status `pending` or a wait | names it to `await_turn` |
| a reservation | which try it is (the reservation's id follows from the job key and the try) | starts its job (`start_stage`) |
| a job | the job's id and workspace | waits for the job (`watch`), then finishes it (`finish_stage`) |
| nothing more | status `servable`, `failed` or `dropped` | nothing |

- **The next step follows from the row alone.** A run that takes a round over reads the rows and issues, for
  each dataset, the activity its row calls for. Each activity can run again as a whole (§5.2), so a step that
  was in flight when the row was last written is simply issued again.
- **A row is written when an activity answers,** before the next one is issued.
- **Only what works has a task.** A dataset that waits is an entry of a list, not a sleeping coroutine. A task
  exists for a dataset that holds a reservation or a job, so at most as many as the root may run jobs.
- **The rest of a round's progress is in the state too:** when the round began to source (its day limit is
  that time plus `timeout_days`, whichever run counts it), the count the board entries' keys use, that a
  person's dropped files were verified, the open stage pass, and the queues of §5.6.

New fields of `DatasetStatus` and `BufferState` have defaults, as every field added to a recorded dataclass.

### 5.2 The steps of a dataset

A round's datasets are worked by these activities and no others. Each can run again as a whole: what it
starts, it starts at most once per key, as the steps inside it do today.

| Activity | For | What it does | Answers |
| --- | --- | --- | --- |
| `read_bindings` | up to 200 datasets | reads each one's binding | per dataset: not prepared, refused, files a person drops, pyramid on disk, to stage (with its hosts) |
| `reuse_stages` | up to 50 datasets whose pyramid is on disk | for each: takes the record's lock, reads the binding again, registers the volumes, releases the lock, writes the board row and the timeline entry | per dataset: `servable`, `gone` (the keeper evicted it: the dataset is staged), lock held (asked again with the next), `failed` |
| `open_turns` | a round that begins to source, or is taken over | writes the round's waiting list to the ledger, or names what joined and left it (§5.3) | the list's generation |
| `await_turn` | the round's waiting list, by its generation | waits until one of its datasets may start (§5.3) | the datasets that hold a reservation now; the datasets whose wait changed kind (§5.4) |
| `start_stage` | a dataset that holds its reservation | looks for its job first (§5.4); then the reservation, pause switch, binding, quota, the record's lock, workspace, submit; writes the board row `staging` | `submitted` (the job), or what kept it (§5.4), with its reservation given back |
| `watch` | a submitted job | waits for the job on the await queue and renews the record's lock, as today | the job's end |
| `finish_stage` | a job that ended | reads the job's report, settles the reservation with what the job transferred, registers the volumes under the lock, releases the lock, writes the board row and the timeline entry | `servable` or `failed`, with the reason, the volumes and the job's workspace |

- **The board is written by the activity that changes a row.** The workflow sends no `mark_dataset`. A status
  the workflow itself decides (dropped at the day limit, abandoned at a `go`) goes out as one `mark_board`.
- **A dataset that is staged costs at most four activities:** its share of `await_turn`, `start_stage`,
  `watch`, `finish_stage`.
- A dataset whose files a person drops waits for the drop as today and is then staged like any other, with no
  host.
- The activities of today (`take_lock`, `reserve`, `mark_dataset` and the rest) stay registered: runs in
  flight replay them (§5.8).

### 5.3 The wait is an activity that asks

**The waiting list is the ledger's.** A round that begins to source writes it once (`open_turns`): for each
dataset to stage, its reservation id, its hosts, its weight and the address its job's record will have. After
that the workflow names only what changed: a dataset that joined (a drop arrived, a pyramid was `gone`, a
start was kept) and one that left (dropped, abandoned). A dataset that is given its reservation leaves the
list by that. So the list is sent whole once, and what a round writes about its waits grows with the pool,
not with its square: a list sent again at every grant would be two million entries for 2,000 datasets.

**`await_turn` is given the list's generation and nothing else.**

1. Every 30 seconds it asks buffer-api for the round's turn (`POST /budgets/<root>/turn`, worker token),
   leaving out the datasets that could not start now (§5.4).
2. buffer-api takes the list heaviest first and, in one transaction, gives each job its reservation exactly as
   `reserve` would: the root's caps and a slot on every host, all or none, by the order of host slots §5.2.
   A job that gets none is noted as waiting, with the time, as a look notes it today.
3. The answer says of each job what its reservation is: `open` (given now or before), waiting, or `closed`
   (it was given and has ended, §5.4).
4. The activity heartbeats after each ask. It returns as soon as a job's reservation is `open` or `closed`,
   and names all of them.
5. The workflow starts each `open` one (`start_stage`), gives each `closed` one its next try, and calls
   `await_turn` again.

**An activity that outlived its run is refused.** Temporal's cancel reaches an activity at a heartbeat, and
the SDK sends heartbeats no more often than it must, so a cancelled `await_turn` can ask once more after its
successor began, or after its round ended.

- A list has a generation, a number the workflow keeps in its state and raises with every `open_turns`: at the
  start of a pass, at every change of the list, and when a run takes the round over.
- The ledger holds the highest generation it was given for a round. It answers an ask of a lower one with
  `stale`, gives it nothing and notes nothing, and the activity ends. An ask of the current one can be
  repeated: it gives what is free and says what is open.
- A pass that ends closes its list (`open_turns` with no datasets and the word that it is closed). The ledger
  drops the round's notes, frees every reservation of the list that is open and was never started, and
  refuses every later ask of that round.
- A run that takes a round over opens the next generation with the datasets its state holds as waiting. A
  reservation the old `await_turn` was given and never reported is `open` in the first answer, so the new run
  starts it.

**The waits have a queue of their own.** `watch` renews the lock of a running job, and nothing may keep a
job from its watcher. `await_turn` runs on a third queue of the worker with its own number of places
(`max_turns`), never on the await queue: however many rounds wait, and however old and new activities overlap
at a handover, every job that runs has its `watch`.

What follows from it:

- **No refused try.** A dataset does nothing until its reservation is given, so the nine repeated steps and
  the collision of §2 cannot happen.
- **An ask is free.** Temporal records an activity's start and end, never what it does between them or how
  often a worker took it up again. A round that waits weeks on a full host writes nothing.
- **It survives a restart of either side.** A stopped worker hands the activity back and the next one asks
  for the same generation. While buffer-api is down the activity goes on asking.
- **The repair agent reads a wait.** Every ask renews the notes, so a waiting round always has a note fresher
  than the 25 minutes a note lasts.
- **No wake.** A note written for a turn names no round to tell. Where the job that comes next on a host
  has such a note, buffer-api tells nobody: that round asks within 30 seconds.

### 5.4 The slot comes first, and a wait still holds nothing

Today a dataset takes its lock first and its reservation last. Here the reservation comes first, because it
is what the dataset waits for.

- **A dataset that waits holds nothing:** no lock, no reservation, no workspace.
- **`await_turn` asks only for a dataset that could start.** Before each ask it looks at the record's lock and
  at the raw cache's quota, both on the worker. A dataset whose lock another owner holds is `waiting-lock`, one
  whose stage the quota keeps is `blocked`, and neither is asked for. The board rows are written by the
  activity. So a wait for a lock or for the quota writes nothing either.
- **The workflow hears of a wait's kind only when it changes.** The staged gate opens over a dataset that waits
  for something outside the round (a lock, the quota) and not over one that waits for a slot. So `await_turn`
  also returns when a dataset moved between the two, at most once in ten minutes.

**The ledger says what a reservation is.** Today a reservation id the ledger knows answers `ok`, whether the
reservation is open or was closed long ago, and the repair agent closes one that has no job record after 30
minutes. That is right for a repeated call and wrong for a start that comes late. So the ledger answers one
of three: `open`, `closed`, or unknown. A reservation's id is its job's key and the number of the try, and no
id is asked for again once it was given: a dataset whose reservation is gone takes its next try under the
next id. Its job key and its workspace stay the same.

**`start_stage` looks for its job before it checks anything.** In this order:

1. **Is there a job under this key?** If the cluster or the workspace knows one, the activity answers
   `submitted` with it and touches nothing else. A start that ran before, submitted and lost its answer must
   never give back the reservation of a job that runs, whatever the quota or the pause switch say by now.
2. **Is the reservation open?** If the ledger says `closed` or unknown, nothing is submitted and the dataset
   takes its next try.
3. **May it start?** The pause switch, the binding, the quota, the record's lock, each once. Kept by one of
   them, the activity gives the reservation back and says why; the dataset waits again.
4. **Workspace and submit,** at most once per key, and the board row `staging`.

**A reservation given back was never a job.** Today's `settle` closes a reservation and leaves the root's
count of jobs launched as it is, which is right for a job that ran. A reservation that is given back unused
is released: its slots are freed and its place in the root's `max_jobs` and in what the root reserved is
undone. A dataset that is kept by a lock ten times has launched no job.

**A reservation is held without a job only for the length of `start_stage`.** One whose `start_stage` never
ran (the worker stopped between the two) is closed by the repair agent's rule for a reservation with no
record (host slots §5.4), and the start that comes after finds it `closed` (step 2).

### 5.5 A round goes on in a new run

- **When.** A run hands its round over once Temporal suggests it or the run's history holds 10,000 events or
  10 MB, whichever comes first. *call*, decision 1.
- **How.** The run issues no further activity. The short ones in flight (`read_bindings`, `reuse_stages`,
  `start_stage`, `finish_stage`, a stage write) answer within seconds to minutes and their rows are written.
  The run then continues as new with its state. It waits for no job: the `watch` of each running job and the
  `await_turn` are left as they are.
- **What the new run does.** For each dataset, the step its row calls for (§5.1): a `watch` for every job that
  runs, found by the job's id, and the next generation of the waiting list with its `await_turn` (§5.3). It
  writes no stage and creates no version again; it goes on at the stage the state names.
- **What an activity does when its run has ended.** Temporal cancels it at a heartbeat, which can be a
  minute later. A cancelled `watch` leaves its job, the record's lock and the reservation as they are. An
  `await_turn` of the old run is refused by the ledger from the moment the new generation is open. A job is
  killed only by the workflow, when a round is cancelled, as today.
- **A cancel or a retire while a run hands over** is in the queue the new run reads (§5.6). It ends the round
  as it does today: the jobs are killed, the list is closed, which frees the reservations that were never
  started, and the rest unwinds.
- **The lock is not left alone.** The old `watch` renews the record's lock until its heartbeat is answered
  with the cancel, and the new one renews it from its first poll. The lock's lease is 15 minutes.
- **The same in every place a round waits:** while it sources, at the staged gate, while stragglers finish
  after the approve, and while a serving buffer rebuilds missing pyramids. A rebuild's datasets are rows like
  any other and are worked by the same steps.
- **A stall of seconds, not hours.** No slot is closed and no job waited for.

At about 24 events a dataset, a run hands over every 400 datasets or so, and the new run begins with about
three events per running job.

### 5.6 A run holds one round, and no action is lost when a run hands over

**Every round begins in a run of its own.** A run that accepts a `go` does not start the round: it continues
as new with the `go` in its state, and the round is the first thing the new run does. This holds wherever the
buffer rests (`new` after an earlier round, `plan-review`, `stopped`, `cancelled`, the staged gate, `serving`)
and however short the run's history is. Only a workflow's very first round runs in the run that was started
for it. So no round ever begins in the history of the round before it, which is what ended the run of §2, and
a round's history in Temporal is that round's alone. The cost is one handover per round. The limit on rounds
per run (`MAX_ROUNDS_PER_EXECUTION`) goes: a run holds one.

**The queues are in the state.** The queues of a buffer's workflow (`go`, approve, cancel, retire, lifecycle)
are kept in its state, and the state is what a run hands over, at a round's start and at a handover within a
round (§5.5) alike. A signal that arrives while a run ends is in the state of the run that takes over or is
answered by the one that ends: Temporal fails a continue-as-new that a signal overtakes, and the task runs
again with the signal in the queue.

### 5.7 One limit for the jobs at once

`limits.parallel` is not read by a round that works in coarse steps. The root's `max_concurrent_jobs` is the
limit, checked in the ledger with every reservation, across rounds. Nothing in a workflow counts stage slots.

### 5.8 Runs in flight

The new shape is behind `workflow.patched("round-steps")` where a round begins to source. A round that began
without it ends as it began, and its activities, its signal `slot_freed` and buffer-api's wake stay for it and
for the dataset and snippet rounds. The new path has replay fixtures of its own, one of them the history of a
run that took a round over. New activity results are new dataclasses in `models.py`.

### 5.9 The repair agent and the page

- The repair agent's rules are unchanged: a round with a pending activity or a fresh wait note is at work.
  A round that waits always has both.
- A version left at `sourcing` or `staged` by a run that is gone is retired when the subject's next round
  begins: a round that starts with no version in its state releases every version the registry still holds
  for the subject in those two states (`live_buffers`), as a retire does.
- The page, the board's words and the job records are unchanged.

### 5.10 What it cannot do

- A slot that frees stays unused for up to 30 seconds.
- A reservation can be held with no job for as long as a `start_stage` takes or waits for a worker.
- **The state is one payload, and Temporal refuses a payload over 2 MB.** Measured on the production
  installation with today's state: 128 kB for 298 datasets, 409 bytes a dataset and 49 for the workspace of
  its job. The new rows add a job's id and a try's number; a dataset's hosts and its reservation id are not in
  the state (the hosts are the binding's and the ledger's list holds them, the id follows from the try).
- **So the plan refuses a pool the state cannot hold.** The limit is a number of datasets (`MAX_POOL`), set
  so that the state of that many, with the longest names and reasons the system writes, is under half of
  Temporal's limit; a test builds that state with the dataclasses as they are and fails when it is larger.
  A definition whose pool is over the limit is refused where it is planned, and the designer's plan says so
  before a round exists: no round begins that could not hand its state over. By today's measure the limit is
  about 2,000 datasets. The upgrade is a state that names its datasets and reads their rows from the ledger.
- Temporal allows 2,000 open activities per run by default. A round's open activities are its jobs at once and
  a few more, far below it.

## 6. What changes and what does not

| | Today | With this |
| --- | --- | --- |
| a dataset's steps | 16 activities, 9 more per refused try | 4, or a fiftieth of one for a pyramid on disk |
| where a dataset stands | in a running coroutine | in the workflow's state |
| the wait for a slot, a lock, the quota | looks, timers and wakes in the history | one activity that asks every 30 seconds |
| jobs at once | `limits.parallel` and the root's cap | the root's cap |
| reservation and lock | lock first, reservation last | reservation first, lock at the start |
| a history that is long | ends the run | the round goes on in a new run, with its jobs running |
| a reservation the ledger knows | answers `ok`, open or closed | `open`, `closed` or unknown; one given back unused was no job |
| a pool too large for a round | ends the run midway | refused at the plan, with the number |
| a round's run | the run of the rounds before it, up to twenty | a run of its own, always, with the queue in its state |
| who may take a slot, host limits, artifacts, the board, the page | | unchanged |

## 7. Constraints

- `AGENTS.md` says that a job takes its host slots last and that a refused job gives its lock and stage slot
  back. For a buffer round both sentences change with the build (§5.4); for dataset and snippet rounds they
  stay.
- One writer per raw cache: `start_stage` takes the record's lock before it submits, `watch` renews it, and
  `finish_stage` registers under it. A pyramid on disk is registered under the lock too (`reuse_stages`).
- A worker is stopped, never killed: `await_turn` and `reuse_stages` have a heartbeat timeout and carry
  `@heartbeats`.
- Workflow code is deterministic: what a run does next is a function of its state.
- Every stage write is awaited. A run that takes a round over writes none.
- buffer-api reads the ledger alone when it gives a turn, never the share.
- `reserve` and `settle` answer as they do today for the rounds that use them (dataset rounds, snippet rounds,
  buffer rounds in flight). What a reservation is, and the release of one that was never used, are new answers
  beside them.

## 8. Tests and the check on the installation

Tests, each named after what it holds:

- The ledger gives a list of jobs their reservations in order, all or none per job, and notes the rest; an id
  it knows answers `ok` again; a note the list no longer names is dropped.
- The ledger answers a reservation as `open`, `closed` or unknown; one released unused frees its slots and
  leaves the root's jobs launched and reserved cost as they were before it.
- The ledger refuses an ask of a generation below the round's highest, and every ask of a round whose list is
  closed; closing frees the list's open reservations that were never started.
- `await_turn` asks until one is given, leaves out a dataset whose lock is held or whose quota is full; one
  that is answered `stale` ends and has changed nothing.
- **`start_stage` that submitted and lost its answer, run again with the quota full and the pause switch on,**
  answers the job and keeps the reservation.
- `start_stage` whose reservation the repair agent closed submits nothing.
- `start_stage` kept by the lock, the quota or the pause switch releases its reservation; a dataset kept ten
  times has launched no job.
- `finish_stage` and `reuse_stages` run twice settle, register and write their entries once.
- **A buffer of 2,000 datasets runs over several runs** and ends with every dataset settled once: no job
  submitted twice, no registration lost, no reservation left open.
- **A small buffer waits four weeks on a full host** and its history stays under 1,000 events.
- **A round is taken over with jobs running:** each job has one `watch` after the handover, its lock was
  renewed throughout, and it is finished once.
- **The day limit is the round's, not the run's:** a round that handed over on its thirteenth day drops its
  waiters on the fourteenth.
- **An approve, a `go`, a cancel and a retire that arrive while a run hands over** are each answered once.
- **A worker stopped just before and just after a handover** loses nothing.
- **A handover while every place of the await queue is taken:** each running job keeps a `watch` and its lock
  never lapses.
- **An `await_turn` that asks after its round was cancelled** is given nothing and leaves no note.
- **History bytes per dataset:** a round of 2,000 datasets that are given their reservations one at a time
  writes no more bytes of activity input per dataset than a round of 100.
- The state of `MAX_POOL` datasets is under half of Temporal's payload limit, and the plan refuses a pool of
  one more with the number.
- **Every round begins in a new run:** a `go` at each place a buffer rests starts its round in a run whose
  history holds no earlier round, also when the run that took the `go` held ten events.
- A round that starts with no version in its state retires the versions a lost run left.
- The replay fixtures of the new path, and the fixtures there are replay unchanged.

The check on dev: a buffer over at least 300 prepared datasets with one host held to two slots, and the
handover threshold set low enough that the round hands over several times. Measured: events, history bytes and
activities per job, reservations given per ask, the time a freed slot stays unused, the time from the last activity of a run
to the first of the next, and a `go` at the gate and one at `serving`, each of which must begin a new run.

## 9. Build order

1. The ledger: a round's waiting list with its generation, the turn and its route, what a reservation is, the
   release of an unused one, and notes that name no round to tell.
2. The activities `read_bindings`, `reuse_stages`, `open_turns`, `await_turn`, `start_stage`, `finish_stage`,
   and the worker's queue for `await_turn`.
3. The rows of §5.1 and a sourcing pass that works from them, in one run: the staged gate, the day limit, the
   stragglers and the rebuilds over the rows.
4. The queues in the state, and the handover of §5.5 in every place a round waits.
5. A round's first step retires the versions a lost run left; the plan's limit on a pool, with its test.
6. The Reference, the developer guide and `AGENTS.md`.
7. The check on dev.

Left to the builder: how many datasets one `read_bindings` and one `reuse_stages` take, how `start_stage`
finds a job under its key (the cluster, or the job's file in the workspace), whether the quota is asked at
every ask of `await_turn` or less often, and the server's own limits (§5.10) against its settings.

## 10. Decisions for the user (defaults in bold; the user took every default, 2026-12-24)

1. A run hands over at **10,000 events or 10 MB, or when Temporal suggests it**. Lower hands over more often,
   at a cost of seconds each; the limit is 51,200 events and 50 MB.
2. Time between two asks of `await_turn`: **30 seconds**.
3. `limits.parallel` goes for buffer rounds and the root's `max_concurrent_jobs` is the one limit: **yes**. An
   installation that set `parallel` above the cap runs as many jobs as before; one that set it below runs up to
   the cap.
4. The reservation is taken before the lock (§5.4): **yes**.
5. Dataset rounds and snippet rounds keep the look and the wake: **yes, they are not in this spec**. Each waits
   for one job at a time and its history is not at risk. Moving them to `await_turn` would remove the wake and
   the signal altogether; it needs a count of how many such rounds wait at once before it is specified.
6. The plan refuses a pool whose state would be over half of Temporal's payload limit (§5.10, about 2,000
   datasets by today's measure): **yes**. Keeping a round's rows in the ledger, which lifts the limit, is not
   built until a pool comes near it.
7. `await_turn` gets a queue and a number of places of its own (`max_turns`, default **100**).

## 11. Rollout

- One setting is added, with a default: `max_turns`, the waits for a turn a worker runs at once.
  `limits.parallel` is ignored by new rounds and stays valid in `mia.yaml`.
- A definition whose pool is over the plan's limit is refused from the release on; none on the production
  installation is near it.
- A round in flight at the release ends in the shape it began. A buffer that rests starts its next round in
  the new shape.
- Until the release, a Restart of a buffer whose run holds more than about 38,000 events ends the run; the
  repair agent then starts the round again.
- The harness is not changed.

## 12. What the build settled

Steps 1 to 6 of §9. The check on dev (§8, step 7) is not done.

What was left to the builder:

- One `read_bindings` takes 200 datasets and one `reuse_stages` 50.
- `start_stage` finds a job under its key through the job runner (`CsubJobs.find`): the id file the submit
  wrote for the key, else a job the cluster runs in the workspace.
- `await_turn` looks at each waiting dataset's lock before every ask and reads the quota with every tenth, five
  minutes apart. One `await_turn` runs for at most seven days and the round then starts the next. An ask that
  buffer-api does not answer fails the activity, and Temporal starts it again after 30 seconds.

Where the build differs from §5:

- **Every dataset has a task, also one that waits** (§5.1 gave a task only to what works). A task that waits
  costs no history, and each run makes its tasks from the rows.
- **A sourcing pass has a waiting list of its own,** named after the round and the pass (§5.3 spoke of the
  round's list). The gate's pass, the stragglers' and a rebuild's each close the list they opened.
- **The workflow never cancels an `await_turn`.** A newer generation or a closed list ends it at its next ask.
- **The wait for a turn only writes rows.** A refusal by a cap and a drop after the day limit are said by the
  dataset's own task, so the entry is written also when the pass ends in the same moment.
- **After the day limit, a dataset that comes to wait for the quota or a slot is dropped** when it does, as
  one that waited at the limit was. One that waits for a lock is not.
- **A `finish_stage` that runs again holds no lock** (the first run released it). It settles and registers
  nothing and answers that the lock is not the round's; the round registers the saved pyramid through
  `reuse_stages`, under the lock.
- **The patches name their round.** Temporal answers a patch once for a run, so a run whose history holds a
  round from before could never take a plain `round-steps`: the ids are `round-steps <round id>` and
  `own-run <action id>`. `rebuild-steps` (a rebuild of a round that was sourced before) and `lost-versions` are
  plain.
- **An idle run rolls over as before,** on Temporal's suggestion (`_roll_due`): changing that would change
  what a recorded history replays. The 10,000 events and 10 MB of §5.5 hold for a round that works in steps.
- **`MAX_POOL` is 1,000, not the "about 2,000" of §5.10 and §10.** That figure was measured with the rows of
  the production buffer (583 bytes each). The limit has to hold for the longest rows the system writes: a
  record name of 80 characters, a job's workspace of 180, every field set (§13 says what a row holds and
  what 1,000 of them weigh). The buffer of §2 holds 299.
- **What the timeline no longer says:** a dataset that begins to wait for the quota gets no entry of its own
  (its board row says it), datasets dropped together are one entry that names up to 50 of them, and a pyramid
  another buffer staged while this one waited is "staged earlier for this binding and reused" like any other
  on disk.
- **The page** says "waiting for their turn" for a `pending` dataset, with the root's `max_concurrent_jobs` as
  the jobs a round runs at once (`/meta`).

Tests of §8 that were built otherwise, or not at all:

- "A buffer of 2,000 datasets runs over several runs" is 40 datasets with a handover every 150 events.
- "A small buffer waits four weeks" is six hours of waiting that add no event to the history.
- The handover is driven in tests by deciding which run is due, and in the replay fixture of a handover by the
  event its recording woke the run with.
- **Not built:** a worker stopped just before and just after a handover (each activity is tested to run again
  as a whole, the stop itself is not), a handover while every place of the await queue is taken, and the
  history bytes per dataset of a round of 2,000 against one of 100. The check on dev measures the last.

The code a round in flight replays (one coroutine a dataset, the stage slots, the round's looks) stays until
no run from before the release is open; a buffer's run is replaced at its next `go`.

## 13. The state says what comes next

A review of the build (2026-12-24, read on the user's word) found that the state of §5.1 grew with what a
round had done, and each finding held when measured:

- A row kept the workspace of every job its dataset ran, and the state a list of the open pass's jobs. With
  12 rebuilds of each of 1,000 datasets the state was 2,950 kB, over what Temporal takes as one payload.
- The cap on a row's reason counted characters. Temporal's encoding writes up to 12 bytes for one, so 1,000
  rows with reasons at the cap were 2,669 kB.
- The workflow read reasons to decide: which datasets a round abandoned, which were lost with their raw
  cache, what a dropped dataset had waited for. And the whole-board write sent each row's reason and job from
  the state, so they could not simply leave it.

What is built, for a round that works in steps:

- **A row holds no text and no history.** `reason`, `artifact` and `voxel_size_nm` stay empty. A row keeps
  what the next step needs: record, group, weight, status, volumes, the count of rebuilds, the step, the
  tries and the job's id.
- **What the round decides by is one word** (`DatasetStatus.why`): of a dropped dataset the wait it was
  dropped from, of a failed one `go`, `cancelled` or `retired` (abandoned) or `raw-gone`. Nothing reads the
  words of a reason.
- **The board keeps the reason and the job.** A whole-board write names each row's status and no reason;
  buffer-api keeps the reason and job of a row that has the status, and clears both where the status differs.
  A row the board had lost is so written again without its words: the dataset's timeline entry has them.
- **A row names one job, while it matters:** while the job runs, and until the result of its pass has linked
  its record (`in_pass`). The result's `Jobs` line is made from those rows (`Activities._shown`), so the
  state holds no list of a pass's jobs. The review proposed a table of jobs in the ledger; none was needed,
  since a dataset runs one job in a pass. Stage retries will run several, and get the links of the earlier
  tries from each try's own entry.
- **The staged gate's entry takes each dataset's reason from the board** (`staged_summary`), 300 characters
  of each.
- **A round that stops counts:** "nothing to serve: 3 failed, 1 dropped". Each dataset's entry and board row
  say why.

Measured with Temporal's encoding: 1,000 rows with every field at its longest, in a state that also hands
over a rebuild and queued signals naming every record, are 859 kB, under half of 2 MiB
(`test_the_state_of_the_largest_pool_is_under_half_of_what_temporal_takes_as_one_payload`). A typical row is
about 340 bytes. `MAX_POOL` stays 1,000. That no round puts more into a row is looked at with every stage write of
the workflow tests (`fat` in `tests/test_buffers_workflows.py`).

The commands a round issues are the same, so the four fixtures of §12 replay as they were recorded.

Left as it was: the entry of a dataset that became servable is written once for a round, so a rebuild that
succeeds is named by the round's "rebuilt" entry and its job by the board's row.
