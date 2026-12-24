# MIA: a buffer round whose history follows its jobs, staged in batches — Spec

**Status:** v0.1 · 2026-12-23 · draft, not approved, nothing built. The direction is the user's (2026-12-23):
no rollover inside a round, the datasets of a round run in child workflows that each take a batch, what the
round shares stays with the parent, and a wait for a slot is an activity that asks buffer-api, with no held
connection. What is marked *call* is the author's, and §10 lists the decisions that are the user's to make.
Rests on the [host slots](2026-12-18-host-slots.md) spec, whose §5.2 (who may take a slot) stays as it is and
whose §5.3 (waiting) this spec replaces for buffer rounds, and on the
[finished weight](2026-12-06-finished-weight.md) spec (the staged gate opens while jobs run).

## 1. Intent

A buffer's workflow runs every step of every dataset of a round in one Temporal run. Temporal records each
step in the run's history and ends a run whose history holds 51,200 events. A round over 299 datasets wrote
45,800, so the next round in the same run ended it, with every job in flight.

Two things are wrong, and each gets its own fix:

- **A dataset costs far more history than the work it does.** One stage job is 16 recorded steps, and a
  dataset that is told to wait for a slot repeats nine of them. So: a dataset is a few coarse steps, and its
  wait is one activity that asks buffer-api until the answer is yes.
- **One run holds the whole pool.** So: a round cuts its pool into batches and runs each batch in a child
  workflow. The buffer's own run then holds a few events per dataset, and no run grows with the pool.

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
  worker 40 times, and are 897 events.

## 3. Goals, non-goals, anti-goals

Goals:

1. A round's history follows the jobs it runs, never how long or how often something waited: at most four
   activities for a dataset that is staged, one for a dataset whose pyramid is on disk.
2. No run grows with the pool. The buffer's run holds a bounded number of events per dataset (about 8) and a
   batch's run a bounded number in all (§5.6), both far under Temporal's limit.
3. A `go`, a cancel and a retire at any time end no run and lose no action.
4. One limit says how many jobs of a round run at once: the root's `max_concurrent_jobs`, in the ledger.
5. A slot that frees is taken within the time between two asks (30 seconds), with no signal.
6. Restarts lose nothing: every new activity can run again as a whole.

Non-goals:

- Who may take a slot, a host's limit and how it is learned (host slots §5.2, §5.5): unchanged.
- The waits of dataset rounds and snippet rounds: unchanged here (§10, decision 5).
- What a stage job does, what an artifact is, what the board and the page show.

Anti-goals:

- No rollover inside a round: a run never has to drain its jobs to go on.
- No held connection between a worker and buffer-api (web socket, long poll).
- No second place that decides who gets a slot, and no slot count kept by a workflow.
- No message between a batch and the buffer's run for each step of a dataset.

## 4. Approaches

- **Continue as new inside a round.** Built on 2026-12-23 and removed the same day on the user's word. It keeps
  the shape that causes the problem, and a run can only go on once nothing is in flight, so every stage slot
  idles until the longest job has ended, once per 130 datasets or so.
- **One child workflow per dataset.** The buffer's run still grows with the pool (start, end and a slot
  exchange per child), and Temporal allows 2,000 open children per run by default, which is fewer than the
  datasets the production installation has prepared.
- **Stage slots granted by the parent over signals.** Each ask, grant and release is about 13 events in the
  parent's history: the cost moves, it does not go.
- **A held connection for the wait.** One thread of buffer-api per waiter, state to rebuild after a restart
  of either side, against the ruling that buffer-api is one process with threads.
- **Chosen:** the wait is an activity that asks buffer-api (§5.2), a dataset is a few coarse activities
  (§5.1), and a round's datasets run in batches, each a child workflow (§5.4).

## 5. Design

### 5.1 The steps of a dataset

A round's datasets are worked by these activities and no others. Each can run again as a whole: what it
starts, it starts at most once per key, as the steps inside it do today.

| Activity | For | What it does | Answers |
| --- | --- | --- | --- |
| `read_bindings` | a batch | reads the binding of every dataset of the batch | per dataset: not prepared, refused, files a person drops, pyramid on disk, to stage (with its hosts) |
| `reuse_stage` | a dataset whose pyramid is on disk | takes the record's lock, reads the binding again, registers the volumes, releases the lock, writes the board row and the timeline entry | `servable`, `gone` (the keeper evicted it: the dataset is staged), `failed` |
| `await_turn` | the datasets of a batch that are to be staged | waits until one of them may start (§5.2) | the datasets that hold a reservation now; the datasets whose wait changed kind (§5.3) |
| `start_stage` | a dataset that holds its reservation | pause switch, binding, quota, the record's lock, workspace, submit; writes the board row `staging` | `submitted` (the job), or what kept it (§5.3), with its reservation given back |
| `watch` | a submitted job | waits for the job on the await queue and renews the record's lock, as today | the job's end |
| `finish_stage` | a job that ended | reads the job's report, settles the reservation with what the job transferred, registers the volumes under the lock, releases the lock, writes the board row and the timeline entry | `servable` or `failed`, with the reason, the volumes and the job's workspace |

- **The board is written by the activity that changes a row.** The workflow sends no `mark_dataset`. A status
  the workflow itself decides (dropped at the day limit, abandoned at a `go`) goes out as one `mark_board`
  for the batch.
- **A dataset that is staged costs at most four activities:** its share of `await_turn`, `start_stage`,
  `watch`, `finish_stage`. One whose pyramid is on disk costs one.
- A dataset whose files a person drops waits for the drop as today and is then staged like any other, with no
  host.
- The activities of today (`take_lock`, `reserve`, `mark_dataset` and the rest) stay registered: runs in
  flight replay them (§5.8).

### 5.2 The wait is an activity that asks

`await_turn` runs on the await queue, beside the waits for jobs, and takes one place there for a batch,
however many of its datasets wait.

1. Every 30 seconds it sends buffer-api the jobs that wait, heaviest dataset first: each with its reservation
   id, its hosts and the address its job's record will have (`POST /budgets/<root>/turn`, worker token).
2. buffer-api takes the list in order and, in one transaction, gives each job its reservation exactly as
   `reserve` would: the root's caps and a slot on every host, all or none, by the order of host slots §5.2.
   A job that gets none is noted as waiting, with the time, as a look notes it today.
3. The activity heartbeats after each ask. It returns as soon as one job holds a reservation, and names all
   that do.
4. The workflow starts each of those (`start_stage`) and calls `await_turn` again for the rest.

What follows from it:

- **No refused try.** A dataset does nothing until its reservation is given, so the nine repeated steps and
  the collision of §2 cannot happen.
- **An ask is free.** Temporal records an activity's start and end, never what it does between them or how
  often a worker took it up again.
- **It survives a restart of either side.** A stopped worker hands the activity back and the next one asks
  with the same ids; a reservation id the ledger knows answers `ok` and takes nothing, so a grant whose answer
  was lost is given again. While buffer-api is down the activity goes on asking.
- **The repair agent reads a wait.** Every ask renews the notes, so a waiting batch always has a note fresher
  than the 25 minutes a note lasts.
- **A round that stops waiting says so.** When the activity is cancelled or its list shrinks, the jobs that
  wait no longer are named to buffer-api, as the end of a sourcing pass names them today.
- **No wake.** A note written by `await_turn` names no round to tell. Where the job that comes next on a host
  has such a note, buffer-api tells nobody: that batch asks within 30 seconds.
- **The list changes rarely.** Every dataset to stage is known once `read_bindings` answered. A dataset that
  joins later (a drop arrived, a pyramid was `gone`, a start was kept) makes the workflow cancel the running
  `await_turn` and start one with the new list.

### 5.3 The slot comes first, and a wait still holds nothing

Today a dataset takes its lock first and its reservation last. Here the reservation comes first, because it
is what the dataset waits for.

- **A dataset that waits holds nothing:** no lock, no reservation, no workspace.
- **A reservation is held without a job only for the length of `start_stage`.** A reservation whose
  `start_stage` never ran (the worker stopped between the two) is closed by the repair agent's rule for a
  reservation with no record (host slots §5.4).
- **`await_turn` asks only for a dataset that could start.** Before each ask it looks at the record's lock and
  at the raw cache's quota, both on the worker. A dataset whose lock another owner holds is `waiting-lock`, one
  whose stage the quota keeps is `blocked`, and neither is in the list sent to buffer-api. The board rows are
  written by the activity.
- **The workflow hears of a wait's kind only when it changes.** The staged gate opens over a dataset that waits
  for something outside the round (a lock, the quota) and not over one that waits for a slot. So `await_turn`
  also returns when a dataset moved between the two, at most once in ten minutes for a batch.
- **A start that is kept gives its reservation back.** `start_stage` tries the lock once and asks the quota
  once. Kept by either, or by the pause switch, it settles the reservation at no cost and says why; the
  dataset waits again. It then asks under a new reservation id: the ledger answers an id it gave back as
  given, which would be wrong for a second try. Its job key and its workspace stay the same.

### 5.4 A round runs its datasets in batches

- **The buffer's run plans, creates the version and writes the board,** as today. It then deals the datasets
  to stage, heaviest first, into batches of 50, one card at a time, so each batch holds its share of the heavy
  ones, and starts one child workflow `MiaStageBatch` per batch.
- **A batch works its datasets all at once** with the activities of §5.1, and ends with each dataset's last
  status.
- **A batch reports what the gate decides by.** When a dataset of it is settled, or begins or ends a wait for
  something outside the round, the batch signals the parent with the datasets that changed: every change of
  one workflow task in one signal. The parent keeps each dataset's status as it does today, and the staged
  gate, the day limit, the groups' floors and the board entries read it there.
- **What the parent tells a batch:** to leave its waiters, with the status and the reason to give them (the
  day limit drops them, a `go` or a retire at the gate abandons them), and a drop that arrived for one of its
  datasets. A cancel of the round cancels the batches, and each ends what it runs as a cancelled sourcing pass
  does today.
- **A rebuild is a batch.** The datasets whose pyramids went missing while the buffer serves are staged by a
  batch of their own.
- **A batch that fails, fails its datasets and never the round:** each is `failed` with the batch's reason, as
  a dataset is today when an activity gives up.
- **A force stop takes the batches along:** a batch is terminated with its parent.

### 5.5 A round begins in a new run

The queues of a buffer's workflow (`go`, approve, cancel, retire, lifecycle) are kept in its state. Before
every round but the first of a run, the run goes on as new with that state, the queued `go` included, and the
new run starts the round. A signal that arrives while the run ends is in the state of the run that takes over
or is handled by the one that ends: Temporal fails a continue-as-new that a signal overtakes, and the task
runs again with the signal in the queue.

So a round never starts in the history of the round before it, and the run-count limit
(`MAX_ROUNDS_PER_EXECUTION`) goes.

### 5.6 What a run holds

| Run | Per dataset | For 300 datasets | Bound |
| --- | --- | --- | --- |
| the buffer's | about 8 events (the batch's reports), and about 9 per batch | about 2,500 | a round of 5,000 datasets is about 40,000 |
| a batch's | at most 28 (four activities, their workflow tasks, two reports) | about 1,400 for its 50 | under 20,000 with a kind-of-wait change every ten minutes for the round's 14 days |

Temporal also limits the signals a run takes (10,000 by default) and its open children (2,000). At two reports
a dataset and 50 datasets a batch, 5,000 datasets are within both. The builder confirms the server's settings.

### 5.7 One limit for the jobs at once

`limits.parallel` is not read by a round that stages in batches. The root's `max_concurrent_jobs` is the
limit, checked in the ledger with every reservation, across batches and across rounds. Nothing in a workflow
counts stage slots.

### 5.8 Runs in flight

The new shape is behind `workflow.patched("stage-batches")` where a round begins to source. A round that began
without it ends as it began, and its activities, its signal `slot_freed` and buffer-api's wake stay for it and
for the dataset and snippet rounds. The new path has a replay fixture of its own. New activity results are new
dataclasses in `models.py`; `BufferState` gains fields with defaults.

### 5.9 The repair agent and the page

- The repair agent reads a round's batches as the round: a batch with a pending activity or a fresh wait note
  is the round at work, and a `stop` ends the batches with the run.
- A version left at `sourcing` by a run that is gone is retired when the subject's next round begins: the
  round that starts with no version in its state releases every version the registry still holds for the
  subject at `sourcing` or `staged` (`live_buffers`), as a retire does.
- The page, the board's words and the job records are unchanged. The Temporal UI shows the buffer's run and
  its batches, and a dataset's steps are in its batch.

### 5.10 What it cannot do

- A slot that frees stays unused for up to 30 seconds.
- Among the batches of one round, a freed slot goes to the batch that asks next, not to the heaviest dataset
  of the round. Each batch holds its share of the heavy datasets, and within a batch the heaviest asks first.
- A reservation can be held with no job for as long as a `start_stage` takes or waits for a worker.
- A round of more than about 5,000 datasets is beyond what the buffer's run holds.

## 6. What changes and what does not

| | Today | With this |
| --- | --- | --- |
| a dataset's steps | 16 activities, 9 more per refused try | 4, or 1 for a pyramid on disk |
| the wait for a slot | looks, timers and wakes in the history | one activity that asks every 30 seconds |
| jobs at once | `limits.parallel` and the root's cap | the root's cap |
| reservation and lock | lock first, reservation last | reservation first, lock at the start |
| a round's datasets | tasks of the buffer's run | batches of 50, each a child workflow |
| a `go` after a round | the next round in the same run | a new run, with the queue in its state |
| who may take a slot, host limits, artifacts, the board, the page | | unchanged |

## 7. Constraints

- `AGENTS.md` says that a job takes its host slots last and that a refused job gives its lock and stage slot
  back. For a buffer round both sentences change with the build (§5.3); for dataset and snippet rounds they
  stay.
- One writer per raw cache: `start_stage` takes the record's lock before it submits, `watch` renews it, and
  `finish_stage` registers under it. A pyramid on disk is registered under the lock too (`reuse_stage`).
- A worker is stopped, never killed: `await_turn` has a heartbeat timeout and carries `@heartbeats`.
- Workflow code is deterministic: the batches of a round are dealt from the plan's order alone.
- Every stage write is awaited and stays the parent's. A batch writes no stage.
- buffer-api reads the ledger alone when it gives a turn, never the share.

## 8. Tests and the check on the installation

Tests, each named after what it holds:

- The ledger gives a list of jobs their reservations in order, all or none per job, and notes the rest; an id
  it knows answers `ok` again.
- `await_turn` asks until one is given, leaves out a dataset whose lock is held or whose quota is full, and
  names the waits it gives up when cancelled.
- `start_stage` kept by the lock, the quota or the pause switch gives its reservation back; run twice, it
  submits once.
- `finish_stage` run twice settles, registers and writes its entry once.
- A round of 300 datasets on hosts of two slots, in Temporal's test environment: the buffer's run and every
  batch stay under the counts of §5.6, and no activity of §5.1 runs more often than once per dataset and try.
- A `go` at the staged gate starts its round in a new run, and a `go`, a cancel and a retire sent while the
  run ends are each answered.
- A batch that is terminated fails its datasets and the round goes on.
- The replay fixture of a run that staged in batches, and the fixtures there are replay unchanged.

The check on dev: a buffer over at least 300 prepared datasets with one host held to two slots. Measured:
events of the buffer's run and of each batch, activities per job, reservations given per ask, the time a freed
slot stays unused, and a `go` at the gate with the first round's history above 2,000 events.

## 9. Build order

1. The ledger's turn for a list of jobs and its route, with the notes that name no round to tell.
2. The activities `read_bindings`, `reuse_stage`, `await_turn`, `start_stage`, `finish_stage`.
3. `MiaStageBatch`: a batch's datasets worked with them.
4. The buffer's workflow: batches, their reports, the gate and the day limit over the reports, what it tells a
   batch, rebuilds as batches.
5. The queues in the state and a new run before each round.
6. The repair agent reads batches; a round's first step retires the versions a lost run left.
7. The Reference, the developer guide and `AGENTS.md`.
8. The check on dev.

Left to the builder: how a drop reaches its batch, the reservation id of a second try, and whether the quota
is asked at every ask of `await_turn` or less often.

## 10. Decisions for the user (defaults in bold)

1. Datasets in a batch: **50**, or 100 (half the batches, twice the history of each).
2. Time between two asks of `await_turn`: **30 seconds**.
3. `limits.parallel` goes for buffer rounds and the root's `max_concurrent_jobs` is the one limit: **yes**. An
   installation that set `parallel` above the cap runs as many jobs as before; one that set it below runs up to
   the cap.
4. The reservation is taken before the lock (§5.3): **yes**.
5. Dataset rounds and snippet rounds keep the look and the wake: **yes, they are not in this spec**. Each waits
   for one job at a time and its history is not at risk. Moving them to `await_turn` would remove the wake and
   the signal altogether; it needs a count of how many such rounds wait at once before it is specified.
6. A batch reports to the parent by signal (§5.4), or the parent reads the board: **by signal**. The board is
   best effort; a report is the workflow's own word.

## 11. Rollout

- No setting is added. `limits.parallel` is ignored by new rounds and stays valid in `mia.yaml`.
- A round in flight at the release ends in the shape it began. A buffer that rests starts its next round in
  batches.
- Until the release, a Restart of a buffer whose run holds more than about 38,000 events ends the run; the
  repair agent then starts the round again.
- The harness is not changed.

## 12. What the build settled

Nothing yet.
