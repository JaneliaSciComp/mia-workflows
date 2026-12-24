# MIA: a buffer round whose history follows its jobs and is renewed while it runs — Spec

**Status:** v0.2 · 2026-12-24 · draft, not approved, nothing built. v0.2 takes in a second design, read on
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
3. A `go`, an approve, a cancel and a retire at any time end no run and are never lost, also not at the moment
   a run hands over.
4. One limit says how many jobs of a round run at once: the root's `max_concurrent_jobs`, in the ledger.
5. A slot that frees is taken within the time between two asks (30 seconds), with no signal.
6. Restarts lose nothing: every new activity can run again as a whole.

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
| a reservation | the reservation's id | starts its job (`start_stage`) |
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
| `await_turn` | the datasets of the round that are to be staged | waits until one of them may start (§5.3) | the datasets that hold a reservation now; the datasets whose wait changed kind (§5.4) |
| `start_stage` | a dataset that holds its reservation | pause switch, binding, quota, the record's lock, workspace, submit; writes the board row `staging` | `submitted` (the job), or what kept it (§5.4), with its reservation given back |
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

`await_turn` runs on the await queue, beside the waits for jobs, and takes one place there for a round,
however many of its datasets wait.

1. Every 30 seconds it sends buffer-api every job of the round that waits, heaviest dataset first: each with
   its reservation id, its hosts and the address its job's record will have (`POST /budgets/<root>/turn`,
   worker token).
2. buffer-api takes the list in order and, in one transaction, gives each job its reservation exactly as
   `reserve` would: the root's caps and a slot on every host, all or none, by the order of host slots §5.2.
   A job that gets none is noted as waiting, with the time, as a look notes it today. A note of the round
   that the list no longer names is dropped.
3. The activity heartbeats after each ask. It returns as soon as one job holds a reservation, and names all
   that do.
4. The workflow starts each of those (`start_stage`) and calls `await_turn` again for the rest.

What follows from it:

- **No refused try.** A dataset does nothing until its reservation is given, so the nine repeated steps and
  the collision of §2 cannot happen.
- **An ask is free.** Temporal records an activity's start and end, never what it does between them or how
  often a worker took it up again. A round that waits weeks on a full host writes nothing.
- **It survives a restart of either side.** A stopped worker hands the activity back and the next one asks
  with the same ids; a reservation id the ledger knows answers `ok` and takes nothing, so a grant whose answer
  was lost is given again. While buffer-api is down the activity goes on asking.
- **The repair agent reads a wait.** Every ask renews the notes, so a waiting round always has a note fresher
  than the 25 minutes a note lasts.
- **A round that stops waiting says so.** A sourcing pass that ends sends one last list, empty, and the ledger
  drops the round's notes. An `await_turn` that is cancelled sends nothing: the run that takes the round over
  asks again within 30 seconds.
- **No wake.** A note written by `await_turn` names no round to tell. Where the job that comes next on a host
  has such a note, buffer-api tells nobody: that round asks within 30 seconds.
- **The list changes rarely.** Every dataset to stage is known once the bindings are read. A dataset that
  joins later (a drop arrived, a pyramid was `gone`, a start was kept) makes the workflow cancel the running
  `await_turn` and start one with the new list.

### 5.4 The slot comes first, and a wait still holds nothing

Today a dataset takes its lock first and its reservation last. Here the reservation comes first, because it
is what the dataset waits for.

- **A dataset that waits holds nothing:** no lock, no reservation, no workspace.
- **A reservation is held without a job only for the length of `start_stage`.** A reservation whose
  `start_stage` never ran (the worker stopped between the two) is closed by the repair agent's rule for a
  reservation with no record (host slots §5.4).
- **`await_turn` asks only for a dataset that could start.** Before each ask it looks at the record's lock and
  at the raw cache's quota, both on the worker. A dataset whose lock another owner holds is `waiting-lock`, one
  whose stage the quota keeps is `blocked`, and neither is in the list sent to buffer-api. The board rows are
  written by the activity. So a wait for a lock or for the quota writes nothing either.
- **The workflow hears of a wait's kind only when it changes.** The staged gate opens over a dataset that waits
  for something outside the round (a lock, the quota) and not over one that waits for a slot. So `await_turn`
  also returns when a dataset moved between the two, at most once in ten minutes.
- **A start that is kept gives its reservation back.** `start_stage` tries the lock once and asks the quota
  once. Kept by either, or by the pause switch, it settles the reservation at no cost and says why; the
  dataset waits again. It then asks under a new reservation id: the ledger answers an id it gave back as
  given, which would be wrong for a second try. Its job key and its workspace stay the same.

### 5.5 A round goes on in a new run

- **When.** A run hands its round over once Temporal suggests it or the run's history holds 10,000 events or
  10 MB, whichever comes first. *call*, decision 1.
- **How.** The run issues no further activity. The short ones in flight (`read_bindings`, `reuse_stages`,
  `start_stage`, `finish_stage`, a stage write) answer within seconds to minutes and their rows are written.
  The run then continues as new with its state. It waits for no job: the `watch` of each running job and the
  `await_turn` are left as they are.
- **What the new run does.** For each dataset, the step its row calls for (§5.1): a `watch` for every job that
  runs, found by the job's id, one `await_turn` for the datasets that wait, and so on. It writes no stage and
  creates no version again; it goes on at the stage the state names.
- **What an activity does when its run has ended.** Temporal cancels it at its next heartbeat. A cancelled
  `watch` leaves its job, the record's lock and the reservation as they are; a cancelled `await_turn` gives
  up nothing. A job is killed only by the workflow, when a round is cancelled, as today.
- **The lock is not left alone.** The old `watch` renews the record's lock until its heartbeat is answered
  with the cancel, and the new one renews it from its first poll. The lock's lease is 15 minutes.
- **The same in every place a round waits:** while it sources, at the staged gate, while stragglers finish
  after the approve, and while a serving buffer rebuilds missing pyramids. A rebuild's datasets are rows like
  any other and are worked by the same steps.
- **A stall of seconds, not hours.** No slot is closed and no job waited for.

At about 24 events a dataset, a run hands over every 400 datasets or so, and the new run begins with about
three events per running job.

### 5.6 No action is lost when a run hands over

The queues of a buffer's workflow (`go`, approve, cancel, retire, lifecycle) are kept in its state, and the
state is what a run hands over. A signal that arrives while a run ends is in the state of the run that takes
over or is answered by the one that ends: Temporal fails a continue-as-new that a signal overtakes, and the
task runs again with the signal in the queue.

So a `go` that ends a round at the gate travels with the state, and its round begins in a new run. The limit
on rounds per run (`MAX_ROUNDS_PER_EXECUTION`) goes: a run is ended by its history, never by a count.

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
  installation: 128 kB for 298 datasets, 409 bytes a dataset and 49 for the workspace of its job. So a round
  holds about 4,000 datasets. This limit is today's, not a new one, and it is the one limit on a pool that is
  left. The upgrade is a state that names its datasets and reads their rows from the ledger.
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
| a `go` after a round | the next round in the same run | a new run, with the queue in its state |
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

## 8. Tests and the check on the installation

Tests, each named after what it holds:

- The ledger gives a list of jobs their reservations in order, all or none per job, and notes the rest; an id
  it knows answers `ok` again; a note the list no longer names is dropped.
- `await_turn` asks until one is given, leaves out a dataset whose lock is held or whose quota is full, and
  a cancelled one gives up nothing.
- `start_stage` kept by the lock, the quota or the pause switch gives its reservation back; run twice, it
  submits once.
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
- A `go` at the staged gate starts its round in a new run.
- A round that starts with no version in its state retires the versions a lost run left.
- The replay fixtures of the new path, and the fixtures there are replay unchanged.

The check on dev: a buffer over at least 300 prepared datasets with one host held to two slots, and the
handover threshold set low enough that the round hands over several times. Measured: events and activities per
job, reservations given per ask, the time a freed slot stays unused, the time from the last activity of a run
to the first of the next, and a `go` at the gate.

## 9. Build order

1. The ledger's turn for a list of jobs and its route, with the notes that name no round to tell.
2. The activities `read_bindings`, `reuse_stages`, `await_turn`, `start_stage`, `finish_stage`.
3. The rows of §5.1 and a sourcing pass that works from them, in one run: the staged gate, the day limit, the
   stragglers and the rebuilds over the rows.
4. The queues in the state, and the handover of §5.5 in every place a round waits.
5. A round's first step retires the versions a lost run left.
6. The Reference, the developer guide and `AGENTS.md`.
7. The check on dev.

Left to the builder: how many datasets one `read_bindings` and one `reuse_stages` take, the reservation id of
a second try, whether the quota is asked at every ask of `await_turn` or less often, and the server's own
limits (§5.10) against its settings.

## 10. Decisions for the user (defaults in bold)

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
6. The state's 2 MB (§5.10, about 4,000 datasets a round) is left as it is: **yes**, until a pool comes near it.

## 11. Rollout

- No setting is added. `limits.parallel` is ignored by new rounds and stays valid in `mia.yaml`.
- A round in flight at the release ends in the shape it began. A buffer that rests starts its next round in
  the new shape.
- Until the release, a Restart of a buffer whose run holds more than about 38,000 events ends the run; the
  repair agent then starts the round again.
- The harness is not changed.

## 12. What the build settled

Nothing yet.
