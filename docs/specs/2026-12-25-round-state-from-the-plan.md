# MIA: a round's state holds what differs from its plan — Spec

**Status:** v0.2 · 2026-12-25 · approved 2026-12-25 with the defaults of §9; built on `round-batches`, and `MAX_POOL` is 3,000 (§13, §14); a review of the build found eight defects, fixed there (§15). The direction
is the user's (2026-12-25):
a buffer must hold more than 1,000 datasets, and soon. This is the short way there. It changes the round of
[buffer round history](2026-12-23-buffer-round-history.md) v0.6 (branch `round-batches`, not yet released)
before that round runs anywhere. [Large pools](2026-12-25-large-pools.md) v0.1 is the long way: it moves a
dataset's progress into the ledger and has no limit by design. This spec does not replace it. v0.2 took in a
review of v0.1, read on the user's word; §12 says what it found and what was done with each finding. §9
lists the decisions that are the user's.

## 1. Intent

A person selects every prepared dataset, 2,228 on the production installation today, and gets one buffer.
The plan refuses that selection now: a round keeps one row per dataset in its workflow state, Temporal takes
a state of at most 2 MB, and the limit that keeps the state under half of that is 1,000 datasets.

Most of a row never changes. A dataset's name, its group and its weight are in the round's plan, which is a
file of the round and is never written again. So the state stops repeating the plan. It says only what has
happened since, in a few numbers for each dataset. A run reads the plan's pool from the round's files when
it starts.

The limit stays a number in the planner, and it becomes the largest pool that tests and measurements have
passed. The first release aims at 3,000, which holds every dataset prepared today. 10,000 follows where the
measurements allow it, and does not hold the release up.

## 2. What is measured

On `round-batches` at `effd0f2`, with Temporal's Python data converter and the test server.

| | 1,000 | 2,000 | 3,000 | 10,000 |
| --- | ---: | ---: | ---: | ---: |
| A mock round with the limit bypassed: every dataset servable | yes, 3 runs | yes, 5 runs | yes, 9 runs | not run |
| State when all are servable, names of 30 characters | 275 kB | 551 kB | 871 kB | 2,750 kB |
| Time to decode that state | 0.18 s | | | 1.8 s |

- The round's logic holds beyond 1,000. What fails first is the size of one payload.
- A servable row is 275 bytes. About 30 of them are the record's name; nearly all the rest are field names
  and values that are the same in every row.
- The plan's answer to the workflow lists the pool too, at 125 to 230 bytes a dataset: it is over 2 MB
  from 9,000 datasets with long names and from 17,000 with short ones.
- Temporal's Python worker reports a workflow task of over two seconds as stuck. Decoding 10,000 rows takes
  most of that.
- The mock rounds slow down faster than the pool grows (6 s, 37 s, 163 s). A profile shows the cause in the
  test: jobs that end at once collide with a handover, the handover is tried again, and each try decodes the
  whole state. A round of 6,000 was stopped unfinished.

Measured in the review of v0.1, on synthetic inputs, and not repeated here:

| | 300 | 2,500 | 10,000 |
| --- | ---: | ---: | ---: |
| One draw, one volume a dataset | 41 µs | 320 µs | 1,291 µs |
| One ask for a turn, every dataset waiting for one host | | 21 ms | 115 ms |

- The default weighting is by dataset, so each dataset is a weighting group of its own. The floors a person
  accepted at the gate, kept by group name, are then 871 kB for 10,000 datasets with names of 80 characters,
  and 1,701 kB together with one queued signal that names every record.
- A draw makes the list of drawable volumes and their weights anew each time (`sampler.draw`), and a request
  may ask for 1,024 crops: over a second inside buffer-api at 10,000 datasets.

Not measured yet, and part of this work (§5): the planner, the board, the page and the read of a buffer's
volumes with thousands of datasets.

## 3. What this is and is not

1. One buffer over the largest pool that passes §4.7. The first release aims at 3,000.
2. No payload that passes through Temporal grows by more than a few bytes a dataset: the state, an activity's
   input and answer, a signal, the status query. Each stays under 1 MiB at the limit, with the longest names
   the system allows and with one weighting group a dataset.
3. No change to what a round decides: the order datasets are staged in, the gate, the day limit, approval,
   cancel, retire, rebuilds, the handover. No change to the plan, to artifact ids or to what a trainer draws,
   crop for crop.

It is not a design without a limit. The workflow still holds a row per dataset in memory and still starts a
task for each dataset that is not settled, and the ledger still reads a round's whole waiting list at each
ask. Those are what large pools removes. Nothing here raises a budget or a host's limit: 3,000 datasets
are still 3,000 stage jobs, 20 at once.

## 4. Design

### 4.1 A dataset has a position in its round's plan

The pool of a plan is a list in a fixed order. A dataset's **position** is its place in that list, from 0.
A weighting group's position is that of the first dataset that is in it. Whatever names many datasets or
groups between the workflow and an activity names positions (§4.4).

- **The plan is written once.** The `plan` activity writes `plan.json` and `plan.md` to the round's
  directory. Run again for the same round, it answers from the plan that is there and plans nothing anew,
  also when more datasets were prepared meanwhile. The state keeps the plan's hash and the pool's size, and
  every read of the pool checks the hash: a plan that differs is an error, never another pool.
- **One function makes the pool** from the stored plan (the record, its group, its weight), for the `plan`
  activity and for every later read.
- **An activity finds a record's row by an index,** made once for a round's plan and kept by the worker.
  Today each lookup reads the plan's file and searches it.

### 4.2 The plan's answer is a receipt, and a run reads the pool in pages

- The `plan` activity answers a round that works in steps with what it answers today and no pool: valid or
  not, the errors, the settings, the hash and the pool's size.
- `read_pool(round, hash, first, count)` answers up to 2,000 datasets of the pool: record, group, weight.
  No voxel size: a stage job reads it from the plan.
- 10,000 datasets are five activities and about 1 MB of history for a run. A run hands over at 10 MB.

**A run that takes a round over watches its jobs first.** The run before it has stopped renewing the locks
of the jobs that run, and a lock's lease is 15 minutes.

1. The state holds every dataset that has a reservation or a job in full: its name, its job's id and
   workspace, its try (§4.3). The new run starts the watch of each such job from that alone.
2. Then it reads the pool, and makes the rows of all datasets.
3. A job that ends before the pool is read is finished once it is. If the pool cannot be read for longer
   than a lease, the lock lapses, the finish answers that the lock is not the round's, and the round
   registers the saved pyramid as it does today for a lock that lapsed.

### 4.3 The state holds a few numbers for each dataset

In memory a round has a row per dataset with named fields, as today, and the round's code is unchanged. What
changes is what leaves the workflow: the state handed to the next run, the state a stage write carries, and
the answer of the status query.

- **`datasets` is empty in a payload.** In its place the state has one short list of numbers for each
  position, in the pool's order: status, step, volumes, rebuilds, tries, `why` and `in_pass`. A dataset as
  the plan left it is an empty list.
- **The words are numbers from tables that only grow.** A status, a step and a `why` each have a number in
  `mia_buffers/models.py`. A number, once given, keeps its meaning; a new word gets the next. A number added
  at the end of a row reads as its default in a row that lacks it.
- **Its size does not depend on what the datasets did.** A row is at most 25 bytes whatever its values, so
  10,000 datasets are at most 250 kB. No grouping, no assumption that datasets are alike.
- **Datasets with a reservation or a job are held in full beside the rows,** each with its position. There
  are as many as the root runs jobs at once (20).
- **A row names no job.** A job's workspace follows from the round, the record and the count of its rebuilds
  (`Activities._stage_workspace`). The result's `Jobs` line is made from the positions of the rows marked
  `in_pass`.
- **Everything else in the state that names datasets or groups names positions:** the records a rebuild
  stages again, the records whose files a person dropped, and the floors a person accepted at the gate, which
  are one number for each group in the order of the groups' positions.
- **A signal that waits for the next run waits by position.** A run that hands over keeps of each queued
  `degraded` or `revoked` signal about its own buffer its kind, its reason and the positions it names.
  Signals of one kind are one entry, with the newest reason, so the state holds two such entries at most. A
  signal about a version an earlier round left serving is not handed on: its records are not positions of
  this round's pool, and the keeper says it again on its next pass. The volume ids of a `revoked` signal are
  not kept: the workflow reads none of them.

Two functions, `pack` and `unpack` in `mia_buffers/models.py`, are the whole encoding: `unpack(pack(rows))`
gives the rows back for every list of rows, which a property test holds them to.

### 4.4 A call names many datasets by position

An activity that can name more than a page of datasets takes or answers positions, grouped by what is said
of them. The activity reads the names from the plan's index.

| Call | Today | Then |
| --- | --- | --- |
| `plan`, answer | the pool, a row a dataset | a receipt (§4.2) |
| The state: handover, `set_stage`, `stage_result`, the status query | a row a dataset | numbers by position (§4.3) |
| `mark_board`, the whole board | record and status of each | positions by status |
| `open_turns`: who joined, who left | a `Waiter` by name, a reservation id | position, try and rebuild of each, in one call |
| `await_turn`, what it is told (`outside`, `known`) | names | positions by status |
| `await_turn`, answer (`waits`, `refused`, `open`, `closed`) | names, each with its reason | positions by status or by reason, the refused under at most 20 reasons an answer: the next wait answers the others |
| The plan's entry with the dropped datasets | name and reason of each | positions by the wait they were dropped from |
| `assess_board`, answer | an assessment id for each artifact, the refused by name with the reason | a count, and the refused as positions; the activity writes each refused dataset's row and entry |
| The datasets an approve refuses or a revocation fails | two activities a dataset: its volumes, its entry | one call with their positions and the reason |
| The keeper's `revoked` about a version an earlier round left serving | two activities a record | one call with the signal's records |
| `revoke_artifacts` | records in; volume ids, assessment ids and records out | positions in; counts and positions out |
| The records a person's revoke names, the records whose volumes are missing | names | positions |
| The keeper's `degraded` and `revoked` signals | every record and volume in one signal | at most 2,000 records a signal, no volume ids |
| A stage's detail and an entry's marker that list records or groups | every name | the first 20 names and a count; a marker names its round, its pass and a count |
| The staged gate's board | the datasets cut to fit, every group listed | both cut to fit, each with a count of the rest |

- **A waiting list is still written in one write.** `open_turns` stays one activity and one request to
  buffer-api, which takes the whole list in one transaction. Only what passes through Temporal is small:
  the activity makes the names, weights, hosts and reservation ids from the plan and the round's files. A
  list written in several pieces would lose the mark of a reservation that was given (§12).
- `read_bindings` (200 datasets) and `reuse_stages` (50) keep their pages and their names. A page of bindings
  answers the first 200 characters of each reason; the row and the entry have it whole.
- An activity that a round from before this change still calls keeps what it takes and answers. Where a
  round in steps needs another shape, it calls an activity of another name.
- The whole-board write is still one board row a dataset inside the activity. §5 measures it.

### 4.5 Every collection that crosses Temporal is in one list

The table of §4.4 is kept as a list in the tests: every field of the state, every argument and answer of an
activity a round in steps calls, every signal and the query, each with what bounds it (a page, the jobs at
once, a count of positions, a cut text). A test builds each at `MAX_POOL` with names of 80 characters and one
group a dataset and holds it under 1 MiB. A field or a call that is not in the list fails the test, so a
collection added later is sized before it ships.

### 4.6 What an entry and a draw do with a large round

- **A pass's result links as many jobs as fit its entry** (60,000 characters, about 400 links), the heaviest
  datasets' first, and counts the rest. Every job's record stays linked from its dataset's own entry and
  from its row on the board.
- **A request draws all its crops from lists made once.** The drawable volumes and their summed weights are
  made once for a request and used for each of its crops. `random.choices` draws the same from summed
  weights as from weights, so a seeded sequence is the one of today. Nothing is kept between requests, so
  no change of volumes has to be told to anything.

### 4.7 The limit is what was run

`MAX_POOL` stays the one number the plan and the designer's preview refuse a pool by. It is raised to the
largest pool for which all of this holds, and to no more than that:

1. Every payload of §4.5 is under 1 MiB.
2. A mock round of that size ends with every dataset settled once, over as many runs as it takes (§7).
3. No workflow task takes over one second.
4. The measurements of §5 are within their bounds.

## 5. Outside the workflow

Each is measured at 3,000 and at 10,000, on dev's ledger with synthetic rows where a real pool of that size
does not exist. What misses its bound is either fixed here, where the fix is small, or sets the limit, and
is named in the results as work for large pools.

| What | Bound | If it misses |
| --- | --- | --- |
| The `plan` activity over the pool | 10 minutes | sets the limit |
| A record's row in the plan, per lookup | does not grow with the pool | fixed here (§4.1) |
| One ask for a turn with every dataset waiting, under the ledger's lock | 100 ms | sets the limit |
| The whole-board write | 5 minutes, its activity's time | written in pieces |
| `GET /buffers/<id>/datasets` and the page's board | one second to answer, the page stays usable | the page shows it in pages |
| A request for 1,024 crops, the read of the volumes included | 100 ms inside buffer-api | the draw is fixed here (§4.6); the read sets the limit |
| A request for 1,024 crops of a frozen list | 100 ms inside buffer-api | lists made once for the request, as §4.6 |
| The staged gate's summary and a keeper pass | within their activities' times | sets the limit |

By the review's numbers the ask for a turn passes at 2,500 and is at the bound at 10,000.

## 6. What changes and what stays

- `mia_buffers/models.py`: the rows as numbers and their tables, the plan's receipt fields, the shapes by
  position. Every field is added with a default; none is renamed or removed.
- `mia_buffers/activities.py`: the plan written once, the index, `read_pool`, the calls of §4.4, the result's
  job links, the keeper's signals in pieces.
- `mia_buffers/workflows.py`: a run watches its jobs, reads the pool and unpacks; the state is packed where
  it leaves the workflow; the calls of §4.4. The round's decisions are not touched.
- `mia_buffers/sampler.py` and the draw routes: the lists of a request. `mia_buffers/status.py`: the gate's
  board cuts its groups. `mia_buffers/plan.py`: `MAX_POOL`.
- The Reference (A round and its runs; the status board) and `AGENTS.md` change in the commits that change
  what they describe.
- No change to the ledger's tables, to the routes a worker or a trainer calls, to the harness, to `MiaPrep`
  or to dataset rounds.

## 7. Tests

1. **The encoding.** `unpack(pack(rows))` is the rows, for generated rows in every step and status. A row
   packed without its last numbers unpacks with their defaults.
2. **The list of §4.5,** at `MAX_POOL`, names of 80 characters, one group a dataset, every row different.
3. **The round.** Every workflow test of a round in steps passes with the packed state: the tests read rows
   through a helper that unpacks. Every stage write of every test is still looked at for text and job
   history (`fat`).
4. **The plan.** A `plan` that runs again answers the plan that is there. A pool read under another hash
   fails. A run that takes a round over has the same rows as the run before, also with a rebuild in progress
   and with datasets in every step.
5. **A handover with jobs.** The new run asks for each running job's watch before it asks for the pool. With
   a pool that cannot be read, the watches run on and no lock lapses while its job runs.
6. **A waiting list across a handover.** Two datasets hold reservations, the run hands over, the round is
   cancelled before the new run's first wait: both reservations are released. The same with 3,000 waiting.
7. **Positions.** A wait that changes kind for 3,000 datasets at once (the quota fills), a cap that refuses
   them all, a day limit that drops them all, a `degraded` signal for them all in pieces, and an approval at
   the gate with one group a dataset each pass through payloads under 1 MiB and leave every dataset with the
   status it should have. A run that hands over with those signals queued hands them over by position.
8. **Draws.** For a seed, a request draws the crops it draws today, crop for crop, for ordinary and frozen
   draws, with zero weights and with a split that some volumes do not serve.
9. **Scale.** A mock round of 2,500 datasets runs in the suite. A round at `MAX_POOL` is a test of its own,
   run before the limit is raised and at a release, not with every change: it records the runs, the largest
   payload of each kind, the history's events and bytes for a run, and the longest workflow task.
10. **Replay.** Every fixture of a round from before replays unchanged. The fixtures of a round in steps
    are decision 5 of §9.

## 8. Build order

1. The plan written once, the pool's one function, the index, the receipt and `read_pool`.
2. `pack` and `unpack`, the state packed at the workflow's edges, jobs watched before the pool is read, the
   test helper.
3. The list of §4.5 and its test, failing; then the calls of §4.4 one at a time, each with its test.
4. The result's job links and the draw's lists (§4.6).
5. The scale test and the measurements of §5; what they show is written into this spec.
6. `MAX_POOL` is set to what passed. Docs.

## 9. Decisions for the user (proposed defaults in bold)

1. **The first release aims at 3,000 and ships with the number that passed.** 10,000 is tried in the same
   measurements and taken only if it passes too; otherwise it is raised later.
2. **This is released together with the round history fix,** which so reaches production some days later.
   The alternative is to release that fix now with the limit of 1,000 and this after it; a round in steps
   would then exist in two forms, and the first would have to stay replayable until its rounds end.
3. **A pass's result links the jobs that fit and counts the rest** (§4.6). Large pools proposes a job list
   of its own in pages; the board already is one.
4. **Large pools is built after this, and stage retries on large pools,** not on the rows of this state.
5. **The four fixtures of a round in steps are replaced.** They were recorded on this branch on 2026-12-24,
   from code that is on no installation and not on `dev`, and the commands of such a round change here. The
   repository's rule is that a fixture already there is never recorded again, because it is the history of
   a run that started before the change; no such run can exist for these. The review asks to keep them and
   add new ones. That is possible: the round would then keep both forms (the pool in the plan's answer or
   read in pages, calls by name or by position) for histories that only the tests hold.

## 10. Rollout

- A round decides at its start, before it plans, whether it works in steps (one patch that names the
  round), and keeps the choice in its state across runs. A round planned before the release sources as it
  did before, with its rows in the state, and so does a rebuild of it.
- No installation has run a round in steps, so its state and its calls change in place (decision 5).
- The keeper sends its signals in pieces from the release on. A run from before takes them as it takes one.
- `MAX_POOL` is raised in the release that carries the results of §5 and §7.9, for rounds and for the
  designer's preview together.
- A buffer round launches a stage job for each dataset it stages, under its buffer as the root. An
  installation that plans a pool of thousands sets `autonomy.root.max_jobs` (200 by default) and
  `max_fetch_bytes` for it: a round that reaches one fails every dataset it has yet to start.

## 11. What large pools keeps of this, and what it replaces

Keeps: the plan written once with its hash checked, the receipt without a pool, the index by record and
position, the list of everything that crosses Temporal with its test, the draw's lists, the scale test, and
the measurements of §5.

Replaces: the rows in the workflow's memory, the packed state, the pool read by each run, and the calls by
position, which answer counts there. The fields this spec adds to recorded types stay in them unused.

## 12. What the review of v0.1 found

Each finding was checked against the code. Its measurements (§2) were not repeated.

| Finding | Holds? | What v0.2 does |
| --- | --- | --- |
| Rows grouped by likeness have no upper bound: 10,000 datasets can have 10,000 different rows | yes | a short list of numbers for each position, at most 25 bytes whatever its values (§4.3) |
| The floors accepted at the gate are kept by group name, and the default weighting makes a group of each dataset | yes (`Weighting.over` is `dataset`) | floors by group position (§4.3); every test with one group a dataset |
| Signals sent in pieces are gathered into one state at a handover | yes | queued signals are kept by position, merged by kind and reason (§4.3) |
| A `revoked` signal and `revoke_artifacts` carry volume ids; the gate's board lists every group | yes; the workflow reads no volume id | no volume ids, counts and positions, groups cut (§4.4) |
| A waiting list written in pieces leaks a reservation: the first piece, sent as the whole list, drops the mark of a reservation given to a dataset of a later piece, and a close then leaves it open | yes (`Ledger.open_turns` deletes the list and keeps the mark only of the entries it is sent) | one write as today, positions through Temporal (§4.4), a test of the case (§7.6) |
| A run that reads the pool first leaves its jobs unwatched while it reads | yes | jobs are held in full and watched first (§4.2) |
| A draw costs time by the number of volumes; the bound of v0.1 fails at 2,500 | yes (`sampler.draw` makes both lists each time) | lists made once for a request (§4.6); the bound is a time, not a ratio (§5) |
| An ask for a turn is at the bound at 10,000 | not repeated | the first release aims at 3,000 (§9.1) |
| Keep the four fixtures and add new ones | the rule says so; its reason does not apply to them | the user's decision (§9.5) |

The review's order is taken: this and the round history fix together, 10,000 where measurements allow it,
then large pools, then stage retries.

## 13. What the build changed

The list of §4.5 was built for 10,000 datasets with reasons of 1,000 characters that Temporal writes at
twelve bytes each. Four things in §4 are as they are because of it:

- **Reasons are not a bound.** A refusal's reason differs from dataset to dataset (it names who rejected an
  artifact and when), so positions under each reason have no upper bound. The approve's answer is positions
  alone and the activity writes the words (§4.4); a wait's answer has at most 20 reasons.
- **Events are a bound too.** A revocation of 2,000 datasets was two activities a dataset, 12,000 events in
  a serving run that hands over only between signals. It is one activity a signal.
- **Signals of one kind are one entry,** whatever their reasons (§4.3): the keeper's reason counts the
  volumes of a pass and changes from pass to pass.
- **Three answers were larger than their page.** A page of 200 bindings with reasons, the staged summary's
  reasons with their datasets' names, and the notice that a buffer serves, which listed every dataset.

What the list measures at 10,000 datasets: the state 732 kB with every field at its largest; the largest
arguments 652 kB (`mark_positions`, 50 reasons of 1,000 characters), the largest answer 607 kB
(`reuse_stages`, 50 reasons).

Two things of §4.7 and §7 are as they are because of what step 5 of §8 measured (§14):

- **The longest workflow task is a replay, and its bound is Temporal's.** §4.7 asked that no workflow task
  take over one second, to stay clear of the two seconds after which the Python worker reports a task as
  stuck. That report is about one step of a run, and no step comes near it (the longest is 0.16 s at 3,000
  datasets). The task that grows with the pool is another one: a worker that does not hold a run (after a
  restart, or after a handover that met an answer on its way) replays the run's whole history in one
  workflow task, and Temporal gives a workflow task ten seconds. A run that cannot be replayed in that time
  never goes on. So the limit's third condition is measured as: the replay of the longest run takes under
  five seconds, and so does every task of the round.
- **The round of §7.9 and the positions of §7.7 are one round of 3,000 in the suite,** which is the limit:
  it goes to the staged gate, is approved with a group a dataset, and is told that every pyramid is missing
  in the keeper's pieces. The quota that fills, the day limit and the cap are a second test of 3,000. The
  round on demand (`MIA_BUFFERS_SCALE`) adds the replay and writes what it measured.

## 14. What was measured, and the limit

Step 5 of §8, on `round-batches` after `7f01eb7`, on the dev host.

**The round** (§7.9): mock activities, twenty jobs at once as a root's `max_concurrent_jobs` allows, names
of 80 characters, a weighting group a dataset.

| | 3,000 | 10,000 |
| --- | ---: | ---: |
| Every dataset servable, none submitted, registered or settled twice | yes | yes |
| Runs | 9 | 28 |
| Events of the longest run | 4,172 | 4,183 |
| Bytes of the longest run's history | 2.2 MB | 4.3 MB |
| Largest payload | 216 kB (`read_pool`'s answer) | 220 kB (`set_stage`'s arguments) |
| The state a run starts with | 57 kB | 165 kB |
| Replay of the longest run | 2.6 s | 4.8 s |
| Longest workflow task of the round | 2.1 s | 5.3 s |

- A run hands over at about 4,100 events whatever the pool, where Temporal's server suggests it.
- The longest task is a replay in both columns (§13). Of the other 1,450 tasks at 3,000 datasets the median
  takes 15 ms and the longest 0.16 s.
- A replay's time follows the events of a run times the datasets of the pool. A run keeps a waiting
  coroutine for each dataset, and Temporal's worker asks each of them at every step whether it may go on;
  the staged gate sums the pool's weight at every step too (a third of the replay at 3,000). Neither is
  changed here: with a dataset's progress in the ledger a run holds neither (large pools).

**Outside the workflow** (§5): the worker's activities against a buffer-api with a ledger of its own in a
temporary directory, never dev's ledger: one catalog record copied to the number of datasets, each prepared,
bound to one host and one volume.

| What | Bound | 3,000 | 10,000 |
| --- | --- | ---: | ---: |
| The `plan` activity, the first at its catalog ref (the sync included) | 10 minutes | 5.1 s | 17.5 s |
| A record's row in the plan, per lookup | does not grow | 10 µs | 12 µs |
| One ask for a turn, every dataset waiting for one host | 100 ms | 41 ms | **147 ms** |
| The whole-board write, statuses alone | 5 minutes | 7.5 s | 40 s |
| The whole-board write, a reason for every dataset | 5 minutes | 11 s | 84 s |
| `GET /buffers/<id>/datasets`, whole | one second | 27 ms | 86 ms |
| The same, one page of 50 as the page asks | one second | 27 ms | 80 ms |
| A request for 1,024 crops after a change of the volumes (their read included) | 100 ms | 70 ms | **266 ms** |
| A request for 1,024 crops otherwise | 100 ms | 14 ms | 15 ms |
| A request for 1,024 crops of a frozen list | 100 ms | 29 ms | 34 ms |
| The same when every draw uses up a volume | 100 ms | 45 ms | **152 ms** |
| The staged gate's summary, reasons included | 5 minutes | 35 ms | 0.1 s |
| A keeper pass over two assets a dataset | 25 minutes | 1.4 s | 4.6 s |

Also measured, with no bound in §5:

- Reading the bindings takes 15 ms a dataset: 46 s for 3,000 in 15 activities, 163 s for 10,000 in 50.
- The first wait for a turn writes the board row of each dataset that waits, one request each: 11 s at
  3,000 and 64 s at 10,000, with a heartbeat after each row.
- A board write costs more a row as the board grows (2.5 ms at 3,000, 4 ms at 10,000): buffer-api asks with
  each row whether the buffer still stages.
- The page's board was not opened in a browser at this size. It asks for its rows a page at a time, and that
  request is the row above; the check on dev looks at it.
- The list of §4.5 at 10,000 datasets: §13.

**The limit is 3,000.** At 3,000 every condition of §4.7 holds. At 10,000 the payloads and the round hold,
and four things miss: the replay is at its bound, with nothing to spare on a slower or busier host; an ask
for a turn takes 147 ms under the ledger's lock; a request for crops that reads 10,000 volumes anew takes
266 ms; a frozen list whose draws each use up a volume takes 152 ms. Each of the four is work for large
pools, which holds no row and no coroutine for a dataset in a run and reads a dataset's volumes and waits
by index.

## 15. What the review of the build found

A second review, of the branch as built (2026-12-25, read on the user's word), ran ten probes against it.
Each failed as the review said, and each finding is fixed with a test named after it. None changes the
design of §4.

| | What was wrong | What holds now |
|---|---|---|
| 1 | A start that ran again compared the binding's hosts with the round's hosts file, which the read of the binding had just written anew: a job could be given a host its reservation holds no slot on. | The start asks buffer-api for the hosts the reservation holds (`POST /budgets/<root>/reservation` answers them with the state). |
| 2 | A job submitted while its run handed over was not waited for until the next run began, so nothing renewed the record's lock while the run waited for other starts. | The wait for a job begins with its submission, also in a run that hands over. |
| 3 | A write of the waiting list that failed for good ended the task that gives turns, and the round waited for ever at `sourcing`. | Each dataset that waits for a turn fails with the reason, what runs finishes, and the round stops and says it. |
| 4 | A cap that refused a whole pool made each dataset's task write its own entry: 3,000 activities from one workflow task, over Temporal's 2,000 open activities a run. | One `fail_positions` a reason writes the rows and entries, and leaves the volumes a buffer holds. The test holds the activities of any one workflow task under 100. |
| 5 | A run handed the round at `staged` did not ask whether a buffer that approves itself may serve: a job that ended as its run handed over left the buffer at the gate. | Every run that waits at the gate asks. |
| 6 | A run that took the round over after the day limit dropped a dataset that waited for a lock, which the run before had spared. | The limit spares a wait for a lock in every run. |
| 7 | A dataset whose start failed kept the step `start` and stayed in `active`: 3,000 failed starts were a state of 1.3 MB. | A failed start names no step. |
| 8 | A run that could not read the round's pool stopped the round and left its waiting list open; and the stage write of a stop read the plan to link the pass's jobs, and failed when the plan was what was gone. | The list is closed, and the stage write says that the jobs are not listed. |

The review asked to leave alone 10,000 datasets, scheduling state in the ledger, the sampler and stage
retries. They are as §11 and §14 leave them.

## 16. The check on dev

Run on the dev installation on 2026-12-25, after the merge onto `dev` and a restart: one buffer over a pool of
710 prepared datasets, taken through three rounds.

**The first round** staged the pool and stopped at the gate with 616 datasets servable, 27 failed and 67
`blocked`: the raw cache of that installation holds 200 GB, and those 67 waited for room in it.

- The round ran in six runs of 4,102, 3,281, 1,608, 1,707, 1,869 and 1,337 events: about 13,900 events for
  710 datasets, against the 51,200 at which Temporal ends a run.
- Each run handed the round over by itself. The next run's first activity began 0.2 to 0.5 s after the last
  of the run before, and no job, lock or reservation was lost across a handover.
- No workflow task scheduled more than 11 activities.

**A `go` at the gate** began the second round in a run of its own. It registered 615 pyramids that were on
disk without a job, in 418 events and 64 activities, and stood at the gate again after 12 minutes. An
approve there served the version.

**A `go` at `serving`** began the third round in a third run, which reached the gate in 251 events.

**What the check found beside that.**

- While the gate is open, each dataset that lands has the board written again through the workflow: a
  `staged_summary` answer of about 53 kB and a `comment` of about 80 kB. So a run at the gate reaches the
  10 MB at which it hands over after about 30 datasets, and the second to fifth run of the first round each
  ended by size, not by events. The handovers are cheap and nothing is lost in one, so nothing was changed;
  a board entry that names only what changed would make them rare.
- The 67 `blocked` datasets were a property of the installation's quota, not of the round: they waited, held
  nothing, and the gate opened over them.
- The page's board was not opened in a browser at this size (§14 leaves that to this check). It is still to
  be looked at.
