# MIA: a round's state holds what differs from its plan — Spec

**Status:** v0.1 · 2026-12-25 · draft, not approved, nothing built. The direction is the user's (2026-12-25):
a buffer must hold more than 1,000 datasets, and soon. This is the short way there. It changes the round of
[buffer round history](2026-12-23-buffer-round-history.md) v0.6 (branch `round-batches`, not yet released)
before that round runs anywhere. [Large pools](2026-12-25-large-pools.md) v0.1 is the long way: it moves a
dataset's progress into the ledger and has no limit by design. This spec does not replace it. §11 says what
of this spec that one keeps and what it replaces. §9 lists the decisions that are the user's.

## 1. Intent

A person selects every prepared dataset, 2,228 on the production installation today, and gets one buffer.
The plan refuses that selection now: a round keeps one row per dataset in its workflow state, Temporal takes
a state of at most 2 MB, and the limit that keeps the state under half of that is 1,000 datasets.

Most of a row never changes. A dataset's name, its group and its weight are in the round's plan, which is a
file of the round and is never written again. So the state stops repeating the plan. It says only what has
happened since: which datasets are no longer as the plan left them, and how. A run reads the plan's pool
from the round's files when it starts.

The limit stays a number in the planner, and it becomes the largest pool a test has run. The aim is 10,000.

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

Not measured, and part of this work (§5): the planner, the ledger's turn giving, the board, the page and the
sampler with thousands of datasets.

## 3. What this is and is not

1. One buffer over the largest pool that passes §5 and §7, with 10,000 as the aim and 2,500 as the least
   that is worth releasing.
2. No payload that passes through Temporal grows by more than a few bytes a dataset: the state, an activity's
   input and answer, a signal, the status query. Each stays under 1 MiB at the limit, with the longest names
   the system allows.
3. No change to what a round decides: the order datasets are staged in, the gate, the day limit, approval,
   cancel, retire, rebuilds, the handover. No change to the plan, to artifact ids or to what a trainer draws.

It is not a design without a limit. The workflow still holds a row per dataset in memory and still starts a
task for each dataset that is not settled, and the ledger still reads a round's whole waiting list at each
ask. Those are what large pools removes. Nothing here raises a budget or a host's limit: 10,000 datasets
are still 10,000 stage jobs, 20 at once.

## 4. Design

### 4.1 A dataset has a position in its round's plan

The pool of a plan is a list in a fixed order. A dataset's **position** is its place in that list, from 0.
Whatever names many datasets between the workflow and an activity names their positions (§4.4).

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
- A run reads the pool before it does anything else with a round that has a plan: after planning, and at
  the start of every run that takes a round over. 10,000 datasets are five activities and about 1 MB of
  history for a run. A run hands over at 10 MB.

### 4.3 The state holds what differs from the plan

In memory a round has a row per dataset, as today, and the round's code is unchanged. What changes is what
leaves the workflow: the state handed to the next run, the state a stage write carries, and the answer of
the status query.

- **`datasets` is empty in a payload.** In its place the state has a list of groups (`packed`). Each group is
  one row, without record, group or weight, and the positions of the datasets whose row is that one.
- **A dataset as the plan left it is in no group:** pending, nothing read, nothing tried.
- **Most datasets share a row.** Every dataset that is servable with one volume is one group, every dataset
  that waits for a slot at its first try another. A position is about 6 bytes.
- **A row names a job only while the job runs.** A job's workspace follows from the round, the record and
  the count of its rebuilds (`Activities._stage_workspace`), so a settled row holds none, also while the
  result of its pass has yet to link it. The result's `Jobs` line is made from the positions of the rows
  marked `in_pass`.
- **Lists of records in the state are lists of positions:** the records a rebuild stages again, the records
  whose files a person dropped.
- **The size** is about 8 bytes a dataset, 300 bytes for each distinct row, and a full row for each dataset
  that holds a reservation or a job. 10,000 datasets with 2,000 distinct rows and 50 jobs are about 0.7 MB.

Two functions, `pack` and `unpack` in `mia_buffers/models.py`, are the whole encoding: `unpack(pack(rows))`
gives the rows back for every list of rows, which a property test holds them to.

### 4.4 A call names many datasets by position

An activity that can name more than a page of datasets takes or answers positions, grouped by what is said
of them. The activity reads the names from the plan's index.

| Call | Today | Then |
| --- | --- | --- |
| `plan`, answer | the pool, a row a dataset | a receipt (§4.2) |
| The state: handover, `set_stage`, `stage_result`, the status query | a row a dataset | packed (§4.3) |
| `mark_board`, the whole board | record and status of each | positions by status |
| `open_turns`, the list a round begins with | a `Waiter` by name for each | at most 2,000 a call; a longer list is several calls of one generation |
| `await_turn`, what it is told (`outside`, `known`) | names | positions by status |
| `await_turn`, answer (`waits`, `refused`, `open`, `closed`) | names, each with its reason | positions by status or by reason |
| The plan's entry with the dropped datasets | name and reason of each | positions by the wait they were dropped from |
| `assess_board`, answer | an assessment id for each artifact, the refused by name | a count, and the refused as positions by reason |
| The keeper's `degraded` and `revoked` signals | every record in one signal | at most 2,000 records a signal |

- `read_bindings` (200 datasets) and `reuse_stages` (50) keep their pages and their names.
- An activity that a round from before this change still calls keeps what it takes and answers. Where a
  round in steps needs another shape, it calls an activity of another name.
- The whole-board write is still one board row a dataset inside the activity. §5 measures it.

### 4.5 What an entry shows of a large round

- **A pass's result links as many jobs as fit its entry** (60,000 characters, about 400 links), the heaviest
  datasets' first, and counts the rest. Every job's record stays linked from its dataset's own entry and
  from its row on the board.
- The plan's table and the staged gate's board are cut to fit an entry today, with a count of what is left
  out. That stays.

### 4.6 The limit is what was run

`MAX_POOL` stays the one number the plan and the designer's preview refuse a pool by. It is raised to the
largest pool for which all of this holds, and to no more than that:

1. Every payload of §4.4 is under 1 MiB, built at the longest names the system allows.
2. A mock round of that size ends with every dataset settled once, over as many runs as it takes (§7).
3. No workflow task takes over one second.
4. The measurements of §5 are within their bounds.

## 5. Outside the workflow

Each is measured at 2,500 and at the pool size aimed for, on dev's ledger with synthetic rows where a real
pool of that size does not exist. What misses its bound is either fixed here, where the fix is small, or
sets the limit, and is named in the results as work for large pools.

| What | Bound | If it misses |
| --- | --- | --- |
| The `plan` activity over the pool | 10 minutes | sets the limit |
| A record's row in the plan, per lookup | does not grow with the pool | fixed here (§4.1) |
| One ask for a turn with every dataset waiting, under the ledger's lock | 100 ms | sets the limit |
| The whole-board write | 5 minutes, its activity's time | written in pieces |
| `GET /buffers/<id>/datasets` and the page's board | one second to answer, the page stays usable | the page shows it in pages |
| One draw from a buffer of that many volumes | no slower than twice a draw from 300 | sets the limit |
| The staged gate's summary and a keeper pass | within their activities' times | sets the limit |

## 6. What changes and what stays

- `mia_buffers/models.py`: the packed rows, the plan's receipt fields, the shapes by position. Every field
  is added with a default; none is renamed or removed.
- `mia_buffers/activities.py`: the plan written once, the index, `read_pool`, the calls of §4.4, the result's
  job links.
- `mia_buffers/workflows.py`: a run reads the pool and unpacks; the state is packed where it leaves the
  workflow; the calls of §4.4. The round's decisions are not touched.
- `mia_buffers/plan.py`: `MAX_POOL`. The keeper's pass (`activities.py`): its signals in pieces.
- The Reference (A round and its runs; the status board) and `AGENTS.md` change in the commits that change
  what they describe.
- No change to the ledger's tables, to buffer-api's routes, to the harness, to `MiaPrep` or to dataset
  rounds.

## 7. Tests

1. **The encoding.** `unpack(pack(rows))` is the rows, for generated rows in every step and status. A state
   of `MAX_POOL` datasets with 2,000 distinct rows, 50 jobs, a rebuild handed over and queued signals is
   under 1 MiB. So is each call of §4.4 at `MAX_POOL` with names of 80 characters.
2. **The round.** Every workflow test of a round in steps passes with the packed state: the tests read rows
   through a helper that unpacks. Every stage write of every test is still looked at for text and job
   history (`fat`).
3. **The plan.** A `plan` that runs again answers the plan that is there. A pool read under another hash
   fails. A run that takes a round over has the same rows as the run before, also with a rebuild in progress
   and with datasets in every step.
4. **Positions.** A wait that changes kind for 3,000 datasets at once (the quota fills), a cap that refuses
   them all, a day limit that drops them all, and a `degraded` signal for them all each pass through
   payloads under 1 MiB and leave every dataset with the status it should have.
5. **Scale.** A mock round of 2,500 datasets runs in the suite. A round at `MAX_POOL` is a test of its own,
   run before the limit is raised and at a release, not with every change: it records the runs, the largest
   payload of each kind, the history's events and bytes for a run, and the longest workflow task.
6. **Replay.** Every fixture of a round from before replays unchanged. The four fixtures of a round in
   steps were recorded on this branch on 2026-12-24 from code no installation has run; they are recorded
   again, since the commands of such a round change (§10).

## 8. Build order

1. The plan written once, the pool's one function, the index, the receipt and `read_pool`.
2. `pack` and `unpack`, the state packed at the workflow's edges, the test helper.
3. The calls of §4.4, one at a time, each with its test of §7.4.
4. The result's job links (§4.5).
5. The scale test and the measurements of §5; what they show is written into this spec.
6. `MAX_POOL` is set to what passed. Docs.

## 9. Decisions for the user (proposed defaults in bold)

1. **The limit is what the tests pass, aimed at 10,000,** and the number reached is reported. Not: a number
   promised before it has run.
2. **This is released together with the round history fix,** which so reaches production about two days
   later. The alternative is to release that fix now with the limit of 1,000 and this after it; a round in
   steps would then exist in two forms, and the first would have to stay replayable until its rounds end.
3. **A pass's result links the jobs that fit and counts the rest** (§4.5). Large pools proposes a job list
   of its own in pages; the board already is one.
4. **Large pools is built after this, and stage retries on large pools,** not on the rows of this state.

## 10. Rollout

- A round decides at its start, before it plans, whether it works in steps (one patch that names the
  round), and keeps the choice in its state across runs. A round planned before the release sources as it
  did before, with its rows in the state, and so does a rebuild of it.
- No installation has run a round in steps, so its state and its calls change in place: there is no second
  form to replay. The four fixtures of 2026-12-24 are replaced by recordings of the round as this spec
  makes it.
- The keeper sends its signals in pieces from the release on. A run from before takes them as it takes one.
- `MAX_POOL` is raised in the release that carries the results of §5 and §7.5, for rounds and for the
  designer's preview together.

## 11. What large pools keeps of this, and what it replaces

Keeps: the plan written once with its hash checked, the receipt without a pool, the index by record and
position, the scale test with its measurements, and the measurements of §5.

Replaces: the rows in the workflow's memory, the packed state, the pool read by each run, and the calls by
position, which answer counts there. The fields this spec adds to recorded types stay in them unused.
