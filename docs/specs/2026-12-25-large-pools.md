# MIA: one buffer over many thousands of datasets — Spec

**Status:** v0.1 · 2026-12-25 · draft, not approved, nothing built. The direction is the user's: diversity is
the point of a buffer. A selection of more than 1,000 prepared datasets must not have to become several buffers.
This follows `2026-12-23-buffer-round-history.md` v0.6 (`round-batches`), in particular §§5 and 13, and comes
before the scheduler work in `2026-12-24-stage-retries.md` v0.2 (`stage-retries`), §§5.4–5.5. Both are on
their own branches at the time of writing. The [finished weight](2026-12-06-finished-weight.md) and
[host slots](2026-12-18-host-slots.md) rules still apply. §10 lists the proposed defaults.

## 1. Intent

A person selects 10,000 datasets. The planner weights them together, a person approves one version, and a
trainer draws from that version. If the first 500 datasets all read a busy archive, dataset 501 on a free
host can start. If the first 500 finish, readiness is still measured against the whole pool.

**A page bounds the work of one operation. It never defines a population.** There is one plan, one root
budget, one scheduling order, one staged gate and one sampling distribution. No page has any of its own.

Temporal keeps the decisions of the round and supervises the jobs running now. The ledger keeps where each
dataset stands, including the ones that have nothing to do for weeks. The cost of taking over a round follows
the work in flight, not the number of datasets selected or the number of jobs they have run.

## 2. Why the next limit is not a history limit

The run of the 299-dataset production buffer ended at 51,202 events. The round history design renews a run while its
jobs go on. It also removes historical workspaces and arbitrary error text from the state. But every run
still takes every dataset's row, and the planner refuses more than 1,000 to keep that handover small.

Measured on `round-batches` at `effd0f2` with the Python Temporal data converter, in bytes of payload data.
These are synthetic inputs to the encoder, not production measurements or a successful large run:

| One payload, 10,000 datasets | Short names | Long names |
| --- | ---: | ---: |
| Serving `BufferState`, all servable, no jobs or queues | 2,550,700 | 3,600,700 |
| `PlanResult` including the pool | 1,250,207 | 2,300,207 |
| One list of `Waiter`s | 610,001 | 1,320,001 |

Record and group lengths were 9 and 6 or 80 and 40, the weights equal, the plan rows had three voxel sizes.
Even the short settled state exceeds the installation's 2 MiB payload limit. Fixing only the handover still
leaves a plan that can fail before the first job. Whole-board writes, lists of waits, assessments, lifecycle
signals and workflow queries have the same problem.

There are costs outside Temporal too. `Activities._row` parses and searches the whole plan for a record.
`Ledger.turn` orders and answers the whole waiting list, and the budget carries a map of waiters. The
sampler filters and weights the available volumes for each draw. Moving a whole list across one less
interface does not fix doing that much work for every job or crop.

## 3. Goals and limits

1. Stage and serve a synthetic pool of 10,000 through the real workflow and ledger. Exercise planning,
   scheduling, recovery and drawing at 100,000 before claiming support there. These are two different tests.
2. With fixed concurrency, bound workflow state, outstanding activities, timers, signals and every activity
   argument and result independently of pool size, group count and age. No sleeping task per dataset.
3. Preserve selection, crop counts, artifacts, sampling weights, splits, frozen lists, readiness, approval,
   cancellation, retirement and recovery. No change to the trainer or the definition of a buffer.
4. Preserve the handover without draining jobs, including during initialization, approval, a rebuild and
   cleanup. Never reconstruct the population from job files, the timeline or a best-effort board.

Not a promise of unlimited storage, throughput, jobs or diversity in every minibatch. Nothing raises a
budget, relaxes a host limit, changes the weighting policy or admits an unprepared dataset. This spec does
not implement host rest, the block cache or the retry policy of stage retries.

## 4. Approaches

| Approach | Why not |
| --- | --- |
| Raise `MAX_POOL`, compress the state or pack rows as bits | The state still grows with the selection. The plan, signals and activity arguments still have to fit. |
| Stage disjoint batches to completion in order | A wait in one batch strands eligible jobs elsewhere. A local threshold is not the global gate. |
| One workflow per dataset or batch | Introduces another protocol for shared decisions, cancellation, stragglers and handover. The ledger already grants turns across the whole root. |
| Have the trainer mix buffers | Changes the consumer contract and makes the trainer responsible for weighting and version choice. |
| **One workflow, durable dataset rows, bounded work** | Chosen. Requires the ledger to make durable transitions, not just display progress. |

## 5. Design

### 5.1 Who owns what

| Owner | Durable facts |
| --- | --- |
| Pinned round files | The immutable plan, its hash, harness and catalog pins, bindings and per-record rules. |
| `MiaBuffer` | Round and version, stage and pass, policy scalars, deadlines, approval identity, scheduler generation, outstanding operation IDs, active job handles and cursors for pending actions. |
| Ledger | Membership, dataset steps, grants, attempts, job references, waits, outcomes, gate totals, accepted group floors and pending work. The board reads these facts. |
| Job runner | The job record itself. A scheduler row links it; nothing else writes it. |

There is one writer of a dataset transition: buffer-api, through a ledger transaction. Workers use
`mia_core.registry.Registry` and authenticated worker routes. A workflow learns facts only from recorded
activity results or signals. It never reads the database, filesystem, wall clock or a live API on replay.
The workflow still decides **when to change stage**. Each stage write is awaited, as today.

The ledger is now required for recovery. A missing scheduler for a round already initialized is an
installation fault. Stop granting work, retain supervision of known jobs and report the fault to repair.
Do not silently create an empty round, infer success from a plan, or rebuild job identities from the board.

### 5.2 Plan once, admit once

1. A new planning activity builds the full plan over prepared rows, exactly once logically per round. It
   publishes the immutable plan and an index by record and stable ordinal. A retry after publication reuses
   the published hash, even if more datasets have since been prepared. Publish a completion marker last;
   an incomplete write is not a published plan. A conflicting hash for the same round is an error.
2. The activity returns a small receipt: valid, bounded errors, hash, pool size, counts and the existing
   policy scalars. **No `PlanResult.pool`**, even for an invalid plan. Full details stay in the plan files.
   Resolve rows by the index, not by parsing `plan.json` on each lookup. A missing index can be rebuilt
   from the same verified plan. No new hash input or change to the artifact recipe.
3. At sourcing, initialize rows in pages of at most 500. The activity reads the page, not the workflow.
   A transaction checks the hash and expected cursor, inserts the page and advances the cursor. Repeating
   a page acknowledges it without resetting a row. A handover resumes at the committed cursor.
4. Seal membership only when count, ordinals and unique records agree with the pinned pool. All groups
   and their denominators now exist. No grant, gate or approval before the seal. Once sealed, membership
   does not change. A drop is an outcome, not deletion. A new selection requires a new round.

The plan review, the designer's preview and a round use the same admission policy (§11). A preview does not
open a scheduler. Invalid plans still explain what to fix. An interrupted import can be cancelled or retired.

### 5.3 The scheduler in the ledger

Logical records, not a requirement to duplicate existing tables:

| Key | What it holds |
| --- | --- |
| Round ID | Plan hash, size, import cursor, sealed/closing/closed, owning generation, revision, current pass, deadline and next due time. |
| Round ID, record | Ordinal, group, weight, status, next step, typed wait or outcome, row revision, claim, due time, rebuild, attempt, try, current reservation and job, volumes and board detail. |
| Round ID, group | Non-dropped and servable counts, accepted floor if any. |
| Round ID, record, rebuild, attempt | Actual job key, record address, submission pass if any, outcome and the identity of its timeline entry. |

Reuse the turn and reservation machinery. Do not maintain two writable lists of eligibility. Index unfinished
steps, due times, active claims, job keys and the eligible order. A turn can find work without building all
waiters in Python. Keep waiting facts in indexed rows, not a growing JSON map rewritten for each grant.
Maintain the host fairness and repair views of a live wait, including expiry when its owner disappears.

**One transition, one transaction.** A request identifies the round, generation, expected step and row
revision, job identity where applicable, and a stable operation ID. A repeated committed operation returns
its recorded outcome or the already advanced row without applying another delta. A conflicting request
gets a stale answer and changes nothing. Update the row, board detail, scheduling indexes, counts and
weight totals together. Advance the round's progress revision on material change, not every poll or heartbeat.
Independent rows must not invalidate one another's work by requiring a matching global progress revision.

No transaction spans a cluster call, remote read or filesystem operation. Where a side effect lies between
two writes, record the intent first, use a repeatable key and reconcile the effect (§5.5). A timeline write
owed after a commit has a durable marker and can be delivered again. Do not retain a receipt per empty poll.

### 5.4 What one run does

The names below describe activity contracts. Extend existing coarse activities where their recorded wire
format permits it. Pages have a count **and** an encoded byte bound; return a cursor rather than cutting
off work. A worker may read a page through the registry without passing its contents through Temporal.

| Operation | Work | Answer to the workflow |
| --- | --- | --- |
| Take over | Claim the next generation; reconcile active claims and grants | Round progress, active handles in bounded pages |
| Read bindings | Claim up to 200 unread rows, read and classify, persist hosts and next steps | Counts and whether work remains |
| Reuse | Up to 50 candidates, register under the record lock or put back for staging | Counts and progress |
| Await a turn | Ask for eligible reservations up to the available execution capacity | Only outstanding grants to act on, a material progress change or the next deadline |
| Start, watch, finish | One job, as in round history §5.2 | A handle or a typed outcome and progress revision |
| Progress | Read one consistent snapshot | Counts, shares, predicates and next deadline (§5.6) |
| End or reconcile a set | Apply a deadline, assessment, revoke, rebuild or cleanup in pages | Operation ID, cursor, counts and completion |

At most a fixed number of page activities in flight, initially one each for binding and reuse. A page
claim is itself resumable: store its members and unfinished work in the ledger. A worker that loses its
answer can resume the same page. It must not claim a fresh page for an old request. Expired claims for
reads can be reclaimed; expiry is **not** evidence that a job or a writer has stopped.

Keep filling the eligible set while jobs run. Read the heaviest unread rows first, with record ID as the
tie-break; do not wait for a page's jobs to finish before reading the next. Among eligible records take the
heaviest first with the existing stable tie-break. Neither a blocked host nor a page boundary hides a free
host. For example, index ready candidates by host requirements and skip queues known to be blocked for
this turn; recheck every required host at grant. Do not repeatedly scan the same first 500 blocked rows. Keep the one
`Ledger._slots_for` decision across roots. Take the root budget and all host slots together or none.
The root's `max_concurrent_jobs` remains the job limit; a page is not a slot allowance.

An ordinary slot wait uses one heartbeating `await_turn` on the turns queue, not on the job watcher queue.
It makes short requests at the round history interval, not a held connection. Persist changes of wait kind
in the ledger. Pass the last progress revision seen to the wait. Check it before sleeping, so a change
between a progress read and the next wait cannot be lost. Actions and lifecycle signals can always wake
the workflow independently. Return no full list of outside, skipped, declined or waiting records. A cap refusing 10,000
rows is a paged decision with an aggregate answer. Do not generate a workflow event on each unchanged poll.

### 5.5 The boundary between a reservation and a job

For a given round and record, a **rebuild** replaces a lost pyramid, an **attempt** is a new job and a
**try** is another reservation for the same job. Only the reservation key includes the try. Preserve the
first job's existing key and workspace. Releasing an unused reservation does not spend an attempt.

1. A grant and the row that owns it are committed together. A lost answer leaves an identifiable open
   grant, not a second request for capacity.
2. Before a new submit, persist the starting intent. A retry first looks for the job by key, ID file and
   workspace, **before** deciding whether a new job could start. If found, attach. Otherwise check authority,
   reservation, pause, raw lock, binding, reuse, quota and hosts as in round history §5.4. On changed hosts,
   refresh the requirements before rejoining. No wait holds a reservation or lock.
3. Serialize submission for the same job key across overlapping workers. A generation check alone cannot
   fence a cluster call already in progress. A starting intent remains owned until the submitter has ended
   or reconciliation has established its outcome. Never release its grant as unused or retry an ambiguous
   submit just because a lease expired. If the outcome cannot be established, expose it for repair.
4. Confirm the job ID and address durably and associate the submission with the open pass in that commit.
   A repeated confirmation cannot move a job into another pass. Start its watcher immediately, without
   waiting for other starts in the page. The watcher renews the raw lock; losing the lock kills the writer.
5. Finish once logically: settle the actual reservation, register or reuse under the record lock, release
   the lock, post the outcome and update the scheduler. A lost reply resumes the unfinished effects, not
   another job. Never mark a row servable before registration. A lost lock requires a fresh protected look.

Closing a pass fixes which jobs its result links, including across a concurrent confirmation. Render from
the ledger in the activity, never by passing paths through the workflow. Keep the existing result marker
and `**Jobs:**` links. When the entry would exceed its limit, link a paginated pass job list from that line
instead. Every actual job with a record is reachable once in the pass list; a refused try is not a job.
Jobs started outside a pass have their dataset entries. Markers distinguish rebuilds and attempts.

### 5.6 The gate is over the whole pool

One ledger snapshot returns a revision, counts by status, weights in play (servable, failed or dropped,
unfinished), whether the gate can open, whether every group meets its floor, whether work is quiet, and
the next due time. No per-record or per-group map. Explanations, group details and examples are paged.
Maintain totals by the difference between the old and new row. Keep a count of groups below their floor:
one dataset transition checks its group, not every group. Compare totals against a full recomputation
in tests and provide an offline consistency check. Use stable sums and the existing threshold tolerance;
at 100% use the unfinished count, not floating-point subtraction.

- An unread row is pending and unfinished, even if its page has never run. A job waiting for a slot is
  in play. A wait on a person, mia-data, quota or raw lock is outside. Apply the day limit from the
  original sourcing time, once, to the same waits as round history. It never drops a running job or a
  lock waiter. A row that later enters an expirable wait sees the elapsed deadline.
- The gate needs at least one servable dataset and the configured finished share of weight in play.
  At `finished_weight: 1`, or no weight in play, nothing in play may be unfinished. A stopped round
  with nothing servable is distinct from one still waiting for a possible first success.
- Group readiness is a **count**, not a weight: servable divided by non-dropped in each nonempty group.
  No groups is not ready. Preserve the difference between opening the gate and automatic approval.
  Check auto-approval on entry, after handover and after meaningful changes, without waiting for a new signal.
- A person's approval must be newer than the staged entry. Give approval a durable decision ID. Fix the
  membership to assess at a consistent revision, process assessments and refusals in repeatable pages,
  and commit the accepted counts and floors once. Serialize conflicting changes to the affected rows or
  revalidate them before commit. A late completion must not be mistaken for a human assessment. Running
  jobs keep their watchers throughout. Recheck readiness after refusals as today.
- Persist each group's effective floor (the lesser of the configured minimum and the accepted fraction).
  Keep only the decision ID in the workflow. A later revoke or completed rebuild checks those floors
  across the version, not just the page affected. Late successes join the same serving version.

Example: with 10,000 equal weights, no outside waits and `finished_weight: 0.9`, 500 successes do not open
the gate. At 9,000 finished, including at least one success, it opens. That does **not** mean that every
group meets its minimum. Test unequal weights and a small group entirely on the last page as well.

### 5.7 Handover, actions and terminal races

Keep the history thresholds of round history (10,000 events, 10 MB or Temporal's suggestion) and one new
run per round. At handover stop claiming new work, finish short transitions and leave active jobs running.
Do not wait for a job, a retry deadline or the end of a paged operation.

- Takeover names the expected generation and a unique successor. Retrying the same takeover returns the
  same generation. A superseded run cannot reacquire it. Advance ownership atomically; a late turn of the
  old generation cannot grant, release or change a row. Recover grants whose replies were lost and adopt
  ongoing submit and finish intents, not just jobs the old workflow heard about.
- Reattach watchers first, by job ID. Reserve watcher capacity for handover overlap. Measure the longest
  renewal gap against the lock lease. No plan reread, whole wait-list write, board replay or population
  scan on takeover. Activity pump failure must wake the supervisor, not leave a round asleep.
- Large lifecycle changes use a durable, version-scoped work set and a small signal with its ID. Persist
  before notifying; redeliver until acknowledged. Coalesce wakes, not distinct actions. Store pending
  actions in order with event IDs and a cursor, not an unbounded signal array. Recover an unacknowledged
  action on takeover. Recheck missing or quarantined records before acting. A delayed signal for an old
  version cannot operate on its successor. List older live versions by cursor, not in the handover state.
- Keep the stage table, action revision checks, refusal rules and existing priority of cancel and retire.
  On an accepted end, close admission to new work **first**, invalidate old grants to start, then reconcile
  starting intents. Release only provably unused grants, kill and settle jobs that must end, remove wait
  notes, and finish remaining rows in pages. Cleanup has its own durable cursor and authority after close.
  A late submit found during cleanup is killed and settled, not published as a success. Do not report a
  clean end while a writer may still run.
- A new `go` abandons work as today; it does not retire a previously serving version. A person's retire
  reaches every live version, the keeper's only the named one. The terminal marker prevents a delayed
  activity from reopening a closed round. A force stop leaves evidence for repair to reconcile before
  starting conflicting work.

### 5.8 The contract for stage retries

Reserve typed wait kind, attempt and `not_before` on the scheduler row. Index due rows. The retry spec
decides why and how long a job waits. A future retry holds no slot, lock, job watcher or per-dataset timer.
When only future deadlines remain, return the earliest and wait in the workflow with **one timer** for that
deadline, interruptible by actions, earlier work and lifecycle signals. No turns worker polls an empty
eligible set for a week. Recompute the earliest on wake and takeover. Repair must recognize this as a
healthy wait, not a frozen workflow.

When enabled, `waiting-host` and `waiting-retry` are outside the gate, do not expire at the sourcing day
limit and are not stragglers. Their work continues at sourcing, staged and serving. Ending the round's work
abandons them. The host and retry policy must ship with the ability to work those rows, not before it.

### 5.9 Serving and the page

The dataset board is a projection of durable rows, not another scheduler. On API restart, recover it from
the ledger. Never ask a large workflow to write every row. A workflow query gives a bounded summary; the
page, repair and administrators can page through indexed rows by version, status and record. Keep counts
and a stable cursor, including when statuses change; report an expired snapshot rather than silently
skipping rows. Bound the gate comment and link the full board. A page truncation is not a sampling filter.

Measure training draws as well as staging. For ordinary draws, build the eligible volumes and cumulative
weights once per consistent serving snapshot, split and applicable selection, in the same order as today.
Reuse them across draws. Invalidate on any change to candidates, weights, membership or availability,
including a shared artifact rebuilt by another buffer. Do not rebuild the index once per registration
during initial staging. Preserve seeded behavior, split and dimensionality filters, zero-weight exclusions
and frozen evaluation lists. Benchmark frozen draws separately; a without-replacement draw is not an
ordinary draw. Never choose a page uniformly and then a dataset within it.

## 6. What changes and what stays

- `mia_buffers/plan.py` and `activities.py`: admission, pinned plan lookup, receipt and paged operations.
  `models.py` and `workflows.py`: new wire types, a bounded supervisor and handover.
- `ledger.py`, `api.py` and `mia_core.registry`: transactional scheduler, work sets, progress, approvals,
  projections and authenticated routes. `repair.py` and the keeper use the version and operation identities.
- `sampler.py`, the draw routes and the page: scalable reads of the same distribution and board. No change
  to the client protocol for drawing samples. No change to `MiaPrep`, dataset rounds or the harness.
- Change the relevant page Docs tabs with each implementation commit. Update the repository rules about
  who owns a buffer row, a wait and a pass's jobs when that implementation lands.

## 7. Constraints

- No new service or second config file. Use the existing ledger and layout. Keep transactions short;
  no full-table write lock while doing I/O. Measure contention with draws, other roots and worker restarts.
- Budget for **encoded bytes**, including escaping. Target under 256 KiB for handover at 20 running jobs;
  keep every new individual Temporal payload under 1 MiB at supported concurrency. Bound whole commands
  too. Oversize details go to the ledger or round files, never a silently missing action or dataset.
- No reduction of a host's fairness, no transfer without a reservation, no wait holding the raw lock and
  no deletion by the scheduler. Keep heartbeats, worker draining, job records and authenticated writes.
- Pool size, total jobs and concurrent jobs are different quantities. The repository defaults of 200 jobs
  per root budget and 20 at once are not permission to launch 10,000 jobs. Show operators the likely
  constraint before a cold run; reuse may need no job. Check job, time, transfer and disk budgets for the
  trial. Never divide a request into roots to evade a cap.

## 8. Tests and trial

1. **Equivalence.** Run small fixed plans through both schedulers with the same outcomes. Compare the
   plan hash, group counts, shares, gate and approval decisions, floors, attempts, job links and seeded
   draws. Vary page sizes down to one. Reorder completions, include empty and zero-weight groups, failures,
   overdue waits, stragglers, refusals and drops. Compare incremental totals with full recomputation.
2. **Diversity.** Block more than a page on one host. An eligible record beyond it starts, another root
   gets its fair turn, a small last-page group affects readiness and its samples are drawable. With unequal
   weights, changing page boundaries must not change the draw sequence for the same serving snapshot.
3. **Recovery.** Lose replies before and after page commit, grant, submit, confirmation, registration,
   settle, approval, close and takeover. Deliver old requests late and twice. Restart the worker and API.
   Prove no duplicate job, double charge, orphan writer, lost action, missing watcher or stale publication.
   Repeat with cancel and retire in flight, a full await queue and an ambiguous submit.
4. **Time.** A future-only queue waits weeks with one timer and no waiting activity. An earlier due row
   wakes it. Hand over at the staged gate just before auto-approval, during a human assessment, after
   serving and during a rebuild. A new run needs no unrelated event to proceed.
5. **10,000.** Use a Temporal test server, real ledger and synthetic jobs with explicit test budgets.
   Complete a cold round across runs with concurrency 20; repeat with heavy reuse and a busy host.
   Capture maximum encoded inputs, results, signals, query answers and handover, history events and bytes
   per run, worker memory, active task count, watcher gaps and takeover latency. Verify §7, including
   worst permitted names, escaped diagnostics, one group per record and a pool-wide lifecycle event.
6. **100,000.** Plan, import, find turns, exercise mass refusal, take over with jobs running, serve
   synthetic volumes and cancel. Compare 1,000, 10,000 and 100,000 at fixed concurrency. Record rows read
   and written per grant and takeover, database growth, lock times, draw throughput and p95 latency.
   Inspect query plans: takeover and ordinary grants must not enumerate the pool. This is not a claim
   that 100,000 cold cluster jobs ran. Publish results and any next bottleneck before raising admission.
7. **Replay and dev.** Keep every old fixture. Add fixtures for a new round and its successor after a
   mid-round handover. Run the repository checks. Trial on dev with an approved budget, a worker restart
   and a concurrent consumer. Confirm timer waits, board recovery, job links and sampler invalidation.

## 9. Build order

1. Fix the comparison fixtures and measurements. Build the plan receipt and indexed immutable lookup.
2. Add the ledger schema, import, transitions, aggregates, paged reads and failure tests. Compare decisions
   to the current rules without a second live scheduler granting work.
3. Add the new workflow path, bounded pumps, supervision, fencing and recovery. Exercise it at small sizes.
4. Move gate decisions' inputs, approvals, pass links, lifecycle sets, repair and board reads to that path.
   Add the retry contract and deadline tests without turning on the retry policy.
5. Measure and address draw and scheduler costs, run §8, then raise admission. Build stage retries on this
   contract, not on the per-dataset rows of `BufferState`.

## 10. Decisions for the user (proposed defaults in bold)

1. **One ledger-backed scheduler for all new buffer rounds**, not a separate design above 1,000.
2. **Qualify 10,000 first; stress at 100,000.** Keep a tested operational ceiling until the next size
   passes. The ceiling is not a sampling parameter and never silently narrows a selection.
3. **Allow a paginated job list for a pass too large for its timeline entry.** Keep direct links for small
   passes and the individual attempt entries in either case.

## 11. Rollout

Add the ledger schema and compatible API reads and writes first. A new round chooses the new path behind
a round-specific `workflow.patched()` before planning; carry the choice across handovers. Existing rounds
finish on their original path, including their original activity signatures and admission limit. No live
conversion of a running job. Never remove or rename recorded fields; new ones have defaults. Distinguish
legacy board writes from scheduler-owned rows so an old writer cannot erase a new result.

Keep the 1,000 guard until the new worker, API, page and recovery path are deployed together and the
10,000 trial passes. Then change admission for qualified rounds and the designer together. On trouble
stop admitting new large rounds; keep compatible workers and schema available to finish or safely close
those already admitted. Rolling a worker back to code that cannot replay them is not a recovery plan.
