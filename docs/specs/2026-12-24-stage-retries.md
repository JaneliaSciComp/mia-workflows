# MIA: a buffer keeps trying for its data, and a host that fails is left alone — Spec

**Status:** v0.4 · 2026-12-25 · approved by the user on 2026-12-25 with every default of §10 ("build it with
defaults"), so stage retries are built next, on the round as it is on `dev`. v0.4 takes in a second reading
against the code, read on the user's word: a row that waited for a host or a retry and the day limit (§5.4), the
binding an attempt stages and what a `retry` names (§5.5), which blocks are kept (§5.2), who gets a resting
host's one job (§5.3), and `max_fetch_bytes` (§5.10). It takes back the timer of v0.3: a row waits for its
time as it waits for a turn (§5.5). v0.3 took in the round that was built
since. The [buffer round history](2026-12-23-buffer-round-history.md) spec (v0.6) and
[round state from the plan](2026-12-25-round-state-from-the-plan.md) (v0.2) are on `dev` since 2026-12-25, a
pool holds up to 3,000 datasets, and a review of that build found eight defects whose fixes are rules for every
new step. What that changes here: where an attempt's count and time are kept and how a row waits for a time
(§5.5), what may happen to many rows at once (§5.9), what the root's caps do to a version that retries for
months (§5.10), and the order of this work against [large pools](2026-12-25-large-pools.md) (§10, decision 4).
v0.2 took in a builder's reading against
the code: where a version that serves works its waiting rows (§5.4), what is evidence for a host's rest (§5.3),
how long blocks stay (§5.2), that a stage run again is an attempt with a count of its own (§5.5), and that the
rest is released with the rows that can wait for it (§9). The direction is the user's (2026-12-23):
a buffer is used for months, so it goes on trying to get the data it lacks, robustly, for many datasets at
once, and without stressing the hosts it reads; and every host gets a simple reliability figure that the page
shows wherever a person decides about hosts. What is marked *call* is the author's, and §10 lists the decisions
that are the user's to make. Rests on the [host slots](2026-12-18-host-slots.md) spec (who may take a slot,
§5.2, and a host's learned limit, §5.5, stay as they are), the [host throughput](2026-11-21-host-throughput.md)
spec (what a job's transfers record), the [stage failure repair](2026-12-06-stage-failure-repair.md) spec, the
[finished weight](2026-12-06-finished-weight.md) spec, and, for §5.4, §5.5, §5.9 and §5.10, on the round as
the buffer round history and round state specs built it.

## 1. Intent

A buffer round runs one stage job for each dataset. A job whose host stops answering fails, the dataset is
settled `failed`, and nothing tries it again: not the round, and not the repair agent, which diagnoses a failed
stage and reruns nothing when the cause has passed. The dataset stays out of the buffer until a person restarts
the whole round.

Trying again is the easy part, and by itself it would make things worse. Three facts decide the design:

- **A job gives up too early.** One request is asked again for 2.4 minutes, and hosts fail in longer bursts.
- **A job that gives up loses what it read.** Bytes read by range are kept in the job's own directory, which
  goes when the job ends. A second attempt asks the host for all of it again.
- **A host that is down gets a job for every dataset on it.** Each fails in turn.

So the design has three layers, and each one leaves less for the next: a job waits out an outage, a host that
fails gets one job at a time, and a dataset that still failed is staged again, at growing intervals, from the
bytes it already has, for as long as its buffer lives.

Beside them, one figure says how reliable a host is. It is for people. Nothing in the system decides by it.

## 2. What happened

The production installation, 2026-12-23, one round of one buffer over 298 datasets, eleven hours in: 198
servable, 30 failed, 70 staging or waiting.

| Host | Failed | What the jobs met |
| --- | --- | --- |
| `ftp.ebi.ac.uk` | 20 | 11 ended on a request the host never served (refused, dropped, timed out, a body of the wrong length); 9 on a file that came whole and was not what its reader expected (four `416`, four files of 4,096 bytes, one cut inside its pixel data) |
| `opara.zih.tu-dresden.de` | 6 | every request answered `503`; 186 requests in seven days, 186 times `503` |
| `dataverse.harvard.edu` | 1 | a redirect to its status page |
| three others | 3 | a host name that is not approved, one missing file, a volume the definition cannot use |

What was measured, from the ledger's transfer rows and from plain requests sent that evening:

- **The host refuses, whatever we do.** 17 of 100 plain requests for one file, sent one after another, were
  refused within 0.09 seconds. Over six days the share of attempts with no answer was the same at every load:

  | Connections open from all jobs | 1 | 2 | 3–4 | 5–8 | 9–12 | 13–16 | 17–24 |
  | --- | --- | --- | --- | --- | --- | --- | --- |
  | Attempts with no answer | 5.6% | 5.6% | 4.0% | 7.6% | 7.1% | 6.0% | 6.0% |

- **It is not new.** That host dropped 4% to 20% of our attempts on each day since 2026-12-08, and almost none
  on 2026-11-22 and 2026-11-23.
- **The failures come in bursts.** A request is tried six times over 141 seconds. At a steady one refusal in
  six, six in a row would be one request in 46,000. Ten jobs ended that way in eight hours, five of them
  within 46 minutes.
- **Most of what was read was read for nothing.** The 20 failed jobs had read 70 GB from that host, of the
  113 GB that all its ended jobs of the day read. One had read 34 GB over 10.8 hours when a burst ended it.
- **What a failed job keeps depends on how its reader reads.** A file fetched whole lands in the raw cache:
  a failed job that had fetched 8.4 GB of tiles left them there, and a second attempt finds them. Bytes read
  by range are kept nowhere: the dataset whose job read 34 GB has 11 MB in its raw cache, and the one that
  read 15 GB has 2 MB.
- **A host that is down still gets its jobs.** Six jobs were started on a host that answered nothing but `503`.
  Each sent six requests and failed. The pool holds 13 datasets on it.
- **Nothing reruns them.** A stage job is run once in a round. The repair agent looks at a failed stage only
  once the version is `staged` or `serving`, diagnoses it with an agent job, and sends a `go` only where the
  data is at fault.
- **The figure asked for tells these hosts apart.** Over the same seven days, by the rule of §5.6: 100% for
  most of the 114 hosts that were read, 93% for `ftp.ebi.ac.uk`, 73% for `hs.pangaea.de`, 55% for
  `www.ebi.ac.uk`, 0% for `opara.zih.tu-dresden.de`. Zenodo answered `429` to 63% of its attempts and is at
  100%: it asked us to wait and then served.

## 3. Goals, non-goals, anti-goals

Goals:

1. A stage job outlasts an outage of 28 minutes without failing and without pressing the host.
2. A host whose jobs keep giving up gets one job at a time, at growing intervals, until one is served. This
   holds for every job that reads the host: staging, preparation and snippet jobs.
3. A dataset whose stage job gave up on a host is staged again without a person and without an agent job, for
   as long as a version of its buffer holds it: while the round sources, at the staged gate and while the
   version serves.
4. A later attempt asks the host only for the bytes the earlier ones did not get: the blocks it read by range
   and the files it fetched whole.
5. In the long run a dataset that keeps failing costs one job a week, and a host that stays down one job a day.
6. A person sees how reliable a host is, as one percentage, on the Hosts page, on a dataset's page and where a
   buffer is defined and started.
7. A host that fails with a thousand datasets of one pool on it costs that pool's round one answer, never an
   activity for each dataset.

Non-goals:

- A file that comes whole and is not what its reader expects (the `416` and the 4,096-byte files of §2). No
  request failed, so the harness cannot name it as the host's failure. It takes the path of any other failed
  stage: the repair agent's diagnosis, and from there a retry or a rework (§5.5).
- A reworked dataset joining a version that serves. Its new binding reaches a buffer at the next Start, as
  the stage failure repair spec has it.
- What other installations send the same host from the same address.
- The retries of a dataset round's own jobs. They wait for a host that rests (§5.3), and nothing more changes
  for them.

Anti-goals:

- No attempt that starts from zero while the bytes of the last one are on disk.
- No agent job to decide that a refused connection may be tried again.
- No decision of the system that reads the reliability figure.
- No dataset settled for good because a host was down or a round grew old.
- No list of hosts kept by hand, and no setting per host.

## 4. Approaches

- **The repair agent retries.** It already looks at failed stages. But it runs an agent job for each, is held
  to three remedies a dataset in seven days and to a daily budget, and looks only once a round has reached its
  gate. That is right for the question whether a binding is wrong and wrong for 200 refused connections.
- **Run failed jobs again on a timer.** At the failure rate of §2 the long jobs die again, and each attempt
  reads what the last one read by range. It multiplies traffic to exactly the hosts that are struggling.
- **Keep everything a job reads in the raw cache.** A retry would find its bytes there, and so would every
  later round. But range reads are kept out of the raw cache on purpose (a buffer reads what its crops touch),
  and holding them all would fill the quota that staging waits on.
- **Chosen:** the three layers of §1, with the bytes of a failed attempt kept only until the dataset is staged.

## 5. Design

### 5.1 A job waits out an outage

The harness asks a request again after each of `RETRY_WAIT` when a host dropped it, timed out, cut the body
short or answered `5xx`. Today that is five waits, 141 seconds in all.

- The waits become 1, 4, 16, 60 and 120 seconds, then five of 300: ten waits, 28 minutes in all. *call*,
  decision 1.
- A job in an outage sends each of its open requests once every five minutes: at most four requests a job.
- The constant is the harness's and holds for every command, so a preparation job waits as long.
- A job that waits keeps its slot on the host and its place on the cluster. One core for half an hour is the
  whole cost.
- A body of another length than the host declared is counted `truncated` and asked again like a cut
  connection, as today. That stays: the harness cannot tell the two apart.

### 5.2 A failed stage says what ended it, and keeps what it read

Two things a stage job does not do today.

**It reports its failure.** `harness stage` writes `stage.json` also when it fails, with `ok: false` and its
errors. When the command ended because a request was given up that the host never served, the report names it:

```json
{"ok": false, "errors": ["..."], "unserved": {"host": "ftp.ebi.ac.uk", "outcome": "connect"}}
```

- `outcome` is the word the job's meter counts for the last attempt: `dropped`, `connect`, `timeout`,
  `truncated`, a `5xx` status, or `429` when the patience for a rate limit ran out.
- The report names a request only when the error that ended the command is that request's or was raised from
  it. A reader that caught such an error and failed later on something else reports no `unserved`.
- A `403`, a `404`, a `416`, a host that is not allowed and every error of a reader are not `unserved`.
- The worker reads the report of a failed job as it reads one of a job that passed, and `StageResult` gets the
  two fields with defaults.

**It keeps its blocks.** A stage job is given a directory for the 1 MiB blocks it reads by range
(`--blocks`), in place of the one under its staging directory.

- The directory is the dataset's in the round, the same for every attempt: a function of the layout, under
  the round's directory in the work root.
- `harness stage` removes it when it ends well and leaves it when it fails or is killed. The next attempt
  finds the blocks under the same file validators and asks the host for the rest.
- **Bytes read from kept blocks count toward the job's byte cap** as fetched bytes do, and are not counted as
  transferred. So a stage that is run again keeps the crops a first attempt would have kept, and the meter says
  what the host was really asked for. *call*, decision 7.
- **The report keeps the two numbers apart:** what counted toward the cap, and what the host was asked for.
  Only the second is charged to the root's `max_fetch_bytes` (§5.10).
- **Blocks are kept only for a file whose host named a version of it:** an ETag or a Last-Modified. The
  harness tells a file's blocks apart by its address, those two and its size, and a host may send neither.
  Such a file could be replaced by one of the same size between two attempts, and the artifact would hold
  blocks of both. It is read again from its start, as today.
- **The blocks stay while an attempt may still come,** so also under a `failed` row, which a diagnosis or a
  person may send back (§5.5). The keeper removes a round's blocks when its version is retired, and a
  dataset's when no attempt used them for 30 days. The Cache tab counts them.
- A file its reader takes whole lands in the raw cache as today, and a later attempt finds it there. A whole
  file that is cut partway is fetched again from its start.

Neither changes what a stage writes, so the staging version stays and nothing restages.

### 5.3 A host that fails gets one job at a time

buffer-api decides who may take a slot on a host (`Ledger._slots_for`). It learns a host's limit from the
slots its jobs held and their transfers (`hostlimits.py`). The rest is read from the same rows and stored
nowhere.

- **Evidence is a job that asked the host.** A job with no transfer row for the host says nothing of it: one
  that failed first on another host, read from the raw cache, or is an agent that never fetched.
- **A job gave up on a host** when its transfer rows for the host hold a request that was never served
  (`final`) with an outcome that is no status, a `5xx` or a `429`. `final` counts every failed attempt of
  such a request, so a request that was dropped once and then ended on a `404` counts too. *call*: read as
  stored; the run of §8 says how often that decides a rest. The exact count would be one more map in the
  meter, the last outcome of each request given up.
- **A host rests** when the three newest ended jobs that asked it each gave up on it. It stops resting when
  such a job ends that did not.
- **While it rests it takes one job at a time,** and none before a wait is over. The wait is as long as the
  host has been failing: from the end of the first job of the run of failures to the end of the newest, at
  least 15 minutes and at most 24 hours. *call*, decision 2.
- **Ten jobs that give up in one outage are one failure.** They end together, so the host has failed for
  minutes and the wait is 15 minutes. A count of failed jobs would have rested it for a day.
- **A job that still holds its slot after an hour was served.** The patience of §5.1 ends a job on a dead
  host within half an hour of its start, and the hour leaves as long again for the cluster's queue. So the
  host's limit is its learned limit again before a long job has ended. A job that waited longer in the queue
  lifts the rest too early: the host then gets jobs up to its limit once, they give up, and it rests again
  with a longer wait.
- **A job that is refused a slot is told why:** "`opara.zih.tu-dresden.de` rests until 14:20: its jobs gave up
  on it since 11:05. One job at a time."
- **While a host rests, its one job goes to the dataset that was tried least.** The ledger gives turns by
  weight. A host that serves some files and not others would give every job to the same heavy datasets that
  fail: its rest would never end, and a lighter dataset it could serve would never be tried. Among the rows
  that may start, the fewest attempts come first, then the weight. *call*.
- **The refusal says the rest as data too:** the host, since when and until when, in the answer of a
  reservation and of a turn. A round tells `waiting-host` from `waiting-slot` by it, never by the reason's
  words.
- **Every job is evidence and every job waits:** staging, preparation and snippet jobs. A dataset round and a
  snippet round wait as they wait for any slot.
- The rule holds whether `network.host_slots.adaptive` is on or off, and it has no setting.

What a host that is down costs: jobs up to its limit at the start, each asking eleven times for every request
it has open, over half an hour; then one job after 15 minutes, 45 minutes, about two hours, and so on to one
a day.

### 5.4 Two new words on the board

A dataset that will be staged later is not `failed` and not `waiting-slot`. Each of these rows holds nothing: no
lock, no reservation, no workspace.

| Status | The dataset | Its reason says |
| --- | --- | --- |
| `waiting-host` | has a host that rests (§5.3) | the host and since when it fails |
| `waiting-retry` | failed, and its next attempt has a time (§5.5) | how often it was tried, what ended the last attempt, and when the next one is |

**A row is written when its wait changes kind, never when the rest's next time moves.** A host with a
thousand datasets of a pool on it would have a thousand rows written at each step of its wait. The page shows
when the host's next job may start from the host's rest, which is one read. *call*.

For the round, both are as a dataset that waits for a lock:

- **They are outside the round at the staged gate.** Their weight is not in play, so the gate opens without
  them and a buffer at `staged` whose other datasets are done reads `waiting`, not `working`
  (`Ledger.still_staging` does not count them). In the round as built that is the list of waits the gate
  opens over (`GATE_WAITING`, `_outside`).
- **The round's day limit does not drop them.** `sourcing.dataset_timeout_days` settles a dataset so that a
  round can end. These do not keep it from ending. Two places apply the limit: the drop when it passes, and
  the step of a dataset that comes to wait after it. Both read one list of the words the limit spares, and a
  run that takes the round over spares them as the run before did.
- **A row the limit spared is never dropped by it.** A host that takes jobs again after the limit gives a
  slot to ten of its thousand rows. The others then wait for a slot, and the limit drops a row that waits
  for a slot. So a row that has waited for a host or a retry says so in its numbers, and the limit passes
  over it whatever it waits for next. While it waits for a slot it is in play at the gate, as any row is.
- **They are not stragglers.** After the approve a round waits for the datasets that are in play, and answers
  no lifecycle signal until they are done. It does not wait for these: with only such rows left the version
  is in its serving loop, which answers the keeper and a person as it does today.
- **The serving loop works them, as it works a rebuild.** A row whose time has come, or whose host takes
  jobs again, is staged beside the serving, by the same steps. A dataset that is staged then joins the
  version as the finished weight spec says (§5.6 there): its share of the draws is the others' until then,
  and the evaluation lists are filled as they are read.
- **Two things differ from a rebuild as it is built.** A rebuild begins with a signal and opens a waiting
  list of its own; these rows are there from the approve on, and the approve ends the pass and closes its
  list today. With this the rows of the two words stay listed across the approve. And a rebuild is short;
  these rows may wait for weeks. A version with only such rows is quiet: it hands its round over as a quiet
  version does, and the next run takes the rows up from the state.
- **A row that was never servable cannot stop a version.** The floor of a weighting group is checked when a
  rebuild ends, as today, and such a row leaves it where it was. A rebuild's own job that gave up on a host
  makes its row `waiting-retry` too; the floor is then checked without it, as for a rebuild that failed.
- **They end with the version.** A retire, a cancel or a new round's `go` abandons them as it abandons a
  dataset that waits for a slot, and a version that is `stopped` stages nothing.

The repair agent sights `failed` rows only, so it looks at neither.

### 5.5 A failed dataset is staged again

**When its job gave up on a host.** A stage job that fails with `unserved` in its report leaves its dataset
`waiting-retry`. The row counts its attempts and holds the time of the next:

| After attempt | 1 | 2 | 3 | 4 | 5 and later |
| --- | --- | --- | --- | --- | --- |
| The next one waits | 1 hour | 6 hours | 1 day | 3 days | 7 days |

*call*, decision 3. There is no last attempt.

- When its time has come the dataset asks for its turn like any other: the root's cap, a slot on each host,
  the record's lock, the quota. A host that rests makes it `waiting-host`.
- **An attempt is a stage job of its own,** with its own key, workspace and record, as a step of a dataset
  round that runs again takes the next attempt. The row gets a count `attempt` beside `rebuilds`, which
  goes on counting pyramids that were lost and says that a job is a rebuild. A job is named by both. All
  attempts share the blocks of §5.2.
- **Five places name a stage job today,** by the round, the record, the rebuild and the try: the job's key
  and its reservation (`turn_key`), its workspace (`stage-<record>-r<n>`), what the activities are told
  (`StageOf`), the workspaces a pass's result links, which it computes from the rows (`_in_pass`), and the
  marker of the entry that says it failed. The attempt enters all five: the ledger keeps one body for a
  marker, so two failed attempts under one marker would be one entry.
- **An attempt stages the binding its round read.** A start reads the dataset's prepared binding again and
  takes it as it is now. A dataset that was reworked while it waited a week would be staged into a version
  that never planned it (§3). So an attempt that finds another binding than the round read first ends
  `failed` and says so; a dataset that was revoked fails as not prepared, as today. Neither is tried again,
  and the dataset joins at the next Start.
- **An attempt is not what the round history spec calls a try.** A try there is one reservation for the same
  job: a start that was kept takes its next try under the same key and workspace. An attempt has tries.
- Each attempt that fails writes one timeline entry with its job's record, and the board row links the
  newest.
- An attempt that fails without `unserved` leaves the dataset `failed`.

**When it failed for another reason.** The dataset is `failed`, and the repair agent's rule for a failed stage
looks at it as today. One thing changes in what follows the diagnosis:

| Cause | Today | With this |
| --- | --- | --- |
| `passing`, `service` | the case ends, nothing is run | the agent sends the buffer a `retry` for the record; the case ends `resolved` |
| `data` | a `go` with a note: the dataset is reworked | the same |
| `definition`, and every other | the case ends, nothing is run | the same |

- `retry` is an action of the buffer's stage table at `sourcing`, `staged` and `serving`. It names a record
  whose row is `failed` and the job that failed. The workflow makes the row `waiting-retry`, due at once, and
  refuses a `retry` whose job is not the row's: a diagnosis of the first attempt may arrive after a person
  sent the dataset back and the second failed for another reason. A board row does not move the buffer's
  revision, so the revision cannot say it.
- It counts as a step that starts work, so the repair agent's limit of remedies a dataset in seven days holds.
- The page offers a person the same on a failed row of the board, as *Try again*. *call*, decision 6.

**On the round as built.** The round keeps where each dataset stands as a row of the workflow's state, names
a dataset by its position in the round's plan, keeps its waiting list in the ledger and waits with one
activity that asks (`await_turns`). A retry is one more row that waits. What it needs there:

- **Three numbers a row.** `DatasetStatus` holds the count of attempts and the time of the next, with defaults.
  A row leaves the workflow packed: numbers in a fixed order, with the zeros at its end left out (`pack`).
  They are added at the end, so a dataset that never failed costs nothing. The two words are added at
  the end of `ROW_STATUSES`, which a packed row names by index. The time is whole minutes from the moment
  the round began to source, which the state holds. The mark of a row the day limit spared (§5.4) is a
  third number after them: a row that waited for a host has no attempt to tell it by.
- **A row that waits holds nothing and names the step `wait`.** `finish_stage` answers `waiting-retry`
  beside `servable`, `failed` and `lost`. The workflow counts the attempt, computes the time from its own
  clock and the table above, and the row joins the waiting list. It is never among the rows a run hands on
  in full (`active`): those have a reservation or a job.
- **The list's entry carries the time and the attempt.** `write_turns` sends them and the ledger's turn
  passes over the entry until then. Such an entry gets no wait note on its hosts: a note holds other roots
  back from a host (`Ledger._slots_for`), and this row does not ask for the host yet.
- **A resting host reaches the row as a word.** `await_turns` writes the rows that buffer-api refused with a
  rest (§5.3) as `waiting-host` and answers their positions under that word (`TurnsAt.waits`), as it does
  for a lock and the quota. So the gate can open.
- **A row waits for its time as it waits for a turn.** The round's one `await_turns` asks every 30 seconds
  for as long as a row is listed. It writes nothing to the run's history while nothing changes, and the
  repair agent sees an activity in flight, so a round that only waits is not taken for one that is stuck.
  It holds one of the worker's `max_turns` places (100 by default) for as long as it runs (§5.8).
- **A round decides at its start whether its datasets retry,** as it decides whether it works in steps, and
  keeps the choice in its state. It retries only when the harness it pinned keeps blocks and reports a
  failure (§11). `finish_stage` is told, and a round in flight at the release ends as it
  began (§11).
- The rows are worked by the same steps in every place a round waits, the serving loop among them (§5.4).

An attempt costs what a stage costs there: three activities, and about twelve events with its share of the
round's (measured at 3,000 datasets, round state spec §14). A buffer in which 300 datasets each retry once a
week hands over about every three weeks. A row that waits for its time writes nothing to the run's history.

**On large pools.** That draft moves a dataset's progress from the workflow's state to a scheduler row in the
ledger, and reserves there what this spec needs: the kind of wait, the attempt and the time (§5.8 there). Built
on it, the count and the time are columns, the rows that are due are an index, and nothing is packed. §5.1 to
§5.3, §5.6 and §5.7 are the same on either. Which comes first is decision 4.

### 5.6 How reliable a host is

One figure for each host, from the transfer rows the ledger holds:

> reliability = the share of attempts the host answered, over the last seven days

- **Not answered:** an attempt that ended with no complete answer (`dropped`, `connect`, `timeout`,
  `truncated`: the outcomes that are no status), or with a `5xx`.
- **Answered:** every other status. A `429` is the host asking us to wait, and a `403`, `404` or `416` is
  about the request. Neither says the host is unreliable.
- **Shown as a whole percentage, rounded down,** so that 100% means every attempt was answered. With fewer
  than 20 attempts in the window there is no figure, and the page says how many there were.
- One function computes it (`throughput.py`), and every summary of a host that buffer-api serves carries it.
  The page formats it in one place.
- **Nothing reads it but the page.** A week's average says how a host has been. Whether to send it a job now
  is decided by §5.3, from its newest jobs.

*call*, decision 5: what counts, the window and the least number of attempts.

### 5.7 What a person sees

- **The Hosts page.** A column `reliable` in place of `failed`, which counts every `429` and `404` against a
  host. It sorts, and the requests given up stay beside it. A host that rests says so in its `jobs` cell, with
  the time of its next job.
- **A host's page.** The figure with its numbers ("93% reliable: 63,800 of 922,000 attempts in seven days got
  no answer"), one figure for each of the seven days, and the figure per load level where the failed share is
  today. A host that rests says since when, why, and when its next job may start.
- **A dataset's page.** The Hosts card gets the column `reliable` for each host the dataset needs.
- **Where a buffer is defined.** The plan lists the hosts of its pool: each with its datasets, their share of
  the sampling weight and its reliability, least reliable first, a host that rests marked. The same list is on
  the plan a round waits at for its approve. It informs: the plan leaves no dataset out for its host.
- **Where a run is started.** The dialog that asks which hosts to approve shows the figure beside each host
  that has one, for a buffer and for a preparation request.
- **The board.** The two words of §5.4 with their reasons, each host a link to its page. A row that was tried
  more than once says how often.

### 5.8 What it cannot do

- It does not make a host answer. A dataset on a host that stays down is asked for once a day, with the
  others on that host, and is never staged.
- A job that is killed loses the piece it was fetching by range, at most 8 MiB a connection, and the whole
  file it was fetching, whatever its size.
- A host that serves wrong sizes is not seen as failing (§3).
- Blocks of a dataset that is tried every week stay on disk until its version is retired. One attempt reads
  at most `limits.job_bytes`, which is 50 GB by default. Blocks of a file that changed between two attempts
  stay beside the new ones, so a dataset may hold more than that.
- A buffer with rows that wait holds one of a worker's `max_turns` places for as long as they do. One timer
  for the earliest time would free it. It would need a wake when a resting host takes jobs again, and the
  waiting list's notes name no round to wake today.
- The blocks of a pool are under no quota. A thousand datasets on one host that each failed after reading
  keep a thousand times what each had read, in the work root. The Cache tab counts them (§5.2), and the
  keeper removes those no attempt used for 30 days; a cap on them would be a rule of its own.
- A waiting list that cannot be written fails every row that waits for a turn (§5.9), also the rows that
  wait for a host or a retry. They are `failed` and can be sent back (§5.5).
- A body that is longer than the host declared is asked again for 28 minutes like one that was cut (§5.1),
  though asking again cannot help.
- The rest is this installation's. Another installation behind the same address goes on reading the host.
- Three jobs in a row that each lost one request rest a host that mostly serves. It then takes one job for 15
  minutes. With the patience of §5.1 a lost request means half an hour without an answer, so this is rare;
  §8 counts it on the stored rows before anything is built.

### 5.9 Many rows at once

A pool holds up to 3,000 datasets, and one host may hold a thousand of them: on the dev installation one host
has 1,203 datasets. What happens to a host happens to all its rows together. Temporal ends a run that has
2,000 activities open, and the review of the build found a round that scheduled one activity for each of
3,000 refused datasets (round state spec §15). So:

- **Nothing here is an activity a dataset.** A host that starts to rest, a host that takes jobs again, a
  retire that abandons the waiting rows and a cap that refuses them are each one answer or one activity that
  names positions, and the activity writes the board rows.
- **An attempt's own steps stay a dataset's:** `start_stage`, the wait for its job, `finish_stage`. The
  host's rest and the root's `max_concurrent_jobs` bound how many run at once.
- **What it costs, as measured at 3,000 datasets** (round state spec §14): a board row takes 2.5 ms to
  write, so a host with 1,000 datasets that starts to rest is 2.5 seconds inside one activity. The positions
  of 3,000 rows under their words are about 15 kB of an ask's arguments.

What the review's fixes ask of every new step, and so of these:

- An activity that begins or ends a step is one that a run which hands over no longer begins
  (`STEP_ACTIVITIES`).
- What a run decides when a row changes, the run that takes the round over decides again from the rows: that
  the gate may open, that the limit spares a row, when the next attempt is due. Each has a test that hands
  the round over first.
- A row that holds nothing names no step at which a row holds something.
- A waiting list that cannot be written ends the pass's turns, and each row that waits for one fails with the
  reason. The rows of §5.4 wait for a turn too.

### 5.10 The root's caps over months

A buffer is one root of the budget, and every attempt is a job of it. Three caps end a root's work and do not
pace it: `max_jobs`, the jobs launched in the root's epoch, `max_fetch_bytes`, the bytes those jobs fetched
(500 GB by default, a failed job's too), and `max_days`, the epoch's age. An epoch begins
anew only when nothing of the root is open and it is older than `max_days` (`Ledger._epoch`). A cap that ends
work refuses every dataset that waits, and they fail.

That is right for a round, which a person starts again. It is wrong for a version that retries for months. On
its fifteenth day one open job is enough for every waiting row to be `failed` because the root grew old, and
§3 rules that out.

- **A row with an attempt behind it is not failed by a cap.** Refused, it stays `waiting-retry`, its reason
  names the cap, and it asks again after its next wait. A row on its first attempt fails as today. *call*,
  decision 8.
- **Bytes read from kept blocks are not charged to the root again** (§5.2). An attempt adds what it asked a
  host for.
- **The epoch's rule stays.** A version whose attempts are days apart has nothing open between them, so its
  epoch begins anew by the rule there is, and `max_jobs` counts the attempts since.
- **`max_jobs` has to hold a round and its retries.** By the waits of §5.5 a dataset that keeps failing
  launches five jobs in its first five days and one a week after that. The administrator's guide says so
  where it says how to set the cap for a large pool.

## 6. What changes and what does not

| | Today | With this |
| --- | --- | --- |
| a request a host does not answer | given up after 2.4 minutes | after 28 |
| a stage job that fails | says so in its log | reports whether a host ended it, and keeps its blocks |
| a host whose jobs give up | gets every job up to its limit | one job at a time, at growing intervals |
| a dataset whose job gave up on a host | `failed` until a person restarts the round | `waiting-retry`, staged again without end |
| a dataset on a host that is down | fails, or is dropped at the day limit | `waiting-host` |
| a diagnosis `passing` or `service` | nothing is run | the dataset is staged again |
| a second attempt | reads again what the first read by range | reads what is missing |
| how reliable a host is | a failed share on the Hosts page that counts `429` | one figure, in five places |
| a host that fails under a thousand datasets of one pool | | one answer for the round, no activity a dataset |
| a cap that ends the root's work | fails every dataset that waits | fails a first attempt; a retry waits |
| who may take a slot, a host's learned limit, artifacts, the staging version, rework | | unchanged |

## 7. Constraints

- **The harness keeps promises to every dataset** (mia-snippets SPEC §0). The three changes are its own
  promises: generic transport (the waits), reporting what it did (`unserved`) and its limits (the byte cap over
  kept blocks). None knows a host, a format or a dataset. The harness deploys first.
- **Activity results are wire format.** New fields of `StageResult` and `DatasetStatus` have defaults.
  `Finished.status` gets a word, which only a round that decided to retry is answered (§5.5).
- **Everything that crosses Temporal is listed and bounded.** The three numbers of a row and the positions
  under the two words go into the list of `tests/test_buffers_state.py` with what
  bounds each. That test holds the state of 10,000 rows under 1 MiB.
- **A run that hands over begins no step.** A new activity that begins or ends one is in `STEP_ACTIVITIES`.
- **The stage tables are the state machine.** `retry` goes into `STAGE_ACTIONS` first, and `waiting-host` and
  `waiting-retry` are board words beside `waiting-slot`: a version's state does not change.
- **One place decides who may have a slot.** The rest is part of `Ledger._slots_for`.
- **No static config for what a run can learn.** The rest and the figure are computed from stored rows.
- **Nothing selects by matching prose.** A retry follows from `unserved` or from a diagnosis's `cause`, never
  from an error's words.
- **Only the keeper deletes,** with one exception that this spec widens: a stage job removes its own blocks
  when it ends well, as it removes its staging directory.
- **One module names every directory.** The blocks directory is a function of the layout.
- **Only a subject's status says that a human is needed.** A dataset that waits for an attempt calls for nobody,
  and a buffer's status does not change for it.
- **The repair agent asks, like anyone.** Its `retry` goes through the action route as the actor `repair`,
  with the revision it read.
- **Answers are stored as the job counted them.** Which outcomes are "not answered" is decided where the
  figure and the rest are computed, in one function each.
- **Workflow code is deterministic.** An attempt's time is computed from the workflow's clock when the
  failure is recorded, and the ledger compares it with its own. A round decides at its start whether it
  retries, so a round in flight issues the commands it began with.

## 8. Tests and the check on the installation

Before anything is built, the rule of §5.3 is run over the production ledger's slot and transfer rows of
2026-12-13 to 2026-12-23: which hosts would have rested, when and for how long. It settles decision 2.

Tests, each named after what it holds or the incident it comes from:

- A request that is refused for 20 minutes and then served is served, and its job goes on.
- A stage that ends on a request never served reports the host and the outcome; one that ends on a `404`, on
  a reader's error, or on another error after a reader caught such a request reports none.
- **A job that read 34 GB and gave up fetches only what it lacks on its next attempt** (2026-12-23): the blocks
  are there, the host is asked for the rest, the root is charged for the rest alone, and the crops kept are
  those of a job that never failed.
- Two attempts at a file whose host names no version of it: the second reads the file from its start.
- A stage that ends well leaves no blocks; a `failed` row keeps them; the keeper removes those of a retired
  version and those no attempt used for 30 days.
- **A host that answers `503` to everything gets one job at a time** (2026-12-23): after three jobs gave up,
  the fourth waits 15 minutes and the wait grows to a day.
- **Ten jobs that give up in one outage rest their host for 15 minutes, not a day.**
- A job that ends without giving up ends the rest; so does one that holds its slot for an hour; a job that
  ended and never asked the host does neither.
- On a resting host a dataset that was never tried goes before a heavier one on its fifth attempt.
- Properties of the rest, over any sequence of job endings: no job starts before the wait is over, at most
  one runs while the host rests, and no wait is longer than 24 hours.
- A dataset whose job gave up is `waiting-retry` with the waits of §5.5, and the fifth and every later wait is
  seven days.
- The staged gate opens over `waiting-host` and `waiting-retry` rows, the day limit drops neither, and a
  retire abandons both.
- A dataset that is staged on its third attempt while the version serves joins it, and the version answered
  a keeper's signal while the dataset waited.
- A rebuild whose job gave up on a host waits and is staged again; a row that was never servable stops no
  version.
- A diagnosis of `passing` sends a `retry`; a `retry` for a row that is not `failed` is refused.
- The reliability figure: `429` and `404` count as answered, `503` and a dropped attempt do not, 19 attempts
  give no figure, and 99.96% reads 99%.
- The page's tests: the column on the Hosts page and the Hosts card, the plan's host list, the start dialog.
- **A host with 1,000 datasets of a pool starts to rest:** one answer makes them `waiting-host`, no workflow
  task schedules more than 100 activities, and no payload is over 1 MiB. The same when the host takes jobs
  again and when a retire abandons them.
- A run that takes the round over after the day limit spares the rows of both words, opens the gate over
  them and starts the attempt that is due.
- A version that serves with rows due in a week adds nothing to its history until the time, and the repair
  agent opens no case about it.
- **A host takes jobs again after the day limit, with more datasets than slots:** none of its rows is
  dropped.
- A dataset that was reworked while it waited is not staged: its row is `failed` and says why.
- A `retry` that names another job than the row's failed one is refused.
- Two attempts that fail leave two entries.
- A cap that ends the root's work fails a first attempt and leaves a row with an attempt behind it
  `waiting-retry`.
- The state of 10,000 rows that each wait for their fifth attempt is under 1 MiB.
- The replay fixtures there are replay unchanged, and a round with a retry has a fixture of its own.

The check on dev, with a host that fails at the time (on 2026-12-23 one answered `503` to everything), a
buffer that holds datasets on it and on hosts that serve:

- the failing host takes one job at a time and its datasets read `waiting-host`;
- the gate opens without them, and the buffer serves;
- a stage job that is killed halfway is `failed`, and sent back with *Try again* it reads only the rest, by
  its transfer rows;
- the figure of each host on the page against the same count made by hand from the ledger.

## 9. Build order

1. The rule of §5.3 over the stored rows (§8), and the reliability figure with the page (§5.6, §5.7). Neither
   needs the others.
2. The harness: the waits, the report, the kept blocks (§5.1, §5.2). Released before what follows. The waits
   help from that release on.
3. The worker reads a failed stage's report, gives every attempt the dataset's blocks, and the keeper removes
   them (§5.2).
4. The rest in the ledger's slot decision, its reason in a refusal, and the host's page (§5.3).
5. On the round's rows as built, or on large pools' scheduler row (decision 4): the two board words, the
   retry and its waits, the gate, the day limit, the serving loop, many rows at once and the root's caps
   (§5.4, §5.5, §5.9, §5.10).
6. The `retry` action, the repair agent's step and the button (§5.5).
7. The check on dev.

The Reference, the guides and `AGENTS.md` change in the commits of steps 1 to 6 that change what they
describe.

Steps 1 and 2 wait for nothing. Steps 3 to 6 are released together. The round they need is on `dev` since
2026-12-25 and reaches production with its own release.
The rest is not released before the rows can wait for it: in the round as built a job that a resting host
refuses is `waiting-slot`, which holds the staged gate shut and is dropped at the day limit.

Left to the builder: the names of the fields, the route's shape for the plan's hosts, where the blocks
directory sits in the round's directory, how the report is written when the command is killed (it is not: a
killed job has no report and its dataset is `failed`), and how the plan's host list is computed without the
second that `GET /hosts` takes today.

## 10. Decisions for the user (defaults in bold)

1. A request is asked again for **28 minutes** (waits of 1, 4, 16, 60 and 120 seconds, then five of 300).
   Longer outlasts more outages and holds a cluster slot longer.
2. A host rests after **three** jobs in a row gave up on it; its wait is **as long as it has been failing,
   from 15 minutes to 24 hours**; a job that holds its slot for **an hour** was served. The run over the stored rows
   (§8) may change these.
3. A dataset's attempts wait **1 hour, 6 hours, 1 day, 3 days, then 7 days, with no end**. The other choice is
   a last attempt, after which the dataset is `failed` and a person or a new round takes it up.
4. The rest, the retry and the two board words are built **on the round as it is on `dev`, next** / after
   large pools, on its scheduler row. The second is the order approved on 2026-12-25 (round state spec §9,
   decision 4), when large pools was the next piece of work. Large pools has since been filed as a later
   upgrade (issue #145), and a pool of 3,000 holds every dataset an installation has prepared today. The
   first costs three numbers in a packed row, which large pools turns into columns (§5.5). The proposal
   changes an approved order, so it is the user's to say. Steps 1 and 2 of §9 wait for nothing either way.
5. The figure counts **no answer and `5xx` as not answered, and `429` and every `4xx` as answered**, over
   **seven days**, from **20 attempts**, and **takes the place of the Hosts page's `failed` column**. Thirty
   days would give more hosts a figure and hide a bad week.
6. A person gets *Try again* on a failed row of the board: **yes**.
7. Bytes read from kept blocks count toward a job's byte cap: **yes**. Otherwise a stage that is run again
   keeps more crops than a first attempt, and an artifact depends on how often its job failed.
8. A cap that ends the root's work (`max_jobs`, `max_fetch_bytes`, `max_days`) and a row with an attempt
   behind it: **the row stays `waiting-retry` and asks again after its next wait** / it fails as a first
   attempt does, and a person or the repair agent sends it back (§5.10).

## 11. Rollout

- The harness first, through dev's fork, with a release of `mia-harness`. The staging version does not change.
- No setting is added.
- A round decides at its start whether its datasets retry. A round in flight at the release ends as it
  began: its failed datasets stay `failed`. A buffer's next round stages them, and from then on its rows wait
  and retry.
- An installation sets `autonomy.root.max_jobs` for its largest pool and that pool's retries (§5.10).
- A round pins its harness. One whose harness keeps no blocks or reports no failure does not retry, as a
  round pinned to a harness that reads no time axis plans no series (`jobspec`): deploying the harness first
  does not change the harness of a round that began before.
- A host rests from the first reservation after the release of step 4, by the rows already stored.

## 12. What the build settled

Steps 1 to 6 of §9 are built and merged onto `dev`, the harness onto the `dev` branch of mia-snippets and the
fork's `main`. Step 7, the check on dev, is §13.

**The rule of §5.3 over the stored rows (§8).** Run over 978 slot rows and 131,798 transfer rows of 55 hosts,
2026-12-13 to 2026-12-23:

- The rule rests two hosts and no other. `ftp.ebi.ac.uk` rests 11 times, for 5 minutes to 4.5 hours each;
  112 of its 274 jobs gave up. `opara.zih.tu-dresden.de` rests once and does not stop: 19 of its 19 jobs gave
  up.
- No host that mostly serves rests. The defaults of decision 2 stand: three jobs, 15 minutes, 24 hours.

**The harness (§5.1, §5.2).**

- Blocks are kept only of a file whose host sent an ETag or a Last-Modified. A file with neither is read from
  its start by every job: nothing says that a kept block is still a part of it.
- A round learns that its harness keeps blocks from a file of the harness (`STAGE_ATTEMPTS`), read into the
  pin (`BufferPins.retries`).

**The round (§5.4, §5.5, §5.9, §5.10).**

- One flag decides both that a round's datasets retry and that it knows the two board words:
  `BufferState.retries`, which is true when the round works in steps and its pinned harness keeps blocks. It
  follows from the recorded pin, so no patch marker asks it and the existing replay fixtures replay unchanged.
- The attempts of a dataset are counted through the round, across its rebuilds, and never set back. So no
  two jobs of a dataset in a round share a key, a workspace or an entry.
- An attempt that is followed by another has the entry `dataset <round> <record> attempt <n>`, which links
  its job; the pass's result does not link it again. The attempt that fails the dataset has
  `dataset <round> <record> failed a<n>`.
- The time of the next attempt is kept twice, for two readers. The waiting list goes by the workflow's clock,
  in whole minutes since the round began to source. The board row's text names the worker's clock, to the
  minute. They differ by seconds.
- The waiting list is closed at the approve and opened again by the serving loop. The tasks of the datasets
  that wait for a host or an attempt end after the stragglers, and the serving loop works each from its row.
- A run that takes a version over at `serving` works every dataset of the round that is not settled, not only
  a rebuild's.
- A round that has nothing servable at its day limit and only datasets of the two words left stops ("nothing
  to serve"), and their rows are `failed` with the reason that the version stopped.
- A pyramid that is reused is read from the saved directory. The build directory of a failed attempt is never
  read as what a round staged.
- A later attempt of a rebuild compares its binding with the copy the rebuild read, not with the round's
  first.
- A board row names the host its dataset waits for as a field (`host`), also for a wait for a slot. The page
  links the host from the field. Nothing reads the host out of the reason.

**The `retry` action (§5.5).**

- It names the dataset and the job that failed by the address of the job's record, which is what the board's
  row holds and what the repair agent's case holds.
- buffer-api checks it against the board of the buffer's round: the row is `failed` and its job is the one
  named. The workflow checks its own row again (the version, the status, and the workspace name of the row's
  rebuild and attempt) and writes a timeline entry when it carries a retry out for none of them.
- A row that failed without a job (a binding that was refused, a dataset bound again, a cap on a first
  attempt) has nothing to name and cannot be sent back. It is staged by the buffer's next round.
- The cause `service` ended a case `dropped` before, with what it would take. It now sends a `retry`, as
  `passing` does.
- A round that stages no dataset again (it began on a harness that keeps no blocks) says so in the timeline
  when it is sent a `retry`. The page offers the button on such a round too.
- A dataset that was sent back, staged and later revoked fails under an entry that names its attempt, so the
  entry of the attempt that failed first stays.

**The checks.** The harness suite: 487 passed. This repository: 202 workflow tests passed and 1 skipped, with
every existing replay fixture unchanged and one new fixture (`buffer_history_retry.json`); 2,721 other tests
passed; ruff, mypy and Biome clean.

**What a review of the harness found (2026-12-26).** Three of its four points were taken:

- A kept block of another length than the block's is no block: it is fetched again.
- A stage that ends well removes the block directories the harness names, and nothing else of the directory
  it was given.
- A request whose last attempt met no host (a failure on this side) is not one its host never served,
  whatever an earlier attempt met.
- An error raised while a reader handles such a request is still about it: that stands. With the host back
  the first request is served.

Not taken, and its own issue: a range answer is not compared with the file's version (#146). It is as old as
range reads, and kept blocks do not widen it: each attempt asks for the version anew.

## 13. The check on dev

On 2026-12-26, on dev, after the merge and a restart. Two buffers: one of 710 datasets whose earlier round
had left 94 datasets unstaged, and one of four datasets made for the check.

| What | Result |
| --- | --- |
| A host that did not answer | Three datasets whose host answered `503` to every attempt, or dropped every connection, read `waiting-retry` after a job of 28 minutes, each with its host and the time of attempt 2, an hour later. |
| Failures that are about the request | 14 datasets failed on a `404`, a `403`, a host that is not approved, a file that is no zip or a memory error. Each reads `failed` and none is staged again. |
| The gate | It opened over the three rows that waited, at 692 of 709 datasets servable. Approved, the version serves. |
| A host that rests | Two hosts rested, each after three jobs since the day before gave up on it. Their datasets read `waiting-host` when attempt 2 was due, and in the second buffer from the round's start, with the host and since when it rests. The third dataset's attempt 2 ran while the version served. |
| A stage job killed after three minutes | Its row reads `failed` and names the job. Its 180 blocks stayed, 185 MB. |
| *Try again* for it | Accepted. Attempt 2 ran in a workspace of its own and staged the dataset. Its report counts 3,424 MB read, 185 MB of them from the blocks kept; its transfer rows hold 3,242 MB, which is the rest. The blocks are gone after it. |
| The figure of each host | Equal to a count made from the ledger's transfer rows, for each of the 104 hosts with an attempt in seven days: attempts, attempts not answered, and the percentage. The 99 other hosts have no figure on either side. |

Not seen: a resting host taking one job at a time. Both rests end the next morning, and each host has one
dataset that waits.

Found:

- **The directory a stage job is given for its blocks stays, empty, after the stage ends well.** It is where
  the job's sandbox mounts it, so the job cannot remove it. The keeper removes it with the round's others.
- **A `go` at `staged` is refused while the round still stages datasets** ("a round is already running"),
  and the page offers it there. A cancel first, then the `go`, starts the round. As before this build.
- **The whole suite had one test that depended on the machine's speed** (a host with 1,000 datasets rests
  and takes jobs again): it skipped a minute where the round's next ask is thirty seconds away. It skips 31
  seconds now.

The checks at the end, on `dev`: the harness suite, 490 passed; this repository, 2,929 tests passed and 1
skipped; ruff, mypy and Biome clean.
