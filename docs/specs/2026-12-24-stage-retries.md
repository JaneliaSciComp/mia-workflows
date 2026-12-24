# MIA: a buffer keeps trying for its data, and a host that fails is left alone — Spec

**Status:** v0.1 · 2026-12-24 · draft, not approved, nothing built. The direction is the user's (2026-12-23):
a buffer is used for months, so it goes on trying to get the data it lacks, robustly, for many datasets at
once, and without stressing the hosts it reads; and every host gets a simple reliability figure that the page
shows wherever a person decides about hosts. What is marked *call* is the author's, and §10 lists the decisions
that are the user's to make. Rests on the [host slots](2026-12-18-host-slots.md) spec (who may take a slot,
§5.2, and a host's learned limit, §5.5, stay as they are), the [host throughput](2026-11-21-host-throughput.md)
spec (what a job's transfers record), the [stage failure repair](2026-12-06-stage-failure-repair.md) spec, the
[finished weight](2026-12-06-finished-weight.md) spec, and, for §5.4 and §5.5, on the
[buffer round history](2026-12-23-buffer-round-history.md) spec, which is itself a draft on the branch
`round-batches` (§10, decision 4).

## 1. Intent

A buffer round runs one stage job for each dataset. A job whose host stops answering fails, the dataset is
settled `failed`, and nothing tries it again: not the round, and not the repair agent, which diagnoses a failed
stage and reruns nothing when the cause has passed. The dataset stays out of the buffer until a person restarts
the whole round.

Trying again is the easy part, and by itself it would make things worse. Three facts decide the design:

- **A job gives up too early.** One request is asked again for 2.4 minutes, and hosts fail in longer bursts.
- **A job that gives up loses what it read.** Bytes read by range are kept in the job's own directory, which
  goes when the job ends. A second try asks the host for all of it again.
- **A host that is down gets a job for every dataset on it.** Each fails in turn.

So the design has three layers, and each one leaves less for the next: a job waits out an outage, a host that
fails gets one job at a time, and a dataset that still failed is tried again, at growing intervals, from the
bytes it already has, for as long as its buffer lives.

Beside them, one figure says how reliable a host is. It is for people. Nothing in the system decides by it.

## 2. What happened

The production installation, 2026-12-23, one round of one buffer over 298 datasets, eleven hours in: 198
servable, 30 failed, 70 staging or waiting.

| Host | Failed | What the jobs met |
| --- | --- | --- |
| `ftp.ebi.ac.uk` | 20 | 10 gave up on a request that was refused, dropped or timed out; 10 got an answer of the wrong size (four `416`, four files of 4,096 bytes, two others) |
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
  six, six in a row would be one request in 46,000. Ten jobs ended that way in one evening, three of them
  within two minutes of each other.
- **Most of what was read was read for nothing.** The 20 failed jobs had read 70 GB from that host, of the
  113 GB that all its ended jobs of the day read. One had read 34 GB over 10.8 hours when a burst ended it.
  A second try reads those bytes again.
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

1. A stage job outlasts an outage of half an hour without failing and without pressing the host.
2. A host whose jobs keep giving up gets one job at a time, at growing intervals, until one is served. This
   holds for every job that reads the host: staging, preparation and snippet jobs.
3. A dataset whose stage job gave up on a host is tried again without a person and without an agent job, for
   as long as a version of its buffer holds it: while the round sources, at the staged gate and while the
   version serves.
4. A later try asks the host only for the bytes the earlier tries did not get.
5. In the long run a dataset that keeps failing costs one job a week, and a host that stays down one job a day.
6. A person sees how reliable a host is, as one percentage, on the Hosts page, on a dataset's page and where a
   buffer is defined and started.

Non-goals:

- An answer of the wrong size or content (the `416` and the 4,096-byte files of §2). The harness does not name
  it as the host's failure, so it takes the path of any other failed stage: the repair agent's diagnosis, and
  from there a retry or a rework (§5.5).
- A reworked dataset joining a version that serves. Its new binding reaches a buffer at the next Start, as
  the stage failure repair spec has it.
- What other installations send the same host from the same address.
- The retries of a dataset round's own jobs. They wait for a host that rests (§5.3), and nothing more changes
  for them.

Anti-goals:

- No try that starts from zero while the bytes of the last one are on disk.
- No agent job to decide that a refused connection may be tried again.
- No decision of the system that reads the reliability figure.
- No dataset settled for good because a host was down or a round grew old.
- No list of hosts kept by hand, and no setting per host.

## 4. Approaches

- **The repair agent retries.** It already looks at failed stages. But it runs an agent job for each, is held
  to three remedies a dataset in seven days and to a daily budget, and looks only once a round has reached its
  gate. That is right for the question whether a binding is wrong and wrong for 200 refused connections.
- **Run failed jobs again on a timer.** At the failure rate of §2 the long jobs die again, and each try reads
  what the last one read. It multiplies traffic to exactly the hosts that are struggling.
- **Keep everything a job reads in the raw cache.** A retry would find its bytes there, and so would every
  later round. But range reads are kept out of the raw cache on purpose (a buffer reads what its crops touch),
  and holding them all would fill the quota that staging waits on.
- **Chosen:** the three layers of §1, with the bytes of a failed try kept only until the dataset is staged.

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

- The directory is the dataset's in the round, the same for every try: a function of the layout, under the
  round's directory in the work root.
- `harness stage` removes it when it ends well and leaves it when it fails or is killed. The next try finds
  the blocks under the same file validators and asks the host for the rest.
- **Bytes read from kept blocks count toward the job's byte cap** as fetched bytes do, and are not counted as
  transferred. So a retried stage keeps the crops a first try would have kept, and the meter says what the
  host was really asked for. *call*, decision 7.
- The keeper removes a dataset's blocks when its row is neither waiting for a try nor staging, and a round's
  when its version is retired. The Cache tab counts them.
- A file its reader takes whole lands in the raw cache as today, and a retry finds it there.

Neither changes what a stage writes, so the staging version stays and nothing restages.

### 5.3 A host that fails gets one job at a time

buffer-api decides who may take a slot on a host (`Ledger._slots_for`). It learns a host's limit from the
slots its jobs held and their transfers (`hostlimits.py`). The rest is read from the same rows and stored
nowhere.

- **A job gave up on a host** when its transfer rows for the host hold a request that was never served
  (`final`) with an outcome that is no status, a `5xx` or a `429`.
- **A host rests** when its three newest ended jobs each gave up on it. It stops resting when a job ends that
  did not.
- **While it rests it takes one job at a time,** and none before a wait is over. The wait is as long as the
  host has been failing: from the end of the first job of the run of failures to the end of the newest, at
  least 15 minutes and at most 24 hours. *call*, decision 2.
- **Ten jobs that give up in one outage are one failure.** They end together, so the host has failed for
  minutes and the wait is 15 minutes. A count of failed jobs would have rested it for a day.
- **A job that is still running after 45 minutes was served.** The patience of §5.1 ends a job on a dead host
  within half an hour. So the host's limit is its learned limit again before a long job has ended.
- **A job that is refused a slot is told why:** "`opara.zih.tu-dresden.de` rests until 14:20: its jobs gave up
  on it since 11:05. One job at a time."
- **Every job is evidence and every job waits:** staging, preparation and snippet jobs. A dataset round and a
  snippet round wait as they wait for any slot.
- The rule holds whether `network.host_slots.adaptive` is on or off, and it has no setting.

What a host that is down costs: jobs up to its limit at the start, each of ten requests over half an hour, then
one job after 15 minutes, 45 minutes, about two hours, and so on to one a day.

### 5.4 Two new words on the board

A dataset that will be tried later is not `failed` and not `waiting-slot`. Each of these rows holds nothing: no
lock, no reservation, no workspace.

| Status | The dataset | Its reason says |
| --- | --- | --- |
| `waiting-host` | has a host that rests (§5.3) | the host, since when it fails, and when its next job may start |
| `waiting-retry` | failed, and its next try has a time (§5.5) | how often it was tried, what ended the last try, and when the next one is |

For the round, both are as a dataset that waits for a lock:

- **They are outside the round at the staged gate.** Their weight is not in play, so the gate opens without
  them and a buffer at `staged` whose other datasets are done reads `waiting`, not `working`
  (`Ledger.still_staging` does not count them).
- **The round's day limit does not drop them.** `sourcing.dataset_timeout_days` settles a dataset so that a
  round can end. These do not keep it from ending.
- **They go on after the approve,** as a dataset that lands late does. A dataset that is staged while the
  version serves joins it as the finished weight spec says (§5.6 there): its share of the draws is the
  others' until then, and the evaluation lists are filled as they are read.
- **They end with the version.** A retire, a cancel or a new round's `go` abandons them as it abandons a
  dataset that waits for a slot.

The repair agent sights `failed` rows only, so it looks at neither.

### 5.5 A failed dataset is tried again

**When its job gave up on a host.** A stage job that fails with `unserved` in its report leaves its dataset
`waiting-retry`. The row counts the tries and holds the time of the next:

| After try | 1 | 2 | 3 | 4 | 5 and later |
| --- | --- | --- | --- | --- | --- |
| The next try waits | 1 hour | 6 hours | 1 day | 3 days | 7 days |

*call*, decision 3. There is no last try.

- When its time has come the dataset asks for its turn like any other: the root's cap, a slot on each host,
  the record's lock, the quota. A host that rests makes it `waiting-host`.
- Each try is a job of its own, with its own key, workspace and record: the count that names a rebuild's job
  today is the count of the record's stage jobs in the round, and a retry takes the next. All tries share the
  blocks of §5.2.
- Each try that fails writes one timeline entry with its job's record, and the board row links the newest.
- A try that fails without `unserved` leaves the dataset `failed`.

**When it failed for another reason.** The dataset is `failed`, and the repair agent's rule for a failed stage
looks at it as today. One thing changes in what follows the diagnosis:

| Cause | Today | With this |
| --- | --- | --- |
| `passing`, `service` | the case ends, nothing is run | the agent sends the buffer a `retry` for the record; the case ends `resolved` |
| `data` | a `go` with a note: the dataset is reworked | the same |
| `definition`, and every other | the case ends, nothing is run | the same |

- `retry` is an action of the buffer's stage table at `sourcing`, `staged` and `serving`. It names a record
  whose row is `failed`. The workflow makes the row `waiting-retry`, due at once, with its count one higher.
- It counts as a step that starts work, so the repair agent's limit of remedies a dataset in seven days holds.
- The page offers a person the same on a failed row of the board, as *Try again*. *call*, decision 6.

**Where it is built.** The round history spec keeps where a dataset stands in the workflow's state and waits
with one activity that asks (`await_turn`). On that shape a retry is one more row that waits:

- `DatasetStatus` holds the count of tries and the time of the next, with defaults.
- `await_turn` leaves a `waiting-retry` row out of its list until its time has come, as it leaves out a row
  whose lock is held. A dataset that waits a week writes nothing to the run's history.
- buffer-api answers a job whose host rests with the rest. `await_turn` writes the row `waiting-host` and
  tells the workflow that the wait changed kind, so the gate can open.
- `finish_stage` answers `waiting-retry` with the time, beside `servable` and `failed`.

On today's shape a try is 16 recorded steps and a wait is a timer in a coroutine no new run can take over.
So §5.4 and §5.5 are built after the round history spec. *call*, decision 4.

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
- A job that is killed loses the piece it was fetching, at most 8 MiB a connection.
- A host that serves wrong sizes is not seen as failing (§3).
- Blocks of a dataset that never stages stay on disk until its version is retired: at most `limits.job_bytes`
  a dataset.
- The rest is this installation's. Another installation behind the same address goes on reading the host.
- Three jobs in a row that each lost one request rest a host that mostly serves. It then takes one job for 15
  minutes. With the patience of §5.1 a lost request means half an hour without an answer, so this is rare;
  §8 counts it on the stored rows before anything is built.

## 6. What changes and what does not

| | Today | With this |
| --- | --- | --- |
| a request a host does not answer | given up after 2.4 minutes | after 28 |
| a stage job that fails | says so in its log | reports whether a host ended it, and keeps its blocks |
| a host whose jobs give up | gets every job up to its limit | one job at a time, at growing intervals |
| a dataset whose job gave up on a host | `failed` until a person restarts the round | `waiting-retry`, tried again without end |
| a dataset on a host that is down | fails, or is dropped at the day limit | `waiting-host` |
| a diagnosis `passing` or `service` | nothing is run | the dataset is tried again |
| a second try | reads everything again | reads what is missing |
| how reliable a host is | a failed share on the Hosts page that counts `429` | one figure, in five places |
| who may take a slot, a host's learned limit, artifacts, the staging version, rework | | unchanged |

## 7. Constraints

- **The harness keeps promises to every dataset** (mia-snippets SPEC §0). The three changes are its own
  promises: generic transport (the waits), reporting what it did (`unserved`) and its limits (the byte cap over
  kept blocks). None knows a host, a format or a dataset. The harness deploys first.
- **Activity results are wire format.** New fields of `StageResult` and `DatasetStatus` have defaults.
- **The stage tables are the state machine.** `retry` goes into `STAGE_ACTIONS` first, and `waiting-host` and
  `waiting-retry` are board words beside `waiting-slot`: a version's state does not change.
- **One place decides who may have a slot.** The rest is part of `Ledger._slots_for`.
- **No static config for what a run can learn.** The rest and the figure are computed from stored rows.
- **Nothing selects by matching prose.** A retry follows from `unserved` or from a diagnosis's `cause`, never
  from an error's words.
- **Only the keeper deletes,** with one exception that this spec widens: a stage job removes its own blocks
  when it ends well, as it removes its staging directory.
- **One module names every directory.** The blocks directory is a function of the layout.
- **Only a subject's status says that a human is needed.** A dataset that waits for a try calls for nobody,
  and a buffer's status does not change for it.
- **The repair agent asks, like anyone.** Its `retry` goes through the action route as the actor `repair`,
  with the revision it read.
- **Answers are stored as the job counted them.** Which outcomes are "not answered" is decided where the
  figure and the rest are computed, in one function each.
- **Workflow code is deterministic.** A try's time is computed from the workflow's clock when the failure is
  recorded, and the activity that waits compares it with the worker's.

## 8. Tests and the check on the installation

Before anything is built, the rule of §5.3 is run over the production ledger's slot and transfer rows of
2026-12-13 to 2026-12-23: which hosts would have rested, when and for how long. It settles decision 2.

Tests, each named after what it holds or the incident it comes from:

- A request that is refused for 20 minutes and then served is served, and its job goes on.
- A stage that ends on a request never served reports the host and the outcome; one that ends on a `404`, on
  a reader's error, or on another error after a reader caught such a request reports none.
- **A job that read 34 GB and gave up fetches only what it lacks on its next try** (2026-12-23): the blocks
  are there, the host is asked for the rest, and the crops kept are those of a job that never failed.
- A stage that ends well leaves no blocks; the keeper removes the blocks of a settled row and of a retired
  version.
- **A host that answers `503` to everything gets one job at a time** (2026-12-23): after three jobs gave up,
  the fourth waits 15 minutes and the wait grows to a day.
- **Ten jobs that give up in one outage rest their host for 15 minutes, not a day.**
- A job that ends without giving up ends the rest; so does one that runs for 45 minutes.
- Properties of the rest, over any sequence of job endings: no job starts before the wait is over, at most
  one runs while the host rests, and no wait is longer than 24 hours.
- A dataset whose job gave up is `waiting-retry` with the waits of §5.5, and the fifth and every later wait is
  seven days.
- The staged gate opens over `waiting-host` and `waiting-retry` rows, the day limit drops neither, and a
  retire abandons both.
- A dataset that is staged on its third try while the version serves joins it.
- A diagnosis of `passing` sends a `retry`; a `retry` for a row that is not `failed` is refused.
- The reliability figure: `429` and `404` count as answered, `503` and a dropped attempt do not, 19 attempts
  give no figure, and 99.96% reads 99%.
- The page's tests: the column on the Hosts page and the Hosts card, the plan's host list, the start dialog.
- The replay fixtures there are replay unchanged.

The check on dev, with a host that fails at the time (on 2026-12-23 one answered `503` to everything), a
buffer that holds datasets on it and on hosts that serve:

- the failing host takes one job at a time and its datasets read `waiting-host`;
- the gate opens without them, and the buffer serves;
- a stage job that is killed halfway reads only the rest on its next try, by its transfer rows;
- the figure of each host on the page against the same count made by hand from the ledger.

## 9. Build order

1. The rule of §5.3 over the stored rows (§8), and the reliability figure with the page (§5.6, §5.7). Neither
   needs the others.
2. The harness: the waits, the report, the kept blocks (§5.1, §5.2). Released before what follows.
3. The rest in the ledger's slot decision, its reason in a refusal, and the host's page (§5.3).
4. The worker reads a failed stage's report, gives every try the dataset's blocks, and the keeper removes
   them (§5.2).
5. On the round history spec's rows: the two board words, the retry and its waits, the gate and the day limit
   (§5.4, §5.5).
6. The `retry` action, the repair agent's step and the button (§5.5).
7. The Reference, the guides and `AGENTS.md`.
8. The check on dev.

Left to the builder: the names of the fields, the route's shape for the plan's hosts, where the blocks
directory sits in the round's directory, how the report is written when the command is killed (it is not: a
killed job has no report and its dataset is `failed`), and how the plan's host list is computed without the
second that `GET /hosts` takes today.

## 10. Decisions for the user (defaults in bold)

1. A request is asked again for **28 minutes** (waits of 1, 4, 16, 60 and 120 seconds, then five of 300).
   Longer outlasts more outages and holds a cluster slot longer.
2. A host rests after **three** jobs in a row gave up on it; its wait is **as long as it has been failing,
   from 15 minutes to 24 hours**; a job that runs **45 minutes** was served. The run over the stored rows
   (§8) may change these.
3. A dataset's tries wait **1 hour, 6 hours, 1 day, 3 days, then 7 days, with no end**. The other choice is a
   last try, after which the dataset is `failed` and a person or a new round takes it up.
4. The retry and the two board words are built **on the round history spec's shape, after it** / on today's
   workflow now, behind a patch, and again when that spec is built. Steps 1 to 4 of §9 wait for nothing.
5. The figure counts **no answer and `5xx` as not answered, and `429` and every `4xx` as answered**, over
   **seven days**, from **20 attempts**, and **takes the place of the Hosts page's `failed` column**. Thirty
   days would give more hosts a figure and hide a bad week.
6. A person gets *Try again* on a failed row of the board: **yes**.
7. Bytes read from kept blocks count toward a job's byte cap: **yes**. Otherwise a retried stage keeps more
   crops than a first try, and an artifact depends on how often its job failed.

## 11. Rollout

- The harness first, through dev's fork, with a release of `mia-harness`. The staging version does not change.
- No setting is added.
- A round in flight at the release ends as it began: its failed datasets stay `failed`. A buffer's next round
  tries them, and from then on its rows wait and retry.
- A host rests from the first sweep of the ledger after the release, by the rows already stored.

## 12. What the build settled

Nothing yet.
