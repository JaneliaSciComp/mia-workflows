# MIA: one limit per host for every job, learned from what the host does — Spec

**Status:** v0.1 · 2026-12-18 · draft for approval. The direction is the user's (2026-12-18): preparation and
staging share a single limit per host, and the limit is learned for each host from what that host can handle.
What is marked *call* is the author's, and §10 lists the decisions that are the user's to make. Rests on the
[host throughput](2026-11-21-host-throughput.md) spec (the ledger's per-minute rows are what the limit is
learned from), the autonomous-gates spec (§8: a job reserves in its request's budget before it runs) and the
[stage on demand](2026-11-20-stage-on-demand.md) spec (a stage job reads its source while it runs).

## 1. Intent

Other people's servers decide how fast we can read from them, and each has its own point where more jobs bring
no more data. Today two separate rules decide how many of our jobs read from one host, and neither knows about
the other:

- A buffer round runs at most `sourcing.per_source` stage jobs on one host. Each round counts for itself.
- A preparation request runs at most `max_concurrent_jobs` jobs in all, whatever hosts they read.

So one archive can have forty of our jobs on it while the stage jobs politely keep to three, and a host that
could take twenty is held to three.

Every job that reads a dataset's files takes a slot on each host those files are on, in one count that
buffer-api keeps for the whole installation. A host's limit starts at a default and is then learned: it goes up
while the host's jobs spend their time reading, and it comes down when they spend it waiting to ask again.

## 2. What happened

All figures are from one installation's ledger, the seven days to 2026-12-18.

**Preparation, not staging, overloaded the busiest archive.** Zenodo answered 956,584 requests, 674,834 of them
with the status 429, and 866 requests failed for good. Of 3,334 minutes with load, 1,632 had eight
or more jobs reading at once. No stage job read in any of those minutes. The jobs were the match agent (54% of
the job-minutes), crop jobs (26%), snippet developer rounds (14%) and the debugger (6%), from a median of 16
dataset rounds at once and at most 36. Stage jobs kept to their limit: a round never had more than three on
Zenodo in a minute, bar five minutes where one job ended as the next began.

**Each host behaves differently as jobs are added.** The wait share is the part of their time on the host that
the jobs spent waiting before asking again (§5.4).

| Zenodo, jobs reading in the minute | minutes | MB/s | wait share |
| --- | --- | --- | --- |
| 1 | 481 | 1.5 | 5% |
| 2 | 486 | 2.5 | 15% |
| 3 | 371 | 3.2 | 20% |
| 4 | 174 | 4.1 | 17% |
| 5 | 115 | 4.2 | 18% |
| 6 | 57 | 6.4 | 34% |
| 7 | 39 | 9.7 | 38% |
| 8 | 62 | 9.9 | 44% |
| 9 | 46 | 8.3 | 44% |
| 10 or more | 1,524 | 8.9 | 60% |

Zenodo gives more with each job up to seven or eight and nothing more after that: the extra jobs only wait.

| Host | What adding jobs did | Wait share |
| --- | --- | --- |
| `ftp.ebi.ac.uk` | 0.4 MB/s at one job, 8.3 MB/s at ten or more; no ceiling seen | 11–20% at every level |
| two cloud buckets, one portal | throughput grows with jobs; hardly ever run above three | 0% |

The EBI host fails 12–18% of its attempts with one job and with ten alike, and one bucket failed over 475,000
requests for good while nobody waited at all. So a count of failures says nothing about load. What
separates a full host from a busy one is that its jobs wait more as jobs are added.

**The links are not the limit.** With twenty stage jobs running, the hosts together delivered 56 GB in an hour:
0.12 Gbps on average and 0.88 Gbps in the peak minute.

**The stage limit holds work back.** A round whose remaining datasets sit on two archives runs six jobs,
whatever `sourcing.parallel` says, although one of the two has shown no ceiling.

## 3. Goals, non-goals, anti-goals

**Goals**

- One count per host for the installation. A match agent, a crop job, a stage job and a snippet round on the
  same host are counted together, across requests, buffers and services.
- A host's limit is learned from the ledger's rows. Nobody keeps a list of hosts and numbers.
- A host that never makes its jobs wait is given more jobs, up to a maximum the operator sets.
- A job that waits for a host holds nothing else meanwhile, and a person can see which host it waits for.
- The limit of a host and the reason for it are on the Hosts page.

**Non-goals**

- Limiting requests or bytes. The unit is a job, which is what the system can hold back (§5.6).
- Making a slow host faster.
- Choosing which dataset stages next when a host is full. First come, first served (§5.3).
- A limit on the installation's total download rate. Twenty jobs use under 1 Gbps at their peak; a cap on the
  total is added when a measurement asks for one.
- Counting the jobs of an autodev that has no `service` block. It reaches no ledger, as with its transfers.

**Anti-goals**

- **No list of answers that mean "slow down".** Nothing stored or configured names what a status meant (host
  throughput spec, the user's ruling). The rule reads how long the jobs waited, never which status made them.
- **No stored limit.** A limit is computed from rows; there is no number to repair, migrate or lose in a
  restart.
- **No second count.** `sourcing.per_source` and the counting inside the buffer workflow go. A limit kept in
  two places is the fault this spec removes.

## 4. Approaches

| | Approach | Verdict |
| --- | --- | --- |
| A | Tune the two settings of today | Neither is per host across both kinds of work. Lowering `max_concurrent_jobs` slows every host alike. |
| B | One fixed limit per host, counted by buffer-api | Fixes the overload. One number fits Zenodo and a cloud bucket equally badly. It is step 1 of the build. |
| C | B, with the limit learned per host from the ledger's rows | **Chosen.** |
| D | Limit requests inside the harness against a shared budget | The right unit, but every read of every sandboxed job would ask a service on another host. The harness holds only what no snippet can do, and stays simple. |
| E | A stored limit that steps up and down as events arrive | The same behaviour as C with a number to keep true across restarts and repairs. C derives it. |

## 5. Design

### 5.1 What is counted

A **host slot** is one job's use of one host. A job takes a slot on every host it is given because of its
dataset:

| Job | Its hosts |
| --- | --- |
| a buffer round's stage job | the hosts of the binding's URLs (`BindingInfo.sources`) |
| a dataset round's job (match, debugger, crop and the others) | the hosts buffer-api answers as usable for the job's dataset |
| a snippet round's job | the hosts on its issue's host line |

A host under an approved pattern `*.<domain>` is counted under the pattern, as the Hosts page already adds such
hosts up. The hosts every job gets whatever its dataset (the package hosts, the base policy) are not counted.
A job that reads no host holds no slot: a stage of dropped files, a pyramid found on disk.

The count is buffer-api's, one per installation. It is the number of open reservations that name the host.

### 5.2 Asking for a slot

A job already reserves in its request's budget before it runs (`POST /budgets/<root>/reserve`) and settles when
it ends. The reservation now names the job's hosts.

- The caps of the root and the slots on every named host are checked and taken in one transaction: a job gets
  all of them or none.
- A host with no free slot refuses with `wait`, as the concurrency cap does, and the reason names the host,
  its slots held and its limit. The job is noted as waiting, so its round has something to show and the repair
  agent reads a wait and not a stuck round.
- Settling the reservation frees the slots. A reservation left open after its job ended is closed by the repair
  agent as today (`_left_slots`), which frees its host slots with it.
- A retry of a known reservation answers as today, without counting again.
- A snippet round's job reserves too, with no caps: it asks for its host slots alone.

### 5.3 Waiting

- **A job that waits holds nothing.** A stage dataset takes its stage slot, asks for its host slots once, and
  tries its raw-cache lock once. Refused at either, it gives back what it took and tries again at the round's
  next tick. This is the rule its lock already follows.
- **A round's waiting costs history per host, not per dataset.** Of a buffer round's datasets on one host, one
  asks at a time; the others wait in the workflow without an activity. A round with 120 datasets on one archive
  must not write 120 activities at each tick.
- **A dataset round** waits as it does for the concurrency cap: `poll_minutes`, doubling to 30, then it asks
  again.
- **The longest waiter is served first** (*call*). buffer-api keeps when each waiting job first asked. A slot
  that comes free is refused to a job while another that asked earlier for the same host is still asking. A
  waiter counts as still asking for an hour after its last ask, so one whose round was cancelled holds nobody
  up for long. Without this, a job that just arrived and asks every two minutes passes one that has backed off
  to thirty.
- A job that names several hosts needs a slot on each at the same moment.

### 5.4 A host's limit

Every host starts at `start` (*call*: 3, what a stage round has today). The limit moves between 1 and `max`
(*call*: 12) by what the ledger holds for the last seven days.

**The level of a minute** is the number of slots held on the host in that minute. buffer-api keeps each slot's
start and end for this (§5.5).

**The wait share at a level** is taken over the transfer rows of the host in the minutes at that level:

    wait share = waited / (waited + connection_seconds)
    waited     = asked_wait_seconds + backoff_seconds

Both wait totals are measured by the harness: the seconds a host asked a job to wait, and the seconds a job
waited by itself after a failed attempt. Neither says which answer caused the wait.

A level counts once the host has 30 minutes at it (*call*). Such a level is **full** when its wait share is
over 40% (*call*, §10), and **clean** otherwise.

    limit = (the lowest full level) - 1                  when a level is full
          = the larger of start and (the highest clean level) + 1   otherwise

and never under 1 or over `max`.

Read as behaviour:

- A host that is used at its limit for 30 minutes without waiting gets one more job.
- A host whose jobs wait more than 40% of their time at some level is held one below that level.
- Evidence is seven days old at most. A host held below a full level is tried there again once that evidence
  has aged out: 30 minutes a week at one job too many.
- A host with little traffic never reaches a level for 30 minutes and stays at `start`.

With the figures of §2, taking jobs reading in a minute as the level (slot history does not exist yet): Zenodo
is full at eight, so its limit is seven, where its throughput peaks. The EBI host is clean at every level and
goes to `max`. The buckets and the portal are clean at three and go up one step at a time.

The limit is computed when it is asked for. It is not written anywhere.

### 5.5 What is stored

- **Slot history.** A table of the ledger with one row per slot: the host, the reservation, its root and kind,
  when it was taken and when it was freed. Open rows are the count of §5.1; rows of the last seven days give
  the levels of §5.4. Older rows may be removed.
- **Waiting jobs** per host, with the time of the first ask and of the last.
- Nothing else. The transfer rows are read as they are.

### 5.6 Settings

    network:
      host_slots:
        start: 3     # a host's limit before the ledger says more
        max: 12      # no host gets more jobs than this

`sourcing.per_source` is removed. `sourcing.parallel` stays: it bounds a round's jobs on the cluster and the
shared storage, which is another matter than a host. `max_concurrent_jobs` stays for the same reason.

There is no setting per host (*call*, §10).

### 5.7 What a person sees

- **The Hosts page** gives each host its slots held now, its limit and one sentence of why, for example
  "limit 7: at 8 its jobs waited 44% of their time, over 62 minutes" or "limit 3: not yet used at 3 for 30
  minutes". `GET /hosts` carries the same.
- **A waiting dataset** names the host: a buffer's dataset in its row of the Source step, a dataset round in
  its open pass.
- **The Source step** says how many jobs a round runs at once and points to the Hosts page for the hosts'
  limits, where it gives `per_source` today.

### 5.8 What it cannot do

- **It counts jobs, and a host limits requests.** A match agent that thinks holds a slot beside a stage job
  that reads all the time. The learned limit is therefore right for the mix of jobs a host usually gets, and
  slow to follow when the mix changes.
- **It sees only waiting.** A host that answers every request and merely gets slower per connection is not
  seen as full, and goes to `max`.
- **Learning overshoots.** Finding a ceiling means 30 minutes above it, with refused requests asked again and
  now and then one that fails.
- **Other load from the same address is invisible.** A second installation, or a person downloading by hand,
  shows up only as more waiting, which lowers the limit. That is the right response, for an unknown reason.
- **A job on several hosts** can be passed by jobs that need one of them.

## 6. What changes and what does not

| | |
| --- | --- |
| Changes | the reservation (it names hosts, and may refuse for one); where a stage dataset waits for its source; the Hosts page and `GET /hosts`; one settings block; the Source step's line; snippet rounds reserve |
| Goes | `sourcing.per_source`; the per-source counting in `StageSlots` |
| Stays | the stage tables and states; `sourcing.parallel`; the budget's caps; the raw-cache lock and the quota wait; host approval; the transfer rows and what the harness measures; the harness |

## 7. Constraints

- **Workflow code is deterministic.** Both workflows change what they ask before a job. The change is behind a
  patch marker, and a round in flight keeps the counting it started with.
- **Activity results are wire format.** `Reservation` gains fields with defaults.
- **A worker is stopped, never killed.** A slot belongs to a reservation with a key, so an activity that runs
  again takes no second slot.
- **A restart loses nothing.** Open slots are rows of the ledger. A limit is derived, so there is none to lose.
- **The repair agent** reads a host wait as it reads a wait for the concurrency cap, and opens no case for it.
- **No lock files.** The count is a transaction of the ledger.
- **The page holds no token.** What it shows comes from read routes.
- **The harness is not touched.**

## 8. Tests and the check on the installation

- The limit as a function of rows: a host with no rows; clean at its limit for 30 minutes and for 29; full at
  one level and clean above it; evidence older than seven days; `max`; the figures of §2 as fixtures.
- The reservation: a slot per host; all or none for a job on two hosts; a refusal that names the host; a retry
  of a known id; a settle that frees; a waiter that asked earlier is served first; a waiter gone quiet for an
  hour is passed.
- A buffer round: a dataset refused a host gives its stage slot back; one dataset per host asks; the recorded
  histories replay unchanged.
- A dataset round and a snippet round wait and go on when a slot comes free.
- The repair agent opens no case for a round that waits for a host.
- **On dev:** a preparation request and a buffer round on the same archive never hold more slots than its
  limit; the Hosts page shows the limit move after 30 minutes at it; a worker restart in the middle loses no
  slot and leaves none behind.

## 9. Left to the builder

- How long a computed limit is kept before it is computed again, and whether `GET /hosts` pays for it.
- The marker names, and the order of the stage slot, the host slots and the lock within the rule of §5.3.
- Which root a snippet round's reservation is under.
- When old slot rows are removed.
- The exact sentences of §5.7.

**Build order.** Step 1: the one count with `start` as every host's limit, which already ends the overload of
§2. Step 2: slot history, the learned limit and the Hosts page. Each step is usable by itself.

## 10. Decisions for the user (defaults in bold)

1. **When a host is full.** **Its jobs wait more than 40% of their time** / a third / half. On the figures of
   §2 these give Zenodo a limit of 7, 5 or 9; its throughput peaks at 7 to 8.
2. **Where a host starts.** **3, as a stage round has today** / 6, which lets preparation run wider on a host
   from the first hour.
3. **The most jobs on any host.** **12** / another number.
4. **Snippet rounds are counted.** **Yes** / no: they were 14% of the load in §2 and would stay outside.
5. **Who gets a free slot.** **The job that has waited longest** / whoever asks first, which is less to build
   and lets newcomers pass old waiters.
6. **A limit set by a person for one host.** **No: the learned limit and `max` are all there is** / a row on
   the Hosts page that caps a host, for an archive whose operators ask us to slow down.
7. **The names.** **`network.host_slots.start` and `.max`** / others.
8. **How much evidence.** **30 minutes at a level, within seven days** / other figures.

## 11. Rollout

- `sourcing.per_source` is taken out of `mia.yaml`, and `network.host_slots` is added where the defaults are
  not wanted.
- The ledger gets its new table when buffer-api starts. Nothing is migrated.
- Rounds open at the release keep the counting they started with until they end.
- After step 1 every host has the limit `start`. Preparation on a busy archive then runs `start` jobs at a
  time until step 2 is live and the host has shown what it takes.
- The harness is not touched.
