# MIA: one limit per host for every job, learned from what the host does — Spec

**Status:** v0.14 · 2026-12-20 · approved 2026-12-18 with the defaults of §10; built on the branch
`host-slots-spec` (§12 says what the build settled). v0.14: a slot that is taken and a wait that is given up
wake the next round too, snippet rounds are woken, and a round that stops waiting gives up its wait (§5.3; the
check with the wake, §12, a review's points and the user's go 2026-12-20). v0.13: a freed slot wakes the round that comes next
(§5.3, §5.6; the check under contention, §12, and the user's go 2026-12-19). v0.12: the setting that makes the learned limit hold is
`adaptive`, not `learn`: a limit is learned either way (§5.7, §9, §10; the user's, 2026-12-19). v0.11: what a
trial is and how several levels decide
one limit (§5.5; a review of v0.10's build, §12, the design and the figures kept on the user's word). v0.10: a level is judged by its newest evidence and a
full level is tried again after six hours, so a limit rises as readily as it falls (§5.5; the check on dev,
§12, and the user's go 2026-12-19). v0.9: roots that hold the same take turns (§5.2; a
review of v0.8 showed a root kept waiting on a host of one slot, and among four roots on three slots).
v0.8: a root gets no further slot on a host while a root
that holds fewer there waits (§5.2, §5.3; what the check on dev found, §12, and the user's go 2026-12-19).
v0.7: the time between looks grows (§5.3, the user's go 2026-12-19). v0.6 takes in a second review of the branch (§5.3, §5.4, §12). v0.4 took in what the plan
(`docs/plans/2026-12-18-host-slots.md`) settled in §5.3 and §5.8. v0.2 took in a review of v0.1, whose seven
findings were each checked against the code and hold (§5.1 to §5.5, §9). v0.3 says where a limit is shown (§5.8,
the user's). The direction is the user's (2026-12-18): preparation and staging share a single limit per host, and
the limit is learned for each host from what that host can handle. What is marked *call* is the author's, and §10
lists the decisions that are the user's to make. Rests on the [host throughput](2026-11-21-host-throughput.md) spec
(the ledger's per-minute rows are what the limit is learned from), the autonomous-gates spec (§8: a job reserves in
its request's budget before it runs) and the [stage on demand](2026-11-20-stage-on-demand.md) spec (a stage job
reads its source while it runs).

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
the jobs spent waiting before asking again (§5.5).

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

- Limiting requests or bytes. The unit is a job, which is what the system can hold back (§5.9).
- Making a slow host faster.
- Choosing which dataset stages next when a host is full. A free slot goes to whoever asks next (§5.3).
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

A **host slot** is one job's use of one host. A job takes a slot on every host it is given for its dataset,
however that host came to be approved: by a row for the dataset, by a row for all datasets or by the base
policy. That includes the hosts its dataset was refused and then approved for, such as redirect targets.

| Job | Its hosts |
| --- | --- |
| a buffer round's stage job | the hosts the job is given (`BindingInfo.hosts`), not only those of the binding's URLs |
| a dataset round's job (match, debugger, crop and the others) | the hosts buffer-api answers as usable for the job's dataset |
| a snippet round's job | the hosts on its issue's host line |

Only the package hosts (`network.package_hosts`) are left out: every job gets them whatever its dataset. A
host under an approved pattern `*.<domain>` is counted under the pattern, as the Hosts page already adds such
hosts up. A job that reads no host holds no slot: a stage of dropped files, a pyramid found on disk.

The count is buffer-api's, one per installation. It is the number of open reservations that name the host.

### 5.2 Asking for a slot

A job already reserves in its request's budget before it runs (`POST /budgets/<root>/reserve`) and settles when
it ends. The reservation now names the job's hosts and the address its job's record will have.

- The caps of the root and the slots on every named host are checked and taken in one transaction: a job gets
  all of them or none.
- A host with no free slot refuses with `wait`, as the concurrency cap does, and the reason names the host,
  its slots held and its limit. The job is noted as waiting, so its round has something to show and the repair
  agent reads a wait and not a stuck round.
- **A root gets no slot on a host while another root that waits there comes before it.** A root comes
  before one that holds more slots on the host, and of two that hold the same, before the one that was
  given a slot there later; a root that never had one comes before any that had. So the roots that want a
  host take turns at it, whichever asks first or most often: on a host of one slot two roots alternate, and
  four roots on three slots are each given every fourth slot that frees. The answer is the full host's:
  `wait`, with the host named. What a root holds is its open slots on the host, and when it was last given
  one is read from the slot rows the ledger keeps. A root waits for a host while one of its jobs is noted as
  waiting there (§5.3) and asked within the last 25 minutes, which is longer than the longest time between
  two looks. The root that comes first among those that wait is never refused by this, so a free slot
  always has a root that may take it. The check is part of the reservation, so a job that never looked is
  held to it as well.
- **The reservation is the last thing a job takes.** Its stage slot and its raw-cache lock are in hand when it
  asks. So a refusal leaves nothing in the ledger to undo, and a reservation that was given is only ever
  settled, after its job ended or could not be submitted. The ledger answers a settled id as given without
  taking anything, which is right for a repeated call and would be wrong for a second try: no job asks again
  under an id it gave back.
- Settling the reservation frees the slots.
- A snippet round's job reserves too, with no caps: it asks for its host slots alone.
- **A limit that falls evicts nobody.** Jobs that run keep their slots. A host that holds its limit or more
  gives no new slot until enough of them have ended.

### 5.3 Waiting

- **A job that waits for a host holds nothing, in both kinds of round.** A job asks once. Refused, it gives
  back its raw-cache lock, a stage dataset also its stage slot, waits, and starts over from the lock. No lock
  lapses behind a wait: the lock's lease is 15 minutes and only a running job's wait renews it. This holds for
  the concurrency cap's wait too, which is the same answer to the same call.
  A job that follows another under the same lock (the verify job after a trusted crop job) is given no host,
  so no host refuses it; its wait for the concurrency cap is as it was.
- **A waiter looks after five minutes, and then less often.** Each look that finds nothing free doubles the
  time to the next, up to twenty minutes. A look is a timer and an activity, about 11 events of the round's
  history, and Temporal ends a workflow at 51,200: at a steady five minutes a dataset round that waits 16 days
  is ended, and a buffer round that looks for its 14 days comes to some 44,000. At twenty minutes a day of
  waiting is about 800 events. Twenty minutes stays under the 30 after which the repair agent reads a round
  with no fresh note as quiet. The cost: a job that just arrived looks sooner than one that has waited an
  hour, and a slot that frees while one job waits for it can stay unused for up to twenty minutes. A slot goes
  to whoever asks next among the roots that may have it (§5.2).
  A look is `POST /budgets/<root>/room`: it says how many slots of each name its root could take now, which
  is what a reservation would answer, and reserves nothing. A round asks again only when it found one. A snippet round's submit answers that its job waits, and the
  round submits again at the same growing interval.
- **A look says that its job still waits.** A waiting job no longer asks, so the look names the reservations
  it is for, each with the hosts it waits for, and the ledger notes them as waiting at the time of the look.
  A buffer round's look is for every dataset that waits, also one that never asked because the round knew its
  host to be full. It names a job once; after that it keeps the round's notes by the beginning of their names
  and names the jobs that wait no longer, so a round with hundreds of waiters stays within its history. The
  host's page lists a job that has
  waited for hours, and the repair agent, which reads a round with no job and no activity as hung, reads a
  fresh note as a wait, for a dataset round and a buffer round alike.
- **A buffer round's waiting costs one activity a look, whatever waits.** A buffer round runs its
  datasets in one workflow, whose history holds every activity, and a refused try of a dataset is six of them
  (lock, binding, workspace, pause, reservation, release). So its datasets do not each ask again. A refusal
  marks the host, or the root for the concurrency cap, as full for the round; while something is marked, the
  round reads from buffer-api how many slots the marked names have free
  (`POST /budgets/<root>/room`, which takes nothing), five minutes after a look that found one and at the
  growing interval after one that found none; each free slot lets one waiting dataset go on to its
  stage slot, its lock and its reservation. A dataset that goes on can still be refused, by a job of another
  round that asked first, and waits again. A round with 120 datasets on one archive writes one activity at
  each tick. A dataset round is a workflow of its own and looks for itself, one activity a look.
- A job that names several hosts needs a slot on each at the same moment, and jobs that need one of them can
  pass it.

- **Whatever changes who may take a slot wakes the round that comes next.** buffer-api knows who waits and
  who comes next (§5.2), and it writes every change of that. So after each such write it tells one round to
  look now: on each host concerned, the round of the root that could take a slot there, and of that root's
  waiting jobs the one whose note is oldest. A full host has no such root, and nobody is told. A workflow that
  is no longer running is passed over for the next. The woken round does the look it would have done at its
  next interval (a snippet round asks for its reservation again), and takes the slot through a reservation
  like any other: nothing is held back for it, and the order of §5.2 is decided where it was.
  - The writes that wake: a settle that frees a slot; a reservation that takes one, because the turn then
    moves on while another slot may be free; and a wait that is given up, because the root behind it comes
    next.
  - A round that stops waiting gives up its wait. A dataset round that is cancelled while it waits settles the
    job it never started; a buffer round's sourcing pass that ends names every job that waited as waiting no
    longer. The note of a run that was force-stopped still lasts its 25 minutes.
  - A note names the round to wake: the workflow of the activity that wrote it, a snippet round's too.
    buffer-api signals a round in the namespace of any worker of the installation.
  - The wake comes after the write. Choosing the round reads the ledger alone, never the share, and the signal
    is sent apart from the request: no settle, reservation or look waits for Temporal or fails with a wake. A
    wake that is lost and a limit that rose are found by the timed look, which stays as it is.
  - A wake costs what a look costs, about 11 events, and there is at most one for each slot that is freed or
    taken and each wait given up: its number follows the jobs that ran, not the time that passed. buffer-api
    logs each wake, so wakes per slot given can be counted.
  - While the share is short of room a woken round's look finds nothing free, as a timed one does.
  - What the wake leaves, each caught by the timed look: a dataset or buffer round drops a wake that arrives
    after its refusal and before it begins to wait; a settle said twice at the same moment can wake twice; and
    a root that has the turn and cannot use it (its job needs a second host that is full) keeps every other
    root from the slot.
  - Not built: a wake when a round is refused a slot that is free because another root has the turn. It would
    help only where that root would take the slot if told, a look could then cause a wake that causes a look,
    and a root that cannot use its turn would be told at every other round's look. If the next check still
    shows free slots with rounds waiting, it is added with a bound: at most one such wake per host and root
    in five minutes.

**Between roots, a host's slots go in turn** (§5.2). A buffer round and a preparation request on a host of
three slots hold two and one, and the third slot goes to each alternately, however many jobs each has
waiting and however often each looks. Among the jobs of one root, a slot goes to whoever asks first. What
this leaves:

- A slot that was free before anyone waited for it, or that the woken round did not take, stays unused
  until a root that may have it looks, up to twenty minutes.
- A waiter whose run was force-stopped holds a slot back for 25 minutes: a round that ends or is cancelled
  gives up its wait itself.
- A buffer round's dataset that waits for a host and for its root's concurrency cap is noted on the host, and
  holds other roots back from it while only the cap keeps the dataset.
- A snippet round's root is its issue, so each snippet job is a root of its own. A request whose datasets
  need forty new readers takes its turn as forty roots beside a buffer round's one, and a snippet issue that
  never had a slot comes before every root that had.

The upgrade is a queue in buffer-api that orders the waiters and keeps a freed slot for the one it wakes.
It is not built until what the wake leaves costs more than it is seen to.

### 5.4 Slots that nobody frees

A settle can fail, and a round can end between its reservation and its job. A slot left behind would count
against its host for good, and a few would close an archive. The repair agent closes a reservation of any
kind of job, a dataset round's, a buffer round's or a snippet round's, by the record address it names:

- **Its job's record ended 15 minutes ago.** Closed with what the record says the job cost, as today.
- **Its job's record has no end, and the cluster no longer knows the job.** The run that waited for the job
  was force stopped, so nothing writes the end. LSF forgets a job an hour after it ended; a run that still
  waits has closed the reservation itself by then. Closed with the reservation as the cost.
- **No record exists at that address 30 minutes after the reservation was given.** Its job was never
  submitted. It is closed. Should the job be submitted after all, it runs without a slot, which a limit of
  this kind can bear. A record that ended before the reservation was given is an earlier job's in the same
  workspace and counts as none.

Today's rule finds a reservation's record by the shape of a dataset round's job key, and skips one with no
ended record. Both go: the reservation says where its record is, and the cluster says whether a job with no
end still exists.

### 5.5 A host's limit

Every host starts at `start` (*call*: 3, what a stage round has today). The limit moves between 1 and `max`
(*call*: 12) by what the ledger holds for the last seven days.

**The level of a minute** is the mean number of slots held on the host over that minute, rounded, as the
levels of the host throughput routes are means. A job that ends as the next begins makes no level above the
limit.

**A minute is evidence** only when both hold:

- Every slot held in it has been freed, and the transfers of its job have arrived in the ledger. A job's rows
  arrive when it ends, so a minute with a job still running says nothing yet. The job runner delivers a job's
  transfers even when it has none, and the ledger notes the arrival on the slot's row.
- The host's rows of that minute hold some connection time or some waiting. A minute in which no job read
  says nothing.

A minute that is not evidence counts for no level. A job that was killed leaves no rows, so its minutes never
count. Missing evidence therefore never raises a limit.

**The wait share at a level** is taken over the host's transfer rows in the minutes of evidence at that level:

    wait share = waited / (waited + connection_seconds)
    waited     = asked_wait_seconds + backoff_seconds

Both wait totals are measured by the harness: the seconds a host asked a job to wait, and the seconds a job
waited by itself after a failed attempt. Neither says which answer caused the wait.

A level counts once the host has 30 minutes of evidence at it (*call*). Its wait share is taken over its
newest 30 minutes of evidence, whatever came before them in the seven days: a host that begins to refuse, and
one that has stopped, shows it after 30 minutes of jobs at the level. Such a level is **full** when its wait
share is over 40% (*call*, §10), and **clean** otherwise.

**A full level is tried again after six hours** (*call*). With the limit held below it no job runs at a full
level, so nothing new is learned there, and what filled the host may have gone: another installation's jobs
from the same address, an hour of the archive's own trouble.

- A full level whose newest evidence is over six hours old is **on trial**. It no longer holds the limit
  down.
- **A trial ends with 30 new minutes, and with nothing less.** While a pause of six hours lies among the
  level's newest 30 minutes of evidence, the level is on trial whatever the minutes since the pause say: one
  clean minute does not make it clean, and 29 do not. It is shown with the wait share it was full by.
- Once its newest 30 minutes have no such pause among them, they alone say full or clean. Full, it holds the
  limit down for six hours more.
- A trial that is broken off goes on: ten minutes at the level, a pause of six hours and ten more are still
  a trial.
- A clean level stays clean for the seven days, and a level that was clean before a pause is judged by its
  newest 30 minutes as any other.

**Each level is in one of four states**: no verdict (under 30 minutes of evidence), clean, full, on trial.
One limit comes from all of them, in three steps:

    1. limit = (the lowest full level) - 1                              when a level is full
             = the larger of start and (the highest clean level) + 1    otherwise
    2. limit = no more than the lowest level on trial
    3. limit = at least 1 and at most max

Read level by level:

- **A level with no verdict** decides nothing: it neither holds the limit down nor raises it.
- **The lowest full level decides, whatever is above it.** A clean level above a full one changes nothing.
- **A level on trial caps the limit at itself**, under a full level above it, under clean levels above it
  and under `start`. A level on trial above the limit of step 1 changes nothing.
- **Levels on trial are tried one at a time, from the lowest.** With two and three both on trial the limit is
  two. When two has turned clean the limit is three, and three is tried. When two has turned full the limit
  is one, and three waits on trial.

Read as behaviour:

- A host that is used at its limit for 30 minutes without waiting gets one more job.
- A host whose jobs wait more than 40% of their time at some level is held one below that level.
- Six hours after its last job at that level the host is given one job more, up to that level. Thirty minutes
  of jobs there send it back down for another six hours, or let it go on up, one level at a time.
- A host with little traffic never has 30 minutes at a level and stays at `start`.
- A host that is used at a level for a few minutes a day, and refuses each time, is full there once it has
  30 minutes, and from the next day on never has 30 minutes without a pause: the level stays on trial, and
  the limit is at it and not below it.

With the figures of §2, taking jobs reading in a minute as the level (slot history does not exist yet): Zenodo
is full at eight, so its limit is seven, where its throughput peaks. The EBI host is clean at every level and
goes to `max`. The buckets and the portal are clean at three and go up one step at a time.

Whether slots held predict waiting as well as jobs reading do is the assumption this rests on, and no data
exists for it. So the limit is computed and shown before it is enforced (§9).

The limit is computed when it is asked for. It is not written anywhere.

### 5.6 What is stored

- **Slot history.** A table of the ledger with one row per slot: the host, the reservation, its root and kind,
  its record's address, when it was taken, when it was freed, and whether its job's transfers arrived. Open
  rows are the count of §5.1; rows of the last seven days give the levels of §5.5. Older rows may be removed.
- **Waiting jobs** per host, with the time of the last ask and the round to wake (its Temporal namespace
  and workflow id; empty where the note names none).
- Nothing else. The transfer rows are read as they are.

### 5.7 Settings

    network:
      host_slots:
        start: 3      # a host's limit before the ledger says more
        max: 12       # no host gets more jobs than this
        adaptive: false  # true: a host is held to the limit learned for it; false: to start, and that limit is shown

`sourcing.per_source` is removed. `sourcing.parallel` stays: it bounds a round's jobs on the cluster and the
shared storage, which is another matter than a host. `max_concurrent_jobs` stays for the same reason.

There is no setting per host (*call*, §10).

### 5.8 What a person sees

A learned limit is a number nobody typed, so it is shown wherever a host is (the user, 2026-12-18).

- **The Hosts page** has a column per host for its slots held now and the limit that holds.
- **A host's page** gives the slots held now, the limit that holds, the limit learned and one sentence of why,
  for example "7: at 8 its jobs waited 44% of their time, over 62 minutes" or "3: not yet used at 3 for 30
  minutes". Under it, the levels the limit was read from: per level the minutes of evidence, the wait share and
  whether the level is clean or full. The jobs that wait for the host are listed with their datasets.
- **A dataset's Hosts card** links each host's name to the host's page and gives its slots held and its
  limit, so the way from a dataset that waits to the reason is one click.
- **A waiting dataset** names the host: a buffer's dataset in its row of the Source step, and a dataset
  round on its Hosts card, which marks the host its round waits for.
- **The Source step** says how many jobs a round runs at once and points to the Hosts page for the hosts'
  limits, where it gives `per_source` today.

`GET /hosts` and `GET /hosts/<host>` carry what the two pages show.

### 5.9 What it cannot do

- **It counts jobs, and a host limits requests.** A match agent that thinks holds a slot beside a stage job
  that reads all the time. The learned limit is therefore right for the mix of jobs a host usually gets, and
  slow to follow when the mix changes.
- **It sees only waiting.** A host that answers every request and merely gets slower per connection is not
  seen as full, and goes to `max`.
- **Learning overshoots.** Finding a ceiling means 30 minutes above it, with refused requests asked again and
  now and then one that fails, and a host that stays full is tried above its ceiling for 30 minutes every
  six hours.
- **Learning lags.** Evidence arrives when jobs end. A host whose jobs run for two hours shows what a level
  did two hours later.
- **Other load from the same address is invisible.** A second installation, or a person downloading by hand,
  shows up only as more waiting, which lowers the limit. That is the right response, for an unknown reason.
- **It is not exact.** A job whose reservation was closed as never submitted may run without a slot, and a
  limit that fell leaves more jobs on a host than it says until they end.

## 6. What changes and what does not

| | |
| --- | --- |
| Changes | the reservation (it names hosts and a record address, and may refuse for a host); what a job holds when it asks, in both kinds of round; the repair agent's rule for reservations left open; the Hosts page and `GET /hosts`; one settings block; the Source step's line; snippet rounds reserve; the job runner delivers empty transfers |
| Goes | `sourcing.per_source`; the per-source counting in `StageSlots` |
| Stays | the stage tables and states; `sourcing.parallel`; the budget's caps; the quota wait; host approval; the transfer rows and what the harness measures; the harness |

## 7. Constraints

- **Workflow code is deterministic.** Both workflows change what they ask before a job and what they hold
  when they ask. The change is behind a patch marker, and a round in flight keeps the counting it started with.
- **Activity results are wire format.** `Reservation` gains fields with defaults.
- **A worker is stopped, never killed.** A slot belongs to a reservation with a key, so an activity that runs
  again takes no second slot.
- **A restart loses nothing.** Open slots are rows of the ledger. A limit is derived, so there is none to lose.
- **The repair agent** reads a host wait as it reads a wait for the concurrency cap, and opens no case for it.
- **One writer per raw cache.** No job waits for a host with a raw-cache lock in hand (§5.3).
- **No lock files.** The count is a transaction of the ledger.
- **The page holds no token.** What it shows comes from read routes.
- **The harness is not touched.**

## 8. Tests and the check on the installation

- The limit as a function of rows: a host with no rows; clean at its limit for 30 minutes and for 29; full at
  one level and clean above it; evidence older than seven days; `max`; 30 clean minutes after a long time full
  and 30 full minutes after a long time clean; a full level five and seven hours after its last job; a level
  on trial with ten new minutes, with 30 clean ones and with 30 full ones; a level that was full at 41% with
  1, 10 and 29 clean minutes since; a trial over a second pause; a level on trial under a full level, and
  under clean ones; two levels on trial, the lower one then clean and then full; a minute with a job still running, a
  minute nobody read in and a job whose transfers never arrived raise nothing; a handover within a minute
  makes no level above the limit; the figures of §2 as fixtures.
- The reservation: a slot per host; all or none for a job on two hosts; a refusal that names the host and
  takes nothing; a repeated call of a known id; a settle that frees; a base-policy host and a redirect target
  are counted and a package host is not; a host over a fallen limit gives no slot until it has drained.
- The share between roots: a root that holds a host's three slots and has nine jobs waiting is refused the
  slot that frees while a root that holds none waits, and that root is given it; the same with 200 waiting
  against 8; a root alone on a host takes every slot; two roots on a host of one slot alternate and four on
  three slots are given as many each, with the same root asking first every time; a wait noted more than 25
  minutes ago holds nobody back; the look answers a root what its reservation would.
- A buffer round: a dataset refused a host gives back its lock and its stage slot; no more datasets ask per
  host than its limit; the recorded histories replay unchanged.
- A dataset round: a smoke job and a trusted crop job refused a host give their lock back, and take it again
  before they ask again. A snippet round waits and goes on when a slot comes free.
- The repair agent: closes a left reservation of each of the three kinds of job, and one whose job was never
  submitted; opens no case for a round that waits for a host.
- **On dev:** with a preparation request and a buffer round on the same archive, no slot is given while the
  archive holds its limit; both rounds get slots; the Hosts page shows the learned limit move after 30 minutes
  of evidence; a worker restart in the middle loses no slot and leaves none behind.

## 9. Build order, and what is left to the builder

1. **The count.** Reservations name hosts, slot history is kept from the first day, and every host has the
   limit `start`. This ends the overload of §2.
2. **The learned limit, shown.** The limit of §5.5 is computed and is on the Hosts page beside the one that
   holds. `adaptive` is false.
3. **The comparison.** The learned limits are read against what the hosts did. With every host held at
   `start`, no level above it is ever seen, so for this `start` is raised for a while on an installation whose
   busiest archive has a known ceiling (§2: Zenodo, between 7 and 8).
4. **The learned limit, enforced.** `adaptive: true`.

Left to the builder:

- How long a computed limit is kept before it is computed again, and whether `GET /hosts` pays for it.
- The marker names. Whether a job looks before it takes its lock, to save the lock's round trip when the host
  is plainly full.
- Which root a snippet round's reservation is under.
- When old slot rows are removed.
- The exact sentences of §5.8.

## 10. Decisions for the user (defaults in bold; the user took every default, 2026-12-18)

1. **When a host is full.** **Its jobs wait more than 40% of their time** / a third / half. On the figures of
   §2 these give Zenodo a limit of 7, 5 or 9; its throughput peaks at 7 to 8. Provisional until the
   comparison of §9.
2. **Where a host starts.** **3, as a stage round has today** / 6, which lets preparation run wider on a host
   from the first hour.
3. **The most jobs on any host.** **12** / another number.
4. **Snippet rounds are counted.** **Yes** / no: they were 14% of the load in §2 and would stay outside.
5. **Who gets a free slot.** **Whoever asks next, all asking at the same interval** / a queue in buffer-api
   that gives slots in the order of asking and wakes the waiter: exact, more to build, and its own spec.
   The check on dev (§12) showed one side kept waiting. The user took the share of §5.2 (2026-12-19), not
   the queue, and after the check under contention the wake of §5.3 (2026-12-19): the share still decides
   who gets a slot, and a settle wakes that round.
6. **A limit set by a person for one host.** **No: the learned limit and `max` are all there is** / a row on
   the Hosts page that caps a host, for an archive whose operators ask us to slow down.
7. **The names.** **`network.host_slots.start`, `.max` and `.adaptive`** / others.
8. **How much evidence.** **30 minutes at a level, within seven days** / other figures.
9. **Shown before enforced.** **Yes, in the steps of §9** / enforce the learned limit from the first release.

## 11. Rollout

- `sourcing.per_source` is taken out of `mia.yaml`, and `network.host_slots` is added where the defaults are
  not wanted.
- The ledger gets its new table when buffer-api starts. Nothing is migrated.
- Rounds open at the release keep the counting they started with until they end.
- After step 1 every host has the limit `start`. Preparation on a busy archive then runs `start` jobs at a
  time, where a request runs up to `max_concurrent_jobs` today.
- The harness is not touched.

## 12. What the build settled

- **A computed limit is kept for the minute it was computed in**, per host. `GET /hosts` asks for each host's
  slot rows and reads transfers only for a host that has some.
- **One marker, `host-slots`**, in buffer rounds and dataset rounds. A snippet round needs none: a history
  recorded before the build never carries the answer that makes it wait.
- **A job does not look before it takes its lock.** A buffer round's dataset waits before its stage slot and
  its lock only for a name the round was already refused under.
- **A snippet round's reservation** is under the root `<snippets repo>#<issue>`, with no caps, and its id is
  the address of the job's record.
- **Slot rows freed over 30 days ago** are removed when buffer-api starts.
- **A job under a pattern takes one slot, on the pattern's name** (buffer-api drops the names it covers). The
  pattern's limit is learned from the transfer rows of the hosts under its domain.
- **A dataset's Hosts card marks a wait** of a job of the dataset's own round and of its stage job in a
  buffer round. A snippet round's job for the dataset is not marked.
- **The Source step's line names no link.** It says that each host has its limit; the waiting dataset's row
  gives the host and the count.

- **A buffer round's dataset that waits for a slot is `waiting-slot`**, a status of its own beside `pending`
  (which waits for one of the round's own stage slots). Other rounds' jobs may hold the slot, so the dataset
  has no job: the staged gate opens over it, a go at the gate abandons it, and the day limit drops it, as for
  a dataset that waits for quota.
- **A buffer round's dataset waits for the host that refused it**, also one its first binding read did not
  name.
- **A host a job names beside a pattern that covers it** takes the pattern's slot alone.

A review of the whole branch (2026-12-18) found the last three and that a look renewed only the notes of jobs
that had been refused; each has a test named after what it holds.

A second review (2026-12-19) reported six defects, each checked against the code and fixed, with a test named
after what it holds:

- **A reservation whose run was force stopped** kept its slot for good: its job's record never gets an end.
  It is closed once the cluster no longer knows the job (§5.4).
- **A dataset job is kept to the hosts its reservation holds a slot on.** The reservation answers with them
  and `submit` gives the job no other, so a host approved between the two is not reached without a slot.
- **A buffer round's dataset that would begin to wait for a slot after the round's day limit is dropped**,
  as one that is blocked by the quota then: nothing drops a waiter after the limit.
- **A buffer round's look names a waiter once** (§5.3): with every waiter in every look, 200 waiters over the
  14 days of the day limit came to more than Temporal's 50 MB of history.
- **A job whose transfers nobody could read delivers nothing**, where it delivered an empty list: its minutes
  on a host are no evidence for the learned limit.
- **A dataset's Hosts card shows the pattern's slots** for a host under a pattern approved for the dataset.

### The check on dev (2026-12-19)

A buffer round of 12 prepared datasets and a preparation request of 8 datasets, all on one archive, started
within a minute of each other, with the limit 3.

- **The limit held.** No more than three jobs held a slot on the archive, with up to 17 waiting.
- **A restart of every service lost nothing**: the same reservations held the same slots before and after,
  and no lock was lost.
- **The buffer round took every slot that freed, for 76 minutes.** Its look came some 25 seconds before the
  dataset rounds' each time, and it looks again five minutes after a look that found a slot while they had
  backed off to twenty. The request got its first slot when the buffer round had nothing left waiting. This
  is what §5.2's share between roots answers.
- **A freed slot stayed unused for 19 minutes**, once only the request's jobs waited: all had backed off to
  twenty minutes and look at the same moment (§5.3, what the share leaves).
- **The archive throttles at three jobs.** Its jobs spent 76 to 90% of their time waiting on it at every
  level seen, so the learned limit stayed at 3.
- **Three faults of the page**, not yet fixed: a package host shows slots though no job takes one there; a
  dataset whose job waits for a slot still names its stage's work in its top line; a waiting dataset's reason
  keeps the count of the moment it was refused.

- **Both rounds got slots and nothing was left behind.** When the last job ended the archive held no slot,
  nobody waited, and neither root had an open reservation.
- **The learned limit moved, from 3 to 1**: at two jobs they waited 90% of their time, and as much with one
  job running. Another installation read the same archive from the same address that day (§5.9). A limit
  learned on such a day has to rise again when the day is over, which v0.10 is for: with the seven days
  pooled, 58 full minutes at a level needed 75 clean ones to be outweighed, and with `adaptive` on no job would
  have run at that level to deliver them.

A review of v0.10's build (2026-12-19) reported two defects of the learned limit, each reproduced as a test
before it was fixed:

- **A trial ended with the first clean minute** where the level had been full by a little: the trial was read
  from the mixed share of old and new minutes. It is read from what the level was before the pause.
- **A full level above a level on trial passed it**: the limit was one below the full level. The lowest level
  on trial caps the limit whichever rule gave it, which v0.10's formula did not say.

### The check under contention (2026-12-19)

Two buffer rounds of 12 prepared datasets each and a preparation request of 8 datasets, all on one archive,
started within ten seconds of each other, with the limit 3. Read from the job records of all three roots.

- **The roots took turns.** While all three waited each held one slot, and no root was given a second while
  another waited that held fewer. One root took all three slots in the first second, before the others had
  asked; as its jobs ended the slots went to the other two.
- **A third of the slots stood empty while jobs waited.** Over 125 minutes with somebody waiting, 1.88 of 3
  slots were held on average. A stage job ran one to five minutes and its round looked again five minutes
  after its last look; once only the request waited, a free slot stayed unused for 18 minutes. This is what
  the wake of §5.3 answers.

Owed: what §5.3 only counts, the events a look costs.

### The check under contention, with the wake (2026-12-19)

The same three roots on the same archive, with the wake of §5.3 and the limit 4 (the learned one). Read from
the ledger's slot rows.

- **A freed slot was taken within two seconds** by the round the settle woke, in 21 of the 37 grants that
  followed a freed slot; 15 came more than half a minute after it. Every wait note of a dataset or buffer
  round named its round.
- **3.60 of 4 slots were held on average** over the 88 minutes in which somebody waited: all four for 66% of
  the time, three for 29%, two for 6%.
- **What kept a slot empty**, each time until a timed look:
  - A settle wakes the one root that comes first. Once that root has taken its slot nothing tells the root
    that comes next, so a second free slot stayed unused for one to three minutes.
  - A snippet round is not woken and comes before every root that was given a slot (§5.3). While one
    waited, a free slot went to no other root: it stayed unused for 110, 284 and 294 seconds.
- A restart of the workers in the middle kept the four slots and the four open reservations.

Both are answered by v0.14 (§5.3): a reservation that takes a slot wakes the next round, and a snippet round
is woken.

### The check under contention, with v0.14 (2026-12-20)

Two buffers of twelve datasets each and a request of eight on the same archive, with the limit 5 (the learned
one). Read from the ledger's slot rows and from the rounds' histories.

- **4.99 of 5 slots were held on average** over the 54 minutes in which two or more roots waited: all five for
  99% of the time, four for the rest.
- **Every freed slot was taken within two seconds**: 34 grants followed a freed slot, the slowest after 1.8
  seconds. One of them went to a snippet round.
- **37 wakes for the 33 slots given to a dataset or buffer round**: 1.1 a slot. The rounds' histories hold
  them as `slot_freed` signals; buffer-api's log does not hold the line the dispatcher writes for one.
- After the last root but one stopped waiting, slots stayed empty with nobody waiting for one: the dataset
  left over waited for its record's lock, which another round's job held.
- No error and no warning in the three workers' logs over the run.
