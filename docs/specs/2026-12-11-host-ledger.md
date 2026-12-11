# MIA: the host ledger — Spec

**Status:** v0.3 · 2026-12-11 · draft, not approved. v0.3: what was approved before is imported as
approvals of datasets, none for all (the user's correction). v0.2 took a reviewer's pass against the code: a round
says which hosts it stopped on and the repair agent reads that (§6.8), a worker asks about the hosts its own
job names (§6.2), a withdrawal is kept (§6.4). Decided by the user: approved hosts are stored in the
database (2026-11-22); an approval is for one dataset or for all datasets, and the page has a place for each;
a Hosts page lists the hosts approved for all datasets, a host's page lists its datasets and its connection
statistics (download speed, error rate); hosts can be approved automatically, at once, with a retry, by a
setting of the installation; the hosts approved for a dataset, its own and the system's, are the only hosts a
job that works on it can reach (2026-12-11). What is marked *call* is the author's and is listed again in §10.
Written from the code on `dev` (457c6b7). Rests on the [host approval](2026-11-12-host-approval.md),
[host throughput](2026-11-21-host-throughput.md) and [host family](2026-12-08-wildcard-hosts.md) specs.

## 1. Intent

An approval today has one width: a host approved at any dataset's start is in the policy for every dataset,
for good. A storage host one dataset was redirected to is thereby open to all of them. The only narrower
approval is `raw.githubusercontent.com`, built as a special case.

The approvals are lines of a file under `csub.policy_dir`. No page shows them, no backup holds them, and
taking one back is a hand edit. A host can be approved only in the dialog of an action that starts a run, so
a dataset that rests on a host waits for somebody to press Resume and tick a box.

And each new host costs a person a click. The run of 2026-12-07 over 90 datasets stopped twenty times on a
redirect target nobody could have named beforehand.

After this spec an approval is a row of the ledger, for one dataset or for all. A dataset's page and a Hosts
page show and change them. An installation can let buffer-api approve by itself what a dataset turns out to
need.

## 2. Today

- **Approvals.** `<policy_dir>/approved-hosts.jsonl`, appended by buffer-api on a start action, each line a
  host or a pattern `*.<domain>` with who, when and for which subject. The `kv` row `dataset_hosts` holds the
  datasets `raw.githubusercontent.com` is approved for. `broker.toml` is generated from the operator's base
  policy and the file.
- **Noted hosts.** A host a dataset's job was refused is noted for that dataset (`PUT /datasets/<record>/hosts`,
  the `kv` row `refused_hosts`). Noting approves nothing.
- **What a job gets.** Its record's URL hosts, each of which the policy must allow (`HostsNotAllowed`
  otherwise), the package hosts, and its dataset's noted hosts that the policy allows (`granted_hosts`). So a
  host approved anywhere reaches every dataset that names it or was refused it.
- **After a refusal.** A match refused hosts the policy allows, one of them new to the dataset, runs again in
  its round (`MATCH_AGAIN`). Any other stop over a host rests at `blocked`; the repair agent says which hosts
  wait (`host not approved`) and resumes the dataset once they are approved (`host approved since`).
- **The page.** A dialog before a start lists the hosts the run lacks (`POST /hosts/missing`). A notice on a
  dataset's page names the noted hosts that wait. There is no Hosts page; `GET /hosts`, `/hosts/<host>` and
  `/hosts/<host>/minutes` serve what jobs fetched from each host and nothing on the page reads them.

## 3. Goals, non-goals, anti-goals

- **Goal.** Every approval is a row of the ledger, for all datasets or for one, with who, when and on which
  subject. The file is read once and never written again.
- **Goal.** A job that works on a dataset is granted a host only when the host is approved for all datasets
  or for that dataset. A host approved for another dataset alone reaches none of its jobs.
- **Goal.** A dataset's page lists the hosts it needs and how each stands, and approves one for this dataset
  or for all, at any stage, without starting anything.
- **Goal.** A Hosts page lists the hosts approved for all datasets, those approved for single datasets and
  those that wait, each with what was fetched from it, how fast and how often it failed. A host's page lists
  the datasets that need it.
- **Goal.** With `network.auto_approve` set, buffer-api approves for a dataset the hosts it needs, when its
  round starts and when a job is refused one, and the round goes on by itself.
- **Goal.** An approval can be taken back on the page, and what a person took back is not approved again
  automatically.
- **Goal.** A dataset that rests on hosts goes on once they are approved for it, whoever approved them and
  whichever step was refused.
- **Non-goal.** A per-dataset view of what was fetched from a host. Approving a host no dataset needs. A
  change to csub or to the harness. A retry inside the round for a step other than the match.
- **Anti-goal.** A job that reaches a host approved only for another dataset. An automatic approval that is
  for all datasets, of a pattern, or of `raw.githubusercontent.com`. A restart during which a job is refused
  a host approved before it. An approval nobody can see on the page.

## 4. Constraints

- **The broker reads a file and knows no datasets.** `csub-broker --policy FILE` checks each job's hosts
  against one list. So `broker.toml` stays, generated, holding every host approved for anything, and the
  width of an approval is enforced where a job's hosts are chosen: by the worker, from what buffer-api says
  is approved for the job's dataset. That is how `raw.githubusercontent.com` is held to one dataset today.
- **One job names at most 64 hosts to csub,** and an installation holds well over a hundred approvals. A job
  is granted what its dataset needs of the approved hosts, never the whole list (*call*, §10.1).
- **The base policy is never written,** and the placement rules of `policy_dir` stay.
- **The ledger decides what the policy holds,** so no worker sandbox may bind the ledger's directory
  read-write.
- **Restarts lose nothing.** `mia up` generates the policy before buffer-api starts. Every generation holds
  every host approved until then.
- **The page holds no token.** Approving and withdrawing go through an action route.
- **Output of a job is untrusted,** and that includes the host a job says it was refused. An agent's job
  holds the API key it runs on.
- **Nothing coordinates two processes that generate at once** (user ruling, 2026-11-22).

## 5. Approaches

**Where the width of an approval is kept.**

- **A. Rows with a scope; the worker asks buffer-api what its dataset may reach (chosen).** One table. The
  generated policy is the union and stays the backstop for "somebody approved this".
- **B. A policy file per dataset.** The broker would enforce the width itself, but csub starts one broker per
  service on one file. Needs a csub change. Rejected.
- **C. All approvals stay for all datasets; the scope is only a label on the page.** Does not do what was
  asked: a job would still reach a host approved for another dataset.

**What an automatic approval rests on.**

- **A. What the catalog record names, and what a job says it was refused, for that dataset alone, a few per
  dataset (chosen, *call*, §10.5).** No new machinery. Its cost is plain: with the setting on, the list of
  approved hosts no longer limits what a dataset's agent can reach. An agent names a host in its answer, the
  host is approved, and the next job of that dataset reaches it; that job holds the API key. What stays in
  the way: the hosts that are never approved, GitHub, the count, the dataset's width, and that every such
  approval is on the page with the round that asked.
- **B. Only a redirect that buffer-api has seen itself.** The job reports the URL that redirected; buffer-api
  asks that URL again without following and approves the target only when an approved host really sends
  there. An agent cannot make up a host. It costs a harness change (the URL of the hop is not reported, and
  it may be a signed link), outbound requests from buffer-api to data hosts, and it leaves out every host
  reached from a listing rather than from a record's URL. The way to go if A's cost is not acceptable where
  the setting is to be on.
- **C. Patterns in the base policy.** Exists. Names only hosts somebody has already seen.

**How a round goes on after an approval.**

- **A. The match runs again in its round, as it does; every other stop over hosts says so and the repair
  agent resumes it (chosen).** A first round meets a new host in its match, which already runs again when
  the hosts it was refused are approved by then. A stop elsewhere (the debugger of a later round, the smoke
  read, the crops, a job that was not submitted) rests at `blocked`, names its hosts in the subject's data,
  and is resumed at the repair agent's next look. One new thing in the workflow: what its last stage write
  carries.
- **B. Every step that can be refused runs again in its round.** No wait at all; a loop in the workflow for
  each such step, with its replay fixtures. Left for when the waits of A are seen to matter.
- **C. buffer-api resumes the dataset itself, at the stop and at each approval.** As fast as B without the
  loops, but a second thing that resumes datasets beside the repair agent, which would have to stay as its
  backstop. Rejected.

## 6. Design

### 6.1 Approvals

One table of the ledger, `host_approvals`: `host`, `record`, `state`, `at`, `by`, `kind`, `number`, `round`;
one row per host and record. `state` is `approved` or `withdrawn`, and the other columns are of the row's
last change. `host` is an exact name or a pattern `*.<domain>`. `record` is empty for an approval for
all datasets (a **system** approval) and a record id for one that holds for that dataset alone (a **dataset**
approval). `by` is the actor (`page`, `auto`, a person's name once there is one); `kind` and `number` name the
subject it was approved on, `round` the round that was refused, where there is one. Only buffer-api writes
the table.

A name is **approved for a dataset** when one of these holds:

- the base policy matches it, or it is one of `network.package_hosts`: the operator wrote both (*call*,
  §10.2: a package host needs no approval);
- an `approved` system row names it, or such a row's pattern covers it;
- an `approved` row of that dataset names it, or such a row's pattern covers it.

`raw.githubusercontent.com` is approved by a dataset row alone, whatever else holds. A pattern is approved
for a dataset by a row for that pattern, the system's or the dataset's.

What can be approved is unchanged (`HostCheck.never_approved`): no GitHub host but the raw one, no IP
address, not the deployment's own host or a pattern over it.

### 6.2 What a job gets

A dataset **needs** the hosts of its record's URLs and the hosts noted for it, without those never approved
and without a noted name that a noted pattern of its covers (`HostCheck.for_records`, as the start dialog
computes it).

`GET /datasets/<record>/hosts` gains two keys beside `hosts` (noted) and `approved` (the dataset's own
approvals), which keep their meaning:

- `usable`: of the noted hosts and of the hosts the caller asks about (`?ask=a.org,b.org`), those approved
  for the dataset. A name that an approved pattern covers is given as that pattern, so the next link's name
  is reached too.
- `needs`: one entry per needed host for the page (§6.5).

A worker asks about the hosts its own job names: those of the record at its round's catalog pin, or of the
binding it stages from. buffer-api's copy of the record, the newest synced catalog's, may be older or newer
than either, and decides only what the page lists.

Every place that chooses a job's hosts for a dataset reads `usable` in place of asking whether the policy
allows a host:

| Place | Today | After |
|---|---|---|
| a dataset round's job (`submit`) | URL hosts the policy allows, else `HostsNotAllowed`; noted hosts the policy allows | URL hosts in `usable`, else `HostsNotAllowed`; the rest of `usable` |
| the reader's job (`_reach_line`, the issue's host line) | the same two | `usable`; `NoReachableFiles` when it is empty |
| a buffer's stage job (`read_binding`) | the binding's URL hosts the policy allows, else a manual drop; noted hosts the policy allows | the same with `usable` |
| the match's second run (`_next_job_reaches`) | the refused hosts are allowed by the policy and one is new to the dataset | the refused hosts are in `usable` once noted and one is new to the dataset |

A job also gets the package hosts where it installs, as today. The check of a job's hosts against
`csub probe` stays behind all of it. When buffer-api cannot be asked, the activity fails and is tried again,
in a dataset round and in a buffer's (`read_binding`): the generated policy holds every dataset's hosts, so
it cannot stand in for the answer, and "cannot ask" is never read as "not approved".

`HostsNotAllowed` and `NoReachableFiles` note their hosts for the dataset before they are raised, as a
refused job's are (`_note_refused`). A host that only the round's own record names is then on the dataset's
card.

A job that works on no dataset (an autodev round on an issue that names no hosts, a judge, the repair agent's
diagnosis) keeps what its configuration names. autodev grants a reader's job the hosts its issue names that
the policy allows; the issue's line is written from `usable`, so it names nothing the dataset may not reach.

The subject's `hosts` (noted and not approved) and `hosts_approved` (noted and approved) are computed the
same way: approved for this dataset, not allowed by the policy. A request and the repair agent read them as
they do now.

### 6.3 The policy, and the file that was

`generate_policy` takes the approved hosts from its caller: the distinct hosts of `host_approvals`, of either
scope, and the package hosts. A pattern adds itself and its domain, as today.

- **buffer-api** generates at its start and at each change of the table, one at a time. A change renders the
  policy first and writes the rows and the file together; when the file cannot be written no row is left and
  the answer is 503.
- **`mia up`** (`ensure_policy`) reads the rows through a read-only connection to the ledger file of the
  stack's mia-buffers service. Where the ledger does not exist, has no such table or has not imported yet, it
  reads `approved-hosts.jsonl` as today. It writes nothing to the ledger. It also refuses a stack whose
  ledger directory lies in, or holds, a path a worker sandbox binds read-write.
- **The import**, by buffer-api at its start, once (a `kv` flag says it ran). Every approval made so far was
  made for a dataset or for a request's datasets, so each becomes dataset rows and none a system row (user,
  2026-12-11). A host of `approved-hosts.jsonl` gets a row, with its line's `at`, `by`, `kind` and `number`,
  for each dataset that needs it (its record names the host or the host is noted for it) and that either
  belongs to the subject the line names (that dataset, or the datasets of that request or buffer) or has
  been started (*call*, §10.14: a dataset that reaches the host today keeps it). Each entry of the `kv` row
  `dataset_hosts` becomes a dataset row. Both sources are left where they are and never read again (*call*,
  §10.7). The noted hosts stay the `kv` row `refused_hosts`.

So after the upgrade nothing is approved for all datasets but what the operator's base policy and
`network.package_hosts` name, until a person approves a host for all. A dataset started for the first time
after it needs its hosts approved, by a person or automatically.

### 6.4 Approving and withdrawing

`POST /hosts/actions` (an action route: no token, JSON only, this origin only):

```
{"action": "approve",  "hosts": ["s3.data.example.org"], "records": ["rec-a", "rec-b"]}
{"action": "approve",  "hosts": ["zenodo.org"], "all": true}
{"action": "withdraw", "hosts": ["s3.data.example.org"], "records": ["rec-a"]}
{"action": "withdraw", "hosts": ["zenodo.org"], "all": true}
```

- **Approve** is refused (422) for a host that is never approved, for `raw.githubusercontent.com` with `all`,
  for a host a named record does not need, and with `all` for a host no dataset needs (no record of the
  newest synced catalog names it and none has it noted). The page cannot approve a host out of the blue.
- It writes the rows that are missing, generates, and appends a timeline entry `**Hosts approved:** … for
  this dataset by …` to each named dataset that has a subject, or `… for all datasets by …` to each dataset
  that waited for the host. A dataset that was never started gets a row and no entry (*call*, §10.8). Hosts
  approved already add nothing and the answer is still 200.
- **Withdraw** sets the rows named to `withdrawn` (a system row with `all`, dataset rows with `records`), with
  who and when, and generates. A dataset's withdrawal appends `**Hosts withdrawn:** …` to that dataset; a
  system withdrawal writes no entry, the row and the Hosts page say it. A host the base policy allows or that
  is a package host has no row and cannot be withdrawn. A job that is running keeps what it was given.
- A person's approval of a withdrawn row makes it `approved` again.
- It starts, cancels and tells no round. A dataset that rests on the host is resumed by the repair agent
  (§6.8).

The actions that start a run keep `approve_hosts`. They gain `approve_for`: `datasets` (the default: a row
for each record of the run that needs the host) or `all`. `raw.githubusercontent.com` is always for the
datasets. The dialog before a start gets one choice for the whole list:

```
Approve for   (•) the datasets that need them   ( ) all datasets
```

### 6.5 A dataset's Hosts card

On the dataset's page, read from `needs`:

```
Hosts
  host                          needed because        stands
  borealisdata.example          record URL            approved for all datasets  2026-12-07 by page (prep 29457523)
  pkg.example.org               record URL            allowed by the base policy
  olrc2.storage.example         a job was refused it  approved for this dataset  2026-12-11 automatically   [Withdraw]
  *.dl.files.example            a job was refused it  not approved         [For this dataset] [For all datasets]
  raw.githubusercontent.com     record URL            not approved         [For this dataset]
```

- `needs` entries: `host`, `why` (`record`, `refused` or both), `state` (`base`, `system`, `dataset`,
  `waiting`), `approval` (the row: `at`, `by`, `kind`, `number`, `round`) or null. `needs` is null when the
  generated policy cannot be read; the route still answers.
- An approval's line links to the subject it was approved on, and to the round's entry where it names one.
- The buttons call `/hosts/actions` with this dataset as `records`, or with `all`. The card is drawn at every
  stage, shelved or not.
- The notice "A host is not approved" points at the card. So do the words that send a person to Resume
  today: `HostsNotAllowed` and `NoReachableFiles` (`mia_data/jobspec.py`), the request's refusal
  (`mia_buffers/activities.py`), the repair agent's `needs` text and its line in `operations.js`.

### 6.6 The Hosts page

A tab **Hosts** (`#hosts`), read from `GET /hosts?days=7`, which now answers every host that has a row, is
allowed by the base policy as an exact name, waits for a started dataset, or has transfers in the window:

```
Hosts                                      Hosts a dataset needs are approved automatically for that dataset.

Waiting for approval
  host                      datasets   why
  objectstore.example.nl    1          a job was refused it        [For its datasets] [For all datasets]

Approved for all datasets
  host                      approved                       datasets  fetched  speed     failed  last used
  zenodo.org                base policy                    212       1.4 TB   38 MB/s   0.2%    2 h ago
  borealisdata.example      2026-12-07 page, prep 29457523 3         22 GB    11 MB/s   0%      4 d ago     [Withdraw]

Approved for single datasets
  host                      datasets  approved by          fetched  speed     failed  last used
  olrc2.storage.example     1         auto                 22 GB    11 MB/s   0%      4 d ago    [For all datasets]
```

- Each row: the host, its approval (`scope`: `base`, `system`, `datasets` or `waiting`; the system row, or
  the count of dataset rows and who wrote them), `datasets` (how many need it), and the window's `summary`
  as the route gives it today, or null.
- **Speed** is bytes per second over the minutes with load; **failed** is the share of answers that are
  neither 2xx nor 3xx (`failedAnswer` in `job.js`), with the requests given up beside it. Neither is computed
  by the route.
- A fourth table, **Withdrawn**, lists the rows a person took back, with who and when and the button that
  approves them again.
- The first line says whether `network.auto_approve` is set (`GET /meta`). The setting is not changed here.
- A pattern's row adds up the hosts under its domain.

**A host's page** (`#hosts/<host>`), from `GET /hosts/<host>?days=7`, which gains `approval` and `datasets`
beside `levels`:

- its approval, with the same buttons;
- the window as one row and by load level (what the route already gives), with the same columns;
- **Datasets**: each dataset that needs the host (a record of the newest synced catalog names it, it is
  noted for the dataset, or the dataset holds a row for it), with why, how it stands for that dataset (as on
  the card) and the dataset's status, each linking to the dataset's page.

### 6.7 Automatic approval

`network.auto_approve` in `mia.yaml`, false by default, read by buffer-api (*call*, §10.4: a setting of the
configuration, shown on the page and not changed there).

With it set, buffer-api writes dataset rows as the actor `auto`:

- **At a start.** An action that starts a dataset's jobs (its `go`, `resume` and the `reject` of its saved
  set, whoever sends it: the page, a request, the repair agent; a buffer's `approve` at `plan-review` for the
  datasets of its pool) first approves, for each dataset, what it needs and lacks, as buffer-api knows its
  record.
- **At a refusal.** `PUT /datasets/<record>/hosts`, which gains an optional `round`, notes the hosts and then
  approves those the dataset now needs and lacks.

It takes an exact name only. It leaves to a person: a pattern, and with it the noted names the pattern
covers; `raw.githubusercontent.com`; a host whose row for this dataset, or for all datasets, is `withdrawn`;
and a noted host once the dataset holds five automatic approvals of noted hosts (*call*, §10.6; the hosts a
record names are not counted, the catalog being reviewed input). What it leaves is listed by
`/hosts/missing` and waits as today.

Each approval writes the timeline entry `**Hosts approved:** … for this dataset, automatically` with the
round, and shows on the card and the Hosts page with `by auto`.

**The retry.** A match that was refused finds its hosts in `usable` after the noting and runs again in its
round, at most `MATCH_AGAIN` times, so a redirect that leads to a second redirect is followed too. Any other
stop over hosts ends the round `blocked`; its hosts are approved by then, and the repair agent resumes the
dataset at its next look (§6.8).

`/hosts/missing` leaves out what a start will approve by itself, so the dialog opens only for what is left
to a person.

### 6.8 A stop over hosts, the repair agent and requests

**The round says what it stopped on.** Every end of a round (`_finish`) writes `host_stop` into the subject's
data with its stage: the hosts the stop is about, or none. A stop is about hosts where the round has them
typed: a `blocked` match or debugger that lists `hosts`, a smoke read or a crop job whose report names a
refused host, and the two errors `HostsNotAllowed` and `NoReachableFiles`, which carry their hosts as the
error's details. A result that has the host only inside a text gains a field with a default for it.

**The repair agent reads that, not the stop's words.** For a dataset at `blocked` whose `host_stop` names
hosts:

- one of them is not approved for the dataset: `host not approved`. Its `needs` text names the hosts and the
  Hosts card, and the case holds them.
- all are approved: `host approved since`, whose plan is `resume`. It waits for neither `stopped_minutes` nor
  `hands_off_hours` (*call*, §10.12): the approval is the reason to go on. Once for a round and a set of
  hosts: a second stop of the same round on the same hosts is the diagnosis's.
- a `gave-up` case of `host not approved` whose hosts are all approved by now is closed and the dataset
  resumed, as today (`_hosts_approved`), from the hosts the case holds.

The tests of a stop's words (`host in said`, `HOSTS_RE`) stay only for a subject whose data has no
`host_stop` at all, one that stopped before this was deployed, and go with the last of those.

So a dataset is resumed at the repair agent's next look after the approval, a person's or an automatic one:
within `repair.minutes` (ten by default), later when more cases are open than it works at once
(`repair.max_parallel`). Where the agent does not act (`repair.mode`), a person presses Resume.

An approval through `/hosts/actions` is no action on a subject, so it does not count as a person's act.

A request sends a stopped dataset no `go` while a noted host of its waits (`_nudge`); that reads the
subject's `hosts`, which now means not approved for this dataset (§6.2).

### 6.9 Rollout

One restart of the whole installation, buffer-api first: a worker on this code reads `usable`, which an
earlier buffer-api does not give. After it, the generated policy holds every host a dataset in work or at
rest needs and had before; a host no such dataset needs is no longer in it. A round in
flight across the restart ends as its code says; what the replay tests need for the stage write's new data
is the builder's to guard.

A release from before this spec finds `approved-hosts.jsonl` and `dataset_hosts` as the import left them: it
runs, and lacks the approvals made since.

## 7. Where it lands

| Part | Files |
|---|---|
| the table, the import, rows read and written | `mia_buffers/ledger.py` |
| generation from given hosts; the file's functions go but for the import's read | `mia_core/hosts.py` |
| `mia up` reads the ledger; the ledger's placement | `mia_ops/services.py` |
| approved for a dataset, `usable`, `needs`, `/hosts/actions`, `approve_for`, automatic approval, `GET /hosts` and `/hosts/<host>` | `mia_buffers/api.py`, `mia_buffers/hosts.py` |
| `network.auto_approve` | `mia_data/config.py`, `mia.yaml.example` |
| a job's hosts from `usable`; `round` in a noting; the two errors' hosts; the words | `mia_core/registry.py`, `mia_data/binding.py`, `mia_data/activities.py`, `mia_data/jobspec.py`, `mia_buffers/activities.py` |
| `host_stop` with the round's last stage write; the typed hosts of a result | `mia_data/workflows.py`, `mia_data/models.py` |
| the two host rules from `host_stop` | `mia_buffers/repair.py`, `mia_buffers/sweep.py` |
| the card, the dialog's choice, the Hosts page, a host's page | `mia_buffers/ui/subjects.js`, `actions.js`, `operations.js`, a new `hosts.js`, `app.js`, `index.html`, `app.css` |
| the rule and the guide | `AGENTS.md` (Only a person's click approves a host), `README.md`, `docs/development.md`, `docs/deployment.md`, `ui/guide.html` |

The one change to a workflow is what `_finish` hands to its stage write.

## 8. Tests

- The import: a line approved on a dataset becomes that dataset's row; one approved on a request a row for
  each of its datasets that needs the host; a started dataset of neither that needs the host gets a row too;
  no system row is written; a `dataset_hosts` entry becomes a row; a second start changes nothing; every job
  that got a host before gets it after; both sources are still there.
- `mia up`: over a ledger with rows, over none, over one that has not imported; a ledger directory inside a
  worker-writable mount is refused.
- Approved for a dataset: by the base policy, a package host, a system row, a system pattern, its own row,
  its own pattern; not by another dataset's row; `raw.githubusercontent.com` by its own row only.
- A job of one dataset is not granted a host approved for another alone, in a dataset round, in a reader's
  issue line and in a buffer's stage job; it is once the host is approved for all.
- A name under an approved pattern reaches the job as the pattern.
- A worker asks about a host that only its round's record names and gets it when it is approved; a buffer's
  `read_binding` fails, and is not a manual drop, when buffer-api cannot be asked.
- `/hosts/actions`: each refusal of §6.4; an approval already there; a failed generation leaves no row; a
  withdrawal takes the host out of the policy unless another row holds it, keeps who and when, and is
  approved again by a person's click.
- A start's `approve_for`, both values; `raw.githubusercontent.com` under `all`.
- Automatic approval, named after the run of 2026-12-07: a match refused a redirect target is approved for
  its dataset and runs again in its round; the same host stays refused to another dataset; a pattern, the raw
  GitHub host, a withdrawn host and the sixth noted host wait; a record's hosts are approved at a start by
  the page, by a request and by the repair agent; with the setting off nothing is approved.
- The repair agent, each named after its stop: a debugger refused a host that is approved at the noting is
  resumed; so is a match refused a third time, a `HostsNotAllowed` and a `NoReachableFiles` once a person
  approves on the card, and a round a person started a minute ago; a second stop of the round on the same
  hosts is not; a stop whose words name an approved host and whose `host_stop` is empty is not; a subject
  with no `host_stop` is read by its words.
- The page: the card's rows and buttons, the dialog's choice, the Hosts page's four tables, a host's page;
  `tests/test_buffers_ui.py` finds `/hosts/actions` as an action route and every other route a read route.

## 9. Left to the builder

The table's keys and SQL; how rows and file are written together; how `mia up` opens the ledger; what the
noting answers so that `_next_job_reaches` needs one call; where each result keeps its typed hosts and how
the stage write's new data is guarded for a round in flight; how `GET /hosts` counts a host's datasets without
reading the catalog on every call; the markup and styles; the order of the commits. A sensible order of
slices, each of which can be deployed: the table, the import and generation from rows; approved for a
dataset and `usable`; `/hosts/actions` and the card; the Hosts page; automatic approval.

## 10. Calls made without the user

1. A job is granted what its dataset needs of the hosts approved for it, not every system host: one job
   names at most 64 hosts and a host a dataset has no use for is no help to its job (§4).
2. A package host and a host of the base policy need no approval and have no row: the operator wrote them
   (§6.1). Today a package host the base policy lacks is asked for in the dialog.
3. A person's approval is for the dataset by default, in the dialog and on the card; "all datasets" is one
   click further (§6.4). Today every approval is for all.
4. `network.auto_approve` is a key of `mia.yaml`, not a switch on the page: the page has no token and no
   identity, and this is the setting that decides whether a person is asked at all (§6.7).
5. An automatic approval rests on what the record names and what a job said (§5), with the cost named there.
6. An automatic approval is for the one dataset, of an exact name, never of `raw.githubusercontent.com`, and
   of at most five noted hosts per dataset (§6.7).
7. The import leaves the file and the `kv` row in place, so an earlier release still starts (§6.3).
8. A dataset that was never started can be given an approval and gets no subject for it (§6.4).
9. Withdrawing is built, and a withdrawn row stands: automatic approval leaves that host to a person, for
   the dataset or, where the system row was withdrawn, for every dataset (§6.4, §6.7).
10. The Hosts page also lists the hosts approved for single datasets and those that wait, beside the table
    that was asked for: an automatic approval would otherwise show nowhere but on its dataset, and the hosts
    of many datasets could be approved only one page at a time (§6.6).
11. The noted hosts stay a `kv` row (§6.3).
12. `host approved since` waits for neither of the repair agent's two waits (§6.8).
13. A system withdrawal writes no timeline entry: an imported host can be needed by dozens of datasets, and
    each entry is mirrored to GitHub (§6.4).
14. At the import a dataset that was started and needs an approved host keeps it, though the approval was
    made on another dataset or request: otherwise prepared datasets would be refused at their next staging
    (§6.3).

## 11. Open

- **Where automatic approval may be on.** §5 says what it gives up. Say so if it should rest on a redirect
  buffer-api has seen (approach B) before it is turned on anywhere an agent's key matters.
- **A stop outside the match waits for the repair agent's next look,** ten minutes by default, and for a
  person where the agent does not act. Approach B of the third choice in §5 removes the wait.
- **A record's hosts at a start are those of buffer-api's copy.** A host that only the round's newer record
  names is approved at the refusal, one stop later.
