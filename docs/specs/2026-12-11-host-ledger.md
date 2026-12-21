# MIA: the host ledger — Spec

**Status:** v0.7 · 2026-12-20 · built. v0.7: a GitHub host is a host like any other (the user's, 2026-12-20: on
one installation fourteen stopped datasets waited for a person to approve `raw.githubusercontent.com` and sixteen
were refused `github.com`, which nobody could approve). Every rule below that is about a GitHub host or about
`raw.githubusercontent.com` alone is gone: such a host is approved by the base policy, for all datasets, for one
dataset, as a pattern and automatically, as any host is. Only the upgrade (§6.3) still reads the datasets the old
`dataset_hosts` entry lists. v0.6 · 2026-12-11: written from the code on `dev` (457c6b7). Builds on
the [host approval](2026-11-12-host-approval.md), [host throughput](2026-11-21-host-throughput.md) and
[wildcard hosts](2026-12-08-wildcard-hosts.md) specs.

**Decided by the user:**

- Approved hosts are stored in the database (2026-11-22).
- There are two kinds of approval: a host is approved for one dataset, or at the system level, for all
  datasets. The page has a place to do each.
- A Hosts page shows a table of the hosts approved at the system level. Clicking a host shows its datasets.
  Each host also shows connection statistics such as download speed and error rate.
- Hosts can be approved automatically, at once, followed by a retry. This is a setting at the system level.
- The hosts approved for a dataset, its own plus the system's, are the only hosts a job working on that
  dataset can reach.
- Every approval made before this change was made for a dataset, so it stays an approval for a dataset.
  Nothing becomes a system approval by itself.
- Automatic approval may trust the host name that a job reports, because a job can reach only its dataset's
  hosts and write only to its dataset's directories, and every approval is recorded and shown.
- When a run stops over a host outside its first step, waiting about ten minutes for it to restart is fine.
- A person can approve any host at the system level, whether or not a dataset needs it yet, and can turn a
  dataset's approval into a system approval when many datasets turn out to need the host.

Everything else in this document is the author's choice. The choices that change what a person sees or what
a job may do are listed in §10 so they can be overruled.

## 1. Summary

### What is wrong today

When somebody approves a host, it is approved for every dataset, for good. For example, a dataset on a
Dataverse site downloads from `borealisdata.example`, which redirects to a storage server
`olrc2.storage.example`. Once a person approves the storage server for that one dataset, every other
dataset's jobs can reach it too. The only host that is approved for one dataset at a time is
`raw.githubusercontent.com`, and that was built as a special case.

The approvals are lines in a file on disk. No page shows them, they are not in the database backup, and the
only way to take one back is to edit the file by hand.

A host can only be approved in the dialog that appears when a run is started. So a dataset that stopped
because of a host waits until somebody opens it, presses Resume and ticks a box. This costs one click for
every new host. In the run of 2026-12-07 over 90 datasets, runs stopped twenty times on a redirect target
that nobody could have known beforehand.

### What this spec changes

1. **Approvals move into the database.** Each approval is one row that says which host, for which dataset or
   for all datasets, who approved it, when, and on which run.
2. **A job reaches only what is approved for its dataset.** A job working on a dataset can reach the hosts in
   the operator's base policy file, the hosts approved for all datasets, and the hosts approved for that
   dataset. A host approved only for another dataset is refused.
3. **A dataset's page gets a Hosts card.** It lists the hosts the dataset needs and whether each is approved.
   Each unapproved host has two buttons: approve for this dataset, approve for all datasets. A host that is
   approved for this dataset keeps the second button. Approving does not start a run.
4. **There is a new Hosts page.** It lists the hosts approved for all datasets, the hosts approved for
   single datasets and the hosts that wait for approval, each with how much was downloaded, how fast, and
   how often it failed. Clicking a host shows the datasets that use it. A person can type in any host or
   pattern and approve it for all datasets, and can move a host from "single datasets" to "all datasets"
   with one click.
5. **Hosts can be approved automatically.** With `network.auto_approve: true` in `mia.yaml`, the system
   approves a host for a dataset as soon as that dataset needs it, and the run retries. Nobody has to click.
6. **Existing approvals stay with their datasets.** At the upgrade, each approval on file is attached to the
   datasets it was made for. Nothing is approved for all datasets until a person does so.

### What automatic approval can cost, and what limits it

Some jobs are Claude agents that read files downloaded from the internet. A malicious file could trick an
agent into reporting a host that an attacker controls. With automatic approval on, that host is approved,
and the dataset's later jobs can talk to it. The user accepted this (2026-12-11) because the damage of one
such trick is bounded:

- The host is approved for that one dataset only. No other dataset's jobs can reach it.
- A job of that dataset can write only to its own workspace and to that dataset's own directories, and can
  read only the harness and its own inputs. So the most it can send out is that dataset's files and, for an
  agent job, the API key the agent runs on. One exception is the operator's to watch: an agent job that
  writes a reader also reads every directory listed in `agent.extra_mounts`. Those directories must hold
  nothing that should not leave the installation before automatic approval is turned on.
- At most five hosts that jobs reported are approved automatically per dataset. After that a person decides.
- A wildcard pattern, a GitHub host, an IP address and the installation's own host are never approved
  automatically.
- Every automatic approval appears on the dataset's page and on the Hosts page with the run that asked for
  it, and a person can take it back. A host that a person took back is not approved automatically again.

## 2. How it works today

- **Where approvals live.** buffer-api appends a line to `<policy_dir>/approved-hosts.jsonl` when a person
  ticks a host in the dialog of an action that starts a run. A line holds a host name or a pattern
  `*.<domain>`, who approved it, when, and on which dataset, request or buffer. One extra entry in the
  database (`dataset_hosts` in the `kv` table) lists the datasets that `raw.githubusercontent.com` is
  approved for.
- **The policy file.** The csub broker decides which hosts a job may reach by reading one file,
  `broker.toml`. That file is generated from the operator's hand-written base policy plus the approvals.
- **Refused hosts.** When a job tries to reach a host it was not given, the system records that host for the
  job's dataset (`PUT /datasets/<record>/hosts`, stored as `refused_hosts` in the `kv` table). Recording it
  approves nothing; it is how the system knows which hosts a dataset turned out to need.
- **Which hosts a job gets.** The hosts in its catalog record's URLs, the package hosts (pypi and the like),
  and the hosts recorded as refused for its dataset. Each of them must be in the policy file. Because the
  policy file is one list for everybody, a host approved for any dataset reaches every dataset that names
  it.
- **What happens after a refusal.** If the first step of a run (the match) is refused a host, and that host
  is in the policy by the time it looks again, the step runs again within the same run (`MATCH_AGAIN`).
  Any other stop over a host leaves the dataset at `blocked`. The repair agent then reports which hosts
  wait for approval, and resumes the dataset once they are approved.
- **The page.** A dialog before a start lists the hosts the run would need that are not approved. A notice
  on a dataset's page names the refused hosts that wait. There is no Hosts page. buffer-api already serves
  download statistics per host (`GET /hosts`, `/hosts/<host>`, `/hosts/<host>/minutes`), but nothing on the
  page shows them.

## 3. Goals, non-goals, anti-goals

**Goals**

- Every approval is a row in the database, for one dataset or for all, with who, when and on which run. The
  file is read once at the upgrade and never written again.
- A job is given a host only when the host is approved for all datasets or for the job's dataset.
- A dataset's page lists the hosts it needs and whether each is approved, and lets a person approve one for
  this dataset or for all datasets at any time, without starting anything.
- A Hosts page lists the hosts with their approvals and their download statistics. A host's page lists the
  datasets that need it.
- A person can approve any host for all datasets on the Hosts page, including one no dataset needs yet, and
  can widen a dataset's approval to all datasets wherever the host is shown.
- With automatic approval on, a dataset's hosts are approved when its run starts and when a job is refused
  one, and the run continues by itself.
- A person can take an approval back on the page, and that host is then not approved automatically again.
- A dataset that stopped over hosts continues once they are approved, whoever approved them and whichever
  step was refused.

**Non-goals**

- Download statistics per dataset and host. The statistics stay per host.
- Any change to csub or to the harness.
- An immediate retry for steps other than the first. Those wait for the repair agent (about ten minutes).

**Anti-goals: things that would make this a failure even if it works**

- A job reaches a host that is approved only for another dataset.
- An automatic approval that is for all datasets, or of a pattern, or of `raw.githubusercontent.com`.
- After the upgrade, a dataset that worked before is refused a host it used before.
- An approval that nobody can see on the page.

## 4. Facts that shape the design

- **The broker cannot tell datasets apart.** It reads one policy file and checks every job against the same
  list, so it cannot enforce "this host only for that dataset". The generated policy file therefore keeps
  holding every approved host, whichever dataset it is for. The per-dataset limit is enforced one step
  earlier, where the worker chooses a job's hosts: the worker asks buffer-api which hosts are approved for
  the job's dataset and gives the job only those. This is how `raw.githubusercontent.com` is already kept to
  one dataset today.
- **A job can name at most 64 hosts to csub,** and an installation has well over a hundred approvals. So a
  job gets the approved hosts its dataset needs, not the whole system list.
- **Nothing writes the operator's base policy file.** The generated policy stays in `policy_dir`, which no
  job can write to.
- **The database now decides what the policy holds.** So no job may be able to write to the directory the
  database is in.
- **A restart must lose nothing.** `mia up` generates the policy file before buffer-api starts, and every
  generated file must hold every host approved until then.
- **The page holds no token.** Approving and taking back go through an action route, like the page's other
  buttons.
- **What a job writes is untrusted,** and that includes the host name a job says it was refused. An agent
  job holds the API key it runs on.
- **What a job can touch is limited to its dataset.** A dataset run's job can write only to its own
  workspace and the dataset's download cache (`<work_root>/_cache/<record>`). A buffer's stage job can write
  only to its workspace, the dataset's raw cache and its own output directory. An autodev agent job can
  write only to its workspace; it reads, beside its inputs, the directories the operator lists in
  `agent.extra_mounts`, which are not tied to a dataset. Automatic approval rests on the writable
  directories, and a test keeps them so (§8). What `agent.extra_mounts` holds is the operator's decision,
  and the setting's comment in `mia.yaml.example` says so.
- **Two processes may generate the policy at the same moment** (`mia up` and buffer-api), and nothing
  coordinates them (user ruling, 2026-11-22). Each of them keeps
  the rule the generator has today: after writing the file it reads the approvals again, and writes again if
  they changed in the meantime. So a `mia up` that read the rows just before buffer-api added or withdrew
  one cannot leave its older list in the file.

## 5. The choices that were made

### Where the per-dataset limit is enforced

- **Chosen: one table of approvals, each for a dataset or for all; the worker asks buffer-api which hosts its
  dataset may reach.** The generated policy file holds all approved hosts and remains the last check.
- **Rejected: one policy file per dataset.** The broker would then enforce the limit itself, but csub runs
  one broker per service on one file. This needs a change to csub.
- **Rejected: keep every approval system-wide and only show a dataset label on the page.** This does not do
  what was asked: a job could still reach a host approved for another dataset.

### What an automatic approval is based on

- **Chosen (user, 2026-12-11): the hosts the catalog record names, and the hosts a job reports it was
  refused.** It needs nothing new. Its cost and limits are in §1.
- **Not chosen: approve only a redirect that buffer-api confirmed itself.** buffer-api would ask the
  redirecting URL again and approve the target only if an approved host really sends there. An agent could
  then not make a host up. It would need a harness change (the harness does not report the redirecting
  URL), requests from buffer-api to data hosts, and it would not cover hosts found in a file listing. It
  remains the way to tighten this later.

### How a run continues after an approval

- **Chosen: the first step retries within its run, as it already does. Any other step stops the run, and the
  repair agent resumes it.** The first step is where a new host usually appears. For the other steps the
  run records which hosts it stopped on, and the repair agent resumes the dataset on its next pass once
  those hosts are approved. The wait is about ten minutes, which the user accepted.
- **Not chosen: every step retries within its run.** No wait at all, but a retry loop in the workflow for
  each step, each with its own replay fixtures.
- **Rejected: buffer-api resumes the dataset itself when a host is approved.** Two parts of the system would
  then resume datasets, and the repair agent would still be needed behind it.

## 6. Design

### 6.1 The approvals table

The database gets one table, `host_approvals`, with one row per host and dataset:

| Column | Meaning |
|---|---|
| `host` | an exact host name, or a pattern `*.<domain>` |
| `record` | the dataset's record id; empty for a system approval |
| `state` | `approved` or `withdrawn` |
| `at`, `by` | when the row last changed, and who changed it: `page`, `auto`, or a person's name once the page knows names |
| `kind`, `number` | the dataset, request or buffer on which it was approved |
| `round` | the run that was refused the host, where there is one |

Only buffer-api writes the table.

A host is **approved for a dataset** when any one of these is true:

- The operator's base policy allows it, or it is one of `network.package_hosts`. The operator wrote both, so
  they need no approval and have no row.
- A system row with the state `approved` names it, or names a pattern that covers it.
- A row of that dataset with the state `approved` names it, or names a pattern that covers it.

`raw.githubusercontent.com` is the exception: only a row of that dataset approves it, never a system row or
the base policy.

**An approved name also opens the names under it.** csub's sandbox lets a job that is given a domain reach
every host under that domain (`csub_hosts` in `mia_core/hosts.py`). A dataset with `example.org` approved
therefore also reaches `data.example.org`, even if that name is approved only for another dataset. This is
how csub works today and this spec does not change it. The per-dataset limit is exact for names that do not
lie under one another.

What may be approved at all does not change (`HostCheck.never_approved`): no GitHub host other than
`raw.githubusercontent.com`, no IP address, and not the installation's own host.

### 6.2 Which hosts a job gets

A dataset **needs** the hosts in its catalog record's URLs and the hosts its jobs were refused, leaving out
the hosts that can never be approved (`HostCheck.for_records`, which the start dialog already uses).

`GET /datasets/<record>/hosts` keeps its two existing keys (`hosts`: the refused hosts; `approved`: the
dataset's own approvals) and gains two:

- `usable`: the hosts that are approved for this dataset, out of the refused hosts and the hosts the caller
  asks about with `?ask=a.org,b.org`.
- `needs`: one entry per needed host, for the Hosts card (§6.5).

Two details of `usable`:

- **The worker sends the hosts its own job is about to use.** buffer-api has its own copy of the catalog,
  which can be older or newer than the copy the run was started with. So the worker does not rely on
  buffer-api's idea of the record; it asks about the hosts in the record or binding the job actually uses.
- **A host covered by an approved pattern is answered as the pattern.** If `*.dl.files.example` is approved
  for the dataset and the worker asks about `abc123.dl.files.example`, the answer is the pattern. The job
  can then also reach `def456.dl.files.example`, which the next download may be sent to.

Every place in the workers that chooses a job's hosts changes from "is this host in the policy file?" to "is
this host in `usable`?":

| Place | Today | After |
|---|---|---|
| a dataset run's job (`submit`) | the record's URL hosts must be in the policy, else the run stops with `HostsNotAllowed`; plus the refused hosts that are in the policy | the record's URL hosts must be in `usable`, else `HostsNotAllowed`; plus the rest of `usable` |
| the job of the reader that autodev writes (`_reach_line`) | the same two lists | `usable`; the run stops with `NoReachableFiles` when it is empty |
| a buffer's stage job (`read_binding`) | the binding's URL hosts must be in the policy, else the dataset is dropped from the buffer; plus the refused hosts in the policy | the same, with `usable` |
| the first step's retry (`_next_job_reaches`) | retries when the refused hosts are in the policy and one of them is new to the dataset | retries when the refused hosts are in `usable` and one of them is new to the dataset |

A job that installs packages also gets the package hosts, as today. The existing check of a job's hosts
against the broker (`csub probe`) stays as the last check.

**When buffer-api cannot be reached,** the worker's step fails and is retried, both in a dataset's run and
in a buffer's. The worker must not fall back to the policy file: the policy file holds every dataset's
hosts, so using it would give the job hosts approved for other datasets. And "could not ask" must never be
treated as "not approved", which would drop the dataset from a buffer.

**A run that stops over a host records that host as refused first.** This applies to `HostsNotAllowed` and
`NoReachableFiles`, which today stop the run without recording anything. The host then shows on the
dataset's Hosts card and can be approved there.

A job that works on no dataset (a judge, the repair agent's diagnosis, an autodev job on an issue that names
no hosts) keeps the hosts its configuration names. autodev gives a reader's job the hosts that the issue
names; that line of the issue is written from `usable`, so it names no host the dataset may not reach.

A dataset's `hosts` (refused and not approved) and `hosts_approved` (refused and approved), which requests
and the repair agent read, now mean approved *for this dataset*.

### 6.3 The policy file and the upgrade

**Generating the policy.** The policy file is generated from the base policy, every host in the table with
the state `approved` (for a dataset or for all), and the package hosts. A pattern adds itself and its
domain, as today.

- **buffer-api** generates the file when it starts and after every change to the table. A change is written
  to the table and the file together. If the file cannot be written, no row is kept and the request is
  answered with 503.
- **`mia up`** reads the table directly from the database file, read-only, because it runs before
  buffer-api. If the database does not exist yet, or the upgrade below has not run, it reads the old
  `approved-hosts.jsonl` as it does today. It never writes to the database. It also refuses to start an
  installation whose database directory is inside a directory that jobs can write to.

**The upgrade: moving the existing approvals into the table.** buffer-api does this once, the first time it
starts on the new code, and marks in the database that it ran.

Each host in `approved-hosts.jsonl` becomes rows for datasets. It never becomes a system row. A dataset gets
a row for the host when it needs the host (its record names it, or one of its jobs was refused it) and one
of these is true:

- The approval was made on that dataset, or on a request or buffer that contains that dataset.
- The dataset has already been run. This is the author's addition (§10.1). Today all approved hosts are in
  one shared list, so a dataset that was already prepared may rely on a host that was approved through a
  different dataset. Without this rule such a dataset would be refused the host the next time it is staged.

Each row keeps the date, the person and the dataset, request or buffer from the original line.

`raw.githubusercontent.com` is left out of that rule. It gets a row only for the datasets listed in the
`dataset_hosts` entry, which are the datasets a person approved it for. A dataset that names it and was run
without that approval gets no row.

The old file and the old entry are left where they are and are not read again. If the installation is ever
put back on an earlier release, that release still finds them.

After the upgrade, the only hosts open to every dataset are those in the operator's base policy and the
package hosts. A dataset that is started for the first time afterwards needs its hosts approved, by a person
or automatically.

The list of refused hosts per dataset stays where it is (the `refused_hosts` entry of the `kv` table).

### 6.4 Approving a host and taking an approval back

One new route, `POST /hosts/actions`. It is an action route like the page's other buttons: no token, JSON
only, same origin only.

```
{"action": "approve",  "hosts": ["olrc2.storage.example"], "records": ["rec-a", "rec-b"]}
{"action": "approve",  "hosts": ["zenodo.org"], "all": true}
{"action": "withdraw", "hosts": ["olrc2.storage.example"], "records": ["rec-a"]}
{"action": "withdraw", "hosts": ["zenodo.org"], "all": true}
```

**Approve** writes the missing rows and regenerates the policy.

- With `all`, any host name or pattern `*.<domain>` is accepted, whether or not a dataset needs it. This is
  how a person approves a host ahead of time, and how a host approved for a few datasets is widened to all
  of them. The datasets' own rows stay, so taking the system approval back later leaves them as they were.
- It is refused (422) for a host that can never be approved (a GitHub host, an IP address, the
  installation's own host), for `raw.githubusercontent.com` with `all`, for a name that is not a valid host
  or pattern, and with `records` for a host that a named dataset does not need.
- Each affected dataset that has been run before gets a timeline entry: `**Hosts approved:** … for this
  dataset by …` or `… for all datasets by …`. A dataset that was never run gets the row and no entry.
- Approving a host that is already approved changes nothing and is answered with 200.

**Withdraw** takes an approval back. The row stays in the table with the state `withdrawn`, who did it and
when. The policy is regenerated.

- Taking back a dataset's approval adds a timeline entry `**Hosts withdrawn:** …` to that dataset. Taking
  back a system approval adds no timeline entries (one host can be needed by dozens of datasets, and each
  entry is copied to GitHub); the Hosts page shows it.
- A host that is allowed by the base policy or is a package host has no row and cannot be taken back here.
- A withdrawal applies to jobs whose hosts are chosen after it. A job that is already running keeps the
  hosts it was given. So does a job whose hosts were chosen earlier: a buffer's stage job takes them when
  the round reads the dataset's binding, and a reader's job takes them from its issue, which the dataset's
  run wrote. Such a job still gets a withdrawn host if another dataset's approval keeps the host in the
  policy; if no other approval does, the broker refuses it (§11).
- A person can approve a withdrawn host again with the same buttons.

Neither action starts, cancels or signals a run. A dataset that stopped over the host is resumed by the
repair agent (§6.8).

**The dialog before a start** keeps its checkboxes (`approve_hosts`) and gains one choice for the whole
list, sent as `approve_for` (`datasets` or `all`):

```
Approve for   (•) the datasets that need them   ( ) all datasets
```

The default is the datasets that need them: each dataset of the run that needs the host gets a row.
`raw.githubusercontent.com` is always approved for the datasets, whatever the choice.

### 6.5 The Hosts card on a dataset's page

```
Hosts
  host                          needed because        status
  borealisdata.example          record URL            approved for all datasets  2026-12-07 by page (prep 29457523)
  pkg.example.org               record URL            allowed by the base policy
  olrc2.storage.example         a job was refused it  approved for this dataset  2026-12-11 automatically   [For all datasets] [Withdraw]
  *.dl.files.example            a job was refused it  not approved         [For this dataset] [For all datasets]
  raw.githubusercontent.com     record URL            not approved         [For this dataset]
```

- The card is filled from `needs`. Each entry has the `host`, `why` it is needed (`record`, `refused` or
  both), its `state` (`base`, `system`, `dataset` or `waiting`) and the `approval` row if there is one.
- An approval links to the dataset, request or buffer it was made on, and to the run that asked for it where
  there is one.
- The buttons call `/hosts/actions` with this dataset, or with `all`. A host approved for this dataset
  alone keeps the button `For all datasets`.
- The card is shown at every stage, also for a shelved dataset.
- Every message that today tells a person to press Resume in order to approve a host points at the card
  instead: the notice "A host is not approved", the texts of `HostsNotAllowed` and `NoReachableFiles`
  (`mia_data/jobspec.py`), the request's refusal (`mia_buffers/activities.py`), and the repair agent's text
  (`operations.js`).
- If the generated policy file cannot be read, `needs` is null and the card says so; the rest of the page
  still loads.

### 6.6 The Hosts page

A new tab **Hosts** (`#hosts`), filled from `GET /hosts?days=7`. The route is extended to list every host
that has a row in the table, is named exactly in the base policy, waits for approval on a dataset that has
been run, or had downloads in the time window.

```
Hosts                                      Hosts a dataset needs are approved automatically for that dataset.

Approve a host for all datasets   [ host or *.domain          ] [Approve]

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

Withdrawn
  host                      was for        withdrawn
  files.example.net         all datasets   2026-12-12 by page                                    [Approve again]
```

- **The field at the top** approves whatever host or pattern is typed into it for all datasets (§6.4). The
  host then shows under "Approved for all datasets", with 0 datasets until one needs it.
- **`For all datasets`** on a row of "Approved for single datasets" widens that host to all datasets and
  moves it to the table above. The **datasets** column shows where that is worth doing.
- **datasets** is how many datasets need the host.
- **fetched**, **speed**, **failed** and **last used** come from the statistics the route already returns
  for the time window. Speed is bytes per second over the minutes in which something was downloaded. Failed
  is the share of responses that were neither 2xx nor 3xx, with the number of requests that were given up
  beside it. The page computes both from the stored counts, as the job page already does (`failedAnswer` in
  `job.js`).
- A pattern's row adds up the hosts under its domain.
- The first line says whether automatic approval is on (read from `GET /meta`). It cannot be changed on the
  page.

**A host's page** (`#hosts/<host>`), filled from `GET /hosts/<host>?days=7`, shows:

- the host's approval, with the same buttons;
- its statistics for the time window, in total and by how many downloads ran at once (the route already
  returns this);
- **Datasets**: every dataset that needs the host or has a row for it, with why it needs it, whether the
  host is approved for that dataset, and the dataset's status. Each links to the dataset's page.

### 6.7 Automatic approval

The setting is `network.auto_approve` in `mia.yaml`. It is off by default and read by buffer-api.

When it is on, buffer-api approves hosts for a dataset by itself, recorded as approved by `auto`, at two
moments:

- **When a run starts.** Any action that starts a dataset's jobs first approves the hosts the dataset needs
  and does not have yet. This covers the dataset's `go` and `resume`, the `reject` of its saved crops, and a
  buffer's `approve` of its plan (for the buffer's datasets), whoever sent the action: the page, a request
  or the repair agent.
- **When a job is refused a host.** The worker reports the host as it does today (the route gains an
  optional `round`), and buffer-api approves it for that dataset in the same call.

Automatic approval is always for the one dataset and always of an exact host name. It leaves these to a
person:

- a pattern `*.<domain>`, and the refused hosts that the pattern would cover;
- `raw.githubusercontent.com`;
- a host that a person has taken back, for this dataset or for all datasets;
- any further refused host once five refused hosts have been approved automatically for the dataset. Hosts
  that the catalog record names do not count towards the five, because the catalog is reviewed input.

Whatever is left to a person waits as it does today, and the dialog before a start lists only those hosts.

Each automatic approval writes a timeline entry `**Hosts approved:** … for this dataset, automatically`
naming the run, and shows on the card and the Hosts page as approved by `auto`.

**The retry.** When the first step of a run is refused a host, the host is approved in the same call that
reports it, so the step finds it approved and runs again within the run. It does this at most twice
(`MATCH_AGAIN`), which is enough for a redirect that leads to another redirect. A refusal in any other step
stops the run at `blocked`. The host is approved by then, and the repair agent resumes the dataset on its
next pass (§6.8).

### 6.8 Restarting a dataset that stopped over hosts

**A run records which hosts it stopped on.** Today the repair agent finds this out by searching the text of
the stop message for host names, which misses several cases. Instead, every run that ends writes a field
`host_stop` into the dataset's data: the list of hosts the stop is about, or an empty list. The hosts come
from typed results: a first step or debugger that ended `blocked` listing hosts, a test read or crop job
whose report names a refused host, and the errors `HostsNotAllowed` and `NoReachableFiles`. Where a result
today has the host only inside a text, it gains a field for it.

**The repair agent reads that field.** For a dataset at `blocked` whose `host_stop` lists hosts:

- If one of them is not approved for the dataset, the existing rule `host not approved` applies: the dataset
  shows as needing a person, and the text names the hosts and points at the Hosts card.
- If all of them are approved, the existing rule `host approved since` applies and the dataset is resumed.
  This rule skips the repair agent's two usual waits (thirty minutes after a stop, two hours after a person
  acted), because the approval is itself the reason to continue. It fires once per run and set of hosts; if
  the same run stops on the same hosts again, the normal diagnosis takes over.
- A case that the repair agent gave up on because hosts were not approved is closed, and the dataset
  resumed, once those hosts are approved, as today.

The search of the stop's text stays only for datasets that stopped before this change and have no
`host_stop` field. It is removed when no such dataset is left.

So a dataset is resumed on the repair agent's next pass after the approval, whether a person or the system
approved. A pass runs every ten minutes by default; it can take longer when the agent has more open cases
than it works on at once. Where the repair agent is set not to act, a person presses Resume.

Approving a host on the page is not an action on the dataset, so it does not count as "a person acted on
this dataset" for the repair agent's two-hour wait.

A request does not restart a stopped dataset while one of its refused hosts waits for approval. That check
does not change; it now means "not approved for this dataset".

### 6.9 Deploying it

The whole installation is restarted once, with buffer-api first, because the new workers ask buffer-api for
`usable`, which the old buffer-api does not answer.

After the restart the generated policy holds every host that a dataset which has been run, or is being run,
needed and had before. A host on file that no such dataset needs drops out of the policy.

A run that is in progress across the restart continues on the new code. The run's last write gains the
`host_stop` field, so the builder guards that change (`workflow.patched`) to keep such a run replayable.

## 7. Where the changes go

| Part | Files |
|---|---|
| the table, the upgrade, reading and writing rows | `mia_buffers/ledger.py` |
| generating the policy from given hosts; the file's functions are removed except the one read for the upgrade | `mia_core/hosts.py` |
| `mia up` reads the table; the check on where the database is | `mia_ops/services.py` |
| approved for a dataset, `usable`, `needs`, `/hosts/actions`, `approve_for`, automatic approval, the extended `GET /hosts` and `/hosts/<host>` | `mia_buffers/api.py`, `mia_buffers/hosts.py` |
| the setting `network.auto_approve` | `mia_data/config.py`, `mia.yaml.example` |
| a job's hosts from `usable`; the run in a refusal report; the hosts of the two errors; the messages | `mia_core/registry.py`, `mia_data/binding.py`, `mia_data/activities.py`, `mia_data/jobspec.py`, `mia_buffers/activities.py` |
| `host_stop` in the run's last write; hosts as fields of results | `mia_data/workflows.py`, `mia_data/models.py` |
| the two repair rules read `host_stop` | `mia_buffers/repair.py`, `mia_buffers/sweep.py` |
| the card, the dialog's choice, the Hosts page, a host's page | `mia_buffers/ui/subjects.js`, `actions.js`, `operations.js`, a new `hosts.js`, `app.js`, `index.html`, `app.css` |
| the rule "Only a person's click approves a host" and the guides | `AGENTS.md`, `README.md`, `docs/development.md`, `docs/deployment.md`, `ui/guide.html` |

The only change to a workflow is what the end of a run writes.

## 8. Tests

- **The upgrade.** Of two datasets that were run and name `raw.githubusercontent.com`, only the one in
  `dataset_hosts` gets its row. An approval made on a dataset becomes that dataset's row. One made on a
  request becomes a
  row for each dataset of the request that needs the host. A dataset that has been run and needs the host
  gets a row too. No system row is written. A `dataset_hosts` entry becomes a row. Starting a second time
  changes nothing. Every job that got a host before gets it after. The old file and entry are still there.
- **`mia up`.** With a table that has rows, with no database, and with a database where the upgrade has not
  run. A database directory that jobs can write to is refused. A
  `mia up` that read the rows before buffer-api approved a host, and one that read them before a
  withdrawal, both leave the file as the rows are now.
- **Approved for a dataset.** Through the base policy, a package host, a system row, a system pattern, the
  dataset's own row, the dataset's own pattern. Not through another dataset's row.
  `raw.githubusercontent.com` only through the dataset's own row.
- **The per-dataset limit.** A job of one dataset is not given a host approved only for another, in a
  dataset's run, in the reader's issue line and in a buffer's stage job. It is given the host once it is
  approved for all datasets.
- **Patterns.** A host covered by an approved pattern reaches the job as the pattern.
- **Asking buffer-api.** A worker that asks about a host only its own record names gets it when it is
  approved. When buffer-api cannot be reached, a buffer's `read_binding` fails and is retried, and the
  dataset is not dropped.
- **What a job can write.** For each kind of job, the writable directories are the job's workspace and
  directories of its own dataset, nothing else.
- **`/hosts/actions`.** Each refusal of §6.4. A host no dataset needs is approved for all datasets and
  reaches the first dataset that names it. A host approved for two datasets is approved for all and reaches
  a third; taking the system approval back leaves the two. Approving what is already approved. A policy file that cannot
  be written leaves no row. Taking an approval back removes the host from the policy unless another row
  still approves it, keeps who and when, and a person can approve it again.
- **The start dialog's choice.** Both values of `approve_for`; `raw.githubusercontent.com` under `all`.
- **Automatic approval,** named after the run of 2026-12-07. A first step that is refused a redirect target
  gets it approved for its dataset and runs again within its run. The same host stays refused to another
  dataset. A pattern, `raw.githubusercontent.com`, a host a person took back and the sixth refused host
  wait for a person. A record's hosts are approved at a start from the page, from a request and from the
  repair agent. With the setting off, nothing is approved.
- **The repair agent,** each test named after the stop it covers. A debugger that was refused a host which
  is approved in the same call is resumed. So is a first step refused a third time, a `HostsNotAllowed` and
  a `NoReachableFiles` after a person approves on the card, and a run a person started a minute ago. A
  second stop of the same run on the same hosts is not resumed by this rule. A stop whose text names an
  approved host but whose `host_stop` is empty is not resumed. A dataset without `host_stop` is read by its
  text.
- **The page.** The card's rows and buttons, the dialog's choice, the Hosts page's tables, a host's page.
  `tests/test_buffers_ui.py` accepts `/hosts/actions` as an action route and every other route the page
  uses as a read route.

## 9. Left to the builder

The table's keys and SQL. How rows and the policy file are written together. How `mia up` opens the
database. What the refusal report returns so that the first step's retry needs one call. Where each result
keeps its hosts as a field, and how the run's last write is guarded for runs in progress. How `GET /hosts`
counts a host's datasets without reading the whole catalog on every call. The markup and styles. The order
of the commits.

A sensible order, in which each step can be deployed by itself: the table, the upgrade and generating the
policy from rows; approved-for-a-dataset and `usable`; `/hosts/actions` and the card; the Hosts page;
automatic approval.

## 10. The author's choices, to overrule if unwanted

1. **At the upgrade, a dataset that has already been run keeps every approved host it needs,** even if the
   approval was made through a different dataset or request. Otherwise prepared datasets would be refused
   at their next staging (§6.3).
2. **A person's approval is for the dataset by default,** in the start dialog and on the card. "All
   datasets" is a second choice (§6.4). Today every approval is for all.
3. **Automatic approval is switched in `mia.yaml`, not on the page.** The page has no login, so anybody who
   can open it could otherwise turn it on (§6.7).
4. **At most five refused hosts are approved automatically per dataset** (§6.7).
5. **Taking an approval back is built, although it was not asked for.** It is the remedy for a bad automatic
   approval, and a host that a person took back stays off until a person approves it again (§6.4).
6. **The Hosts page also lists hosts approved for single datasets and hosts that wait,** beside the table of
   system hosts that was asked for. Otherwise an automatic approval would show only on its dataset's page,
   and waiting hosts could only be approved one dataset page at a time (§6.6).
7. **A job gets the approved hosts its dataset needs, not every system host,** because one job can name at
   most 64 hosts (§4).
8. **Package hosts and hosts in the base policy need no approval and have no row** (§6.1). Today a package
   host that the base policy lacks is asked for in the dialog.
9. **A host can be approved for a dataset that was never run.** It gets the row and no timeline entry
   (§6.4).
10. **Taking back a system approval writes no timeline entries** (§6.4).
11. **The repair agent resumes a dataset as soon as its hosts are approved,** without its usual waits
    (§6.8).
12. **The old approvals file and the list of refused hosts stay where they are** (§6.3).

## 11. Known limits

- **A refusal outside the first step costs a wait** of about ten minutes until the repair agent's next pass
  (accepted by the user), and needs a person where the repair agent is set not to act.
- **A host from a freshly changed catalog record can be approved one stop late.** At a start, automatic
  approval uses buffer-api's copy of the catalog. If the run was started with a newer copy that names a new
  host, the run stops once, the host is approved at that stop, and the repair agent resumes the run.
- **An approved name opens the names under it** (§6.1). This also holds for a name approved automatically:
  a job that reports `example.org` gets everything under it for its dataset.
- **A withdrawal can miss a job whose hosts were already chosen** (§6.4): a stage job of a buffer round
  under way, and a reader's job whose issue was written before, as long as another dataset still has the
  host approved.
- **A host first met while a buffer stages a dataset is not handled.** The stage job's refusal is not
  recorded for the dataset, so nothing approves the host, and that dataset's part of the buffer fails as it
  does today. Automatic approval and the automatic restart cover a dataset's preparation runs.
- **Automatic approval does not approve patterns.** A host that names a different server for each download
  still needs a person to approve its pattern once.
