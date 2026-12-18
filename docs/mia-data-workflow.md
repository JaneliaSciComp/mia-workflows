# The mia-data workflow

How a dataset in the MIA catalog becomes a set of verified, saved image crops, and which component does
each step. The setup checklist is the mia-data section of [`docs/autodev-runbook.md`](autodev-runbook.md); the
registry, the action routes and the page are described in the page's Developer guide
([`mia_buffers/ui/architecture.html`](../mia_buffers/ui/architecture.html)).

```mermaid
flowchart TD
    catalog[("mia-agentic-search<br/>catalog records")]

    subgraph page["the page (buffer-api)"]
        go{{"Start / Resume / Restart"}}
        approve{{"Approve"}}
        reject{{"Reject… with feedback"}}
        timeline[("the dataset's timeline<br/>stages, crops, verdicts")]
    end

    catalog -->|synced into the registry| go
    go -->|action route, stage table| wf["MiaDataDataset<br/>(one Temporal workflow per dataset)"]

    subgraph cluster["LSF via csub, each job in its own sandbox"]
        match["match: Claude agent<br/>picks a snippet, writes the binding"]
        tcrop["crops: harness crop --n 16<br/>+ harness verify"]
    end

    wf -->|matching| match
    match -->|matched| tcrop
    match -->|no snippet fits| dev
    tcrop -->|at least half verified| review["review"]
    tcrop --> gallery[("the jobs' workspaces<br/>the round's PNGs")]
    review --> timeline
    review --> approve
    review --> reject
    approve -->|matched binding| publish["save the reviewed crops<br/>to paths.storage_root"]
    approve -->|snippet PR head: /approve| merge
    reject -->|matched binding: supersede the snippet| dev
    reject -->|snippet PR head: /revise with the feedback| pr
    publish -->|done| done["timeline entry:<br/>totals, folder links"]

    subgraph snippets["GitHub: mia-snippets"]
        dev["mia-snippets issue<br/>snippets:go"]
        pr["PR adding snippets/&lt;name&gt;/<br/>(autodev's Claude agent)"]
        merge{{"autodev merges"}}
    end

    dev --> pr
    pr -->|each new head: the round's 16 crops, private cache| tcrop
    merge -->|tree matches the approved head| publish
    timeline -.->|MiaMirror: a copy| issue["GitHub issue<br/>mia-workflow-data"]
```

## Overview

Every record of the synced [mia-agentic-search](https://github.com/AI-HHMI/mia-agentic-search) catalog is a row on
the page's Datasets tab. A person starts work on one with *Start* on its page, or a preparation request starts
several. From there a durable [Temporal](https://temporal.io) workflow owns the dataset: it runs cluster jobs,
writes each result to the dataset's timeline, and waits, for hours or days, for a person to approve before
anything is saved. The result is a folder of 256×256 PNG crops per dataset, with matching label overlays,
verified by a job that runs no snippet code, and a registry row that says the dataset is `prepared`.

The pieces, and where they live:

| component | repo | role |
|---|---|---|
| `mia_data/` package, `mia-data` CLI (`pixi run mia exec mia-data ...`) | [mia-workflows](https://github.com/JaneliaSciComp/mia-workflows) (this repo) | the workflow, its activities, the poll of snippet PRs, the mirror and devops commands |
| buffer-api and its page | this repo (`mia_buffers/`) | the registry (each dataset's stage, timeline and actions), the action routes behind the page's buttons, and the page itself |
| `autodev/` package | this repo | GitHub client and App auth, the csub job runner, the await-queue pattern; also the agent that writes new snippets |
| snippets and harness | [mia-snippets](https://github.com/JaneliaSciComp/mia-snippets) | one small immutable reader per source format, and the `harness` CLI (`smoke`, `crop`, `verify`, `preview`) |
| catalog | [mia-agentic-search](https://github.com/AI-HHMI/mia-agentic-search) | dataset records on `main`; read-only here |
| job submission | [csub](https://github.com/krokicki/csub) | submits each job to LSF through a broker that enforces the service account's policy: allowed hosts, roots, agents |
| sandboxing | [agentic-sandbox](https://github.com/JaneliaSciComp/agentic-sandbox) | wraps the worker and every job: read-only code, read-write only its own directories, a network allowlist |
| orchestration | [Temporal](https://temporal.io) | one dev server shared with autodev; namespace `mia-data`, task queues `mia-data`, `mia-data-await` and `mia-data-mirror` |
| folder links | [Fileglancer](https://github.com/JaneliaSciComp/fileglancer) | timeline entries link the round's workspace and the dataset's crops folder when `paths.*.url` is set |

## The steps

### 1. Start

*Start* on a dataset's page (`#datasets/<record>`) is a `go` sent to buffer-api's action route. The service checks
it against the dataset's stage (`STAGE_ACTIONS` in `mia_data/config.py`), creates the dataset's subject on its
first `go`, records the action and starts the dataset's `MiaDataDataset` workflow with the action as its signal. A
preparation request (*Prepare these datasets*, as *Resume* or *Restart*) sends each of its datasets an action with
the worker token and is charged for their jobs: a `go` to one that never ran, a `resume` to one that stopped or
whose set waits at review (*Restart* sends every one a `go`). It sends nothing to a dataset that is prepared,
shelved or working, nor to a stopped one whose jobs were refused a host that is not approved for it. Preparation judges
nothing about who may use a dataset: licence and size are a buffer spec's filters, so a GPL dataset or one of
60-pixel images is prepared like any other. A round in progress accepts only *Cancel the round* and, for a run that
cannot answer one, *Force stop*; `debugging`, between a stopped round and its re-run, also takes *Restart now*.
Components: the page, buffer-api, Temporal.

The round pins the record at the catalog's commit: the commit in the catalog's downloads state when the record
has an entry there, else the head of `main`.

A record must have what a round needs before it can be started (`record_gaps` in `mia_data/binding.py`): a data URL
with a host, in `data.download_url`, `technical.sample.urls` or an array's `path_pattern`. A binding may only use
URLs on hosts those name, and a job reaches no other host, so a record with none (file names and a landing page
only) can never be bound. It must also have what a plan needs to place a crop in it (`start_gaps` in
`mia_buffers/explore.py`): a record the planner can read, with the shape of its largest raw array; without those a
round would prepare what no buffer can take. buffer-api reads the record from the newest synced catalog on every
request: a dataset whose record has such a gap gets no *Start* (its page and the Datasets list say what is
missing), a `go` for it is refused, and a preparation request that names it settles it at once with the reason.
Nothing is stored, so a record fixed in the catalog can be started after the next catalog sync
(`keeper.catalog_sync_hours`). The worker checks the pinned record again at admission (`record_gaps`), where a gap
ends the round `blocked` before any job runs.

### 2. Match

The workflow sets the stage `matching` and submits the **match job**: a Claude agent, run through csub in a
sandbox with the record, its downloads entry when the catalog has one, a read-only snapshot of mia-snippets at
a pinned commit and the harness CLI. It picks a
snippet for each raw and label array and writes a **binding**, a small YAML saying which files to read with which
snippet and parameters, with reasons. It may run `harness smoke` to try bindings, `harness list` to see a
directory URL's files and `harness describe` to see what a file says about itself (channel and object names,
headers, a palette) or to measure a draft binding's arrays (ids and connected components per label plane), but may
not change snippet code. What the record leaves open it asks the snippet first: a snippet given a param that does
not fit its file says what the file offers in the error of `harness smoke`, and `harness describe` is where the
agent looks when the snippet does not. The job runs Claude Code restricted to five built-in
tools, with no settings files and no MCP servers; the sandbox mounts are the other half of that restriction. Its
outcome is `matched`, `needs_snippet`, `blocked` or `failed`. The agent chooses between the last two by what a
person would have to do: `blocked` when something has to be decided or changed before any run can bind the dataset,
`failed` when running the match again may pass.

A record with time (`2D+t`, `3D+t`) is bound whole: each array to a reader that presents every frame as one array
with a `t` axis, whatever the files are (one file that holds every frame, a file per frame, an archive member per
frame), never to one time point or to a stack whose planes are the frames. Where no snippet reads the format that
way the outcome is `needs_snippet`, and the new reader supersedes one that reads a single time point. A dataset that
was prepared as one time point stays prepared and serves that time point; *Restart* binds it as a series.

The worker never trusts the agent's claim. It checks the binding (right record and commit, URLs from the
record, https only, snippets exist), and the crop job of step 4, a plain `harness crop` with no agent, opens
every array itself and makes `harness smoke`'s checks before it samples: a binding that cannot be read, or a
label that is not on its raw's grid, ends the round `failed` with the crop job's errors. Of a raw with labels
the job places every other crop on an annotation and leaves the rest where its sampler drew them; each crop's
`crop.json` says which (`placement`), and the crops table shows it in its `placed` column. Components:
`autodev.jobs` (the csub runner), csub broker and LSF, agentic-sandbox, the harness from mia-snippets. The match
agent mounts no writable cache and takes no lock.

### 3. Develop (only when no snippet fits)

When the agent answers `needs_snippet`, the worker opens an issue in mia-snippets labelled `snippets:go`, with the draft
binding and what failed. A second autodev deployment, `snippets`, turns that issue into a PR adding `snippets/<name>/`
and an example binding. A new snippet is named `<what-it-reads>-i<K>`, K being its issue's number, so no two pull
requests can add the same name; an open PR's head whose snippet is named otherwise fails, and the developer renames it.
Where the snippets repo is a fork, `github.snippet_org` puts the installation's org into the name,
`<what-it-reads>-<org>-<K>`: the fork counts its own issues, and a snippet taken from it into the repo it was forked
from meets no name of that repo's. The dataset sits in `developing` and wakes up whenever the PR changes: `MiaDataPoll`,
a Temporal schedule, looks at the snippets repo's pull requests and signals the dataset whose PR moved. Every new PR
head gets the round's crops (step 4), made by an untrusted job with a private cache, and a required `mia-data/crops`
commit status on that exact commit. The example may read some arrays with snippets that are already merged; one of those
that another snippet superseded while the PR was open is still accepted (at a head and at the merge), a withdrawn one
never. A head whose crops pass goes to `review` like a matched binding's; one whose crops fail gets the report as a
`/revise` on the PR, and autodev fixes it. When autodev stops instead (a failed round, its revision limit, a merge that
fails), the snippets issue is labelled `snippets:needs-human` and the round ends `blocked`, naming the PR and quoting
why (`autodev_said`): what the agent wrote when its round made no commits, else autodev's last comment (a merge refused
for conflicts says so there). The round does not rely on being told: while it waits for autodev (`developing`, `testing`
after a failed head, `merging`; not `review`, where a person is awaited) it looks at the snippets issue itself every 15
minutes. A PR is acted on as it is then; an issue that stopped before any PR was opened ends the round `blocked`; and so
does `limits.autodev_quiet_hours` (default 2) with no change and no agent round running (`snippets:working` starts the
limit over). Either end quotes why autodev stopped, as above. Nobody merges the PR by hand: *Approve* on the dataset's
page makes the worker post `/approve <head>` on the PR (stage `merging`), autodev merges, and if the merged snippet tree
is the approved head's, the approved crops are saved; otherwise the merge commit gets its own crops, reviewed again. If
the round stops (`failed` or `blocked`) while the PR is still open (a lost job, a failed status write), *Resume* goes on
with the same round and acts on the PR as it is then (see "Resume and Restart"), and *Restart* picks the PR up under a
new round: the current head is tested again, and no second snippets issue is opened. The new round has its own pins: the
PR's example binding is adopted whatever catalog commit it names (the round that asked for the reader wrote it), and the
stored binding names the commits of the round that adopted it. A PR closed or merged by then means a new match, and a
reader that match asks for gets a new snippets issue: closing a snippet PR is how a person has the reader written again.
The go a stopped round asks for (actor `debugger`) and the repair agent's after its diagnosis (actor `repair-advice`)
match first even while the PR is open, so that the round's debugger and its match agent look again; the PR is resumed
only if that match asks for a reader again. The repair agent (actor `repair`) sends a `resume`, and a `go` only where
the remedy needs more than the round's pins hold (a changed record, a pull request it closed). Components: autodev (its
own namespace; the two workflows interact only through GitHub, and autodev takes `/approve` and `/revise` from the
worker because its login is in autodev's `github.trusted_bots`), mia-snippets CI, the GitHub client.

### 4. Crops, review and saving

One set of crops per round. Two plain jobs at the pinned snippets commit: `harness crop --n 16` (`crops.per_round`)
with the round's seed and `--existing` pointing at the dataset's current manifest, so a later round adds crops
rather than duplicating them; then `harness verify` and `harness preview` in a separate workspace that loads no
snippet code. Verify checks each crop is a square 16-bit PNG of the crop edge (256, or the image's own extent when
it is smaller: a small dataset is cropped whole, never refused) with matching labels and writes overlay PNGs. At
least half of the set must verify (verify exits 1 whenever one crop fails, so its report is the judge); fewer ends
the round `failed` with nothing saved. The passing crops' `raw.png` and `overlay.png` stay in the workspaces of
the jobs that wrote them, under the work root; buffer-api serves them from there (`GET /gallery/…`), and a timeline
entry shows them with the binding and the agent's reasons.
The stage is `review`, and the dataset is listed under *Needs human* on Overview.

**The crop judge.** With `judge.crops.mode: shadow` or `active`, a second model looks at the same set before the
person does: the worker builds an evidence directory under the round's workspace
(`judge-crops-<tested commit>-<attempt>/evidence/`: the
question, every verified crop's raw and overlay PNG and its `crop.json`, `verify.json`, the binding without the agent's reasons, the
record) and runs a read-only Claude Code job over it, budgeted against the root like the match agent. Its verdict
is written as an assessment `by: judge` on the same subject the person's verdict will use, and posted as a second
entry under the crop table (verdict, findings per crop, confidence, model, prompt version, spend, and the line
what the verdict does). The question lists each crop with the entry of the binding's `raw` list it was cut from and how
many labels pair with that entry (a crop of a channel nobody labelled has no boundary to show), its plane and box,
how the crop job placed it (on an annotation, at
random) and which raw values its stretch to 8 bit spread over black to white: a crop of empty background, a few
grey levels stretched into blocks and speckle, is told apart from a plane that was read wrong by those numbers,
and with no label in it the judge takes it as right. A judge job that fails leaves a one-line entry instead. In shadow the dataset still
waits at `review` for the person, and the Decisions tab shows the agreement. In active an approve the policy takes
ends the review with no person: the entry says "Approved by the crop judge", the set is saved, or the snippet PR
head is approved and autodev merges it. A set in which the active judge finds a `suspect` or `bad` crop goes back
to the developer with the judge's findings, as a person's reject would (`/revise` on the snippet PR, else a
snippets issue for a reader superseding the binding's), at most `judge.crops.max_reworks` times since a person
last acted; after that the set waits at `review`. The developer either changes the reader, whose next crops are
judged again, or answers with a validated `no-change <request>` that the crops are right as they are: a set with
only `suspect` findings is then approved (`policy:developer`), one with a `bad` finding goes to `review` with the
answer. An escalate, a judge that did not run and a verdict a person gave while the judge looked leave the
decision to the person. `mode: off` skips all of it. While the active judge looks, the dataset's status is
`working`, not `needs human`: nothing waits for a person until the judge leaves the set to one.

**Validation.** A person approves the set with *Approve* on the dataset's page, or rejects it with *Reject…*,
which opens a dialog for the feedback. Either verdict names the set it is about and carries the revision the
page was showing: buffer-api refuses one about any set but the one under review, and one decided at a revision
the dataset has left. A person outranks the judge: once a person gave a verdict on a set, what the judge or the
developer wrote about it authorizes nothing. The verdict is recorded as an assessment in the registry (`by:
human:<who>`), and the save is authorized from the assessments on record, never from the click alone. On
a reject the feedback goes to the agent: as `/revise` on the snippet PR when the round is following one, else in
a new mia-snippets issue asking autodev to supersede the binding's snippet (a merged snippet is never edited).
The next crops come back to `review`; so does the rejected set, with autodev's answer as the pass's result, when
autodev answers the request with a round of no commits and no new head will come. The loop runs until an
approve. *Reject…* is also offered at `done`, about the saved set: it revokes that set and starts its rework as a
round of its own, which asks the developer for a reader superseding the rejected binding's.

**Revocation.** *Revoke* on the dataset's page, once it has saved crops, withdraws them: a `reject`
assessment supersedes the approve, every staged artifact of the record is quarantined and rejected, the registry
row becomes `revoked` and `revoked.json` is written beside the manifest, so no buffer plans or reuses the dataset
and the buffers that drew from it unregister its volumes (the keeper tells them). Nothing is deleted; the dataset
ends in `blocked` listing the artifacts and buffers, and *Restart* with a round that saves its crops repairs
it (a revoked dataset takes no *Resume*, which would save the revoked set again).

**Saving.** The approve saves the very crops that were reviewed: the worker reads the round's verify
report back from its workspaces and copies every crop that passed into `paths.storage_root/<dataset>/<crop_id>/`
by an idempotent activity (a retry never duplicates or overwrites), beside `binding.yaml`, and
rebuilds the dataset's `manifest.json`. The final entry carries the totals and links to the crops folder, its
gallery and the round's workspace. The stage is `done` and the registry row `prepared`; *Restart* later starts
another round and adds more crops.

The crops a round saves are 2D pictures in every dimensionality: a crop of a stack names its plane, one of a time
series its frame too. What a buffer needs to know of the data is measured by the same crop job and saved beside the
manifest (`shapes.json`, with the sha256 of the binding it was read with), from where it reaches the prepared row
(`mia_data.publish.prepared_row`): the shape of each array the binding reads (`raw_shapes`, its frames included),
what a read of each costs (`raw_access`: about the box asked for, the plane it lies in, the frame, or the whole
file) and the coarser scales of each that the source stores and the job checked against the array (`raw_scales`);
the row also says how many labels the binding pairs with each (`raw_labels`). A buffer's plan fits, weighs and
estimates a dataset from these, without opening its source
(the Developer guide, Follow a buffer: How each dimensionality is staged).

The trusted crop job reads its record on demand, as a buffer's stage job does: by range where the reader can, and a
file whole into the record's raw cache (`paths.work_root/_cache/<record>`) where it cannot, within
`limits.job_bytes`. It may write that cache, so the worker first takes the record's **raw lock**, the lock file
`paths.local_root/locks/raw/<record>` with the owner `mia-data <round> crop`. The waits for the crop and verify
jobs heartbeat it (TTL 900 s) and the lock is released after the verify report is read, whatever it says. When
another job holds it (a buffers stage, another round), the timeline gets one entry per round, ``waiting for the raw
cache of `<record>`: held by <owner>``, and the workflow tries again after `temporal.poll_minutes`, doubling each
try up to 30 minutes. After the verify report the worker puts the cache's `raw` asset row (files, bytes, the state
`ready`, `last_used`) to buffer-api. A trusted crop job that was refused a host (a redirect to one that is not
allowed) ends the round `blocked`, naming the host. A PR head's crop job mounts the cache read-only, writes a
private one and takes no lock. What a crop job downloaded is charged to the round's root from its
`crops/report.json`; a job that ended before it wrote one (LSF killed it) is charged the bytes of the transfers
its job record holds.

## The debugger, and when a round stops

Every round that matches on a dataset that has been run before starts with the **debugger** (spec
[`2026-12-04-advice-step.md`](specs/2026-12-04-advice-step.md)): a
Claude agent with the match agent's tools, mounts and budget, run as job `advise` of the `matching` pass. Whoever
started the round (a person's *Restart*, a *Resume* that starts at the match, the repair agent, a stopped round
itself), the debugger reads what happened so far and writes the match agent's briefing. Its workspace holds what the
match agent reads, `limits.md` and `history/`: `timeline.md` (the dataset's timeline, oldest first, its end when
it is long: stages and their results, actions with their actor and note, the crop judge's findings, the repair
agent's entries) and `<round>/<job>/` for the three rounds before this one, with what each job left (its reports,
an agent's `claude.json`, its exit code and the end of its stdout and stderr), each read as untrusted and cut to
size. It looks at the data with `harness list`, `harness describe` and small `harness smoke` probes, and
`harness describe <address> --text <file>` gives it the text of a deposit's readme or table to read and search.
It writes one of two outcomes:

- `rerun`: the round can pass. Its `advice` is the whole briefing, written anew each time from the history and
  its own analysis: what earlier rounds tried and why each ended, what to do differently, what has changed since,
  and each question the record leaves open that it answered from the deposit, with the evidence it relied on. A
  note a person or the repair agent put on the go is history it reads, never passed on beside it. The match agent
  finds the briefing as `advice.md` and is told to read it first, as a colleague's notes to check, not
  instructions; a point it answers with evidence is not open, and the binding's `reasons` repeat the answer. The
  briefing can steer the match to another snippet or other params, or to `needs_snippet` (which, after a develop
  round, resumes that round's open snippet PR).
- `blocked`: no round can pass until a person changes something outside a round (a host, a limit, a harness
  defect, data that is gone, a question the deposit does not answer). The round ends `blocked`, with the
  diagnosis, what it needs and what was tried.

A debugger that leaves no readable outcome leaves the round to match without a briefing, and the pass's result says
so: its advice is help, never a gate. A dataset's first round has no history and no debugger.

The debugger and the match agent can change a binding and ask for a snippet; neither can change the harness, and
a file the harness cannot read is no reason to (mia-snippets SPEC §0, spec
[`2026-12-05-harness-boundary.md`](specs/2026-12-05-harness-boundary.md)). A format's variants, one dataset's
files and one host's quirks go to the snippet, the binding or the briefing; the debugger reports a harness defect
only where the harness broke one of its own promises (it asked a reader for more than it needed, reported what it
did not check, let a limit through), and that is a `blocked`.

**The rework of a failed stage.** A prepared dataset whose stage job failed in a training buffer can be sent a
`go` by the repair agent, with its diagnosis as the note (the Developer guide, The repair agent). That round's
debugger finds the repair agent's entry in the timeline, which says what failed and where. Before it briefs, it
reproduces the failure with the binding as it is: a probe that reads the file that failed and keeps the
comparison that failed (for a reader that takes an array's shape from its first file, a draft binding of an
ordinary file followed by the named one), or, for a filter that kept no draw, `harness describe --binding` on the
label arrays of the named raw. It names the result `reproduced` or `not reproduced`, never passed, says how many
of the array's files are like the one named as far as it looked, and carries the failed read in the briefing.
The match agent runs the same probe on its own binding, and a snippets issue it asks for names that file as one
the reader's test must read after an ordinary one.

A round that fails does not stop at once, and neither does one whose match agent stops `blocked` on a question (a block
that names hosts to approve rests until each is approved for the dataset, when the repair agent resumes it; so does one
the match agent calls unanswerable, `"answerable": false` in its outcome: no reading of the deposit would lift it).
While it has a cycle left (`limits.debug_cycles`, default 1, counted since the last go that was not the debugger's),
its stage is `debugging`, which is a round in progress: nothing is asked of a person. After `limits.debug_wait_min`
(default 5) the worker sends the dataset a `go` as `debugger` through buffer-api (the stopped round's root, no note).
That go starts a round like any other, and its debugger reads the stop. A re-run that fails stops as `failed`, saying
it was the re-run, and one whose match blocks again or whose debugger finds no way on rests `blocked`: the cycles are
used up. A go that cannot be asked for, or that starts no round, leaves the dataset at the stage its round stopped as.
*Restart now* at `debugging` ends the wait and starts a person's round at once, which has its own cycles. A round a
person cancelled is never run again by itself. A request that is cancelled cancels the debugger's round like its own.

A run that began before the debugger started rounds keeps its path: a debugging agent runs where its round failed,
over that round alone, and its go carries the advice as its note.

## Resume and Restart

A dataset takes two actions that run it again.

- **Restart** (a `go`) wipes the round's state and pins anew: a new round id, a new seed, the catalog and the
  snippets as they are now. It starts at the match, or, when the round before was following a snippet PR that is
  still open, picks that PR up and tests its current head. It never fails on what an earlier round pinned. At
  `review` it drops the set under review unsaved; at `done` it adds crops to a prepared dataset.
- **Resume** (a `resume`) keeps the round id, the pins and every result the round has, and starts at the first
  step with none (`resume_step` in `mia_data/models.py`): the match when there is no binding, the crops when no
  set passed, the judge when it never looked at a passing set, the save when an approved set is not saved; a
  round that follows a snippets issue looks at its pull request as it is now and goes on from there: a head
  whose crops passed is not tested again, and one whose crops failed is, since what failed them may be a host
  and not the reader. It is accepted where a round stopped (`failed`, `blocked`, `cancelled`) or waits for its
  verdict (`review`), never after a revoke.

A step that runs again takes the round's next attempt, which names its job key, workspace, test id and timeline
markers, so an earlier attempt's job record and entries stay as they are. The round's results live in its
workflow: a *Force stop* loses them, and a resume after one starts from the beginning. A preparation request
passes the choice on to each of its datasets, and the repair agent resumes.

## How the timeline reads

A round is a series of stage passes, and a pass writes two entries, never an edit. Its start, `Stage:
data:matching`, says what the stage is doing and links the folders to look at. Its result, `Result: data:matching`,
says what happened (what the agent matched and why, the crops report with its table and binding, who decided what
at review, the debugger's diagnosis) and links the record of every job the pass ran: the script that was sent, what
the cluster answered and used, and for an agent its prompt and conversation. A record is linked once, as a `Jobs:`
line under the entry that says what the job found: the crop judge's job under the judge's own entry, every other
job under its pass's result. A stage the round comes back to (`testing` again for the next head of a snippet PR) is
a pass of its own. A pass that fails, is blocked or is cancelled says so in its own result, which also moves the
dataset to the stage it rests at and names it; only a round that ends with no pass open (a `go` refused at
admission) writes that stage as an entry of its own. The crop judge's verdict is an entry of its own and links the
judge's record. The dataset is in exactly one stage at a time, written by the workflow (buffer-api writes
`cancelled` itself for a *Force stop*, and for a cancel that finds no run): `matching`, `developing`, `testing`,
`review`, `merging`, `debugging`, `done`, `failed`, `blocked` or `cancelled`. The buttons on its
page are the actions its stage accepts. A round that cannot go on stops with an entry saying why, in one of two
stages: `failed` when a job or a check failed and running it again may pass, `blocked` when a person has to decide
or change something first (the match agent says so, a host is not approved, admission refuses the record, the
policy refuses an approve, a revocation, a pause). What *Resume* and *Restart* do from there is "Resume and
Restart". buffer-api delivers a dataset's `go` as the
workflow's `restart` signal: a run that has carried a round continues as new first, so every round begins in a run
that takes all of today's code paths, the crop judge among them (a run keeps the patches it started with). *Cancel
the round* ends a round in progress: its jobs are killed and the stage is `cancelled`.

**Shelving** is beside the stages. A dataset with no round working takes *Shelve…* (with a reason): it then
reads the status `shelved`, no plan and no request takes it, and it accepts *Unshelve* alone. Its stage and its
saved crops stay as they are; a round that waits for a verdict at `review` is cancelled by the shelve.

The `MiaMirror` workflow copies each entry to the dataset's GitHub issue as a comment and sets the stage as the
issue's `data:<stage>` label. Nothing done to the issue reaches the system.

## The registry hears every stage

`set_stage` writes the subject's stage, its timeline entry and the dataset's row (`PUT /datasets/<record>`), and
the workflow waits for the write: the registry's stage is what buffer-api checks an action against. `prepared`
means a round that ended `done` with `binding.yaml` plus a `manifest.json` whose binding hash matches it. Until
then the row says `in-progress` while the round is open, which includes `review`, and `stopped` once it ended
with nothing saved; a new round on a prepared dataset starts that over. The row never says who has to act: the
subject's status does, and buffer-api gives it with the row. A shelved dataset reads `shelved` there, whatever
its stored row says. `mia-buffers datasets sync` rebuilds
the prepared rows from `storage_root`.

## Trust boundaries in one paragraph

Agents never hold GitHub credentials, and the worker does every GitHub write. No job reaches a GitHub host, with one
exception a person makes for one dataset at a time: `raw.githubusercontent.com` (file contents, read only), approved on
the page for a record that names it. A host is approved for one dataset or for all datasets, by a person on the page or,
where the installation turns it on, by buffer-api for one dataset. A job asks csub only for the hosts that buffer-api
says are approved for its dataset: those of its binding, and the others approved for it (mostly a redirect target its
earlier jobs were refused). A host of its own that is not approved fails the round before submission, with an entry
naming it, and the dataset's Hosts card offers to approve it; the broker's policy, which holds every approved host,
remains the ceiling. The snippets issue a round opens names the hosts approved for the dataset, and autodev grants its
agent's job those beside its package hosts; a round whose reader's job could reach none of the record's files asks for
no reader and ends `blocked`, naming the host to approve. Unreviewed snippet code from a PR head runs only inside job
sandboxes, and the verify job that judges its output loads no snippet code. Merging a snippet needs a person's approve
of the crops its exact head made, plus the required status; so does saving them. The page's buttons need no login: they
can ask the workflow to act, and cannot write what a workflow found.

## Operating it

```
pixi run mia exec mia-data check    # repos, Temporal, csub policy, directories, harness pin
pixi run mia up                     # Temporal, then every service in mia.yaml; or: mia up mia-data
pixi run mia ps | logs mia-data -f | attach mia-data | down mia-data | restart mia-data
```

`mia pause` stops every round at its next job (after `mia resume`, press the button again); every job is first
reserved against its root request's caps in `autonomy.root`, and a refusal ends the round naming the cap. Config
is the `mia-data` block of `mia.yaml` (see `mia.yaml.example`). `paths.work_root` and `paths.storage_root` take
a path or `{path, url}`; with a Fileglancer URL the entries link the folders they mention.
