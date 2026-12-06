# MIA: a failed stage reaches the repair agent — Spec

**Status:** v0.6 · 2026-12-06 · approved 2026-12-06 with the defaults of §10; built 2026-12-06. v0.6 is the
user's ruling on the first diagnoses: a `service` cause is looked at again like a `passing` one (§5.2). The
direction is the
user's (2026-12-06): a dataset that fails
to stage in a buffer round is picked up by the repair agent and repaired there, for the buffer's next round;
nobody fixes it by hand. The user also accepted that a dataset being reworked is out of the prepared pool until
its new crops are saved (§5.6). v0.2 takes in a second reading of one failure of §2: the note describes and
never prescribes, and the rework reads what failed (§5.3, §5.5). v0.3 takes in a builder's reading against
the code: which rows are a failed stage, what makes a failure the same one, and how a case ends when nothing is
run (§5.1, §5.2, §5.4). v0.4 says how the rework reproduces a failed read with the commands its agents
have (§5.5). v0.5 takes in an outside review: the binding that failed is identified by its hash, the cause
constrains the remedy, a probe keeps the comparison that failed, and a limit defers a case (§5.1 to §5.5).
What is marked *call* is the author's. Rests
on the cleaner spec (the repair agent), the advice-step spec (the debugger starts every round) and the
sample-filters spec.

## 1. Intent

A buffer round stages each dataset of its plan. A dataset whose stage job fails is settled `failed` for that
round: the buffer goes on to `staged` without it, and the dataset stays `prepared`, because its own round ended
well long before. Nothing connects the two. The repair agent looks only at subjects that are stuck (working
and quiet, or stopped), and neither the buffer nor the dataset is. So the buffer's next round plans the same
dataset with the same binding and fails the same way, until a person reads the board, works out the cause and
has the dataset bound anew, or its reader changed, by hand.

Most of that is work the installation can already do. The repair agent's diagnosing agent reads evidence and
proposes a `go` with a note; a dataset's round begins with the debugger, which reads that note as history,
looks at the data and briefs the match agent, which binds the dataset anew or asks autodev for another reader.
What is missing is the sighting: that a failed stage is something the repair agent looks at, and that the
dataset is its subject.

The repair is as long as the cause is deep. A binding that names the wrong files is one round. A reader that
cannot read some of a dataset's files is a round that waits for autodev, and it starts only if the debugger
looks at the file that failed.

## 2. What has gone wrong so far

The newest round of one buffer on the dev installation (`i28161271-e1796507077818`, 113 datasets, filters
`content` and `labelled`) settled four datasets `failed`. The last column says what was established by looking
at the files, and by whom; where nobody looked it says so.

| Dataset | What the stage job said | What is known |
|---|---|---|
| `air-ug-intestinal-parasites-phonecamera-boxes` | `no crop passed the filters (content, labelled)`: every draw of `v1` rejected by `labelled` | The binding (files read). 1,067 of the 1,217 images are bound to placeholder label files, all the same file with no box; the binding's own reasons say so and ask for a decision nobody made. The record's six crops are shared among its two raws by planes, all six went to that raw, and none could pass. |
| `zenodo-7024893-nnpipe-catalyst-hrtem` | `ValueError: …/gt/055_gt.tif: samples differ … drop params.samples to read the samples as a c axis` | The reader, and its message names a change that does not work (files read in another session). The first file has one sample, so with `params.samples` dropped the three-sample file 051 fails the reader's check against the first file's shape: no binding reads these files with this reader. Three of 93 label files carry an alpha sample, in two layouts (036: grey and alpha; 055 and 087: four samples), and the message names one. Inferred, not read: the sample crops the set was approved on met none of the three, since the reader would have raised on them. |
| `zenodo-15547911-mibi-swog-s1616-melanoma` | `ValueError: label dtype float32 is not an integer type` | Not established. The stage refuses a label array of a float type; whether the binding or the reader hands it over takes a look at the file. |
| `mendeley-457x9c7rp3-fossil-diatom-eucampia` | `502 Bad Gateway` from the record's host | Passing, as far as this failure says. The round before, the same dataset failed with no crop passing `labelled`, so more may be wrong than the host. |

The first of them failed with the same words in the round two weeks before (stage job 155668523), which
settled 20 datasets `failed`. Four facts shape the design:

- The cause is usually in the dataset: its binding, or the reader its binding uses. Not in the buffer.
- What tells one cause from another is the stage job's report beside the binding. A rule on the failure's
  words cannot weigh that, and the installation selects nothing by matching prose.
- **The failure's words are a claim.** A reader's message can name a remedy that is wrong, and it names the
  first file that failed, not every file of the kind. An agent that cannot open the file can repeat the claim
  and cannot check it.
- Some failures need nothing done, so a rework for every failure would spend rounds and take good datasets out
  of the pool.

## 3. Goals, non-goals, anti-goals

- **Goal:** every stage job that failed, on a buffer version that went on without its dataset, is looked at
  once, by the diagnosing agent, with the job's report and the binding in front of it.
- **Goal:** where the cause is the dataset's binding or reader, the dataset is run again with what failed as
  its note, so that the buffer's next round plans a binding, and a reader, that stage.
- **Goal:** the note says what failed and where. What to change is decided by the round that follows, after it
  has reproduced the failure on the data.
- **Goal:** the rework reads what the stage could not, before its crops are approved.
- **Goal:** where nothing is wrong with the dataset, nothing is run, and the dataset's timeline says why.
- **Goal:** once a diagnosis said that running the dataset again changes nothing, the same binding failing
  under the same definition is not diagnosed again.
- **Non-goal:** running the buffer again. The round that failed the dataset goes on without it; the rework
  reaches the buffer at its next Start.
- **Non-goal:** proving that a reworked dataset stages before a buffer tries it. The rework tries the one read
  the failure names (§5.5); every other plane is still met first by a buffer's stage job, and a failure there
  is a new sighting.
- **Non-goal:** a row that failed for another reason than its stage job: an unprepared record, a cancelled
  round, a revoke, a registration buffer-api refused.
- **Non-goal:** preventing the failure (§8).
- **Anti-goal:** a rule that reads the failure's words. The trigger is typed, and the cause is the diagnosis's.
- **Anti-goal:** a remedy taken from the failure's words. An agent that probes nothing prescribes nothing.
- **Anti-goal:** a new stage, status, flag or list. The case is a repair case about the dataset.
- **Anti-goal:** a prepared dataset that reads `needs human` with no way to clear it but taking it out of the
  pool.
- **Anti-goal:** a verdict from the repair agent. It rejects and revokes nothing: it sends a `go`.

## 4. Approaches

1. **The buffer round asks for the rework itself.** It knows the failure first. But a buffer never asks
   mia-data for a dataset, a round has no agent that could tell a binding's fault from a host's, and a rework
   per failure is what §2's last fact rules out.
2. **Catch it before the buffer.** The plan refuses what is already known, and a judge could refuse a binding
   whose reasons leave a decision open. Worth having, and never complete: only the stage job knows what a
   filter keeps, and a set is approved on a sample of crops. It ends some failures and repairs none.
3. **The repair agent reworks by rule.** A table from failure to remedy, as for stopped datasets. It would
   have to read the failure's words, which §2 shows cannot be trusted even where they name a remedy.
4. **A sighting, then always the diagnosing agent (picked).** The sweep sees a failed stage by typed fields and
   opens a case about the dataset. The diagnosing agent reads the evidence and says whether the dataset is the
   cause; if so the worker sends the dataset a `go` whose note says what failed, and the new round's debugger
   takes it from there on the data. Every part but the sighting, the evidence and two prompts exists, and the
   user asked for the repair agent.

## 5. Design

### 5.1 What is sighted

In each sweep, after the service findings, the repair agent reads the board of each buffer's newest version,
when that version is `staged` or `serving`: the round has ended its sourcing and went on without what failed.
A buffer whose newest version is still planning or sourcing is skipped, and so is every older version. A row
is a failed stage when all of these hold:

- its status is `failed`, it names a job record, and the record says the job failed: its outcome is `EXIT`
  with an exit code other than 0;
- its dataset has a subject at `done`, the dataset's row reads `prepared`, and it is not shelved;
- the binding the job staged is the one the dataset has now: the hash of the round's copy of the binding
  equals the row's `binding_hash`. A job that began on one binding and ended after another was saved says
  nothing about the one in the pool;
- the row failed within the 30 days the sweep reads cases back;
- no repair case holds this job record's address, and no earlier case of the dataset that holds the same
  artifact id ended saying that a rerun changes nothing (§5.2);
- the dataset is under its weekly limits (§5.7). A row that waits for one is sighted when it has passed;
- no service finding covers datasets or buffers, no case about the dataset is in work, and no person acted on
  the dataset within `repair.hands_off_hours`.

Nothing reads the row's `reason` to decide. The job's outcome is what leaves out the rows that failed for
another reason: a row a revoke settled names a job that ended well, as does one whose volumes buffer-api
refused. A round that was cancelled, stopped or retired never reaches `staged`, so the rows it settled while
it killed their jobs are not read. *Call:* a failure is looked at when its round's sourcing has ended, not
the minute it happens; the next round is what it is repaired for.

### 5.2 The case

A case of kind `dataset` for the dataset's subject, rule `stage failed`, with the plan `diagnose`. Its data
holds what the sweep saw: the buffer version, the job record's address, the artifact id of the failed stage,
the row's reason (quoted for a reader, cut as a stop's words are), and the dataset's revision.

**What makes a failure the same.** A stage job is looked at once: its record's address is the case's
identity. The artifact id is the recipe hash the worker computes for the round and the record (binding, levels
key, voxel size, staging version, plan digest): the same binding under the same definition. It decides only
whether a new job's failure is worth another look. After a case that ended on the cause `definition`, or was
dropped with what a repair would take (§5.4) for a cause other than `service`, a later job of the same artifact
is not sighted. After a `passing` or a `service` cause, or a case that ended before its diagnosis, the next
round's failure is a new sighting: the
host may be down for good, or the stage may now reach a fault it did not get to. The sweep reads cases 30
days back and sights no row older than that (§5.1): a job is never looked at twice however long its board
shows it, and a conclusion about an artifact holds for 30 days.

**The report is kept at the sighting.** A failed build's `stage.json` lives in its build directory, which the
keeper removes once it has not been touched for `quota.hold_hours`. The sweep copies it into the case's
workspace when it opens the case. Where it is gone already, the case says so and the diagnosis reads the job's
record and the row's reason, which quotes the harness's errors.

**A case is about the row as it stood.** Before the diagnosis is submitted and before the `go` is sent, the
worker reads the board again and drops the case unless the version is still `staged` or `serving` and its
row is still `failed` and names the case's job: a round cancelled meanwhile takes its case with it. Both
looks are between steps, never while the diagnosis job runs, so they end no case that has a job to collect.
A dataset saved again meanwhile has another revision, which ends the case below.

A case of this rule rests on a subject at `done`, which is where it belongs: it is not "moved on by itself"
for standing there. It ends `resolved` without acting when the dataset's revision changes before the agent
acts (somebody ran or revoked it), and `dropped` when a person acts on the dataset after it opened, as any
case does. In `report` mode the case is opened and says what would be done.

### 5.3 The diagnosis

The diagnosing agent's job as it is (cleaner §4.6): read-only over an evidence directory the worker wrote, no
host, no mount but its workspace, its cost reserved against the day's budget. It probes nothing. So it decides
one thing, whether the dataset is the cause, and describes the failure for the agent that can look.

Its evidence is what a dataset's diagnosis gets (the case, the dataset's timeline and actions, its last
round's job records, the service findings) and a directory `stage/`:

| File | What it holds |
|---|---|
| `job.json` | the stage job's record: how it ended, LSF's usage, the ends of its logs |
| `stage.json` | the harness's report: its errors, and per volume and split the draws taken and what rejected them (absent when the build was removed before the sighting) |
| `binding.yaml` | the dataset's saved binding, with its reasons |
| `rule.json` | what the round asked of the stage: patch, levels, crops per split, filters, channel recipe, voxel size |
| `plan-row.json` | the record's row in the round's plan: its fit, crops and weight |
| `dataset.json` | the dataset's registry row: its raws' shapes and the labels bound to each |
| `boards.json` | the record's row on every other buffer's board: where the same dataset staged, and where not |

The question is its own text. It says what a stage does with a binding: a record's crops are shared among its
raws by the planes each holds; a filter is tested on each draw and hands no share to another raw; `labelled`
rejects a draw whose labels are all background, and every draw of a raw with no label. And it says what the
agent cannot know: a message from a reader or the harness is a claim about files the agent has not seen, it
names the first read that failed, and a remedy it suggests is untested.

The answer is the object of cleaner §4.6. Four things differ:

- **Causes.** `data` (the binding or its reader hands the stage something wrong or unusable), `definition`
  (the binding is right and this buffer's definition cannot use the dataset), `passing`, `defect`, `record`,
  `service`, `unknown`. `definition` is new; `autodev` is not offered.
- **Menu.** `go` with a `note`, or nothing. Every other remedy is dropped: a dataset at `done` has no round
  to resume, cancel or stop.
- **The cause constrains the remedy.** The worker keeps at most one `go`, and only from an answer whose cause
  is `data`, whose note is not empty and whose `needs` is. Any other answer runs nothing, whatever it
  proposes: a `go` beside the cause `passing` is a diagnosis that contradicts itself, and it takes no
  prepared dataset out of the pool.
- **The note describes.** It holds, in this order:
  1. *what failed*: the buffer, its filters, and the stage's error in its own words;
  2. *where*: the read or the selection it failed on, as exactly as the evidence gives it (the file and plane a
     reader named; the volume, split and filter that rejected every draw);
  3. *what the evidence shows about it*, each statement with where it is from (the binding's reasons, the
     report's counts), and marked as seen or as claimed;
  4. *what is not known*: that the named file is the first that failed and others of its kind may differ, and
     anything a look at the data would settle.

  It names no change to the binding or the reader. A remedy the failure's words suggest is quoted as the
  message's claim, never adopted. For the second row of §2 a note reads:

  ```
  Failed to stage for buffer i28161271-e1796507077818 (filters content, labelled). The reader raised on
  nNPipe_resources.zip::…/gt/055_gt.tif: "samples differ, so this is not a grey image or class map stored
  as RGB; drop params.samples to read the samples as a c axis". Claimed by the message, not checked: that
  dropping params.samples reads this file. Seen in the binding: params.samples is set for the label array.
  Not known: what 055_gt.tif holds, how many of the 93 label files are like it, and whether they are all
  alike. Read 055_gt.tif with the binding as it is before deciding anything.
  ```

### 5.4 What is done

| The diagnosis | The case | The dataset |
|---|---|---|
| cause `data` and a `go` with a note | sends the `go` as `repair-advice`, with the dataset's revision and its key, charged to whoever its last round was charged to; then waits for the round as after any `go` | reads `in repair`, then `working`; `prepared` again when its new crops are saved |
| cause `passing` or `definition` | `resolved`; the diagnosis is its note | stays `prepared` and `done` |
| anything else: another cause, a `needs`, a `go` the worker did not keep | `dropped`, with what a repair would take as its note | stays `prepared` and `done` |
| a `defect` | the defect is reported as today, then the row above that fits | |

A case that runs nothing never ends `gave-up`. A case the agent gave up on makes its subject read `needs
human` until the subject moves, and a dataset at `done` moves only by a `go`, a reject or a revoke, each of
which takes it out of the pool. So what a repair would take is said where a failed stage is read: in the
entry on the dataset's timeline, which the buffer's board row leads to.

Each diagnosis is one entry on the dataset's timeline, as today: the cause, what is done or what it would
take, a link to the diagnosis job. Before it, the case's first entry names the buffer and quotes the failure,
so that the next round's debugger reads both.

A round the `go` starts that stops again ends the case `gave-up`, as a remedy that did not help ends any
case that began with a diagnosis. The dataset is then stopped and out of the pool, reads `needs human`, and
is a stuck subject like any other: the sweep sights it afresh, by rule or by the general diagnosis.

### 5.5 What the rework does with it

The debugger starts the round, as it starts every round on a dataset run before, and the note is history to
it. For a round whose history holds a failed stage its prompt asks for three things more:

1. **Reproduce the failure first**, with the binding as it is and the commands the agents have (`harness
   smoke`, `list` and `describe`). None of them takes a plane by name: `describe --binding` measures a count
   of evenly spaced planes, raising `--planes` may still pass the one that failed, and `smoke` reads one patch
   from plane 0 of the first raw and its labels. So the prompt says what a probe has to be:
   - *It reads the member that failed.* A command that never touches that file's pixels has reproduced
     nothing.
   - *It keeps the comparison that failed.* A reader that takes an array's shape from its first file fails
     on a later file that differs. The named file alone, as a one-file binding, can read well and prove a
     wrong fix. For the second row of §2 the probe is a draft with two planes, an ordinary file first and
     `055_gt.tif` second, each paired with its raw, run through `harness describe --binding --planes 2`.
   - *A selection no draw passed* is probed with `harness describe --binding` on the binding as it is, read
     for what it measures on the label arrays of the named raw.

   The result is one of two words. *Reproduced*: the probe failed as the stage did. *Not reproduced*: it
   did not, or no command the agent has can make that read. A probe that ran clean is never called passed;
   the briefing then rests on what the debugger did find, and says which read nobody made.
2. **Look past the named file.** The stage stopped at its first failure. The debugger looks at how many of the
   array's files are like the one named and whether they are all alike, as far as a listing and a few reads
   tell, and says what it did not look at.
3. **Carry the failed read in the briefing**, as a read the new binding must make, with the probe that
   reproduced it: the match agent runs the same probe, files in the same order, with the reader and the
   parameters it proposes before it ends, and where the round asks autodev for a reader, the request names
   the file as one the reader's test must read after an ordinary one. For a selection the briefing says which
   raw must yield a draw the filter keeps.

That is one read, tried by the round's agents. The round's own steps check nothing new: its crops are still a
sample, and a plane like the one that failed but not named can be missed again, as it was the first time.

So the expected ends, for a cause in the reader like the second row of §2: repaired in one rework when the
debugger opens the file and the reader's change covers the kind and not the file; in two or three when it
covers only what was named, each further failure being a new sighting under the new artifact; and left as
it is, prepared and failing for that definition, while `max_remedies` runs were started in seven days (§5.7).
A rework that itself stops is the other end: a stopped dataset, which reads `needs human` (§5.4).

### 5.6 What the rework does to the pool

The `go` is a Restart. While its round is open the dataset's row reads `in-progress` and no plan takes it;
when the new set is approved and saved the row is `prepared` under the new binding, which is a new artifact
for every buffer. If the round stops, the dataset is not prepared until it is run to its end, also for
buffers it staged for. The saved set stays in its folder and nothing is revoked or quarantined, so a buffer
that serves the dataset's volumes keeps drawing from them. A rework that needs a reader waits for autodev as
any developing round does, for hours and not minutes. The user accepted this on 2026-12-06 over a workflow
path that keeps the old set in plans meanwhile.

### 5.7 Limits

Those of the repair agent, unchanged: `max_remedies` runs it starts per subject in seven days and as many
diagnoses, `max_parallel` cases in work, `max_usd_per_day` for the diagnosis jobs, `hands_off_hours` after a
person. New is only §5.2's once per job. A limit defers and never concludes: while a dataset has had
`max_remedies` diagnoses, or as many runs the repair agent started, in seven days, §5.1 opens no case for
it, and a row that is still on its board and within its 30 days is sighted when the limit has passed. Only
one case of a dataset is in work at a time, so a case that was opened under the limits ends under them. A
dataset whose rework stages no better is diagnosed again under its new artifact, until the limit.

### 5.8 What a person sees

Nothing new on the page. The buffer's board row is as today (the reason, the job, the dataset). The
dataset's page reads `in repair` while the case works, and its timeline holds, for the first row of §2:

```
Repair agent: failed to stage for buffer i28161271-e1796507077818: stage job 156179567 exited with
code 1: no crop passed the filters (content, labelled): v1 train: 2000 draws, rejected labelled 2000; …
Doing: diagnose it.

Repair agent: Diagnosis (data): under `labelled` every draw of the second raw was rejected, and it
drew all six of the record's crops; the binding's reasons say its 1,067 label files hold no box.
Doing: run it again from the beginning. Its job.
```

## 6. What changes and what does not

- `mia_buffers/repair.py`: the rule that says whether a board row is a failed stage, pure, with a fixture per
  row of §2.
- `mia_buffers/sweep.py`: reads the boards of §5.1, opens the cases and keeps each report, lets a `stage
  failed` case rest at `done`, reads the row again before a step, and ends a case that runs nothing `resolved`
  or `dropped` (§5.4).
- `mia_buffers/diagnose.py`: the second question, the `stage/` evidence, the cause `definition`, and the
  reduction of an answer about a failed stage to one `go` with a note for the cause `data`, or nothing.
- `mia_data/prompts/advise.md`: what the debugger does when the history holds a failed stage (§5.5), and the
  match agent's prompt where it asks autodev for a reader.
- `AGENTS.md` (the repair agent's rule), `docs/development.md`, and the guide's sentence on a failed dataset.
- Unchanged: both workflows and their histories, the stage tables, `status_of`, the ledger's tables, the
  action routes, the harness and the page. The sweep is an activity, so no replay fixture moves.

## 7. Build order

1. The rule and its fixtures, and the sweep's sighting. In `report` mode the cases appear and say `diagnose`.
2. The evidence, the question and the reduction, with the note's four parts.
3. What is done with an answer (§5.4).
4. The debugger's and the match agent's prompts (§5.5).
5. The documents. Merged onto `dev`, then `mia restart`.

## 8. Left out of this build

- **Preventing it.** The first row of §2 reached `prepared` with a decision its binding's reasons left open,
  the second, as far as inferred, on sample crops that met none of three odd files. What a round does with an
  open decision, and how a set's sample is chosen, are the judge's and the debugger's, and a spec of their
  own.
- **A case that ends while its diagnosis job runs.** Today a case whose subject moves during its diagnosis
  is ended without the job being collected, so the job leaves no record and its reservation stays open
  against that day's budget. That is the repair agent's as it is, for every kind of case; this build adds
  no such ending (§5.2) and does not repair that one.
- **A harness command that reads a named plane.** A draft of two planes does it with what there is
  (§5.5).
- **A check by the round.** The failed read is tried by the rework's agents (§5.5). A step of the round that
  reads it, or stages the dataset once under the definition that failed, would prove more and is workflow
  logic this build does not add.
- **The share of a raw without annotation.** Under `labelled` the stage still gives a raw with no usable
  label its share of the record's crops by planes. That is the sample-filters spec's rule; a binding that
  stages has to be one whose raws can pass.
- **Keeping a reworked dataset in plans** until its new set is saved (§5.6).
- **A row on the buffer's timeline.** The board names the dataset, whose timeline holds the case.
- **Old boards.** Only each buffer's newest version is read, once it is `staged` or `serving`.
- **A report kept from the minute of the failure.** A round whose sourcing outlasts `quota.hold_hours` has
  lost the reports of its early failures by the time it is read (§5.2).

## 9. Left to the builder

- How the sweep lists each buffer's newest version and reads a round's plan row, with the routes there are.
- Where each evidence file is read from. The artifact id and everything a decision rests on come from what the
  worker computed or buffer-api stores, never from a file the stage job could write; `stage.json` is read as
  untrusted output, cut to a size.
- The wording of the question and of the two prompts, and how the reduction is told which menu applies. The
  reduction keeps a note as text: its four parts are the question's to ask for, not a schema.
- How a case of this rule is told apart where the sweep advances cases.
- A test that a `go` at `done` revokes and quarantines nothing (§5.6 was read from the code, not run).
- The tests' names, each after its incident. Beside the expected answers they cover an answer that
  contradicts itself (a `go` beside `passing`, a `go` beside a `needs`), a job that began on another binding
  than the dataset has, and, with the board unchanged, a row past its 30 days and a row that waited for a
  weekly limit.

## 10. Decisions for the user (defaults in bold)

1. **The first sweep after the restart** looks at the failed rows already on the boards §5.1 reads (on dev,
   the four of §2 and whatever else is staged or serving), if they failed within 30 days and within the
   limits of §5.7. A row older than `quota.hold_hours` is diagnosed without its report. **Yes**, or only
   rows that fail after the restart.
2. **A diagnosis that runs nothing and says what a person would have to do** is an entry on the dataset's
   timeline, and the dataset's status stays `done` (§5.4). **Yes**, or the dataset reads `needs human`, which
   only a `go`, a reject or a revoke then clears.
3. **The failed read is the agents' to try** (§5.5): the debugger reproduces it and the briefing carries it.
   **Yes**, or a step of the round that reads it before the set goes to review (§8, a check by the round).
