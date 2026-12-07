# MIA: a buffer does not wait for its slowest datasets — Spec

**Status:** v0.2 · 2026-12-06 · approved 2026-12-06 with the defaults of §8; built 2026-12-06 (§7 says what
the build settled). The direction is the user's (2026-12-06): a
round is offered for serving once enough of it has finished, measured by sampling weight, at 90%; and whatever
rule is made must hold when a buffer serves a moving window over a plan larger than the disk. What is marked
*call* is the author's, and §8 lists the decisions the user made. Rests on the
[prep and buffering](2026-10-25-prep-and-buffering.md) spec (§15, the staged gate), the
[buffer flow](2026-11-17-buffer-flow.md) spec (§3.6 serving, §3.9 a buffer larger than the disk) and the
[buffer states](2026-12-05-buffer-states.md) spec.

## 1. Intent

A buffer round stages every dataset of its plan and is offered for serving, at the stage `staged`, once no
stage job is running or queued. So the slowest dataset decides when a buffer can be used. A handful of datasets
on one slow host hold back a buffer whose other datasets were ready an hour before, and nobody can train on any
of it meanwhile.

A round is offered once the datasets that have finished carry 90% of the sampling weight it can work on now.
The rest keep staging and join the buffer as they land, which is what datasets that waited on a person already
do. Nothing is dropped, failed or killed for being slow.

## 2. What happened

One round of 113 datasets, 2026-12-06. Two hours in:

| | datasets | share of the weight |
| --- | --- | --- |
| servable | 97 | 88.2% |
| failed | 8 | 5.9% |
| staging | 3 | 3.0% |
| waiting for a stage slot | 5 | 2.9% |

The eight unfinished datasets were all on one archive host, which answered each job with 4 to 20 MB a minute.
A round stages three datasets of one source at a time and a job may run for 120 minutes, so the last 5.9% of
the weight could take several more hours. Until then the round stayed at `sourcing`: no approve was possible,
and no consumer could draw a crop from the 88% that was on disk.

## 3. Goals, non-goals, anti-goals

**Goals**

- A round is offered for serving when the finished datasets carry `ready.finished_weight` (default 0.9) of the
  weight in play (§5.2), and at least one dataset is servable.
- The datasets still staging at that moment go on, and each joins the serving version when it lands.
- One rule: with the setting at 1 it is the rule of today, that nothing runs.
- The rule holds unchanged for a version that is never wholly on disk (§5.7).
- A person sees how much has finished, how much still runs, and what a late dataset means for training.

**Non-goals**

- Making a slow host faster, or changing how many datasets of one source stage at once. That is the staging
  policies' work.
- Starting a buffer again while its stage jobs run. Two rounds would write the same staged directories, and the
  refusal stays.
- The moving window itself, and evaluation lists that do not depend on what is on disk (buffer flow §3.9,
  item 3).
- A time limit on the unfinished datasets. The job limit bounds each one.

**Anti-goals**

- A threshold over the number of datasets. A dataset with 0.5% of the weight and one with 10% are not the same
  wait.
- A threshold over the whole plan. A plan larger than the disk would never reach it.
- A new stage, status or event for "serving, not complete". The stage table and the list of states stay as
  they are.
- A dataset marked failed or dropped because it was slow.

## 4. Approaches

| Approach | Why not, or why |
| --- | --- |
| N% of the datasets finished | Counts a heavy dataset like a light one; with small weighting groups the number means little. |
| N% of the plan's weight finished | Unreachable for a plan larger than the disk: most of its weight waits for space. |
| **N% of the weight in play finished** | Chosen. It is today's rule with a number in it, and it never looks at what cannot run. |
| Open after a fixed time | Says nothing about how much is there; a fast round waits, a slow one opens nearly empty. |
| Approve at any time while sourcing, no threshold | A person would have to watch the board, and a buffer that approves itself needs a rule anyway. |
| Drop the slow datasets at a deadline | Loses data the buffer was defined to have. |

## 5. Design

### 5.1 The rule

The staged gate opens when both hold:

1. at least one dataset of the round is `servable`;
2. the finished datasets carry at least `ready.finished_weight` of the weight in play.

*Finished* is a dataset whose status is `servable`, `failed` or `dropped`: it has an outcome, and no job of
this round will change it. A failed dataset counts, because a failure is an outcome: in the round of §2, 5.9%
of the weight had failed, and a rule that counted only servable datasets could not have reached 95% however
long it waited. Whether enough of the buffer is *good* is the other, existing question, answered by
`ready.min_fraction` and by the person who approves (§5.3).

*Weight* is the dataset's weight in the plan, the number the sampler draws by. It is fixed when the round is
planned and is already on each dataset's row of the round's state.

The rule is looked at whenever a dataset's status changes. With `ready.finished_weight: 1` it is the rule of
today: the gate opens when every dataset in play has finished.

**What this gives up.** The staged gate was made so that every error of a round is on the board before a person
approves it (prep and buffering §15, the ruling of 2026-10-28: what a human approves should be sure to work, no
progressive ready). Below 1 that holds for the finished share only: the datasets still running, at most 10% of
the weight in play with the default, can fail after the approve. Such a failure is written to the dataset's row
and its own entry, and the repair agent looks at it as at any failed stage job of a serving version. A buffer
that needs every error before its approve sets `ready.finished_weight: 1`.

### 5.2 What is in play

A dataset is *in play* unless it waits for something outside the round:

| Status | In play |
| --- | --- |
| `pending` (also: waiting for a stage slot), `staging`, `servable`, `failed`, `dropped` | yes |
| `blocked` (the raw cache is over its quota) | no |
| `waiting-lock` (another owner holds the record's raw cache) | no |
| `waiting-drop`, `waiting-dataset` (a person, or mia-data) | no |

These are the statuses the gate opens over today. The share of §5.1 is taken over the datasets in play alone:
a dataset that waits for space is in neither the numerator nor the denominator. A round with no weight in play
opens as it does today, when something is servable and nothing runs.

A dataset can enter play while the round runs (space is freed, a lock is released). The share then falls, and
the gate, if it has not opened, waits for the new arrival like for any other.

### 5.3 At the gate while jobs run

The round writes the stage `staged` with its board, as today. What differs is that stage jobs may still run.

- **The board** lists the datasets still running beside the ones that wait, and gives the three shares of the
  weight in play: servable, failed, unfinished.
- **A buffer that approves itself** (`plan.auto_approve`) serves at once when every weighting group meets
  `ready.min_fraction`. Otherwise it waits for a person, and the check is made again each time a dataset lands.
- **An approve** serves the buffer as it is. The unfinished datasets go on: each ends `servable` or `failed`,
  writes its entry with its jobs' records, and a servable one is registered with the serving version, under the
  same id. The fraction of each weighting group the approve accepts, the floor a later rebuild is judged
  against, is the fraction of that moment: a group whose datasets still run is accepted short.
- **A go** is refused while a stage job of the round runs, at the gate and after the approve. After the approve
  it is refused when it is sent, not when the job ends.
- **A cancel, a retire or a stop** ends the round and its running jobs the way each does at `sourcing`.
- **The round's day limit** is unchanged.

The stage's description on the page becomes: enough has finished to decide, the board is in the timeline, the
round waits for an approve; jobs may still run.

### 5.4 The setting

`ready.finished_weight` in the buffer's definition: a number above 0 and at most 1, default 0.9. *Call:* it
belongs in the definition, beside `ready.min_fraction`, because how complete a buffer must be before it serves
is a property of what it is trained for, not of the installation.

It is not part of a dataset's sample rule, so changing it restages nothing.

### 5.5 What a person sees

- **The Source step.** One sentence above the datasets: the shares of the weight in play that are on disk and
  that failed, and how many datasets with how much weight still run. The setting itself is on the board's entry
  in the timeline under the step, which gives the same shares.
- **Beside the approve button** at a gate with jobs running: how many datasets join later.
- **The Serve step.** The datasets still staging by name, with their share of the weight, and the ones that
  became servable after the version's first `serving` event.
- **The buffer's status** reads `needs human` at the gate, as it does today, unless the buffer approves itself.

### 5.6 What a consumer gets

A consumer of a buffer that serves before its last datasets land gets the following. All of it is how a serving
buffer behaves today when a dataset lands late; the rule makes it the usual case.

- **Train.** Each draw picks a dataset by weight among the ones on disk at that moment. Until a late dataset
  lands, its share goes to the others in proportion. With the default, at most 10% of the weight in play is
  still to land.
- **Validation and test.** A list is filled as it is read and a listed row never changes. Rows listed before a
  late dataset lands were drawn without it, rows listed after may hold it. A consumer that reads its whole list
  when it starts evaluates without the late datasets for as long as that version serves.

The second point is a real limit and this spec does not remove it. It is the same question the moving window
has to answer, that which crops are in a list must not depend on what is on disk, and an answer that waits for
every dataset to land would be wrong for the window. Until then the page says it: the serve step names the
datasets that landed after the buffer began to serve (§5.5).

### 5.7 With a moving window

A buffer whose plan is larger than the disk serves a window of its plan: it stages up to the limit, serves,
evicts what its consumers used and brings in the next part. This rule is written to stay as it is when that is
built.

| The rule | Why the window leaves it alone |
| --- | --- |
| The share is taken over the weight in play, never over the plan. | Most of such a plan waits for space. That weight is in neither side of the share, so the gate opens on the first fill, as §5.2 has it for a `blocked` dataset today. |
| It decides one moment: when a version is first offered. | Refill, eviction and what a consumer gets when refill falls behind are the window's own rules. This one is not looked at again once the buffer serves. |
| It stores nothing. The share is computed from the plan's weights and the datasets' statuses. | No stage, event or id says what was on disk when the gate opened, so there is nothing for the window to keep true. |
| Weight is the plan's, fixed for the version. | It does not move when data is evicted or brought in. |
| A dataset that lands after the approve joins the serving version. | That is the arrival the window needs for every refill; the path gets used, and tested, long before. |

The buffer flow spec's table (§3.9) says of the approve that `staged` means nothing more can run now. With
this spec it means that enough of what can run now has finished. The line that matters for the window is the
same in both: the approve never waits for the whole plan.

What the window will have to decide, and this spec leaves open on purpose: what is in play when the window, not
the quota, chooses what to stage next; and the evaluation lists (§5.6).

## 6. What changes and what does not

| | |
| --- | --- |
| Changes | when the staged gate opens; the board and the page's lines of §5.5; one field of the definition; the description of `staged` |
| Stays | the stage table and the list of states; what an approve, a go, a cancel and a retire do; how a late dataset is registered; the sampler; the frozen lists; the keeper; budgets; the harness |

## 7. Build notes

- **The gate.** `_enough` in `mia_buffers/workflows.py` takes the share (`_shares`) and `_gate_open` asks it;
  `_quiet` stays for the places that ask whether a job runs (a go, the abandon). A cancel and a person's retire
  at the gate end the round through `_cancel_round`, which kills what runs, as at `sourcing`. The keeper's
  retire of a staged version comes after `retire_after_days`, when no job of the round can still run.
- **Determinism.** The setting reaches the workflow as a field of the plan result and of the state, both with
  the default 1, and the plan activity fills it from the definition. So the recorded plan result is the
  switch: a round planned before the build replays with 1 and issues the commands it always did, and no patch
  marker is needed for the gate. The go that is refused at once after the approve is behind the marker
  `busy-go-at-once`.
- **The stage pass.** The sourcing pass's result is written when the gate opens and links the jobs submitted by
  then, those still running too: a job's record exists from its submission. A job submitted at the gate is
  linked by the `serving` write, one submitted later by its dataset's own entry.
- **The repair agent.** Nothing changes: `staged` is a person's turn, which no rule opens a case about, and the
  rule for jobs left behind looks only at rounds that ended (`_left_jobs`).
- **The page.** buffer-api gives each row of a version's board the dataset's weight in the plan
  (`GET /buffers/<id>/datasets`), and the page takes the shares from the board (`gateLine`, `lateLines` in
  `flow.js`).
- **Tests.** The gate opens at 0.9 with a job running and stays shut below it; at 1 the recorded histories
  replay unchanged; a plan whose datasets mostly wait for space opens on the weight in play (the window's
  case); a failed dataset counts as finished; a dataset that lands at the gate gets a fresh board, and a buffer
  that approves itself serves when that landing completes its groups; a dataset that lands after the approve
  is registered with the serving version; a go is refused while a job runs, at the gate and after the approve;
  a cancel at a gate with jobs running kills them.

## 8. Decisions for the user (defaults in bold; the user took every default, 2026-12-06)

1. **Who gets 90%.** **Every buffer whose definition does not say otherwise** / only a definition that sets
   it, with a default of 1.
2. **Validation and test lists (§5.6).** **Accept it and show it on the page, until the window's spec settles
   evaluation** / hold the validation and test lists back until the unfinished datasets land, which makes an
   early evaluation wait and cannot be kept under the window.
3. **A failed dataset counts as finished.** **Yes** / only servable weight counts, and a round where more than
   10% failed never opens early.
4. **A person is asked while jobs still run.** **Yes: the buffer reads `needs human` at the gate, that is the
   point** / only buffers that approve themselves open early.
5. **The name.** **`ready.finished_weight`** / another.

## 9. Rollout

Nothing is owed by hand. Rounds open at the release keep the rule of today; a round started after it reads the
definition. A definition that needs every dataset before it serves sets `ready.finished_weight: 1`. The harness
is not touched.
