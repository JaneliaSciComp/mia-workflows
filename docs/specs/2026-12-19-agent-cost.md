# MIA: what the agent jobs cost — Spec

**Status:** v0.7 · 2026-12-19 · draft, not approved. The question is the user's (2026-12-19): where the Claude
spend goes, and what to change. Everything in §2 was measured: the job records of both installations for
1 to 19 December 2026, and trial runs on the dev installation on 2026-12-19. Prices are list prices. v0.2 adds
what a review of the developer trial found: its bindings were compared by the tests they pass, not by what
they hold (§2.3), so the developer's model is decided by a second trial (§3.2), which the user put on hold
(2026-12-19). v0.3 takes the rule about whole bindings out of this spec: what a binding holds is a matter of
correctness in several places, whichever model runs, and gets a spec of its own (§4). v0.4 corrects the
trial's figures (every replayed job in the means, a job that ended on its budget counted as failed), says
which savings are projections, and gives the rollout what counts as a failure (§7). v0.5 makes those
failure lines means and shares, which a change that works can meet (§7), names where a record's token counts
are read from (§3.1), and has a model trial judged against what is right, not against the other model (§2.3,
§3.2). v0.6 says what the developer's other tools reach (§2.5): the first change of §3.1 closes a gap in the
sandbox, whatever it saves. v0.7 corrects v0.6 about connectors: a job reaches a connector through its own
proxy, which refuses it, so the gap is the web search.

## 1. Intent

The agent jobs cost less and give the same results. Two changes are safe now and small: the developer's job
loads only the tools it is allowed, and the three short jobs on the judge's model write a cache that lasts
five minutes.

The large saving is the model: Opus 5.5 does the match agent's and the developer's work at half the cost. It
is not taken yet. The trials found that bindings of a part of a dataset come out of this system with every
model, that no test sees one, and that the cheaper model makes them at least as often. Whole bindings come
first, in a spec of their own (§4). The match agent's model is decided after that, and the developer's by a
second trial, which is on hold.

The debugger stays on Fable 5.2.

## 2. What was measured

### 2.1 Where the cost is

Agent jobs are 88% of the Claude spend; the rest is Claude Code sessions of people. Among the agent jobs:

| Job | Model | Share of the agent jobs' cost | One job, list | Requests in one job |
|---|---|---|---|---|
| snippet developer | Fable 5.2 | 44% | $6.42 | 37 |
| match | Fable 5.2 | 37% | $1.47 | 14 |
| debugger | Fable 5.2 | 10% | $1.70 | 19 |
| crop judge | Opus 5.5 | 6% | $0.33 | 7 |
| snippet review judge | Opus 5.5 | 3% | $0.44 | 3 |
| repair diagnosis | Opus 5.5 | 1% | $0.24 | 4 |

- Half of the cost is writing the conversation to the prompt cache, 37% is output, 11% is reading the cache.
  No job misses its cache. Every write is to the cache that lasts an hour, which costs 2 times an input token;
  the cache that lasts five minutes costs 1.25 times.
- 88% of snippet issues take one developer run (895 of 1,018). Later runs are 6% of the developer's cost.
- Every request is billed at 1.1 times list, the rate of inference in the US only. Claude Code has no setting
  for it: it is a switch of the Claude organisation, which its owner can read and change.

### 2.2 The match agent on other models

30 match jobs of the dev installation (4 to 14 December: 18 matched, 7 `needs_snippet`, 5 `blocked`) were run
again with the inputs each had: the record, the catalog and snippets of its commit, its prompt, its hosts. One
could not be replayed. A run on Fable 5.2 is the control, because a second run differs from the first by
itself. "With the rule" is §4's paragraph added to the prompt.

| What the job ended with | Fable 5.2 | Fable 5.2, low effort | Fable 5.2 with the rule | Opus 5.5 | Opus 5.5 with the rule | Opus 5.5 with the rule, high effort | Sonnet 5.5 |
|---|---|---|---|---|---|---|---|
| a binding that passes | 14 | 16 | 10 | 14 | 12 | 11 | 8 |
| a binding of a part | 1 | 1 | 0 | 3 | 0 | 0 | 6 |
| `needs_snippet` | 7 | 6 | 12 | 6 | 10 | 12 | 8 |
| `blocked` | 6 | 6 | 6 | 6 | 6 | 6 | 7 |
| failed, or did not finish | 1 | 0 | 1 | 0 | 1 | 0 | 0 |
| one job, list, over all 29 | $1.47 | $1.36 | $1.61 | $0.64 | $0.80 | $0.74 | $0.18 |

- A binding that passes is one the worker's check accepts and whose smoke is clean. It is counted as a
  binding of a part when another arm bound over twice its voxels, so a part that no arm bound whole is not
  seen here. The Fable 5.2 job that failed wrote a binding and then ended on its budget of $5, which fails
  its round. The Fable 5.2 job with the rule that did not finish is the one of 198 slides; it had cost
  $2.42.
- **Every model binds a part of some datasets.** Fable 5.2 bound 42 of 326 image pairs in two runs, once
  with the word PARTIAL in its own reasons. Opus 5.5 bound 1 of 326 pairs and 10 of 779 images; Sonnet 5.5
  bound a part in 6 of its 14 bindings. Such a binding passes the check and the smoke, and the dataset ends
  `prepared` with a few percent of its data. Nothing in the prompt says how much a binding holds.
- **The debugger asks for a part, too.** Every arm without the rule bound 4 of one dataset's 198 slides,
  because the round's debugger had written "bind 4 slides, not 24": the host answered about one open in 20
  with a 502, a job opens every array of its binding, and one 502 ends the job. Both Opus 5.5 arms with the
  rule bound all 198 against that advice, and their smoke passed. Whether a crop job on 198 arrays would
  have passed was not run.
- **With the rule the two models agree.** Fable 5.2 and Opus 5.5 with the rule end alike on 25 of the 27
  datasets both finished. For the four datasets that Fable 5.2 bound without the rule and asked for a snippet
  with it, Opus 5.5 with the rule asked for one too, and each `what_fails` says what could not be read whole
  (pictures of two sizes, one mask for a stack of 567 pictures, 326 pictures that differ in size, an
  annotation shape no reader fills).
- Without the rule Opus 5.5 costs 43% of Fable 5.2 and binds a part more often (3 of 17 bindings against
  1 of 15). With the rule it costs 49% of Fable 5.2 with the rule.
- Higher effort on Opus 5.5 and lower effort on Fable 5.2 change little. Jobs run at Claude Code's default
  effort, `medium` for both models.

### 2.3 The snippet developer on Opus 5.5

Eight first developer runs of dev issues that needed one run were run again on Opus 5.5, from the same commit
with the same prompt and hosts. What each committed was given the tests of a pull request head: the snippet
rules (`ci/check_pr.py`), the check of its example binding, a crop job of 4 crops with its verify job, and the
review judge with the evidence of the first run.

| | Fable 5.2 (the first runs) | Opus 5.5 |
|---|---|---|
| pass the rules, the binding check, crop and verify (4 of 4 crops) | 8 of 8 | 8 of 8 |
| approved by the review judge | 8 of 8 | 8 of 8 |
| one run, list | $7.29 | $3.70 |
| turns in one run | 35 | 56 |
| minutes | 20 | 26 |

Those tests do not say what a binding holds, and the example binding of a snippet's pull request is the
binding its dataset is prepared with. Read side by side:

| Issue | Fable 5.2 | Opus 5.5 |
|---|---|---|
| 203 | all 6 tomograms of the archive it could read | the first 2 of the 6, so that a job reads a third of the archive |
| 301 | 2 tomograms, the 5 annotation files bound to each | 2 tomograms, the 5 files bound to the first only |
| 39 | 191 fields in two sets that share no field | 191 fields, the 10 with a manual mask bound a second time |
| 309 | 42 image pairs, one of the record's six zips | all 326 pairs |
| 73 | 18,952 of 19,239 images, the 287 largest left out | all 19,239, in size classes |
| 497 | the masks as `auto_pred-spheroid-semantic` | the same files, the masks as `unknown-spheroid-semantic` |
| 376, 243 | the same files | the same files |

- Opus 5.5 bound less in two issues and Fable 5.2 in two. Each passed the rules, crop, verify and the review
  judge, which approved the binding of 2 of 6 tomograms with confidence 0.8.
- So the trial shows that Opus 5.5 passes the gates at half the cost. It does not show that its snippets and
  bindings are as good: what a binding holds is not tested for either model, and eight issues that Fable 5.2
  solved in one run are too few and too easy to tell.
- **The same files are not the same binding.** In issue 497 the catalog's record says that the masks come
  from a U-Net, and its `annotations.source` is `mixed` because of scores a pathologist gave. The snippets
  issue shows the developer the record's `imaging`, `data` and `technical` blocks, not `annotations` and not
  the record's notes. Fable 5.2 kept the label key of the match agent's draft, which is right. Opus 5.5 wrote
  `unknown`, with the reason that the record it was given does not say how the masks were made, which is
  true of its prompt and wrong of the data. No count of files and no crop sees the difference, and neither
  model could have checked it.
- So two bindings are compared with what is right, which someone has to establish from the whole record and
  the data, and not with each other: where they differ, either may be the better one.
- The runs used the developer's command as it is, without §3.1's tools.

### 2.4 The debugger on Opus 5.5

Ten debugger jobs were run again on Opus 5.5, at 36% of the cost. Six ended alike and one cannot be compared
(the host answered differently on the day). Three were worse:

- Fable 5.2 read about 900 picture headers, found four sizes and wrote a record fix. Opus 5.5 took the size of
  the one picture that had failed as the largest, which is not the largest: the next round would have failed.
- Fable 5.2 found that a missing class name is no block, said what to bind and wrote a record fix. Opus 5.5
  ended `blocked` on a person, as the round before had.
- Fable 5.2 saw that a label as stored marks only the outline of each cell and asked for a reader that fills
  it. Opus 5.5 found nothing to change.

Opus 5.5 wrote no record fix in either case where Fable 5.2 wrote one.

### 2.5 What a job loads, and how long it pauses

- The developer's job is started with `--allowedTools` only, which approves tools and removes none. The first
  request of a developer job is 32,800 tokens in the mean of dev's newest 100 first runs, and 33,300 in its
  72 later runs, whose prompt carries the revision request (up to 47,000). A job with a one-line prompt and
  the developer's flags starts at 25,500, and at 9,200 with `--tools` naming the same six tools and
  `--strict-mcp-config`: 16,300 tokens are definitions of tools and lists of connectors, read again with
  every request. Taken off each of those runs, 16,300 leaves a mean of 16,500 for first runs and 17,000 for
  later ones, with 16 of the 100 and 20 of the 72 still over 18,000: an issue's length varies.
- Of 6,198 tool calls in 150 developer jobs, 22 were of another tool (a tool search, the stop of a
  background command, a web fetch, a web search, a subagent); 27 of 1,162 jobs started a subagent.
- **One of those tools works outside the sandbox.** A web search is run by Anthropic and comes back with the
  answer, from any site: one trial run searched the web so. The tools that start work on the login's account
  talk to Anthropic's hosts too, which a job has; that was not tried. A job's web fetch goes through the
  job's proxy and is refused a host the job was not given (18 of 25 fetches in dev's 544 developer runs).
  The connectors of the login a job runs under are loaded in every run, and a job reaches one at the
  connector's own host, through the same proxy: a job with Anthropic's hosts alone that lists them finds
  every one refused, also one its start had called connected. No run called a connector or an account tool.
  The match agent, the debugger and the judges name their tools and start with none of this.
- `CLAUDE_CODE_PROMPT_CACHE_TTL=5m` before `claude` in a job's command makes its cache writes last five
  minutes. It stands in the command: a job's environment holds only the variables the csub policy names.
- A request that comes over five minutes after the one before finds a five-minute cache gone and writes the
  whole conversation again. That happens before 3.9% of the match agent's requests, 2.6% of the debugger's
  and 2.1% of the developer's (a tool call that reads data), and never in a crop judge's, a review judge's or
  a diagnosis job.
- A system prompt given with `--append-system-prompt-file` is read from the cache by another job that gives
  the same file.

## 3. Design

### 3.1 Now

1. **The developer's job has the tools it is allowed.** Its command names them with `--tools` beside
   `--allowedTools`, and takes `--strict-mcp-config`, as the match agent's and the judges' commands do. A
   developer job then has no web search, no subagent and no connector. This one is taken for the sandbox
   and not for its saving: what a job reads from the web is decided by its hosts.
2. **The jobs on the judge's model write a five-minute cache.** The command of the crop judge, the review
   judge and the repair diagnosis (`mia_core.judge.evidence.command`) starts with
   `CLAUDE_CODE_PROMPT_CACHE_TTL=5m`. The match agent, the debugger and the developer keep the hour: §2.5's
   pauses would cost them what the cheaper writes save.
3. **A job's record keeps the token counts of its agent run.** The run's last line gives, per model
   (`modelUsage`), the tokens read, written to the five-minute and to the hour's cache, read from the cache
   and written as output, and the cost; `reduce_stream` keeps them beside `cost_usd`, and the size of the
   run's first request (input, cache write and cache read of the first answer in the stream). It does not
   read the last line's `usage`: in one developer run that held 2,294 tokens written to the cache where
   `modelUsage` held 189,937, and it has no place for a second model. A record stays and a workspace does
   not, and §2's figures could only be read from the transcripts in workspaces.

### 3.2 The developer's model, after a second trial (on hold)

The user put this on hold on 2026-12-19: the developer stays on Fable 5.2 and no second trial is run. What
such a trial has to show, since the first did not:

- 40 snippet issues of December, among them issues that took Fable 5.2 two runs or more, each run on both
  models from the same commit, with the command of §3.1 and after §4's spec is in place.
- What is right is written down for each issue before the two bindings are read, from the whole record of
  the catalog and the data: which files, which voxels, which labels on which image, and for each label how
  it was made, how it is encoded and what it means (its `label_key` and `segmentation_type`).
- Each binding is compared with that, and with what its reasons leave out, besides the tests of §2.3. A
  binding fails when it holds less for a reason other than a limit of the job, pairs a label with the wrong
  image, or names a label as something it is not. The two models are not compared with each other: Opus 5.5
  may differ from Fable 5.2 and be right.
- Opus 5.5 is taken when it fails no more often than Fable 5.2. The trial costs about what 60 developer runs
  cost.

What the changes would save, as a share of the agent jobs' cost in December. These are projections from
December's token counts and the trials' per-job costs, not measurements of a round from start to end:

| Change | Projected |
|---|---|
| the developer's tools | 1.5% |
| the five-minute cache of the judge's jobs | 2.4% |
| the developer on Opus 5.5 (on hold, §3.2) | 21%, if it needs no more runs per issue |
| the match agent on Opus 5.5 (after whole bindings, §4) | not estimated |

A match job on Opus 5.5 costs half, which is 18% of the agent jobs' cost. What whole bindings add is not
known: more snippets, and crop failures, reworks and debugging rounds of bindings that hold more. It is
measured from start to end (§7) before a figure is given.

## 4. Whole bindings come first, in a spec of their own

What a binding holds is not a question of the model and not of one prompt. It is decided in several places,
and none of them asks for the whole dataset:

- The match agent's binding (`prompts/match.md`).
- The debugger's advice (`prompts/advise.md`), which may tell the match agent to bind fewer files so that a
  job survives a host that fails now and then (§2.2).
- The example binding of a snippet's pull request, which `adopt_pr_binding` takes as the dataset's binding,
  at the head and at the merge. What the developer is asked for is the snippets issue a round opens.
- The checks: `check_binding` looks at the record's id, the snippets and the hosts; smoke, crop and verify
  read what the binding names; the review judge and the crop judge are not asked what is missing.
- What the developer is shown: the snippets issue leaves out the record's `annotations` block and its notes,
  so a developer cannot check how a label was made (§2.3, issue 497).

So a spec about whole bindings covers, besides the match prompt: the debugger's prompt, the snippets issue
(what it asks for and how much of the record it shows), the review judge's criteria, a check of a binding's
count against the record's where the record gives one (`data.n_items` is a number in 95% of the catalog's
records; what it counts is to be looked at), and what a binding may leave out and how it says so: a file no
reader opens, a dataset larger than a job's byte cap, images with no annotation, the same data in two forms.
It also has to answer the 198 slides: a binding of many arrays on a host that fails now and then needs jobs
that do not open every array, or that survive one failed open. Two cases of this spec's trials are its first
tests: the archive of six tomograms of which two were bound (§2.3, issue 203), and the 198 slides.

That spec is not written. This one keeps what its trials measured about the rule, for the decision that
follows it:

- The paragraph the trials ran with, in step 4 of the match prompt:

  > **A binding holds the whole dataset.** Every image file the record names is in the binding, with every
  > annotation of it: a set of files through a glob or an entry per file, never one file or a few as a
  > sample. Where no snippet in `catalog/` reads the set whole (files that differ in size and do not stack,
  > more files than a binding can list), the outcome is `needs_snippet`, and `what_fails` says what a reader
  > of the whole set must do. Where the record names only part of the files, the outcome is `blocked`.

- With it, more datasets get a snippet of their own: 10 to 12 of 29 ended `needs_snippet`, against 7
  without. Each is a developer run and a review, after which the round takes the pull request's example
  binding; there is no second match. About a third of the bindings Fable 5.2 made without it held a part of
  the dataset or of its annotations.
- With it, Opus 5.5 and Fable 5.2 end a match alike (§2.2) and a match job on Opus 5.5 costs half. Without
  it, Opus 5.5 binds a part more often.
- A match job that binds many files runs longer: the one that bound 198 slides took 56 minutes.

**The match agent's model** is decided once whole bindings are in place: mia-data's `agent.model` becomes
`opus` if a run of the same 29 datasets then ends as the Fable 5.2 run does. The debugger then needs a
setting of its own, `agent.debug_model` (unset, the debugger runs on `agent.model`), which is added with that
change and not before.

## 5. What stays

- **Every agent job's model.** The developer, the match agent and the debugger stay on Fable 5.2, the
  judges and the diagnosis on Opus 5.5.
- **No gate tests what a binding holds** (§2.3, §4). Nothing in this spec changes that.
- **Effort.** No job names one.
- **Sonnet 5.5 is not used.** It costs an eighth and binds a part of the dataset in 6 of 14 bindings. It was
  not run with the rule; a trial of the match agent's model after §4 may run it again.

## 6. Tests

- The developer's command names the same tools with `--tools` as with `--allowedTools` and carries
  `--strict-mcp-config`.
- The judge's command starts with the cache setting, and so does the diagnosis job's.
- A record of an agent job holds its token counts per model and its first request's size: for a run of two
  models, each with its own counts; for a last line whose `modelUsage` is missing, is no table or lacks a
  field, what can be read and nothing else, and the record is written all the same; for a job with no
  result line, none. A record written before this change is read and shown as before.

## 7. Rollout

1. §3.1 on the dev installation: the code on a branch, merged onto `dev`, then `mia restart`. Prod takes it
   with the release that follows.
2. The two changes are two commits, and each is checked by itself, from the records alone. A line that does
   not hold is a failure of its change, which is then taken off `dev`; the other stays.
   - The developer's tools, on the first 50 snippet issues that end (merged or stopped) after the restart:
     - The first request of their first developer runs is at least 14,000 tokens smaller in the mean than
       December's 32,800, and that of their later runs than December's 33,300.
     - No developer run ends, or asks for a rework, for want of a tool.
     - At least 80% of the 50 issues took one developer run (December: 88%).
   - The five-minute cache, on the first 200 jobs of the judge's model after the restart:
     - Every cache write is a five-minute write.
     - For each kind of job, the mean cost is below December's (crop judge $0.33, review judge $0.44,
       diagnosis $0.24).
     - The share of verdicts that cannot be read is no higher than in December's records.
3. A model (§3.2, §4) changes in an installation's configuration, on dev first, after what it waits for.
   Going back is a line there and a restart. It is judged on a request of at least 100 datasets against the
   same figures of December's records on Fable 5.2, and stays only when none is worse:
   - what the agent jobs cost per dataset that ends `prepared`, every retry, rework and debugging round
     counted;
   - bindings that hold less than the record names, labels bound to the wrong image and labels named as
     something they are not, by the check the whole-bindings spec brings and by reading a sample against
     what was written down as right for it (§3.2);
   - the share of snippet issues that take one developer run, and the reworks after it;
   - the share of datasets that end `prepared`, and the time a dataset takes at the 95th percentile;
   - jobs that end on their budget or their walltime.

## 8. Approaches

- **A five-minute cache for every job.** Not taken: the pauses of §2.5 make the match agent, the debugger and
  the developer write their conversation again, and the two effects are the same size.
- **The snippet spec as a system prompt that jobs share.** It works (§2.5) and saves a few cents a job.
- **A look at a record's hosts before the match agent runs.** A match that ends `blocked` over a host is 3% of
  the agent jobs' cost, and the round's next run has the host. No step is added for it.
- **Lower effort on Fable 5.2.** 7% less for a match job, the same outcomes in the trial. Not proposed: the
  model change is seven times that.
- **The debugger on Opus 5.5.** A third of the cost, and three of nine advices that would have cost a round, a
  person or a label (§2.4).
- **Inference outside the US.** Not a change of this system. Whether the organisation's switch is on by
  choice is a question for its owner; off, every job and every session costs 9% less.
