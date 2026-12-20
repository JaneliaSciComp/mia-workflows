# MIA: what the agent jobs cost — Spec

**Status:** v0.2 · 2026-12-19 · draft, not approved. The question is the user's (2026-12-19): where the Claude
spend goes, and what to change. Everything in §2 was measured: the job records of both installations for
1 to 19 December 2026, and trial runs on the dev installation on 2026-12-19. Prices are list prices. v0.2 adds
what a review of the developer trial found: its bindings were compared by the tests they pass, not by what
they hold (§2.3), so the developer's model is decided by a second trial (§3.2).

## 1. Intent

The agent jobs cost less and give the same results. Two changes are safe now and small: the developer's job
loads only the tools it is allowed, and the three short jobs on the judge's model write a cache that lasts
five minutes.

The large saving is the model. Opus 5.5 does the developer's and the match agent's work at half the cost, and
the trials found the condition for it: every model, Fable 5.2 included, binds only a part of some datasets,
no test sees it, and the cheaper model does it at least as often. So the first change is a rule, for both
agents, that a binding holds the whole dataset (§4). With it Opus 5.5 and Fable 5.2 end a match the same way.
For the developer that is still to be shown, by a second trial (§3.2).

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
| a binding that passes | 15 | 16 | 10 | 14 | 12 | 11 | 8 |
| a binding of a part | 1 | 1 | 0 | 3 | 0 | 0 | 6 |
| `needs_snippet` | 7 | 6 | 12 | 6 | 10 | 12 | 8 |
| `blocked` | 6 | 6 | 6 | 6 | 6 | 6 | 7 |
| failed, or still running | 0 | 0 | 1 | 0 | 1 | 0 | 0 |
| one job, list | $1.49 | $1.38 | $1.58 | $0.64 | $0.74 | $0.69 | $0.18 |

- A binding that passes is one the worker's check accepts and whose smoke is clean. It is counted as a
  binding of a part when another arm bound over twice its voxels, so a part that no arm bound whole is not
  seen here.
- **Every model binds a sample of some datasets.** Fable 5.2 bound 4 of 198 slides in all three of its runs
  without the rule, and 42 of 326 image pairs in two runs, once with the word PARTIAL in its own reasons.
  Opus 5.5 bound 1 of 326 pairs and 10 of 779 images; Sonnet 5.5 bound a part in 6 of its 14 bindings. Such
  a binding passes the check and the smoke, and the dataset ends `prepared` with a few percent of its data.
  Nothing in the prompt says how much a binding holds.
- **With the rule the two models agree.** Fable 5.2 and Opus 5.5 with the rule end alike on 25 of the 27
  datasets both finished. For the four datasets that Fable 5.2 bound without the rule and asked for a snippet
  with it, Opus 5.5 with the rule asked for one too, and each `what_fails` says what could not be read whole
  (pictures of two sizes, one mask for a stack of 567 pictures, 326 pictures that differ in size, an
  annotation shape no reader fills). Opus 5.5 with the rule bound all 198 slides.
- Without the rule Opus 5.5 costs 43% of Fable 5.2 and binds a part more often (3 of 17 bindings against
  1 of 16). With the rule it costs 47% of Fable 5.2 with the rule.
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
| 376, 497, 243 | the same files | the same files |

- Opus 5.5 bound less in two issues and Fable 5.2 in two. Each passed the rules, crop, verify and the review
  judge, which approved the binding of 2 of 6 tomograms with confidence 0.8.
- So the trial shows that Opus 5.5 passes the gates at half the cost. It does not show that its snippets and
  bindings are as good: what a binding holds is not tested for either model, and eight issues that Fable 5.2
  solved in one run are too few and too easy to tell.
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
  request of a developer job is 32,800 tokens. A job with a one-line prompt and the developer's flags starts
  at 25,500, and at 9,200 with `--tools` naming the same six tools and `--strict-mcp-config`: 16,300 tokens
  are definitions of tools and lists of connectors, read again with every request. Of 6,198 tool calls in 150
  developer jobs, 22 were of another tool (a tool search, the stop of a background command, a web fetch, a
  web search, a subagent); 27 of 1,162 jobs started a subagent.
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
   developer job then has no web search, no subagent and no connector.
2. **The jobs on the judge's model write a five-minute cache.** The command of the crop judge, the review
   judge and the repair diagnosis (`mia_core.judge.evidence.command`) starts with
   `CLAUDE_CODE_PROMPT_CACHE_TTL=5m`. The match agent, the debugger and the developer keep the hour: §2.5's
   pauses would cost them what the cheaper writes save.
3. **The debugger's model is a setting of its own.** mia-data gets `agent.debug_model`, the model of the
   debugger's job; where it is not set, the debugger runs on `agent.model`. It is `fable` in both
   installations. This is needed only with §4.

### 3.2 The developer's model, after a second trial

The snippets service's `agent.model` becomes `opus` when a second trial shows what the first did not:

- 40 snippet issues of December, among them issues that took Fable 5.2 two runs or more, each run on both
  models from the same commit.
- The command is the one of §3.1 and the issue asks for the whole dataset (§4), for both models.
- Each pair of bindings is compared by what it holds against what the record names (files, voxels, labels
  per image) and by what its reasons leave out, besides the tests of §2.3. A binding that holds less than the
  other for a reason other than a limit of the job is a failure of its model.
- Opus 5.5 is taken when it fails no more often than Fable 5.2. The trial costs about what 60 developer runs
  cost.

What the changes save, as a share of the agent jobs' cost in December:

| Change | Saves |
|---|---|
| the developer's tools | 1.5% |
| the five-minute cache of the judge's jobs | 2.4% |
| the developer on Opus 5.5, if the second trial allows it | 21% |

## 4. A binding holds the whole dataset, and the match agent runs on Opus 5.5

The rule comes first and stands by itself: it is what makes a cheaper model safe, and it holds for the match
agent's binding and for the developer's. The match agent's model is decided with it, because each half is
worse alone: Opus 5.5 without the rule binds a part more often than Fable 5.2 does, and the rule on Fable 5.2
asks for more snippets at Fable 5.2's price.

1. The match prompt (`prompts/match.md`, step 4) gets this paragraph, the one the trials ran with:

   > **A binding holds the whole dataset.** Every image file the record names is in the binding, with every
   > annotation of it: a set of files through a glob or an entry per file, never one file or a few as a
   > sample. Where no snippet in `catalog/` reads the set whole (files that differ in size and do not stack,
   > more files than a binding can list), the outcome is `needs_snippet`, and `what_fails` says what a reader
   > of the whole set must do. Where the record names only part of the files, the outcome is `blocked`.

2. The snippets issue a round opens says the same of the example binding its pull request brings: it holds
   every file the record names, and what it leaves out is left out for a limit the binding's reasons state
   (the job's byte cap, a file no reader opens), never to make a job faster.
3. mia-data's `agent.model` is `opus`, and `agent.debug_model` is `fable`.

What it changes:

- A dataset that is bound is bound whole. In the trial about a third of the bindings Fable 5.2 made without
  the rule held a part of the dataset or of its annotations.
- More datasets get a snippet of their own: 10 to 12 of 29 ended `needs_snippet` with the rule, against 7
  without. Each is a developer run, a review and a second match.
- A match job costs half. Together with the snippets the rule asks for, the cost of a dataset falls by a few
  percent of the agent jobs' cost, between 3% and 9% on the trial's numbers.
- A match job that binds many files runs longer: the one that bound 198 slides took 56 minutes.

A dataset that is `prepared` today with a binding of a part stays as it is. A Restart binds it again under the
rule.

## 5. What stays

- **No gate tests what a binding holds.** The snippet rules, crop, verify and both judges passed a binding of
  a third of a dataset (§2.3). The rule of §4 tells the agents; a check that counts a binding's files against
  the record's is not part of this spec.
- **With the developer on Opus 5.5 the review judge and the developer are the same model.** The Reference
  calls a `judge.model` other than `agent.model` a precaution, not a rule.
- **The crop judge, the review judge and the diagnosis stay on Opus 5.5**, and the debugger on Fable 5.2.
- **Effort.** No job names one.
- **Sonnet 5.5 is not used.** It costs an eighth and binds a part of the dataset in 6 of 14 bindings.

## 6. Tests

- The developer's command names the same tools with `--tools` as with `--allowedTools` and carries
  `--strict-mcp-config`.
- The judge's command starts with the cache setting, and so does the diagnosis job's.
- With `agent.debug_model` unset the debugger's command carries `agent.model`; set, it carries the setting,
  and the match agent's command does not.

## 7. Rollout

1. §3.1 on the dev installation: the code on a branch, merged onto `dev`, then `mia restart`. The next
   request on dev is the check: the first request of a developer job is 16,000 tokens smaller, and the judge's
   jobs write a five-minute cache.
2. §4 on dev once the user decided it, checked on the same request by what a binding holds against the
   record's count of files, and by how many datasets end `needs_snippet`.
3. The second developer trial (§3.2), with §3.1 and §4 in place. The snippets service's model changes on dev
   only when it passed, and then the share of snippet issues that take one developer run (88% in December) is
   watched on the next request.
4. Prod takes what dev has with the release that follows, and its configuration names the models.

A model is named in an installation's configuration, so going back is a line there and a restart.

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
