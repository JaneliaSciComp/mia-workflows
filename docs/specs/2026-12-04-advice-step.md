# MIA: the advice step — Spec

**Status:** v0.3 · 2026-12-05 · approved 2026-12-05 and built. The direction is the user's (2026-12-04): a dataset that is
run again gets its advice from an agent that reads the history, never from a person; the debugger runs once, at
the start of the round; it decides what evidence an answer needs; nothing is done about stops from before.
What is marked *call* is the author's. Rests on the resume-restart spec and the overview-and-needs-human spec.

## 1. Intent

A dataset that stopped is run again by a person's Restart, by the repair agent, or by the debugger. Only the
last two can tell the next round what to do differently, and each knows half: the debugger reads one failed
round and can probe the data, the repair agent's diagnosis reads the whole timeline and cannot. A person's
Restart tells the next round nothing unless the person types a note, so the round repeats what stopped it. And
a round whose match agent stops on a question the record leaves open (how a file's vertex lists split into
outlines, which plane of a mask is which organelle) is looked at by no agent at all: it rests until a person
reads the deposit and answers.

Both are work an agent can do. The deposit's readme and its files usually hold the answer, and the timeline
says what was tried. So the debugger moves from the end of a failed round to the start of the next one: every
round on a dataset that has been run before begins with it, and a round that stops is run again once by itself.

## 2. Goals, non-goals, anti-goals

- **Goal:** every round that matches on a dataset with earlier rounds has advice written by the debugger, which
  read those rounds, whoever started the round.
- **Goal:** the debugger runs in one place. A stopped round is not debugged where it stopped; it is run again,
  and the new round's debugger reads it.
- **Goal:** a match that stops `blocked` on a question is run again once, as a failed round is. The debugger
  answers the question from the deposit, or says what it tried and what a person would have to supply.
- **Goal:** an agent can read a deposit's documents: `harness describe` gives the text of a text file and of a
  `.docx`.
- **Non-goal:** correcting the catalog record. An answer lives in the timeline and in the binding's reasons.
- **Non-goal:** stops from before this spec. They rest until someone restarts them; the restart gets the step.
- **Non-goal:** buffers and requests. A request passes its choice to each dataset, which gets the step there.
- **Non-goal:** a round that resumes an open snippet pull request. autodev is at work there and its issue holds
  the history.
- **Anti-goal:** an answer whose evidence is not written down. A guess that passes verify is worse than a stop.
- **Anti-goal:** a new stage, status or flag. The step is a job of the `matching` pass.

## 3. What changes

### 3.1 The debugger starts the round

A round that matches on a dataset with earlier rounds runs the debugger first, as job `advise` of its
`matching` pass. This holds for a person's Restart, a Resume that starts at the match, the repair agent's go
and the round a stop starts by itself. The debugger always writes the advice anew: the history and its own
analysis collapsed into one text, which is the only advice the match agent reads. A note on the go (a person's,
the repair agent's diagnosis) is part of the history, never passed on beside it.

A dataset's first round has no history and no debugger.

### 3.2 A stopped round is run again once

| The round stopped | Today | With this spec |
|---|---|---|
| `failed` | the debugger reads that round where it stopped, then reruns it with advice or stops it `blocked` | after `limits.debug_wait_min` a new round starts; its debugger reads the stop |
| `blocked` at its match, on a question | rests | the same as `failed` |
| `blocked` at its match, naming hosts to approve | rests | rests: only a person's click approves a host |
| `blocked` by the debugger | rests | rests: it has just looked |

`limits.debug_cycles` (1) counts these restarts since the last go that was somebody else's, as it counts
debugging cycles today. The dataset waits at `debugging` between the stop and its new round, as today; the
stage's meaning becomes "waits to be run again".

A round whose debugger finds that no round can pass ends `blocked` with its diagnosis and what it needs. That
is the stop a person is for, and the entry says what was tried.

### 3.3 What the debugger reads

Its workspace holds what the match agent's holds, and `history/`:

- `history/timeline.md`: the dataset's timeline as its page shows it, oldest first, the most recent 100 KB:
  stage starts and results, actions with their actor and note, the crop judge's assessments, the repair
  agent's entries.
- `history/<round>/<job>/`: for the three rounds before this one, what each job left (its reports, its agent's
  answer, the ends of its output), earlier debuggers' `outcome.json` among them.

All of it is read as untrusted, cut to size and cleaned of credentials. The prompt says so. It probes with
`harness list`, `describe` and `smoke`, as today.

### 3.4 What it writes

`outcome.json`, with the fields it has today (`DebugResult` is unchanged):

- `rerun` with `advice`: the round matches, with this advice. The advice names what earlier rounds tried and
  why each stopped, what to do instead, and each answered question with its evidence.
- `blocked`: no round can pass. The round ends `blocked` (§3.2).
- Nothing readable, or the job fails: the round matches without the debugger's advice (*call*: advice is help,
  never a gate; the pass's result says the debugger did not finish). The match agent then gets the note of the
  round's go when that go is the repair agent's with its diagnosis, as a round with no debugger does.

### 3.5 Answering a question

The prompt gains a section. A question the record leaves open may be answered from the deposit: a document
that states it, a measurement over its files, a draft binding's numbers (`describe --binding`). The debugger
decides what is enough for the question at hand; the spec sets no count and no rule. What it must do is write
the answer into `advice` as question, answer and the evidence it relied on (the document's words and address,
the numbers and how many files they come from), and say so plainly when the evidence is thin or mixed. An
answer it cannot support is `blocked`, naming what it looked at.

The match agent binds accordingly and repeats answer and evidence in the binding's `reasons`, which the
timeline shows. The match prompt changes in one place: a point `advice.md` answers with evidence is not open.

### 3.6 The harness reads documents

`harness describe <address>`:

- a text file: `format: text`, how it starts as `text`, `characters`, `lines`, `truncated`;
- a `.docx`: `format: docx`, the same of its paragraphs (zipfile and the standard XML parser);
- `--text FILE` writes the whole text to that file, up to 4 MiB characters. The agent reads and searches it
  with its file tools: a text of that size does not fit an agent's view of a command's output, and a count
  over a table ("how many header rows") is a search.

PDF is left out: the harness environment has no PDF library. It is added with the first dataset whose answer
is in one.

### 3.7 What does not change

The repair agent: its rules, its diagnosis and its menu. Its go starts a round like any other, and its note
is history. Verify and the crop judge check the round's result as they do.

## 4. What it costs, and what stands without a person

- One agent job per round on a dataset with history, under the debug job's time, byte and budget limits. A
  failed round costs what it costs today (one debugger run); a person's or the repair agent's restart and a
  blocked match cost one more than today.
- A stop the debugger would have called `blocked` where it happened is now found one admission later, at the
  start of the round that follows.
- An agent's answer to an open question stands with no person's approval. What checks it: the evidence rule
  (§3.5), the crop job and verify, and the crop judge, which sees the crops and the binding's reasons. A person
  can still reject the saved set.
- The catalog record stays as it is. Another installation that reads the same record answers the question
  again.

## 5. Build and rollout

1. **Harness** (mia-snippets): `describe` for text and `.docx`, with tests. Deploys first.
2. **Workflows:** `prepare_advise` (the debugger's workspace with `history/`) and the `advise` job in `_match`;
   a stopped round's wait and go with no agent, and the same for a blocked match (`MatchResult.hosts` added with
   a default); `prepare_match` takes its advice from the `advise` job; the prompts. Each behind
   `workflow.patched`, so a run recorded with a debugging cycle at its stop replays it; that path is removed
   once no such run is open. Replay fixtures re-recorded; a test per row of §3.2 and one for §3.1.
3. **Live check:** Restart a dataset that rests on a record gap whose answer its files hold; the round's
   `matching` pass links an `advise` job, the binding's reasons carry the answer and its evidence.

## 6. Open questions

None. The three of v0.1 are settled: the debugger always writes the one advice (§3.1), it decides what
evidence is enough (§3.5), and stops from before are left alone (§2).
