# MIA: the advice step — Spec

**Status:** v0.1 · 2026-12-04 · draft, not approved. The direction is the user's (2026-12-04): a dataset that is
run again gets its advice from an agent that reads the history, never from a person. What is marked *call* is the
author's. Rests on the resume-restart spec and the overview-and-needs-human spec.

## 1. Intent

A dataset that stopped is run again by a person's Restart, by the repair agent, or by the debugger. Only the
last two can tell the next round what to do differently, and each knows half: the debugger reads one failed
round and can probe the data, the repair agent's diagnosis reads the whole timeline and cannot. A person's
Restart tells the next round nothing unless the person types a note, so the round repeats what stopped it. And
a round whose match agent stops on a question the record leaves open (how a file's vertex lists split into
outlines, which plane of a mask is which organelle) is looked at by no agent at all: it rests until a person
reads the deposit and answers.

Both are work an agent can do. The deposit's readme and its files usually hold the answer, and the timeline
says what was tried. One agent, the debugger, does it at two moments: after a round stops, as now, and before a
round's match whenever the dataset has been run before.

## 2. Goals, non-goals, anti-goals

- **Goal:** every round that matches on a dataset with earlier rounds has advice written by an agent that read
  those rounds, whoever started it.
- **Goal:** a match that stops `blocked` on a question gets a debugging cycle, as a failed round does. The
  debugger answers the question from the deposit, with its evidence, or says what it tried and what a person
  would have to supply.
- **Goal:** an agent can read a deposit's documents: `harness describe` gives the text of a text file and of a
  `.docx`.
- **Non-goal:** correcting the catalog record. An answer lives in the timeline and in the binding's reasons.
- **Non-goal:** buffers and requests. A request passes its choice to each dataset, which gets the step there.
- **Non-goal:** a round that resumes an open snippet pull request. autodev is at work there and its issue holds
  the history.
- **Anti-goal:** an answer with no evidence. A guess that passes verify is worse than a stop.
- **Anti-goal:** a new stage, status or flag. The step is a job of the `matching` pass and of `debugging`.

## 3. What changes

### 3.1 One agent, two moments

| When | Today | With this spec |
|---|---|---|
| A round **failed** | debugger reads that round, reruns with advice or stops `blocked` | the same, and it also reads the history (§3.2) |
| A match stopped **`blocked`** on a question | the round rests `blocked` | a debugging cycle, as for a failure. Not when the block names hosts to approve: only a person's click approves a host |
| A round **matches**, the dataset has earlier rounds, and its go is not the debugger's | the match agent reads the go's note if the repair agent wrote one, else nothing | the debugger runs first, as job `advise` of the `matching` pass, and writes the match agent's `advice.md` |

The debugger's own go skips the third row: it has just read the same history. A repair agent's or a person's
note on a go is part of the history the debugger reads; what it writes is the one advice the match agent gets
(*call*: one voice, so two advices never disagree).

`limits.debug_cycles` bounds the cycles as today: a round the debugger started whose match blocks again rests
`blocked`. That stop is the case a person is for, and the debugger's entry says what was tried.

### 3.2 What the debugger reads

Its workspace holds what it holds today, and `history/`:

- `history/timeline.md`: the dataset's timeline as its page shows it, oldest first, the most recent 100 KB:
  stage starts and results, actions with their actor and note, the crop judge's assessments, the repair
  agent's entries.
- `history/<round>/<job>/`: for the three rounds before this one, what `round/` holds for a failed round (each
  job's reports, its agent's answer, the ends of its output), earlier debuggers' `outcome.json` among them.

All of it is read as untrusted, cut to size and cleaned of credentials, as `round/` is. The prompt says so.

### 3.3 What it writes

`outcome.json`, as today (`DebugResult` is unchanged):

- `rerun` with `advice`: before a match this means "match, with this advice". The advice names what earlier
  rounds tried and why each stopped, what to do instead, and each answered question with its evidence.
- `blocked`: no round can pass. Before a match the round ends `blocked` with the diagnosis and what it needs.
- Nothing readable, or the job fails: before a match the round matches without advice (*call*: advice is help,
  never a gate; the pass's result says the adviser did not finish).

### 3.4 Answering a question

The prompt gains a section. A question the record leaves open is answered only by:

- **a document of the deposit** that states it (readme, data descriptor), quoted with its address; or
- **a measurement** over the files: `describe` on at least ten files of the set, or all when fewer, with the
  numbers ("594 of 624 files hold one header row and one closed polygon; 17 hold two or three, each starting at
  a header row"), or `describe --binding` on a draft binding's arrays.

An answer goes into `advice` as: the question, the answer, the evidence. The match agent binds accordingly and
repeats it in the binding's `reasons`, which the timeline shows. A document and a measurement that disagree, or
a measurement that is mixed, is `blocked` naming both.

The match prompt changes in one place: a point `advice.md` answers with evidence is not open.

### 3.5 The harness reads documents

`harness describe <address>`:

- a text file (what `describe` calls `unknown` with `text` today, which keeps 300 characters): `format: text`,
  its `text` up to 256 KiB, `truncated` when cut, `lines`;
- a `.docx`: `format: docx`, its paragraphs as `text`, same cap (zipfile and the standard XML parser).

PDF is left out: the harness environment has no PDF library. It is added with the first dataset whose answer
is in one.

### 3.6 The repair agent

Its rule "record gap" gives up today. With §3.1 a new stop of that kind has been through the debugger before the
repair agent sees it, so giving up is right, and its `needs` text quotes what the debugger needs. A stop no
debugger has looked at (one from before this spec) gets one `go` from the rule, which the advice step then
takes. Whether a debugger looked is a typed field of the stop's entry (`debugged`), written with the stage
write, never read from its prose.

## 4. What it costs, and what stands without a person

- One more agent job per restart of a dataset with history and per blocked match, under the debug job's time,
  byte and budget limits.
- An agent's answer to an open question stands with no person's approval. What checks it: the evidence rule
  (§3.4), the crop job and verify, and the crop judge, which sees the crops and the binding's reasons. A person
  can still reject the saved set.
- The catalog record stays as it is. Another installation that reads the same record answers the question
  again.

## 5. Build and rollout

1. **Harness** (mia-snippets): `describe` for text and `.docx`, with tests. Deploys first.
2. **Workflows:** `prepare_debug` writes `history/`; `prepare_advise` / the `advise` job in `_match`
   (`workflow.patched("advise-before-match")`); the cycle for a blocked match
   (`workflow.patched("debug-blocked-match")`, `MatchResult.hosts` added with a default); the prompts; the
   `debugged` field and the repair rule. Replay fixtures re-recorded; a test per row of §3.1, and the repair
   rule's test named after its incident.
3. **Live check:** Restart a dataset that rests on a record gap whose answer its files hold; the round's
   `matching` pass links an `advise` job, the binding's reasons carry the answer and its evidence.

## 6. Open questions

1. §3.1 *call*: the debugger's advice replaces a repair agent's note instead of standing beside it.
2. §3.4: is ten files the right floor for a measurement, and may an answer rest on a measurement alone when a
   document is silent?
3. §3.6: one `go` for old record-gap stops, or leave those to a person's Restart?
