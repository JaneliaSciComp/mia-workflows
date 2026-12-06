# MIA: one list of states for a buffer and its versions — Spec

**Status:** v0.3 · 2026-12-06 · v0.1 approved by the user 2026-12-05 and built the same day. The user's rulings
(2026-12-05): the service, the page and the docs use the same words; a buffer serves only in the state `serving`;
`idle` is folded into `serving`. v0.2 corrects §3.6 where the build found v0.1 wrong: a serving run does not roll
over whenever it is quiet, so the keeper's retire has a patch of its own, and a carried `idle` pass ends when the
run that takes it over starts. §4 names the fixtures as they are. v0.3 adds §6, the rollout: what an
installation owes by hand, done on dev 2026-12-06.

## 1. Intent

Whether a version of a buffer hands out crops is said today in three vocabularies. The buffer's stage says
`ready` or `idle`. The version's event log says `approved`, `ready` or `idle`. The page says "serving",
"serving, idle" and "the version being served", and translates between the other two (`STAGE_OF` in
`buffers.js`). The steps before serving are split the same way: the event log says `created` and `planned`
where the stage table says `planning` and `plan-review`. A person who reads `ready` in one place and "serving"
in another cannot tell whether they are the same thing, and the rule "consumers draw under `approved`, `ready`
or `idle`" has to be known by heart.

**Goals**

- One list of states. A version's state and a buffer's stage are words of that list, and the service, the
  page, the mirror's labels and the docs use those words and no others.
- A version hands out crops if and only if its state is `serving`.
- Nothing translates one vocabulary into another, because there is one.
- A restart carries the change: no stored row, running workflow or queued activity is lost or refused.

**Non-goals**

- Changing how many versions of a buffer may serve. Several may, as now (§3.4).
- Renaming the keys of a definition (`ready.min_fraction`, `idle.hours`): stored definitions hold them (§5).
- The states of other things that share a word: a cache asset's `ready`, a dataset's `servable` on a version's
  board, a dataset's own stages.
- The 409 and 410 answers a consumer gets, and their wording.

**Anti-goals**

- A version that hands out crops while its state reads anything but `serving`, or one that reads `serving`
  and refuses.
- A word the service stores that the page shows under another name.
- A training run that fails because of the restart that brings this in.

## 2. Approaches

1. **Rename the stored words (picked).** The stage table, the event kinds and the labels take the one list.
   Stored rows are renamed when buffer-api starts, old words that still arrive are taken and stored as the new
   ones, and a running workflow reads a carried old word as the new one. This is how `needs-human` became
   `stopped` (spec overview §3.3), and its helpers (`stage_word`, the mirror's old labels) are extended.
2. **Rename on the way out.** Storage keeps `approved`, `ready` and `idle`; buffer-api and the page show
   `serving`. Nothing is migrated, but the translation this spec removes is kept, moved into the service, and
   every log line, ledger query and test still reads the old words.
3. **Rename and keep `idle` as a state that refuses crops** until a person presses Keep. It satisfies "serves
   only in `serving`", but a training run that pauses for three days is refused when it comes back.

Picked 1 with `idle` folded in, on the user's word.

## 3. Design

### 3.1 The list

A **version's state** is the kind of its newest event. The words, in the order a round passes them:

| State | What it says | A consumer gets |
|---|---|---|
| `planning` | the round resolves the definition into a plan | 409 buffer not approved |
| `plan-review` | the plan waits for *Run* | 409 buffer not approved |
| `sourcing` | the datasets of the plan are being staged | 409 buffer not approved |
| `staged` | nothing more can run now; it waits for *Approve and serve* | 409 buffer not approved |
| `serving` | approved: consumers draw from it | crops |
| `stopped` | its round stopped; its volumes are kept | 409 buffer stopped |
| `retired` | its staged data is released | 410 buffer retired |

A **buffer's stage** is where its workflow stands. It is one of the same words while a round or a version is
what the workflow holds, plus two that no version has: `new` (saved, nothing has run) and `cancelled` (its
last round was cancelled, and that round's version is `retired`).

What changes against today:

| Today | Becomes | Where |
|---|---|---|
| `created` | `planning` | event |
| `planned` | `plan-review` | event |
| `approved`, `ready`, `idle` | `serving` | event |
| `ready`, `idle` | `serving` | stage |

- A stage write writes the version's event under the same word: `STAGE_EVENTS` (`activities.py`) and
  `STAGE_OF` (`buffers.js`) are deleted, not rewritten.
- The stage table's row for `serving` is `("done", {go, revoke, retire, dropped, stop})`. The rows `ready`
  and `idle` and the action `keep` are removed (§3.3).
- `SERVING` in `api.py` is `("serving",)` and `UNAPPROVED` is the four states before it. The rule stays that
  a new event kind is unservable until it is added to `SERVING` on purpose.
- The approve at the staged gate writes one event, `serving`, with the detail `ready` carries today. The
  separate `approved` event is gone: no job runs between the two today, and the approve itself is on record
  as an assessment and as the action's entry. `authorized()` gates this write as it gates the `approved`
  event now.
- `mia-buffers register` writes `serving` once.
- The mirror's stage label is `buffer:serving`. `buffer:ready` and `buffer:idle` join the old names it takes
  off an issue that still has one.

### 3.2 One rule for who serves

`BufferService._serving` answers a consumer by the version's state alone, as the table says. Every other
place that asks whether a version serves reads the same thing: `_served_versions`, the keeper's watch list
(`serving` and `staged`), the refusal of a changed definition while the buffer's stage is `serving`, and the
page's Serve step.

### 3.3 `idle` is folded into `serving`

A version that no training run draws from stays `serving`. Nothing writes `idle`, as a stage or as an event.

- **The keeper sends no `idle`.** It retires a serving version that has gone unused, by one rule:
  `unused since = the later of the version's newest event and the last time a consumer was seen`, and the
  `retire` is signalled once that is longer ago than `idle.hours` plus `retire_after_days` (both from the
  version's config, defaults 72 hours and 365 days). That is when an unused version is retired today. The rule
  is the same for the version the workflow holds and for one a newer round left serving.
- **The workflow** acts on the keeper's `retire` while its stage is `serving`. An `idle` signal that still
  arrives (a keeper pass from before the restart) is dropped where it arrives. It no longer writes an `idle`
  event on a version a newer round left serving.
- **`keep` is removed**: the action, its button, its label and its row in the stage table. It existed to
  answer `idle`. buffer-api refuses a `keep` like any action the stage table does not hold.
- **Nothing asks a person about an unused buffer.** `idle` was a waiting stage, so an idle buffer read `needs
  human`. A serving buffer reads `done` however long it goes unused. The page says when a consumer last drew
  (§3.5), and a person who wants the space back retires the buffer.
- `BufferState.idle_since` and `BufferConfig.idle_hours` stay (wire format); `idle_since` is no longer set.

### 3.4 Several versions may serve, and one of them is the newest

This spec does not change it, and the words now say it plainly. A go from `serving` plans a new version and
leaves the one that serves as it is: a training run that names it keeps drawing. Each version's state is its
own. The older one ends when the keeper retires it (§3.3) or a person retires the buffer.

`serving` on a buffer's row (`GET /subjects/buffer`, a buffer's own row) keeps its name and its meaning: the
id of the buffer's newest version whose state is `serving`, or null. The page calls it the newest serving
version and never "the" serving version (§3.5).

### 3.5 The page

- A version's pill is its state, as the service gives it: `stageOf` and `STAGE_OF` go, and the menu of
  versions, the version's page and the lifecycle line read `latest_event.kind`.
- `steps.js`: `serving` is the Serve step. `statusWord` no longer special-cases it: a buffer whose stage is
  `serving` says `serving`.
- The Serve step opens for a version whose state is `serving`. Its card is titled *This version* and no longer
  "The version being served" or "An earlier version"; when the buffer has a newer serving version the card
  says so with a link to it. Under the id it says when a consumer last drew from the version, or that none
  has (`consumers_seen` of `GET /buffers`).
- The notice about an idle buffer and the *Keep* button are removed.
- The Buffers list's column of the served id is titled *newest serving version*.
- The words' help (`PILL_HELP`, `STAGE_HELP` in `dom.js`) is one line per state of §3.1. A cache asset's
  `ready` is still shown as "cached".

### 3.6 The hand-over

One `mia restart` carries the change: buffer-api starts first, on the new code, and the workers after it.

- **Stored rows** are renamed when buffer-api starts, by the table in §3.1: a buffer subject's stage and every
  version's events. The rename can run any number of times. A version that held `approved`, `ready` and
  `idle` then holds three `serving` events with their own times and details; none is deleted.
- **Writes that still say an old word.** An activity a run scheduled before the restart is carried out after
  it with the input it was scheduled with. buffer-api therefore takes the old words on every route that writes
  a buffer's stage or a version's event, stores the new one, and never returns an old one. `stage_word`
  (`mia_buffers/config.py`) is where the old words are read, for the stage and for the event.
- **Carried state.** A run that began before the restart carries `ready` or `idle` as its stage and may carry
  an open `idle` pass. The run reads the stage as `serving`. A run that takes over an open `idle` pass (after a
  roll-over) ends it with a result that says the version serves; a run that is replayed keeps the pass open, and
  its result is written with the next stage write (a go or a retire).
- **Recorded histories.** Where the new code issues the same commands with other inputs (a stage write that
  says `serving`), a replay does not compare them. Where it issues other commands (no `approved` event before
  the stage write, no stage write on `idle`, no `keep`), the old path stays behind
  `workflow.patched("serving-state")`, so a run whose history holds them replays. A run rolls over only when
  Temporal says its history is long, so a serving buffer's run that was open across the restart may stay on
  the old path for as long as it serves. That path is harmless: the keeper sends no `idle`, the page sends no
  `keep`, and what the run writes under an old word buffer-api stores under the new one.
- **The keeper's retire has a patch of its own** (`keeper-retires-serving`). The old path acted on the keeper's
  retire only after an `idle`, which the keeper no longer sends. The patch is asked only where the keeper's
  retire reaches a version the run never saw idle, so a run from before the restart takes the new behaviour
  the first time that happens and is retired like any other.
- **Timeline entries** written before the restart keep their text and markers. They are the record of what
  was written then.
- **Consumers** notice nothing: a version that served before the restart serves after it, under the same id.

### 3.7 What stays as it is

- The actions other than `keep`, and what each stage accepts otherwise.
- A buffer whose newer round was cancelled or stopped rests at `cancelled` or `stopped` while an older version
  of it is still `serving`. The buffer's stage says where its workflow stands; the menu of versions and the
  row's `serving` say what serves. Giving such a buffer the stage `serving` back needs the workflow to take the
  older version up again, which this spec does not build.
- The keeper's retire of a `staged` version nobody approved for `retire_after_days`.
- Rebuilds, revokes and late datasets: they are about the version the workflow holds, as now.

## 4. Build notes

**Slices.** Slices 1 and 2 are worker-loaded code: one branch, merged onto `dev`, then `mia restart`.

1. **The words in the service and the workflow** (§3.1, §3.2, §3.6): the stage table, `EVENT_KINDS`,
   `SERVING`, the stage write, the approve, `register`, the keeper's watch list, the mirror's labels, the
   rename of stored rows, the old words taken on write, `stage_word`.
2. **`idle` folded in** (§3.3): the keeper's rule, the workflow's `idle`, `keep` and keeper's `retire`, the
   stage table, the action list.
3. **The page and the docs** (§3.5): the modules, `guide.html`, `architecture.html`, `docs/development.md`,
   `README.md`, `AGENTS.md`, and a note in the buffer-flow spec that §3.7's "at most one version serves" is
   not what runs.

**Tests.**

- Every state of §3.1 against `_serving`: only `serving` answers with crops, each other with its line of the
  table. A kind that is not in the list is refused by the event route.
- The rename of stored rows: a ledger with every old word comes out with none, twice in a row.
- An old word on the stage route and on the event route is stored as the new one.
- The replay fixtures pass unchanged where only inputs differ. `buffer_history_d.json` (ready, idle, a keep,
  retired), `buffer_history_r.json` (idle, then a go) and `buffer_history_k.json` (the staged gate and its
  approve) replay through the patched path, as does any other fixture with an `approved` write. The first two
  can no longer be recorded and are replayed only. One new fixture, `buffer_history_serving.json`, records a
  round to `serving`, a refused `keep` and the keeper's retire on the new path.
- The keeper: a serving version unused for less than `idle.hours` plus `retire_after_days` gets nothing; one
  unused for longer gets `retire`; a consumer seen in between resets it; no `idle` is ever signalled.
- A run that carries the stage `idle` and an open `idle` pass comes up `serving` with the pass ended.
- The page: no module names `ready`, `idle`, `approved`, `created` or `planned` as a buffer's or a version's
  state; the Serve step opens for `serving` alone.

**Check after the restart** (dev): every version that answered crops before answers them after; `GET
/buffers` and `GET /subjects/buffer` hold none of the old words; Temporal shows the same running workflows and
no failed workflow task.

## 5. Calls made while writing this

These are mine, not the user's, and each can be overturned.

- **`keep` is removed** rather than kept as a way to reset the retire clock. A consumer that draws resets it,
  and a year is long.
- **The retire clock is unchanged** (`idle.hours` + `retire_after_days` of no consumer), so `idle.hours` keeps
  a use and no buffer is retired earlier or later than today.
- **A definition's keys `ready` and `idle` keep their names.** Renaming them means the grammar takes both
  spellings for as long as a stored definition holds the old one, and no state is read from them.
- **`plan-review` and `planning` are the event words**, not `planned` and `created`: the stage table's words
  are the ones a person already reads on the page.
- **A buffer may rest at `cancelled` while an older version serves** (§3.7). It is the one place where a
  buffer's stage and "a version of it serves" still differ, and it is said on the page by the versions' own
  states.
- **Old events are renamed in place**, not collapsed: three `serving` events in a row are odd to read but lose
  nothing.

## 6. Rollout

The same steps for every installation, whether it runs from a working checkout or from releases. No order with
the harness: nothing in it reads a buffer's state. Rounds need not be paused.

**Before.** Note the running workflows of each namespace, and each version's state from `GET /buffers`: the
versions that read `approved`, `ready` or `idle` are the ones that serve.

1. **Put the new code in place and restart**: the checkout and `mia restart`, or `mia release <tag>`, which
   restarts. buffer-api starts first and renames its stored rows (§3.6); nothing is run by hand for that.
2. **Create the labels**: `mia exec mia-buffers init-labels`. It creates what the buffers issue repo lacks
   (`buffer:serving`, and `buffer:stopped` where an installation never had it) and leaves the others alone.
3. **Delete the three old labels** from the buffers issue repo, each after a look at what carries it:
   ```
   gh issue list -R <buffers repo> --state all --label buffer:ready
   gh label delete buffer:ready -R <buffers repo> --yes
   ```
   and the same for `buffer:idle` and `buffer:needs-human`. Deleting a label takes it off every issue. An issue
   that carried one gets its stage's label when the mirror next copies an entry of its subject; until then it
   has none, which nothing reads.

**After.**

- Every version that served before reads `serving`, and `GET /buffers` and `GET /subjects/buffer` hold none of
  `needs-human`, `ready`, `idle`, `approved`, `created`, `planned`.
- The same workflows run in each namespace, none with a failed workflow task.
- The page opens a buffer with a serving version: its menu of versions says `serving`, the Serve step opens.
- The keeper's next run completes and retires nothing that a consumer drew from within `idle.hours` plus
  `retire_after_days`.

**Way back.** The rename is not undone by going back to earlier code, which reads `serving` as no state it
knows: no version would serve. Going back means restoring a ledger copy from before the restart (buffer-api
keeps timed copies under `<state_dir>/backups`), which loses what the ledger was told since.
