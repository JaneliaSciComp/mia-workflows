# MIA: a broken record is fixed in the catalog — Spec

**Status:** v0.2 · 2026-12-11 · v0.1 approved 2026-12-11; v0.2 says how the App reaches the catalog (§6) and
names two limits found while planning (§9). Plan: [record fixes](../plans/2026-12-11-record-fixes.md). The direction is the user's (2026-12-11): what the
debugger finds wrong in a dataset's catalog record goes to the catalog as a pull request; the catalog's
maintainer reviews and merges it by hand; the dataset is run again once the fix is merged; no limit on how many
are open; any field of the record can be fixed. Rests on the [advice step](2026-12-04-advice-step.md) and
[cleaner](2026-11-15-cleaner.md) specs, and on the stop reason a round writes (`waits_for`,
`docs/development.md`).

## 1. Intent

A dataset's catalog record is sometimes wrong: a download link that serves a stub, a file list that is
incomplete, class names the record leaves empty. The debugger often finds the right value. Today it can only
write that value into the dataset's timeline and stop, and a person then copies it into the catalog by hand
and presses Restart.

The debugger's finding becomes a pull request against the catalog, with the evidence for it. The catalog's
maintainer merges it, and the dataset runs again by itself. Nobody on this installation has to do anything in
between, and every other user of the catalog gets the corrected record too.

## 2. What happened

`marburg-macrophage-cells-nuclei-fluorescence`. The record's `data.download_url` serves 1,110 bytes of a
196,880,077-byte archive. On 2026-12-08 the debugger found the link that serves the whole file, reached from
one of the record's own evidence URLs, and read the raw images and the masks through it. A binding may only
use links the record names, so the round stopped. Over the next three days five more agent jobs restated the
finding, and the dataset still waits for a person to paste one URL into the catalog.

## 3. Goals, non-goals, anti-goals

**Goals**

- The debugger can correct any field of the record that the catalog's schema has.
- Every changed field comes with a reason and with evidence a reviewer can check.
- While the dataset waits for the catalog it reads `needs catalog`, a status of its own. The person who has
  to act is outside this installation, so it is neither `needs human` nor `in repair`.
- The dataset is run again, from the beginning, as soon as a round can read the fix.
- One pull request per record. A later finding about the same record goes into the open one.

**Non-goals**

- Merging automatically. A person at the catalog merges.
- Limiting how many pull requests are open.
- A problem nobody has a fix for. With no value that evidence supports there is nothing to propose, and the
  dataset reads `needs human` as it does today.
- A fix the catalog's schema cannot hold (a login cookie, a host's quirk). Those stay with the snippet, the
  binding or a person.
- Answering a reviewer's comments on a pull request. A person does that for now.

**Anti-goals**

- A round that uses a correction before the catalog has accepted it. The rule that a binding uses only the
  record's own URLs stays whole.
- A second home for corrections. No file or table on this installation overrides a record.
- A value the debugger made up. A field changes only on evidence.
- A pull request that touches lines it has no reason to touch.

## 4. Approaches

**A. The round files the fix and the repair agent waits for it (chosen).** The debugger writes the fix, the
round's worker checks it and opens the pull request, the dataset rests, and the repair agent watches the pull
request and restarts the dataset on the merge. It reuses autodev's GitHub client, the stop reason and the
repair agent's cases.

**B. The round stays open and waits itself**, as it waits for a snippet pull request. Rejected: a round pins
its record when it starts, so going on after the merge would swap the record inside a round, which Resume
forbids; and rounds would stay open and read `working` for days.

**C. The repair agent's diagnosing agent writes the fix.** Rejected: that agent reads only and reaches no
network, so it cannot test a link. It would guess at what the debugger has already checked.

The user picked A on 2026-12-11.

## 5. Design

### 5.1 The debugger writes the fix

The debugger's workspace holds `record.yaml`, which is the round's own rewrite of the record and not the
catalog's text. It also gets two files from the catalog:

- `record.catalog.yaml`: the record's file as the catalog has it, byte for byte. It is taken from the fix
  branch when the record has an open pull request of ours, so that a new fix builds on the one already
  proposed, and from the commit the round pinned otherwise.
- `record.schema.json`: the catalog's schema at the commit the round pinned.

When the debugger finds a field of the record that is wrong or missing, and has evidence for the right value,
it does two things.

1. It copies `record.catalog.yaml` to `record.fixed.yaml` and changes only the lines the fix needs. It adds
   no comments and reformats nothing.
2. It lists the changes in `outcome.json` under `record_fix`, one entry per changed field:

       "record_fix": [
         {"field": "data.download_url",
          "why": "the old link serves 1,110 bytes of a 196,880,077-byte archive",
          "evidence": ["harness describe on the old link: size 1110",
                       "harness describe on the new link: size 196880077, same gzip header",
                       "https://open.uni-marburg.de/server/api/core/items/964313fc-…: lists this file, same size"]},
         {"field": "provenance.evidence_urls", "why": "the new link is added", "evidence": []}
       ]

   A field is a dotted path into the record, with list positions as numbers (`technical.arrays.1.classes`).

The prompt (`prompts/advise.md`) says what counts as evidence: a page the debugger fetched, a file it read, a
harness command it ran. A new link is proven by reading through it. A value the debugger cannot support is
not written.

Both outcomes can carry a fix. With `blocked` and `waits_for: record` the round cannot pass until the fix is
merged. With `rerun` the debugger has answered something the record leaves open and the round goes on with
its advice, as today; the fix is filed in passing and nobody waits for it.

Only the debugger writes fixes. The match agent still stops on what a record leaves open, and the next
round's debugger looks at it.

### 5.2 The worker checks the fix

A new activity of the dataset worker, `propose_fix`, reads the two files as untrusted output and refuses the
whole fix unless all of this holds:

- `record.fixed.yaml` parses to a mapping and is no larger than a record may be (256 KB).
- The parsed record differs from the one in `record.catalog.yaml`, and `id` and `schema_version` are
  unchanged.
- Every field that differs is covered by a `record_fix` entry, the entry itself or one above it in the
  record. A change with no reason refuses the fix.
- The text carries nothing the parsed record does not: no comment and no second document. A reviewer, and
  the catalog's own agents, read only what the record says.
- The record on the catalog's `main` is still the one the round pinned. If someone changed it meanwhile, the
  fix is dropped; the dataset is run again for the changed record anyway.
- The catalog has not declined this fix. When the branch already holds exactly this text and its newest
  pull request was closed without a merge, nothing is filed again: the entry names that pull request, and
  the dataset reads `needs human`. A different fix for the same record is filed.

The worker does not validate against the schema. The catalog's own required check does, on the pull request,
and it applies rules this installation does not know. The schema is in the debugger's workspace so that it
writes a record that passes.

`why` and `evidence` are cut to a length and neutralized before they go to GitHub.

### 5.3 The worker files the pull request

In the same activity, where the installation files fixes (`github.catalog_fixes: true`; default off):

- The branch is `mia/fix/<record id>`, made from the head of `main` when it does not exist. One branch per
  record is what makes one pull request per record.
- The record's file is committed there with the debugger's text. A branch that already holds exactly this
  text gets no commit.
- A pull request is opened when the branch has none open. Its title names the fields and the dataset; its
  body lists each changed field with the old value, the new one, the reason and the evidence. A fix that
  goes onto a branch whose pull request is open adds a commit, and the same list for its fields as a comment:

      Fix data.download_url: THP-1 macrophage cells and nuclei (fluorescence)

      data.download_url
        was  https://data.uni-marburg.de/bitstream/handle/dataumr/231/synmikro_macrophages.tar.gz
        now  https://open.uni-marburg.de/server/api/core/bitstreams/3e41ba1e-…/content
        why  the old link serves 1,110 bytes of a 196,880,077-byte archive
        evidence
          - harness describe on the old link: size 1110
          - harness describe on the new link: size 196880077, same gzip header
          - https://open.uni-marburg.de/server/api/core/items/964313fc-…: lists this file, same size

      provenance.evidence_urls
        added  https://open.uni-marburg.de/server/api/core/bitstreams/3e41ba1e-…/content

- The catalog is public. The body names no host, path or page of this installation.

The activity can run again: it finds the branch and the pull request by name. Its result is a small wire
dataclass: the pull request's number and URL and the fields changed, or the reason the fix was refused.

An installation with `catalog_fixes` off does everything up to the commit and says in the timeline what it
would have proposed. Dev runs that way.

The branch is in the catalog repository itself. A pull request from a branch of a fork against the catalog
is not built: it would need a second repository setting and the App's rights on both.

### 5.4 What the round does

After it reads the debugger's outcome, a round whose debugger left a fix runs `propose_fix` (behind a
`workflow.patched` guard, with a new replay fixture).

- **The round cannot pass** (`blocked`, `waits_for: record`). The stop's entry ends with a line
  `**Proposed to the catalog:** [#N](…): data.download_url, provenance.evidence_urls`, and the stage write
  puts the pull request's number into the subject's data (`fix_pr`) beside `waits_for`. Like `waits_for`, it
  rides on the round's state and every other stage write empties it.
- **The round goes on** (`rerun`). The same line goes into the pass's result. Nothing waits.
- **The fix was refused.** The entry says why. The stop is what it is today: the dataset waits for its
  record and reads `needs human`.

### 5.5 What the repair agent does

A stop that waits for its record is the rule `record gap` already. Its plan depends on `fix_pr`.

- **No pull request.** As today: the case says the record needs a correction and ends, the dataset reads
  `needs human`, and it is run again when the record changes at a catalog sync (`_record_changed`). Nobody
  at the catalog has been told anything, so a person here has to look.
- **A pull request.** The plan is `await_fix`, then `go`. Each pass the agent reads the pull request:
  - merged: the step is done and the next one follows.
  - closed without a merge: the case ends, and the dataset reads `needs human` with the last comment a
    person left on the pull request.
  - its required check failed: the case ends the same way, naming the check.
  - open and untouched for `repair.fix_days` (default 14): the case ends, saying nobody has answered. From
    then on a person here has to chase it or shelve the dataset, so it reads `needs human`.

**A downloaded record waits once more.** A round reads a record from the catalog's `main` only when the
catalog's downloaders never fetched it. For a downloaded record, about 100 of 2,400, a round pins the record
at the commit of the download, so that the record describes the files on disk. A Restart after the merge
would read the old record and stop the same way. Pinning does not change. The plan for such a record has
one more step between the two, `await_download`: the agent waits until the catalog's downloads state names
a commit at which the record holds the fix, and only then sends the `go`. The same limit applies.

The agent's other rules hold as they are: no `go` to a subject a person acted on since the case opened, and
a service finding first.

### 5.6 The status `needs catalog`

A status says who moves the subject next (`status_of` in `mia_buffers/api.py`). While a case waits at
`await_fix` or `await_download`, the one who moves it is the catalog: its maintainer, who merges, or its
downloaders, which fetch the files again. Nobody on this installation can do either.

- The case says what it waits for in its data while its step is one of the two (`awaits: catalog`), and
  buffer-api reads the status from that, as it reads `in repair` and `needs human` from a case today. The
  dataset stays at the stage `blocked`: there is no new stage and no flag on the subject.
- `needs catalog` joins the list of statuses, its help text says what it means, and the Overview gets a
  section for it beside *needs human* and *in repair*.
- A preparation request follows a dataset that reads `needs catalog`, as it follows one `in repair`: the
  request stays open, and is done once the dataset is prepared.

What a person sees:

    marburg-macrophage-cells-nuclei-fluorescence            needs catalog
    Repair agent: waits for the catalog to merge pull request #3040 (data.download_url)

The line is the case's own text, shown where a case's text is shown today.

## 6. What the catalog has to allow

- This installation's App installed on the catalog repository with write access to contents and pull
  requests, so that it can push `mia/fix/…` branches. Until then `catalog_fixes` stays off. The catalog is
  another organisation's: its owner installs the App on that one repository (`docs/github-app.md`,
  Installing it on a repository of another organisation), and the App has to be one other accounts may
  install.
- An App has one installation per organisation, each with its own tokens. The worker finds the catalog's
  installation by asking GitHub for the repository's; nothing about it is configured.
- Nothing else. A branch named `mia/fix/…` triggers only the catalog's `validate` check, which validates the
  whole catalog against the schema. The labelling, auto-merge and branch clean-up workflows act on
  `claude/dataset/…` and `claude/maintainer…` branches only.

## 7. Left to the builder

- How the worker tells that the text carries nothing the parsed record does not.
- The two new calls of the GitHub client: a branch made from another branch's head, and a commit that
  replaces an existing file.
- The exact cuts of `why`, `evidence` and the quoted comment.
- Whether the merged branch is deleted by this installation or left to the catalog.

## 8. Build and rollout

1. The prompt, the schema in the workspace, and `read_debug` keeping whether a fix was left.
2. `propose_fix` with its checks, and the two GitHub calls, tested against a fake repository.
3. The round: the activity behind its patch, the entry line, `fix_pr` in the subject's data.
4. The repair agent: `await_fix` and the four ways it ends, and `await_download`, each a test.
5. The status `needs catalog`: `status_of`, the request's follow rule, the page's pill and Overview section.
6. Docs: `docs/development.md`, a new rule in `AGENTS.md` and the status in its rule about who needs a human.
7. Live check on dev with `catalog_fixes` off: restart the Marburg dataset and read what it would propose.
   Filing, the merge and the restart are checked where the App can write: on the catalog itself, or on dev
   with `github.catalog_repo` set to a fork that dev's App is installed on, where the pull request, its merge
   and the restart all happen inside the fork.

## 9. Decisions

The user's, 2026-12-11:

- Corrections go to the catalog as pull requests; the catalog's owner asked for that form.
- A person at the catalog reviews and merges each one. Automation is a later question.
- No limit on how many are open.
- Any field of the record may be fixed.
- Approach A.
- A downloaded record's fix is filed and pinning does not change.
- A dataset that waits for someone outside this installation does not read `needs human`: it gets a status
  of its own.

Proposed with approach A and not objected to:

- A fix found in passing, in a round that can go on, is filed too.
- A problem with no known fix stays `needs human`.
- Filing is a setting per installation.

The builder's calls, open to correction:

- The debugger edits the record's text, and the worker commits that text. Rewriting the file from parsed
  data would change unrelated lines in most records: of 41 sampled, 24 do not come back the same from the
  catalog's own writer.
- The worker checks trust (what changed, and that each change has a reason); the catalog's check decides
  validity.
- The restart follows the merge, read from the pull request, not the next catalog sync.
- A fix whose record changed on `main` meanwhile is dropped, not rebased.
- The limit on an unanswered pull request is 14 days.
- A later fix for a record with an open pull request adds to it: the debugger edits the branch's text.
- A fix the catalog closed without merging is not filed a second time.
- A preparation request stays open while one of its datasets waits for the catalog.
- The new status is called `needs catalog`, beside `needs human`, and holds for both waits: for the merge
  and for the download. `in repair` stays for what the repair agent itself is doing.
- A downloaded record is run again by itself once its download catches up with the fix.
- After 14 days with no answer from the catalog the dataset reads `needs human`.
- No pull request from a fork against the catalog.
- A fix that would move the record's file is not filed. The catalog keeps a record at
  `datasets/<dimensionality>/<first modality>/<id>.yaml`, so a change to either of those two fields is a
  move. The entry says so and the dataset reads `needs human`. Moving the file is a later step.
- A case that waits for the catalog takes none of the repair agent's places for cases in work
  (`repair.max_parallel`): with no limit on open pull requests it would otherwise stop every other repair.
