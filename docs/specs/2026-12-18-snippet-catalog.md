# MIA: the snippet catalog as it grows — Spec

**Status:** draft v0.3 · 2026-12-18 · not approved; nothing is built. The question is the user's (2026-12-18): the
snippets repository holds several hundred snippets now; how does that scale, how are snippets matched, and what
should change. This spec records what was measured that day (§2), weighs a review by Codex the user passed on (§3),
and says what to build (§4) and what to leave, with what would reopen each (§5). Choices that are the author's and
open to the user are marked *call* and gathered in §8. v0.2 takes in a reading against the code by a second
agent: which activities already keep off the loop (§4.2), who makes the link (§4.1), what "superseded" means for
the rule and what a snippets issue names (§4.3), and the fallback if a linked catalog cannot be searched (§6).
v0.3 takes in a second review by Codex, each point checked against the code: a catalog is complete or absent
(§4.1), a round prepared before the restart runs after it (§4.1), what the lineage rule stops and what it does
not (§4.3), what rules a reader out (§4.4), and what the ranking test measured (§2).

## 1. Intent

A round that needs a reader finds the one that exists, at the cost it has today, however many snippets there are.
Starting two hundred rounds at once does not stall the worker. A new snippet builds on the newest version of the
reader it replaces, where that version is known when the snippet is tested.

Nothing is added that has to be operated or kept in step by hand: no search service, no index a person maintains,
no second description of a snippet beside its `snippet.yaml`.

## 2. What was measured

On the dev installation, 2026-12-18: the snippets repository at the commit dev's harness checkout holds, the
registry's dataset rows, the bindings of prepared datasets, and the job records of match and autodev jobs. Costs
are the job records' `cost_usd`.

**How a match finds a snippet.** A match agent's workspace gets `catalog/<name>.yaml`, a copy of the
`snippet.yaml` of every snippet that is neither withdrawn nor superseded (`visible_snippets`). `prompts/match.md`
tells the agent to read them all. It cannot: they are 1.26 MB. In the 905 matches since 13 December the agent
listed the directory, chose candidates by name, searched the descriptions for words (`grep`), opened 4
descriptions at the median (10 at the 90th percentile) and then tried bindings with `harness smoke`.

| | |
|---|---|
| Snippets in the repository, offered to a match | 547, 502 |
| Median cost, turns and time of a match with about 25 snippets on offer (17 November, 180 matches) | $0.82, 11.5, 1.0 min |
| The same with 300 to 430 on offer (13 and 14 December, 884 matches) | $1.12 to $1.15, 16 to 17, 2.2 min |
| Prepared datasets, and the snippets their bindings name | 979, 389 |
| Snippets that read exactly one prepared dataset | 272 |
| Prepared datasets read in full by the 25 most used snippets, by the 100 most used | 45 %, 69 % |
| First match of a dataset since 13 December (667): matched, needs a snippet, blocked | 55 %, 17 to 19 %, 22 to 24 % |
| A new snippet (310 autodev issues): median cost, agent time, issues done in one round | $7.60, 19 min, 284 |

The prompt grew over the same weeks, so the catalog explains only part of the rise in a match's cost.

**What a round start costs the worker.** `_agent_inputs` (`mia_data/activities.py`) reads and parses every
`snippet.yaml` of the pinned snapshot and writes the visible ones into the workspace, on the worker's event loop:
about 3 s a call (read 0.6 s, parse 1.1 s, write 1.5 s; note of 2026-12-16). A request that opened 200 rounds
blocked the loop for eight minutes; 269 workflow tasks failed or timed out in that time, and every round went on
afterwards. `_check_binding` parses the same files again, and so does the binding check of `mia_data/cli.py`;
the save step reads `WITHDRAWN.yaml` on the loop.

**Where two snippets do one job.**

- Six snippets have two successors each, and each of the six leaves two or three newest versions on offer. Each
  reads what the replaced one reads plus its own variant, and none reads the other's. Two pairs were merged
  within ten minutes of each other on one installation, two were written by two installations, one by hand two
  days after autodev's, and one by autodev four days after the first successor was merged.
- Twenty pairs of offered snippets share over 80 % of the smaller one's code (37 snippets, 7 %). Six pairs were
  written by two installations, six on one installation within a day of each other, eight a day or more apart.
- A snippet request already names what was tried: all 184 `needs_snippet` outcomes since 13 December list at
  least one snippet that was tried, 131 of them two or more, and the list goes into the snippets issue.

**Whether a ranking from the record would find the reader.** For 978 prepared datasets, the text of the catalog
record (titles and descriptions left out) was ranked against each snippet's name, summary, formats, containers
and params with BM25. Of the 895 bindings to a snippet that was not written for the dataset, the snippet was among
the first 5 in 8 %, the first 10 in 13 %, the first 20 in 22 %; its median rank was 143. For a snippet written for
the dataset it was among the first 20 in 81 %. A record says what a dataset is; which reader fits is decided by
how its files are packed, and the agent learns that from `harness list` and `harness describe`.

What this test is: one query per dataset from the whole record, as the first match job of the dataset held it,
ranked against all 547 snippets, the 45 superseded ones among them. It is not a search per array, not one made
after the files were listed, and not one over the offered catalog alone. It says that the record's words do not
find the reader; it does not say what a ranking built on what the agent sees of the files would find.

The scripts behind these numbers are in the local `notes/2026-12-18-snippet-catalog/`.

## 3. The review, point by point

| Codex's advice | Here |
|---|---|
| A. Build the catalog once per commit, share it read-only, use it for binding validation, move the file work off the loop | Taken whole (§4.1, §4.2). It is the fix the note of 2026-12-16 proposed. |
| B. A searchable index and a ranked shortlist of 10 to 20 candidates per array | Not built (§5.1). The ranking that the existing metadata allows puts the right reader in the first 20 for 22 % of reuses; a list that is wrong four times in five steers the agent away. The prompt is corrected to say how the catalog is searched (§4.4). |
| C. Before `needs_snippet`, name the closest readers and why they fail | Holds already; the prompt says it outright (§4.4). |
| C. Before developing, look for a snippet merged since the round's pin | Not built (§5.2). The copies that were written close together were written at the same time: nothing was merged yet to find. What is built is the rule that a new snippet builds on the newest version (§4.3). |
| D. An offline benchmark of candidate retrieval | Run once, by hand (§2). It measures a retriever, and none is built. §5 says which numbers reopen B. |
| No mass consolidation, no retrieval service, keep immutable snippets and the agent | Agreed. |

## 4. What is built

### 4.1 One catalog per snippets commit

The catalog of a commit is built once, beside its snapshot, and every job pinned to that commit reads the same
files.

- `work_root/_catalogs/<sha>/` holds `<name>.yaml` for every snippet a match is offered, byte for byte its
  `snippet.yaml`, and `names.json`: the names a match is offered, the names a tested binding may use, the
  withdrawn names with their reasons, and for each superseded snippet the names that supersede it.
- It is built from the snapshot by one function that any caller may call: under the snapshot's lock, into a
  temporary directory that is renamed into place, and made read-only, as a snapshot is. A caller that finds the
  directory uses it; a temporary directory a stopped build left is removed by the next one.
- **A catalog is complete or absent.** Today a `snippet.yaml` or a `WITHDRAWN.yaml` that cannot be read is left
  out without a word (`read_untrusted` answers None for a missing file and for a failed read alike), which
  costs one call; in a catalog it would stay for the life of the commit and could offer a withdrawn reader. So
  the builder tells the two apart. What the commit holds decides, the same in every build: a directory under
  `snippets/` whose `snippet.yaml` is absent or not a regular file is no snippet. A read that fails of a file
  that is there, of a `snippet.yaml` or of `WITHDRAWN.yaml`, fails the build: nothing is renamed into place and
  nothing is kept in the process. The activity fails and Temporal runs it again, as it does any activity; the
  builder has no retry of its own. *Call:* a `snippet.yaml` that does not parse is offered as it is and
  supersedes nothing, so that the head of a pull request with a broken file fails its own test and not the
  catalog of its commit; CI keeps such a file from the main branch.
- The step that submits a match or a debugger job sees that the catalog of its commit exists, as it makes the
  snapshot for a smoke or a crop job today. The job's command removes whatever is at `catalog` and makes it a
  link to the commit's directory, beside the `snapshot` link it makes today (`_agent_job`); the job mounts the
  directory read-only and Claude Code is given it beside the snapshot. The activities that prepare a workspace
  write no catalog. So a workspace the code before prepared, with a directory of copies at `catalog` and no
  catalog built for its commit, is submitted after the restart like any other: `ln -sfn` alone would put the
  link inside that directory.
- The worker reads `names.json` through one function, kept per commit in the process and run in a thread; it
  builds the catalog where there is none. `_check_binding`, the save step's withdrawn check, `adopt_pr_binding`
  and the binding check of `mia_data/cli.py` ask that function, also for the head of a pull request. Only the
  builder of a catalog parses the `snippet.yaml` files.
- A catalog is 1.3 MB beside a snapshot of 21 MB. Nothing removes either.

No workflow changes: the same activities run in the same order with the same results.

### 4.2 The workspace builders keep off the loop

The file work of the activities that build an agent's workspace runs in a thread: `prepare_match`,
`prepare_advise` (with `_catalog_text`) and `prepare_debug`, each through `_agent_inputs`, and `propose_fix`.
`share_evidence` copies in a thread already. With §4.1 a round start writes no catalog file where it wrote five
hundred.

*Call:* the other activities with a file read or write of their own on the loop (the note of 2026-12-16 counts
nineteen in all) stay as they are until a measurement names one.

### 4.3 A new snippet builds on the newest version

A new snippet may not supersede a snippet that already has a successor which is not withdrawn: it supersedes
the successor. Those are the names `visible_snippets` hides for a successor today, so the rule has no definition
of its own. A withdrawn snippet with no such successor may be superseded: that is how a withdrawn reader is
replaced. Where a snippet has several newest versions (the six forks), superseding one of them passes.

What the rule is for: 38 of the 45 superseded snippets are still named by the bindings of prepared datasets,
and a rework of such a dataset asks the developer to supersede the binding's reader, which forks it. Of the six
forks of §2 the rule would have refused one when its head was tested (the one written four days after the first
successor), and the one written by hand at the pull request to the prod repository. It stops a fork that is
known when a snippet is tested; it does not make forks impossible.

- **mia-snippets, `ci/check_pr.py`:** a pull request fails when a snippet it adds names in `supersedes` a
  snippet the base does not hold, or one that a snippet of the base which is not withdrawn already supersedes
  (the message names the offered snippets that descend from it), or when two snippets it adds supersede the
  same one. `SPEC.md` §1 states the rule. This covers pull requests written by hand and the one that takes work
  to the prod repository.
- **mia-data, `adopt_pr_binding`:** the head of an open pull request that breaks the rule against the base
  branch as it stands fails its test, as a wrongly named snippet does, and the developer is told which snippet to
  supersede. How the worker learns the base's lineage (the catalog of the base's head, §4.1) is the builder's.
- **mia-data, `open_snippet_issue`:** an issue that asks for a snippet to supersede a binding's reader (a
  reviewer rejected its crops) names the newest versions of that reader at the round's pin, from `names.json`,
  where the reader has any. The newer reader is not tried on the dataset first: a person's Restart matches
  among the offered snippets.
- A snippet that became superseded after the round's pin is found by the check alone: the head fails once and
  the developer builds on the newer one. That costs one more developer round in those cases.
- The six forks that exist stay. Each newest version is a valid reader, and a later snippet may supersede several
  (`supersedes` takes a list).

Known limits, accepted:

- Two pull requests that both pass still fork when the second head was last tested before the first was merged.
  That can be days: a set may wait that long for its review, and nothing tests a head again when the base
  moves. The two pairs merged ten minutes apart are this case.
- A merge of the prod repository's `main` into a fork brings whatever the two installations each wrote, and
  work on the snippets `dev` branch reaches the fork's `main` by a merge with no pull request.
- The rule is about lineage. Nothing checks, today or with it, that a successor reads everything the snippet it
  hides reads; a successor that does not is withdrawn, which puts the hidden reader back on offer.

The first two show in the count of §2 when it is taken again.

*Call:* both places. The check in CI alone would cover every pull request, but it runs when a head is pushed and
says nothing to autodev's developer; the check in `adopt_pr_binding` runs against the base as it is when the head
is tested and reaches the developer as a failed test.

### 4.4 The match prompt says how the catalog is searched

`prompts/match.md`:

- In place of "read `catalog/*.yaml`": the catalog holds one description per snippet, too many to read. Search
  them for what the files are (the format, how they are packed, how the annotation is written), open the ones
  that could fit, and read their README and examples in `snapshot/`. A name is an identity: `summary`,
  `formats`, `containers` and `params` say what a snippet reads, and a snippet named for a zip often reads plain
  URLs too.
- In the `needs_snippet` outcome: `tried` holds, for each array no snippet reads, the closest snippet and what
  rules it out: the smoke error it gave, what it presented that the record contradicts (`harness describe` and
  `smoke.json` give the axes: one time point of a series, frames read as `z`), or what its description says it
  does not read. Never its name alone. A reader that passes smoke can still be the wrong one, and a format a
  description plainly leaves out needs no read over the network to be ruled out.

No worker check is added: the agent does this today in every case measured.

## 5. What is not built, and what reopens it

1. **An index file or a ranked shortlist.** A match costs what it cost with a twentieth of the catalog, plus
   about 40 %, and at most the eight near-copy pairs written a day or more apart can be search misses. The list
   of names is 17 KB today and grows by the line. Reopened when the offered catalog passes 2,000 snippets, when
   a match's median cost passes twice today's, or when near-copies written a day or more apart pass 5 % of the
   catalog. The first step then is one line per snippet in a file the agent searches, built with the catalog
   (§4.1), and a comparison of matches with and without it on datasets whose rounds are on record. A ranking,
   if one is tried, is measured per array against the offered catalog, with what the agent has seen of the
   files.
2. **A second match before a snippet is commissioned.** It costs a match for every request and finds only a
   snippet that was merged in the meantime. Reopened if the count of §2 shows copies written hours apart, after
   the first was merged.
3. **Embeddings, a vector store, a retrieval service.** Nothing above needs one.
4. **Consolidating the existing snippets.** A merged snippet is never edited, and 38 of the 45 superseded
   snippets are still named by the bindings of prepared datasets.
5. **Tar, rar5 and 7z members in the harness's transport.** 51 offered snippets carry their own reading of these
   archives. The harness holds what every dataset needs (mia-snippets `SPEC.md` §0), and no round fails for the
   lack of it.
6. **Image and annotation snippets apart, or code shared between snippets.** 14 % of the snippets' lines are
   function bodies found in two or more snippets. A snippet costs $7.60 to write; the split is a redesign of
   the reader interface. Reopened by a decision of the user's, not by a number.

## 6. Tests and measurement

- Submitting a match job leaves the commit's catalog built, with one file per offered snippet and `names.json`;
  a second submit for the same commit builds nothing, and two callers that find no catalog at once share one
  build.
- A build in which the read of one `snippet.yaml`, or of `WITHDRAWN.yaml`, fails raises, leaves no catalog and
  nothing kept in the process, and the next call builds it whole. A temporary directory a stopped build left is
  replaced. A directory with no `snippet.yaml` is left out and the build passes.
- A workspace as the code before wrote it, with a directory of copies at `catalog` and no catalog built for its
  commit: the submit of a match job and of a debugger job builds the catalog, and the link step of the job's
  command, run in that workspace, leaves `catalog` a link to it. The replay fixtures cannot show this.
- `_check_binding` accepts and refuses the same bindings as before, for a new match and for a tested binding
  that names a superseded snippet, and never parses a `snippet.yaml`.
- `adopt_pr_binding` fails the head of an open pull request whose snippet supersedes a snippet the base already
  supersedes, names the snippets to supersede, and passes one that supersedes a newest version, a snippet whose
  only successor is withdrawn, or a withdrawn snippet with no successor. A merged pull request is not failed.
- `open_snippet_issue` for a rejected binding whose reader has a successor at the pin names the successor.
- `ci/test_check_pr.py` in mia-snippets: the same cases, a list in `supersedes`, a name the base does not
  hold, and two added snippets that supersede the same one.
- The replay fixtures pass unchanged.
- After the next request that opens a hundred rounds or more on dev: the worker's log holds no `TMPRL1101` for
  those rounds, and the `limits` activity's median latency in the first ten minutes stays under half a second
  (the method of the note of 2026-12-16).
- One match on dev before the merge, to see that the job lists, searches (`Grep`, `Glob`, `grep`) and reads the
  linked catalog inside its sandbox. If a tool does not follow the link, the workspace keeps its copies, written
  in a thread from the commit's catalog: the parse still happens once per commit.

## 7. Order and rollout

1. §4.1 and §4.2 together, on a branch in a worktree, merged onto `dev`, `mia restart`. The Reference gets
   `_catalogs` among the files of the work root in the same commit. Rounds that were prepared before the restart
   are submitted after it as they are (§4.1). The other way is not covered: a worker taken back to the code
   before would submit a workspace prepared without copies, and its match would see no catalog; such a round is
   restarted.
2. §4.4, the same way; it changes only a prompt.
3. §4.3: the CI rule and the `SPEC.md` sentence on the snippets repository's `dev`, merged into the fork's
   `main`; then `adopt_pr_binding`, on a branch here, merged onto `dev`, `mia restart`.

Each step stands alone; none needs a harness change or a new staging version, and no dataset or buffer is
touched.

## 8. Calls open to the user

1. Only the four workspace builders move their file work to a thread now (§4.2).
2. The rule that a new snippet builds on the newest version is checked in two places, CI and
   `adopt_pr_binding`, a rework issue names the newest version at the pin without trying it first, and the six
   existing forks are left (§4.3). It stops the forks known at a test, one or two of the six.
3. No index and no shortlist until one of the three numbers of §5.1 is reached.
4. No second match before a snippet is commissioned (§5.2).
5. The split of image and annotation snippets stays undecided, as the draft of 2026-11-16 left it (§5.6).
