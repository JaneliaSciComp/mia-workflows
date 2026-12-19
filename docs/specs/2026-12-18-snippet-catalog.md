# MIA: the snippet catalog as it grows — Spec

**Status:** v0.5 · 2026-12-18 · approved by the user 2026-12-18 at v0.4. The question is the user's (2026-12-18): the
snippets repository holds several hundred snippets now; how does that scale, how are snippets matched, and what
should change. This spec records what was measured that day (§2), weighs a review by Codex the user passed on (§3),
and says what to build (§4) and what to leave, with what would reopen each (§5). Choices that are the author's and
open to the user are marked *call* and gathered in §8. v0.2 takes in a reading against the code by a second
agent: which activities already keep off the loop (§4.2), who makes the link (§4.1), what "superseded" means for
the rule and what a snippets issue names (§4.3), and the fallback if a linked catalog cannot be searched (§6).
v0.3 takes in a second review by Codex, each point checked against the code: a catalog is complete or absent
(§4.1), a round prepared before the restart runs after it (§4.1), what the lineage rule stops and what it does
not (§4.3), what rules a reader out (§4.4), and what the ranking test measured (§2). v0.4 holds the user's
decision of 2026-12-18 on the lineage of snippets: no check is built, in CI or in a round; the snippets issue of
a rework names the newest version of the reader (§4.3, §5.3). v0.5 holds what the check of §6 found before
the build: Claude Code's `Glob` and `Grep` see a linked directory only when it is given as their path, so a job
copies the commit's catalog into its workspace and links nothing (§4.1); and the directory is
`_snippet_catalogs`, since `work_root/_catalog/<ref>` is a snapshot of the datasets catalog.

## 1. Intent

A round that needs a reader finds the one that exists, at the cost it has today, however many snippets there are.
Starting two hundred rounds at once does not stall the worker. A rework of a dataset is asked to build on the
newest version of its reader.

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
| C. Before developing, look for a snippet merged since the round's pin | Not built (§5.2). The copies that were written close together were written at the same time: nothing was merged yet to find. What is built: the snippets issue of a rework names the newest version of the reader (§4.3). |
| D. An offline benchmark of candidate retrieval | Run once, by hand (§2). It measures a retriever, and none is built. §5 says which numbers reopen B. |
| No mass consolidation, no retrieval service, keep immutable snippets and the agent | Agreed. |

## 4. What is built

### 4.1 One catalog per snippets commit

The catalog of a commit is built once, beside its snapshot, and every job pinned to that commit reads the same
files.

- `work_root/_snippet_catalogs/<sha>/` holds `catalog/<name>.yaml` for every snippet a match is offered, byte for byte
  its `snippet.yaml`, and `names.json`: the names a match is offered, the names a tested binding may use, the withdrawn
  names with their reasons, and for each superseded snippet the names that supersede it.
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
  snapshot for a smoke or a crop job today. The job's command removes whatever is at `catalog` and copies the
  commit's `catalog/` there, beside the `snapshot` link it makes (`_agent_job`); the job mounts the commit's
  directory read-only. The copy is the job's work, on its own node: the worker writes no catalog file for a
  round. A link in its place was tried: `Glob` for `catalog/*.yaml` and a `Grep` with no path find nothing
  behind a link, and an agent that finds no description asks for a new snippet. The activities that prepare a
  workspace write no catalog. So a workspace the code before prepared, with a directory of copies at `catalog`
  and no catalog built for its commit, is submitted after the restart like any other.
- The worker reads `names.json` through one function, kept per commit in the process and run in a thread; it
  builds the catalog where there is none. `_check_binding`, the save step's withdrawn check, `adopt_pr_binding`
  and the binding check of `mia_data/cli.py` ask that function, also for the head of a pull request. Only the
  builder of a catalog parses the `snippet.yaml` files.
- A catalog is 1.3 MB beside a snapshot of 21 MB, and each agent workspace holds a copy, as today. Nothing removes
  them.

No workflow changes: the same activities run in the same order with the same results.

### 4.2 The workspace builders keep off the loop

The file work of the activities that build an agent's workspace runs in a thread: `prepare_match`,
`prepare_advise` (with `_catalog_text`) and `prepare_debug`, each through `_agent_inputs`, and `propose_fix`.
`share_evidence` copies in a thread already. With §4.1 a round start writes no catalog file where it wrote five
hundred.

*Call:* the other activities with a file read or write of their own on the loop (the note of 2026-12-16 counts
nineteen in all) stay as they are until a measurement names one.

### 4.3 A rework is asked to build on the newest version

38 of the 45 superseded snippets are still named by the bindings of prepared datasets. A rework of such a
dataset (a reviewer rejected its crops) asks the developer to supersede the binding's reader, and a snippet that
supersedes a reader which already has a successor forks it.

`open_snippet_issue`: an issue that asks for a snippet to supersede a binding's reader names the newest versions
of that reader at the round's pin, from `names.json`, where the reader has any, and asks the developer to
supersede those. The newer reader is not tried on the dataset first: a person's Restart matches among the
offered snippets.

Nothing checks what the developer then writes (§5.3). A reader that got a successor after the round's pin, two
snippets written at the same time, and the work of two installations fork as they do today. The six forks that
exist stay: each newest version is a valid reader, and a later snippet may supersede several (`supersedes` takes
a list).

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
3. **A check that a new snippet supersedes only a newest version**, in the snippets repository's CI or where a
   round tests the head of a pull request (`adopt_pr_binding`). Decided by the user. Of the six forks of §2 it
   would have refused one when its head was tested and one at the pull request to the prod repository; the others
   were written at the same time or by two installations. A fork loses no reader: both newest versions stay on
   offer. Reopened if forks written a day or more after the first successor keep appearing once the issue names
   the newest version.
4. **Embeddings, a vector store, a retrieval service.** Nothing above needs one.
5. **Consolidating the existing snippets.** A merged snippet is never edited, and 38 of the 45 superseded
   snippets are still named by the bindings of prepared datasets.
6. **Tar, rar5 and 7z members in the harness's transport.** 51 offered snippets carry their own reading of these
   archives. The harness holds what every dataset needs (mia-snippets `SPEC.md` §0), and no round fails for the
   lack of it.
7. **Image and annotation snippets apart, or code shared between snippets.** 14 % of the snippets' lines are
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
  commit: the submit of a match job and of a debugger job builds the catalog, and the copy step of the job's
  command, run in that workspace, leaves `catalog` holding the commit's descriptions. The replay fixtures cannot
  show this.
- `_check_binding` accepts and refuses the same bindings as before, for a new match and for a tested binding
  that names a superseded snippet, and never parses a `snippet.yaml`.
- `open_snippet_issue` for a rejected binding whose reader has a successor at the pin names the successor.
- The replay fixtures pass unchanged.
- After the next request that opens a hundred rounds or more on dev: the worker's log holds no `TMPRL1101` for
  those rounds, and the `limits` activity's median latency in the first ten minutes stays under half a second
  (the method of the note of 2026-12-16).
- Run before the build, in a directory with `catalog` linked to another: `Glob` with the pattern
  `catalog/*.yaml` and `Grep` with no path found nothing, and both found the files with `catalog` as their
  path. Hence the copy of §4.1.

## 7. Order and rollout

1. §4.1 and §4.2 together, on a branch in a worktree, merged onto `dev`, `mia restart`. The Reference gets
   `_snippet_catalogs` where it describes the match in the same commit. Rounds that were prepared before the restart are
   submitted after it as they are (§4.1). The other way is not covered: a worker taken back to the code before would
   submit a workspace prepared without copies, and its match would see no catalog; such a round is restarted.
2. §4.4, the same way; it changes only a prompt.
3. §4.3, on a branch here, merged onto `dev`, `mia restart`. The snippets repository is not changed.

Each step stands alone; none needs a harness change or a new staging version, and no dataset or buffer is
touched.

## 8. Calls open to the user

1. Only the four workspace builders move their file work to a thread now (§4.2).
2. Decided by the user, 2026-12-18: a rework issue names the newest version of the reader at the pin without
   trying it first, no lineage check is built, and the six existing forks are left (§4.3, §5.3).
3. No index and no shortlist until one of the three numbers of §5.1 is reached.
4. No second match before a snippet is commissioned (§5.2).
5. The split of image and annotation snippets stays undecided, as the draft of 2026-11-16 left it (§5.7).
