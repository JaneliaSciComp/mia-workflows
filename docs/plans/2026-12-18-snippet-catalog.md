# The snippet catalog as it grows — Plan

**Spec:** `docs/specs/2026-12-18-snippet-catalog.md` (v0.5). Built on the branch `snippet-catalog-spec`, each
task one commit, merged onto `dev` on the user's word and followed by `mia restart`.

**Constraints.** No workflow change: the replay fixtures pass as they are. No real paths in tracked files. Tests
wait for nothing by the clock.

## 1. The catalog of a commit (`mia_data/snippets.py`, `tests/test_mia_snippets.py`)

- `jobspec.snippet_catalog_dir(cfg, sha) -> Path`: `work_root/_snippet_catalogs/<sha>`.
- `snippets.Names` (frozen): `offered`, `usable` (frozensets), `withdrawn` (name → reason), `successors`
  (superseded name → the names that supersede it, withdrawn successors left out), and
  `newest(name) -> list[str]`: the offered snippets that descend from `name`, `[]` where it has no successor.
- `snippets.catalog(cfg, sha, tokens) -> Path`: the directory, built where there is none: the snapshot first,
  then under the snapshot's lock into `.<sha>.tmp`, `catalog/<name>.yaml` and `names.json`, read-only, renamed.
- `snippets.names(cfg, sha, tokens) -> Names`: `names.json` of `catalog(...)`, kept per directory in the process.
- A `snippet.yaml` or `WITHDRAWN.yaml` that is a regular file and cannot be read raises `CatalogIncomplete`; a
  directory with none, or one that is a link, is no snippet; a `snippet.yaml` that does not parse supersedes
  nothing.
- Tests: the files and names of a snapshot with a withdrawn, a superseded and a forked snippet; a second call
  builds nothing; two cold callers share one build; a failed read leaves no catalog and the next call builds it;
  a temporary directory a stopped build left is replaced; a directory with no `snippet.yaml` is left out.

## 2. Jobs and checks read it (`jobspec.py`, `activities.py`, `cli.py`)

- `_agent_job`: `rm -rf catalog && cp -r --no-preserve=mode <dir>/catalog catalog` after the snapshot link, and
  the commit's directory among the read-only mounts.
- `Activities.submit` builds the catalog for `match` and `debug` jobs; `Activities._names(sha)` runs `names` in
  a thread. `_check_binding`, the save step and `cli.py`'s binding check ask it. `_agent_inputs` writes no
  catalog. `usable_snippets` and `visible_snippets` go.
- Tests: the agent job's command and mounts; a workspace with a directory of copies at `catalog` and no catalog
  built: `submit` of a match and of a debug job builds it, and the copy step run in the workspace leaves the
  commit's descriptions there; `_check_binding` as before for a new match and a tested binding.

## 3. Workspace builders off the loop (`activities.py`)

- `prepare_match`, `prepare_advise` (with `_catalog_text`), `prepare_debug` and `propose_fix` do their file
  reads and writes in `asyncio.to_thread`.
- Test: during each of the three prepare activities no file is written on the thread the loop runs on.

## 4. The rework issue names the newest version (`open_snippet_issue`)

- For a binding's reader that has successors at the round's pin, the issue names them and asks the developer to
  supersede those; its title names what is to be superseded.
- Test: a rejected binding whose reader has a successor.

## 5. The match prompt (`prompts/match.md`)

- The catalog is searched, not read whole; `tried` holds the closest snippet and what rules it out.

## 6. The docs

- The Reference says where a match's descriptions come from, in the commit of task 2.

## Review focus

- A read that fails during a build must never leave a catalog: the test of task 1.
- A workspace prepared by the code before the restart: the test of task 2.
- A PR head with a broken `snippet.yaml` fails its own test, not the build of its commit's catalog.
- A snapshot whose `WITHDRAWN.yaml` is a link reads as an empty list, as today, and the same in every build.
- The copy step run twice in one workspace (a job run again) leaves one set of descriptions.
