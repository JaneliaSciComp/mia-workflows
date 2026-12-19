# Share layout Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or
> superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Every directory an installation writes is named by one module and one setting, the share can be moved
to a readable layout by an offline script, and no job is started while the share is short of free space.

**Architecture:** `mia_core/layout.py` holds a pydantic `Layout` that the three packages' `PathsCfg` inherit, so
`cfg.paths` is the layout: its settings default to the places of today, and every other module asks it for a
path. Free space is read by one function in buffer-api, which answers `wait` to a reservation while the share
has less than `quota.headroom_bytes` free and serves the figure to the page. The move is a script outside the
packages that renames whole
directories under a journal.

**Tech Stack:** Python 3.12, pydantic, Temporal activities, the page's ES modules, pytest.

**Spec:** `docs/specs/2026-12-19-share-layout.md` (v0.5). Read it with this plan.

## Global Constraints

- Three branches, each in a worktree, each merged onto `dev` only on the user's word and followed by
  `mia restart`: `layout` (Tasks 1 to 5), `free-space` (Tasks 6 and 7), `share-move-script` (Tasks 8 to 10).
- With no new setting in `mia.yaml` every path is what it is today (spec §5.1). Task 3 changes no path.
- No workflow code changes (`workflows.py` of any package): no replay fixture is re-recorded.
- No activity result dataclass changes.
- No real path or host name in a tracked file; line length 120; a plain-language line on each new module,
  class and non-obvious function.
- The Docs tab is changed in the commit that changes what it describes (`mia_buffers/ui/reference.html`,
  `admin.html`).
- Values from the spec: no new quota setting; the disk is read at most every 30 seconds; defaults
  `<work_root>/_jobs`, `<work_root>/_cache`,
  `<work_root>/_evidence`, `<work_root>/_snapshots`, `_snippet_catalogs`, `_harness`, `_catalog`; with
  `inputs_root` set: `snippets/`, `snippet-catalogs/`, `harness/`, `catalog/` under it.
- Run only the tests a task names, then `pixi run lint` and `pixi run typecheck` before each merge.

## Review Focus

1. A `mia.yaml` with `work_root` as `{path, url}` and no new setting: `raw_root_url` and `records_root_url` must
   follow the work root's url as `raw_root_url` does today (Task 1).
2. A destination that is a link, or a source that is a link (`current`-style), given to the script: it must
   refuse, never rename through it (Task 8).
3. Roots on two filesystems: the one with the least free space decides, and the figure names it (Task 6).
4. `disk_usage` raising (a root unmounted): no job waits for it, and the served figure says the root could not
   be read; a missing mount must not hold every job silently (Task 6).
5. A job address given to buffer-api with `..` in it must still be refused once records have a root of their
   own (Task 3).

---

## Part A: the layout (branch `layout`)

### Task 1: `Layout`

**Files:**
- Create: `mia_core/layout.py`
- Test: `tests/test_layout.py`

**Interfaces:**
- Produces: `class Layout(BaseModel)` with
  - `ROOTS: ClassVar[tuple[str, ...]] = ("work_root", "records_root", "raw_root", "inputs_root", "evidence_root")`
    (the roots that take `{path, url}`; subclasses extend it);
  - fields `work_root: Path`, `records_root: Path`, `raw_root: Path`, `inputs_root: Path | None = None`,
    `evidence_root: Path`, a `<name>_url: str | None = None` for each, `state_dir: Path`,
    `local_root: Path | None = None`;
  - `subject(number: int) -> Path` (`work_root/issue-<N>`), `round(number: int, round_id: str) -> Path`,
    `repair_case(case_id: int, name: str = "repair") -> Path`, `test_pr(pr: str, commit: str) -> Path`,
    `snippet_round(repo_slug: str, issue: int, key: str, round_number: int) -> Path`;
  - `raw(record: str) -> Path`, `snippets_snapshot(sha: str) -> Path`, `snippet_catalog(sha: str) -> Path`,
    `harness_snapshot(commit: str) -> Path`, `catalog(ref: str) -> Path`, `evidence(issue: int) -> Path`;
  - `address(workspace: str | Path) -> str | None` (relative to `work_root`, None outside it or with `..`),
    `record_file(address: str) -> Path` (`records_root/<address>.json.gz`; ValueError for an address that
    leaves the root), `subject_address(number: int, round_id: str) -> str`,
    `ADDRESS_RE: ClassVar[str] = r"^issue-(\d+)/"`;
  - `state(name: str) -> Path` for `name` in `STATE_DIRS = ("jobs", "rounds", "mirror", "backups", "logs",
    "keeper", "archive")`, `locks -> Path | None` (`local_root/locks`), `ledger_file -> Path | None`
    (`local_root/service/buffers.sqlite`);
  - `directories() -> dict[str, Path]`: every root by setting name, None-valued ones left out;
  - `shared() -> dict[str, Path]`: the roots jobs fill, which the headroom is asked of: `work_root`,
    `records_root`, `raw_root`, `inputs_root`, `evidence_root` and, where the class has them, `storage_root`
    and `staged_root`; never `state_dir` or `local_root`;
  - module-level `ACCESS: dict[str, dict[str, str]]`, by app name, each setting the worker of that app uses
    with `"rw"` or `"ro"`, as the table of the spec's §5.1 says, and `mounts(app: str, paths: Layout) ->
    list[tuple[str, Path]]`: `("--rw" | "--ro", path)` for each entry that is not inside `work_root`;
  - `link(path: Path) -> str | None`: as `mia_data.config.PathsCfg.link` today, over `ROOTS`.
- A `mode="before"` validator flattens `{path, url}` and fills the defaults of the Global Constraints, each
  url default following the work root's url as `_default_raw_root` does today.

- [ ] **Step 1: Write the failing tests** in `tests/test_layout.py`:

```python
def paths(**given):
    return Layout(**{"work_root": "/w", "state_dir": "/s", **given})


def test_with_no_new_setting_every_directory_is_where_it_is_today():
    p = paths()
    assert (p.raw("r"), p.record_file("issue-1/i1-e2/match-1")) == (
        Path("/w/_cache/r"), Path("/w/_jobs/issue-1/i1-e2/match-1.json.gz"))
    assert (p.snippets_snapshot("a"), p.snippet_catalog("a"), p.harness_snapshot("c"), p.catalog("r")) == (
        Path("/w/_snapshots/a"), Path("/w/_snippet_catalogs/a"), Path("/w/_harness/c"), Path("/w/_catalog/r"))
    assert (p.evidence(7), p.round(1, "i1-e2"), p.repair_case(3)) == (
        Path("/w/_evidence/issue-7"), Path("/w/issue-1/i1-e2"), Path("/w/repair/case-3"))


def test_each_setting_moves_its_directory_and_nothing_else():
    p = paths(raw_root="/raw", records_root="/rec", inputs_root="/in", evidence_root="/ev")
    assert (p.raw("r"), p.record_file("repair/case-3/diagnose-0")) == (
        Path("/raw/r"), Path("/rec/repair/case-3/diagnose-0.json.gz"))
    assert (p.snippets_snapshot("a"), p.snippet_catalog("a"), p.harness_snapshot("c"), p.catalog("r")) == (
        Path("/in/snippets/a"), Path("/in/snippet-catalogs/a"), Path("/in/harness/c"), Path("/in/catalog/r"))
    assert p.evidence(7) == Path("/ev/issue-7") and p.round(1, "i1-e2") == Path("/w/issue-1/i1-e2")


def test_a_root_given_with_a_url_gives_its_defaults_a_url():
    p = paths(work_root={"path": "/w", "url": "https://b/w"})
    assert (p.raw_root_url, p.records_root_url) == ("https://b/w/_cache", "https://b/w/_jobs")
    assert p.link(Path("/w/_cache/r")) == "https://b/w/_cache/r"


def test_an_address_never_leaves_its_root():
    p = paths()
    assert p.address("/w/issue-1/i1-e2/match-1") == "issue-1/i1-e2/match-1" and p.address("/x/y") is None
    with pytest.raises(ValueError):
        p.record_file("../etc/passwd")
```

- [ ] **Step 2:** Run `pixi run pytest tests/test_layout.py -q`. Expected: FAIL, no module `mia_core.layout`.
- [ ] **Step 3:** Implement `Layout` as the Interfaces block says.
- [ ] **Step 4:** Run the tests. Expected: PASS.
- [ ] **Step 5:** Commit `layout: one class names every directory of an installation`.

### Task 2: the three `PathsCfg` are layouts, and the services agree

**Files:**
- Modify: `mia_data/config.py` (`PathsCfg`), `mia_buffers/config.py` (`PathsCfg`, drop `_default_raw_root`),
  `autodev/config.py` (`PathsCfg`, `AgentCfg.evidence_dir`), `mia_core/config.py` (the loader),
  `mia_ops/` where `mia up` checks a manifest
- Test: `tests/test_layout.py`, the config tests that name `raw_root` or `evidence_dir`

**Interfaces:**
- Consumes: `Layout`.
- Produces: `mia_data.config.PathsCfg(Layout)` adding `storage_root`; `mia_buffers.config.PathsCfg` adding
  `staged_root`; `autodev.config.PathsCfg(Layout)`; `agent.evidence_dir`, when set, becomes
  `paths.evidence_root` and both set to different values is a ValueError; the loader gives mia-buffers
  `snippets_paths: dict | None` (the snippets service's `paths` block) beside `snippets_work_root`, and
  `mia_core.config.layouts_disagree(manifest: dict) -> list[str]`: one sentence per directory two services
  that share it name differently (`raw_root`, `storage_root`, `inputs_root`, `evidence_root`, `records_root`
  between the mia-data and mia-buffers services; `evidence_root` between mia-data and the snippets service).

- [ ] **Step 1: Failing tests:** `test_services_that_share_a_directory_must_name_the_same_one` (a manifest whose
  mia-data block overrides `raw_root`: `layouts_disagree` returns one line naming `raw_root` and both
  services; the unchanged manifest returns `[]`); `test_agent_evidence_dir_is_the_old_name_of_evidence_root`.
- [ ] **Step 2:** Run them. Expected: FAIL.
- [ ] **Step 3:** Implement; `mia up` prints the lines and exits non-zero when `layouts_disagree` returns any.
- [ ] **Step 4:** Run `tests/test_layout.py` and the three packages' config tests. Expected: PASS.
- [ ] **Step 5:** Commit `config: every service's paths block is a layout, and the services must agree`.

### Task 3: no module joins a name onto a root

**Files:**
- Modify: `mia_core/jobrecord.py` (every function that takes `work_root` takes `paths: Layout`; `RECORDS_DIR`
  goes), `autodev/jobs.py` (`CsubJobs(..., paths: Layout | None)` in place of `work_root`),
  `autodev/activities.py`, `autodev/agent.py`, `autodev/cli.py`, `mia_data/jobspec.py`,
  `mia_data/activities.py`, `mia_data/cli.py`, `mia_buffers/activities.py`, `mia_buffers/jobspec.py`,
  `mia_buffers/api.py` (`self.layout`, `self.snippets_layout` in place of `work_root`, `snippets_work_root`),
  `mia_buffers/sweep.py`, `mia_buffers/repair.py` (`WORK_DIR` stays the address word; the path comes from
  `repair_case`), `mia_buffers/cli.py`, `mia_buffers/hosts.py`, `mia_core/registry.py`
  (`put_transfers_again`), `mia_ops/services.py` (`extra_mounts`)
- Test: `tests/test_layout.py`; the existing tests of each module, adapted where a signature changed

**Interfaces:**
- Consumes: Task 1's functions. Every join listed in the spec's §2 becomes a call of one of them.
- Produces: `mia_ops.services.App.extra_mounts` returns `layout.mounts(...)` plus what is no root (the harness
  checkout read-only, `paths.locks` read-write, never `local_root` itself); the start checks of
  `mia_data/cli.py` and `mia_buffers/cli.py` read `ACCESS`: every directory of the service exists, and each
  `"rw"` one takes a write probe; nothing else changes its signature for a caller outside these files.

- [ ] **Step 1: Failing test** `test_only_the_layout_joins_a_name_onto_a_root`: parse every `.py` under
  `mia_core`, `autodev`, `mia_data`, `mia_buffers`, `mia_ops` except `mia_core/layout.py`; fail on an
  `ast.BinOp` with `ast.Div` whose right side is a string constant or f-string and whose left side, unparsed,
  ends in `_root`, `state_dir` or `evidence_dir`, naming file and line.
- [ ] **Step 2:** Run it. Expected: FAIL with the joins of today (about forty lines).
- [ ] **Step 3:** Replace each join with the layout's call. Add `test_a_worker_binds_each_root_it_uses` (a
  config with every root outside `work_root`: mia-data's mounts hold `records_root`, `inputs_root` and
  `evidence_root` read-write, mia-buffers' hold `records_root` and `inputs_root` read-write, autodev's hold
  its `records_root` read-write, and none holds `local_root`). Add to `tests/test_buffers_api*.py` the Review
  Focus test `test_a_job_address_that_leaves_the_records_root_is_refused` (`GET /jobs/../x` is 4xx with
  `records_root` set apart from `work_root`).
- [ ] **Step 4:** Run `pixi run pytest tests/test_layout.py tests/test_autodev_jobs.py tests/test_jobrecord*.py
  tests/test_mia_jobspec*.py tests/test_buffers_jobspec*.py -q`, then `pixi run test` once: this task touches
  every package. Expected: PASS, and no replay test changed.
- [ ] **Step 5:** Commit `layout: every module asks the layout for its directories`.

### Task 4: a public pull request names no directory of the layout

**Files:**
- Modify: `mia_data/activities.py` (`Activities._private`)
- Test: `tests/test_mia_fix*.py` (where `check_fix`'s private words are tested today)

- [ ] **Step 1: Failing test** `test_a_fix_names_no_directory_and_no_host_of_any_root`: a config with
  `raw_root`, `records_root`, `inputs_root`, `evidence_root` outside `work_root`, each with a url on a host of
  its own; `_private(round_id)` holds every path of `paths.directories()` and every url's host.
- [ ] **Step 2:** Run. Expected: FAIL (only `work_root`, `storage_root` and their hosts are there).
- [ ] **Step 3:** Build the list from `paths.directories()` and `paths.ROOTS`' urls, beside what is not a root
  (`harness.dir`, home, the host name, the service urls, the round).
- [ ] **Step 4:** Run. Expected: PASS.
- [ ] **Step 5:** Commit `fix: what a public pull request may not name follows the layout`.

### Task 5: the page and the Docs tab

**Files:**
- Modify: `mia_buffers/api.py` (the config the page reads: `roots` gains every `ROOTS` url of the layout and
  `address_pattern: Layout.ADDRESS_RE`), `mia_buffers/ui/job.js`, `mia_buffers/ui/operations.js` (read the
  pattern from the served config), `mia_buffers/ui/reference.html` (a section "Directories": the table of the
  spec's §5.1 and what a setting cannot move), `mia_buffers/ui/admin.html` (the `paths` settings)
- Test: `tests/test_buffers_ui.py`

- [ ] **Step 1: Failing test:** the served config holds `roots.records_root` and `address_pattern`; the node
  test of `job.js` names a job from an address with the pattern passed in.
- [ ] **Step 2 to 4:** Run, implement, run. Expected: PASS.
- [ ] **Step 5:** Commit `page: folder links and job names come from the served layout`.

---

## Part B: free space (branch `free-space`, after Part A is on `dev`)

### Task 6: no job is reserved while the share is short of room

**Files:**
- Create: `mia_core/disk.py`
- Modify: `mia_buffers/ledger.py` (`Ledger.reserve`), `mia_buffers/api.py` (`_reserve` and the `slot_room`
  route; the served config gains `disk`), `mia_buffers/ui/reference.html` (the reservation's answers; the
  quotas)
- Test: `tests/test_disk.py`, `tests/test_buffers_ledger*.py`, `tests/test_buffers_api*.py`

**Interfaces:**
- Consumes: `Layout.shared()`.
- Produces:
  - `@dataclass Room: free: int; total: int; root: str; error: str = ""` and
    `room(directories: dict[str, Path], usage=shutil.disk_usage) -> Room`: the directories grouped by
    `os.stat(path).st_dev`, each device read once, the one with the least free space returned with the name of
    its first root; a directory that cannot be read is skipped and named in `error`; all unreadable gives
    `free=0, total=0` and the error;
  - `Ledger.reserve(..., short: str = "")`: after the known-reservation answer and the caps, and before the
    hosts are looked at, a non-empty `short` is the reason with `wait` true and `host` "", and goes through
    the bookkeeping a full host goes through (the row's `waiting` note, the budget row written);
  - in buffer-api: `self._room() -> Room` over `paths.shared()`, read at most every 30 seconds, and
    `self._short(kind: str) -> str`: `"<root> has <free> free, under quota.headroom_bytes (<limit>)"` while
    `kind != "verify"`, `room.total` is not 0 and `room.free < quota.headroom_bytes`, else `""`;
  - `_reserve` passes `short=self._short(parsed.kind)` to the ledger; the `slot_room` route calls
    `Ledger.room` as it does today, for its notes, and then answers 0 in place of every count above 0 while
    the share is short;
  - the served config: `"disk": {"free", "total", "root", "error", "short": bool}`.

- [ ] **Step 1: Failing tests:** in `tests/test_disk.py`, two roots on one device are read once, the lower of
  two devices decides, an unreadable root is named in `error` and skipped; in the ledger tests,
  `test_a_first_reservation_refused_for_the_disk_is_noted_as_waiting` (a root with no budget row: the answer
  is `wait`, the row exists with the note and nothing open) and
  `test_a_reservation_already_given_answers_ok_while_the_share_is_short`; in the api tests,
  `test_a_reservation_waits_while_the_share_is_short_of_room` (no slot is held, `slot_room` answers 0 and the
  note's time moves with each look, and with the injected reading over the headroom the same reservation is
  ok), `test_a_verify_job_is_never_held_for_the_disk`, `test_the_host_local_root_is_not_asked_for_room` and
  `test_a_root_that_cannot_be_read_holds_no_job`.
- [ ] **Step 2:** Run them. Expected: FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Run `pixi run pytest tests/test_disk.py tests/test_buffers_ledger*.py tests/test_buffers_api*.py
  -q`. Expected: PASS.
- [ ] **Step 5:** Commit `buffer-api: no job is reserved while the share is short of room`.

### Task 7: the Cache page shows the share's free space

**Files:**
- Modify: `mia_buffers/ui/operations.js` (one `meter`: used of total, labelled with the root, marked while
  `disk.short`, with the error in place of the meter when there is one), `mia_buffers/ui/guide.html` (the
  Cache page), `mia_buffers/ui/admin.html` (`quota.headroom_bytes`: what it now also means)
- Test: `tests/test_buffers_ui.py`

- [ ] **Step 1 to 4:** A node test renders the meter from a served `disk`, once short and once with an error;
  run, implement, run.
- [ ] **Step 5:** Commit `page: the Cache page shows the free space of the share`.

---

## Part C: the script (branch `share-move-script`, after Part A is on `dev`)

### Task 8: the plan of a move, and every refusal

**Files:**
- Create: `scripts/move_share_layout.py`
- Test: `tests/test_move_share_layout.py`

**Interfaces:**
- Consumes: `load_service_config`, `layouts_disagree`, `Layout.directories`.
- Produces:
  - `@dataclass Move: name: str; source: Path; destination: Path; device: int; inode: int; made: bool = False`;
  - `plan(old: dict[str, Layout], new: dict[str, Layout]) -> list[Move]`: one move per distinct pair of old
    and new path, over all services (a directory two services share is one move); the four kinds of copy and
    the snippets service's records as moves of their own; and `RETIRED = ("_buffers", "_judge-eval",
    "cleaner")`: each of these that exists in the main service's old `work_root`, and that no config names, is
    a move to `<share>/retired/<name>`, the share being the parent of the new `raw_root`;
  - `unknown(old, new) -> list[Path]`: the entries of the main `work_root` that are not `issue-<N>`, `repair`,
    `test-pr`, a name of `RETIRED`, or a directory any service's old or new config names; printed, never
    moved;
  - `refusals(old, new, moves, *, alive: list[str], locks: list[str], live_jobs: list[str] | None) ->
    list[str]`: a line for each of: services disagree; `work_root`, `staged_root`, `storage_root`, a
    `state_dir` or `local_root` differs between the configs; a service or Temporal alive; a lock held; the
    live-jobs list not given or not empty; a source or destination that is a link; a destination on another
    device than its source; (fresh run) a destination that exists or a source that does not;
  - the command line: `move_share_layout.py OLD.yaml NEW.yaml --live-jobs FILE [--apply | --undo | --check]`.

- [ ] **Step 1: Failing tests,** on a tree built in `tmp_path` by a helper `share(tmp_path)` that returns the two
  manifests: `test_it_prints_the_moves_and_touches_nothing`; one test per refusal above, each asserting the
  line and an untouched tree; `test_the_three_retired_names_go_to_retired_and_nothing_else_does` (an autodev
  directory `<owner>__<repo>` in the snippets work root, an unchanged `_cache`, and a stray `notes` directory
  all stay, and `notes` is printed); `test_a_directory_two_services_share_is_moved_once`;
  `test_it_lists_datasets_that_wait_for_delivered_files` (a raw directory with `incoming/` in it).
- [ ] **Step 2 to 4:** Run, implement, run.
- [ ] **Step 5:** Commit `script: the moves from one layout to another, and when it refuses`.

### Task 9: apply, recover, undo

**Files:**
- Modify: `scripts/move_share_layout.py`
- Test: `tests/test_move_share_layout.py`

**Interfaces:**
- Produces: the journal `<local_root>/share-move.json`: `{"deployment", "old_sha256", "new_sha256", "moves":
  [Move...]}`, written whole (`write_atomic`) before the first rename and after each; `apply(journal_path,
  ...)`, `undo(journal_path, ...)`; `state_of(move: Move) -> "not made" | "made" | <a sentence>`: not made is
  source present with the journal's device and inode and no destination; made is the reverse.

- [ ] **Step 1: Failing tests:** `test_a_fresh_run_moves_everything_and_marks_it`; `test_a_run_cut_off_is
  _finished_by_the_next` (a rename that raises on the third move, then a second run);
  `test_a_recovery_under_another_config_is_refused`; `test_a_destination_that_is_not_the_journals_directory
  _stops_the_run`; `test_both_source_and_destination_present_stops_the_run`; `test_undo_puts_everything
  _back`.
- [ ] **Step 2 to 4:** Run, implement, run.
- [ ] **Step 5:** Commit `script: a journal tells a fresh run from a recovery, and undo reads it`.

### Task 10: `--check`, and the administrator's guide

**Files:**
- Modify: `scripts/move_share_layout.py`, `mia_buffers/ui/admin.html` (a section "Moving the share's layout":
  the steps of the spec's §6, the way back), `docs/deployment.md` (one line pointing there)
- Test: `tests/test_move_share_layout.py`

**Interfaces:**
- Consumes: `mia_core.registry.Registry` (`sync_assets`, `assets`), `Layout`.
- Produces: `check(registry, layouts) -> list[str]`: problems, empty when all holds. It runs the asset sync
  and waits for its answer; compares `ready` raw rows with the directories under `raw_root`, both ways; prints
  the rows at `missing`, `evicted` and `waiting-drop` apart; opens one job record per first word of an address
  (`issue-`, `repair`, the snippets service's) through `record_file`; looks for the snippets snapshot and the
  catalog copy that each round directory under `state("rounds")` pins; lists stray names in `work/`.

- [ ] **Step 1: Failing tests,** with a fake registry: a `ready` raw row outside `raw_root` is a problem; a
  raw directory with no row is one; an `evicted` row with its old path is not; a stray name in `work/` is one;
  a round whose pinned catalog copy is missing is one.
- [ ] **Step 2 to 4:** Run, implement, run.
- [ ] **Step 5:** Commit `script: the check after a move, and the guide to making one`.

---

## Part D: by hand, each on the user's word

1. Dev rehearsal (spec §6, step 4), with its results written into the spec's status line.
2. Prod: one pull request, tag, release; then the move (spec §6, step 5) with `quota.raw_bytes: 1.5e12` and
   `quota.headroom_bytes: 200e9`.

## What the plan settles that the spec left open

- The layout is the `paths` block itself (`cfg.paths`), not a second object beside it.
- `state_dir` and `local_root` stay where they are, and their fixed children (`rounds`, `jobs`, `locks`, ...)
  are named by the layout too, so the test of Task 3 covers every join.
- The retired directories go to `retired/` beside the new `raw_root`.
