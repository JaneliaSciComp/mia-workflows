# Record fixes Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or
> superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for
> tracking.

**Goal:** What the debugger finds wrong in a dataset's catalog record becomes a pull request against the
catalog, and the dataset is run again once the catalog has taken the fix.

**Architecture:** The debugger edits a copy of the record's text and lists its reasons. An activity of the
dataset worker checks the edit and files the pull request. The round rests at `blocked` with the pull
request's number in the subject's data. The repair agent's `record gap` case waits for the merge (and, for a
downloaded record, for the download), then sends a `go`. While it waits, buffer-api gives the dataset the
status `needs catalog`.

**Tech Stack:** Python 3.12, Temporal workflows and activities, httpx against the GitHub REST API, PyYAML,
pytest. The page is plain ES modules.

**Spec:** [`docs/specs/2026-12-11-record-fixes.md`](../specs/2026-12-11-record-fixes.md) (v0.2). Read it first.

## Global Constraints

- Work on the branch `record-fixes` in the worktree `mia-workflows-record-fixes`. It is merged onto `dev`
  only on the user's go-ahead, followed by `mia restart`.
- Run tests as `PYTHONPATH=$PWD pixi run -q python -m pytest -q <files>`. Run only the files a task names;
  the full suite once, at the end. `pixi run lint` and `pixi run typecheck` stay clean.
- Dataclasses in `mia_data/models.py` are wire format: new fields get defaults, none is renamed or removed.
- A new command of the dataset workflow sits behind `workflow.patched("propose-fix")`. The existing replay
  tests must pass unchanged.
- What a job wrote is untrusted: read it with `read_untrusted` / `_job_json`, reduce it to a typed result,
  `neutralize` it before it goes to GitHub.
- The catalog is public. A pull request's title, body and comments name no host, path, page or job of this
  installation.
- No real paths or hostnames in tracked files: `git diff dev | grep -n 'rokickik\|/nrs/'` is empty.
- Names are descriptive, each module, class and non-obvious method has a plain line, comments say what the
  code does. A test for an incident is named after it.
- Exact values: branch `mia/fix/<record id>`; fixed file at most 256 KB; `repair.fix_days` default 14;
  setting `github.catalog_fixes` default false; status word `needs catalog`; case data `awaits: catalog`;
  subject data `fix_pr`.

## Review Focus

1. **A fix that reformats the file.** The debugger rewraps the whole record: dozens of lines change, the
   parsed record changes in one field. Expected: accepted only if the parsed change is covered; the commit
   carries the debugger's text. Test in Task 2 (`test_a_rewrapped_line_is_no_changed_field`).
2. **A write that fails half way.** The branch was made and the commit failed, and the activity runs again.
   Expected: one branch, one commit, one pull request. Test in Task 4
   (`test_propose_fix_run_again_files_nothing_twice`).
3. **A person restarts while the case waits.** Expected: the case is dropped, the new round's debugger gets
   the branch's text, and the open pull request gets a commit only if the text differs. Test in Task 4
   (`test_a_fix_equal_to_the_branch_adds_no_commit`) and Task 6
   (`test_a_person_who_acts_ends_the_wait_for_the_catalog`).
4. **More datasets wait for the catalog than the agent has places.** Expected: every other case is still
   worked. Test in Task 6 (`test_cases_that_wait_for_the_catalog_take_no_place`).
5. **A fix that moves the record's file.** `imaging.dimensionality` or the first `imaging.modality` changes.
   Expected: refused with that reason, nothing filed. Test in Task 2
   (`test_a_fix_that_moves_the_file_is_refused`).

---

## File structure

| File | Responsibility |
|---|---|
| `autodev/auth.py` | tokens for the installation of a named repository |
| `autodev/github.py` | three new calls: a branch from a branch, a file replaced, a commit's check runs |
| `mia_data/fix.py` (new) | pure: which fields changed, whether a fix is acceptable, the pull request's text |
| `mia_data/activities.py` | the debugger's two files from the catalog; `propose_fix` |
| `mia_data/workflows.py` | the round runs `propose_fix` and writes `fix_pr` |
| `mia_buffers/repair.py` | the `record gap` plan with a pull request; the two waiting steps' words |
| `mia_buffers/sweep.py` | the two waiting steps; places; what the case says while it waits |
| `mia_buffers/api.py`, `mia_buffers/activities.py`, `mia_buffers/ui/` | the status `needs catalog` |

---

### Task 1: The GitHub client can write to the catalog

**Files:**
- Modify: `autodev/auth.py`, `autodev/github.py`
- Test: `tests/test_autodev_auth.py`, `tests/test_autodev_github.py`

**Interfaces:**
- Produces, in `autodev/auth.py`:
  - `installation_of(app_id: int, key_path: Path, repo: str, api_url: str, http: httpx.Client | None = None) -> int`:
    `GET /repos/{repo}/installation` with the App's JWT; a 404 raises
    `RuntimeError(f"the GitHub App is not installed on {repo}")`.
  - `repo_token_fn(cfg: Deployment, repo: str) -> Callable[[], str]`: with `github.auth == "app"`, tokens of
    the installation of `repo`, looked up at the first call and kept; with `"token"`, `token_fn(cfg)`.
- Produces, on `autodev.github.GitHub`:
  - `async def branch_from(self, branch: str, base: str) -> bool`: makes `branch` at the head of `base` when
    it does not exist; True when made.
  - `async def put_file(self, path: str, content: bytes, branch: str, message: str) -> bool`: commits
    `content` at `path` on `branch`, replacing the file there; False, and no commit, when the branch's file
    already has these bytes. Under `self._commit_lock`, like `upsert_file`.
  - `async def check_runs(self, sha: str) -> list[dict]`: `GET /repos/{repo}/commits/{sha}/check-runs`, its
    `check_runs` list.

- [ ] **Step 1: Write the failing tests**

```python
# tests/test_autodev_auth.py
def test_tokens_for_another_organisations_repository_come_from_its_installation(tmp_path):
    # GET /repos/other-org/catalog/installation -> {"id": 77}; POST /app/installations/77/access_tokens
    tokens = repo_token_fn(app_cfg(tmp_path, transport), "other-org/catalog")
    assert tokens() == "token-77" and tokens() == "token-77"
    assert paths.count("/repos/other-org/catalog/installation") == 1  # looked up once

def test_an_app_that_is_not_installed_on_the_repository_says_so(tmp_path):
    with pytest.raises(RuntimeError, match="not installed on other-org/catalog"):
        repo_token_fn(app_cfg(tmp_path, not_found), "other-org/catalog")()

# tests/test_autodev_github.py
async def test_a_branch_is_made_from_another_branchs_head_once(): ...
    assert await gh.branch_from("mia/fix/rec-1", "main") is True
    assert await gh.branch_from("mia/fix/rec-1", "main") is False
    assert created == [{"ref": "refs/heads/mia/fix/rec-1", "sha": MAIN_SHA}]

async def test_put_file_replaces_a_file_and_commits_nothing_for_the_same_bytes(): ...
    assert await gh.put_file("datasets/2D/x/rec-1.yaml", b"new", "mia/fix/rec-1", "fix") is True
    assert puts[-1]["sha"] == OLD_BLOB_SHA and puts[-1]["branch"] == "mia/fix/rec-1"
    assert await gh.put_file("datasets/2D/x/rec-1.yaml", b"new", "mia/fix/rec-1", "fix") is False
```

Build the fakes as the neighbouring tests in each file build theirs (`httpx.MockTransport`).

- [ ] **Step 2: Run them and see them fail** (`ImportError` / `AttributeError`).

Run: `PYTHONPATH=$PWD pixi run -q python -m pytest -q tests/test_autodev_auth.py tests/test_autodev_github.py`

- [ ] **Step 3: Implement the five functions.** `put_file` reads the branch's file (`get_file`) to compare,
  and sends the existing blob's `sha` with the `PUT /contents` call, which GitHub requires to replace a file.

- [ ] **Step 4: Run the two files; all pass.**

- [ ] **Step 5: Commit** — `github: tokens for a repository's own installation; a branch from a branch, a file replaced, check runs`

---

### Task 2: A fix, checked and put into words

**Files:**
- Create: `mia_data/fix.py`
- Modify: `mia_data/models.py` (`FixResult`)
- Test: `tests/test_mia_fix.py`

**Interfaces:**
- Produces:
  - `FIX_BYTES = 256 * 1024`, `BRANCH = "mia/fix/{record}"`.
  - `class FixRefused(Exception)`: its text is the reason, as a person reads it.
  - `@dataclass class Change`: `field: str`, `was: object`, `now: object`, `why: str`, `evidence: list[str]`.
  - `changed_fields(before: dict, after: dict) -> list[str]`: dotted paths of the values that differ, list
    positions as numbers; a list whose length differs is reported as the list itself.
  - `check_fix(source: str, fixed: str, entries: object) -> list[Change]`: raises `FixRefused` unless every
    rule of spec §5.2 that needs no network holds (below).
  - `record_path(record: dict) -> str`: `datasets/<imaging.dimensionality>/<imaging.modality[0]>/<id>.yaml`.
  - `pr_title(record: dict, changes: list[Change]) -> str` and `pr_body(changes: list[Change]) -> str`: the
    text of spec §5.3. Cuts: `why` 500 characters, each evidence line 300, at most 10 evidence lines per
    field, a shown value 300. Every piece goes through `neutralize`.
  - `@dataclass class FixResult` in `mia_data/models.py`, the wire result of filing a fix:
    `fields: list[str] = field(default_factory=list)`, `pr: int = 0`, `url: str = ""`, `filed: bool = False`,
    `refused: str = ""`.
  - `fix_line(result: FixResult) -> str`: one of
    `**Proposed to the catalog:** [#N](url): a, b`,
    `**A fix for the catalog was written and not filed** (this installation files none): a, b`,
    `**The fix for the catalog was refused:** <reason>`.

`check_fix` refuses, with these reasons:

| condition | reason |
|---|---|
| `fixed` longer than `FIX_BYTES` | `the fixed record is larger than a record may be` |
| not one YAML document, or not a mapping | `the fixed record is not one YAML mapping` |
| no field differs | `the fixed record changes nothing` |
| `id` or `schema_version` differs | `a fix may not change the record's id or schema_version` |
| `record_path` differs between the two | `a fix that moves the record's file is not filed yet` |
| a changed field with no entry at it or above it | ``no reason is given for `<field>` `` |
| a line of `fixed` that is not a line of `source` matches `(^|\s)#` | `the fixed record adds a comment` |
| `entries` is not a list of objects with a string `field` | `record_fix is not a list of changes` |

- [ ] **Step 1: Write the failing tests**

```python
SOURCE = (FIXTURES / "catalog" / "<a record with a long unwrapped description>.yaml").read_text()

def fixed(old: str, new: str) -> str:
    assert SOURCE.count(old) == 1
    return SOURCE.replace(old, new)

def test_a_changed_link_is_one_change_with_its_reason():
    """Incident 2026-12-08, marburg-macrophage-cells: the record's link served a stub."""
    entries = [{"field": "data.download_url", "why": "serves 1,110 bytes", "evidence": ["describe: size 1110"]}]
    (change,) = check_fix(SOURCE, fixed(OLD_URL, NEW_URL), entries)
    assert (change.field, change.was, change.now) == ("data.download_url", OLD_URL, NEW_URL)

def test_a_rewrapped_line_is_no_changed_field():
    rewrapped = yaml.safe_dump(yaml.safe_load(SOURCE), sort_keys=False, allow_unicode=True, width=100)
    assert rewrapped != SOURCE and changed_fields(yaml.safe_load(SOURCE), yaml.safe_load(rewrapped)) == []

def test_a_change_with_no_reason_refuses_the_fix(): ...        # two fields changed, one entry
def test_an_entry_above_a_field_covers_it(): ...               # entry "technical.arrays" covers "technical.arrays.1.classes"
def test_a_fix_that_moves_the_file_is_refused(): ...           # imaging.dimensionality 2D -> 3D
def test_a_fix_may_not_add_a_comment_or_a_second_document(): ...
def test_a_fix_that_changes_nothing_or_the_id_is_refused(): ...
def test_the_pull_requests_text_names_each_field_and_nothing_of_this_installation():
    body = pr_body(changes)
    assert "data.download_url" in body and "was  " in body and "now  " in body and "evidence" in body
    assert "<!--" not in pr_body([Change("notes", None, "x", "<!-- mia: stage -->", [])])
```

Take the record for `SOURCE` from `tests/fixtures/` (the sample catalog data); if none has a description
line longer than 100 characters, add one small record there.

- [ ] **Step 2: Run and see them fail.** `PYTHONPATH=$PWD pixi run -q python -m pytest -q tests/test_mia_fix.py`
- [ ] **Step 3: Implement `mia_data/fix.py`.** Mark the comment rule with a `# ponytail:` line: a quoted
  value that holds ` #` is refused too; upgrade path, a scanner that knows quotes.
- [ ] **Step 4: Run; all pass.**
- [ ] **Step 5: Commit** — `data: a record fix is checked field by field and put into a pull request's words`

---

### Task 3: The debugger writes a fix

**Files:**
- Modify: `mia_data/activities.py` (`prepare_advise`, `read_debug`), `mia_data/models.py` (`DebugResult`),
  `mia_data/prompts/advise.md`
- Test: `tests/test_mia_activities.py`, `tests/test_mia_jobspec.py` (the prompt)

**Interfaces:**
- Consumes: `BRANCH` (Task 2); `GitHub.find_pr`, `GitHub.get_file`; `catalog.record_paths`.
- Produces:
  - `DebugResult.fix: bool = False`: the debugger left `record.fixed.yaml` and a `record_fix` list.
  - In the round's state directory (never in a job's workspace), written by `prepare_advise`:
    `record.catalog.yaml` (the text the debugger was given) and `fix_base.json`
    (`{"path": "<record's path>", "ref": "<branch or commit it was read at>", "pr": <open pull request or null>}`).
    Task 4 checks the fix against these, not against anything the job could have written.

`prepare_advise` reads the record's text from `mia/fix/<record>` when `find_pr` gives an open pull request
for that branch, else from `pins.record_commit`, and copies it into the workspace as `record.catalog.yaml`;
it copies `schema/dataset.schema.json` at `pins.record_commit` as `record.schema.json`.

The prompt gets a section after step 3 of its first part, with this content:

> **A record that is wrong.** `record.catalog.yaml` is the dataset's record as the catalog holds it, and
> `record.schema.json` the schema it must keep to. When a field of the record is wrong or missing and you
> have evidence for the right value, propose the fix: copy `record.catalog.yaml` to `record.fixed.yaml` and
> change only the lines the fix needs. Add no comment, reorder nothing, rewrap nothing. Then list each field
> you changed in `outcome.json` as `"record_fix": [{"field": "data.download_url", "why": "...", "evidence":
> ["..."]}]`. A field is a dotted path, list positions as numbers (`technical.arrays.1.classes`). Evidence is
> a page you fetched, a file you read or a harness command you ran, with what it showed; prove a new link by
> reading through it. Never write a value you cannot support. Do not change `id`, `schema_version`,
> `imaging.dimensionality` or the first `imaging.modality`. The fix goes to the catalog's maintainer as a
> pull request, under either outcome: with `blocked` and `"waits_for": "record"` the dataset is run again
> once the fix is merged; with `rerun` the round goes on with your advice.

- [ ] **Step 1: Write the failing tests**

```python
async def test_the_debugger_gets_the_catalogs_own_text_and_schema(tmp_path):
    # FakeGH serves the record's file as bytes with a long unwrapped line, and schema/dataset.schema.json
    advise = Path(await t.a.prepare_advise(1, "i1-e98", pins, 1))
    assert (advise / "record.catalog.yaml").read_bytes() == CATALOG_BYTES
    assert json.loads((advise / "record.schema.json").read_text())["title"]
    base = json.loads((t.a._round_dir("i1-e98") / "fix_base.json").read_text())
    assert base == {"path": RECORD_PATH, "ref": pins.record_commit, "pr": None}

async def test_a_record_with_an_open_fix_is_read_from_its_branch(tmp_path):
    # the fake has an open pull request with head mia/fix/rec-1 and other bytes on that branch
    assert (advise / "record.catalog.yaml").read_bytes() == BRANCH_BYTES
    assert base["ref"] == "mia/fix/rec-1" and base["pr"] == 12

async def test_read_debug_says_whether_a_fix_was_left(tmp_path):
    # outcome.json with record_fix and record.fixed.yaml present -> fix True; either missing -> False
```

Add to the prompt's test in `tests/test_mia_jobspec.py`: `"record.fixed.yaml" in advise and "record_fix" in advise`.

- [ ] **Step 2: Run and see them fail.**
  `PYTHONPATH=$PWD pixi run -q python -m pytest -q tests/test_mia_activities.py tests/test_mia_jobspec.py -k "debug or advise or prompt"`
- [ ] **Step 3: Implement.** Give `tests/mia_helpers.FakeGH` what the tests need (`find_pr`, a file per ref).
- [ ] **Step 4: Run the two files whole; all pass.**
- [ ] **Step 5: Commit** — `data: the debugger gets the record as the catalog holds it and may leave a fix`

---

### Task 4: The worker files the fix

**Files:**
- Modify: `mia_data/activities.py` (new activity `propose_fix`), `mia_data/config.py` (`catalog_fixes`), `mia_data/cli.py` (the catalog client's tokens), the worker's
  activity list where `read_debug` is registered
- Test: `tests/test_mia_activities.py`

**Interfaces:**
- Consumes: Task 1 (`repo_token_fn`, `branch_from`, `put_file`), Task 2 (`check_fix`, `FixRefused`,
  `FixResult`, `pr_title`, `pr_body`, `BRANCH`), Task 3 (`record.catalog.yaml`, `fix_base.json` in the round's directory).
- Produces:
  - `catalog_fixes: bool = False` on the `github` block of the config.
  - `@activity.defn(name="propose_fix") async def propose_fix(self, issue: int, round_id: str, workspace: str) -> FixResult`.
    It never raises for what the job wrote or for a GitHub write that fails: both end in `refused`.

`propose_fix`, in order:

1. Read `record.fixed.yaml` and `outcome.json`'s `record_fix` from the workspace as untrusted output;
   `check_fix` against the round directory's `record.catalog.yaml`. A `FixRefused` is the result's `refused`.
2. When `fix_base.json`'s `ref` is the pinned commit: the file at `main` must equal the file at that commit,
   else `refused = "the record changed in the catalog since this round read it"`.
3. Declined: when the branch's file already equals the fixed text and `find_pr(branch, state="closed")`
   gives a pull request that is not merged and none is open,
   `refused = "the catalog closed this fix without merging it: pull request #N"`.
4. With `catalog_fixes` off: return `FixResult(fields=...)` (`filed` False, `refused` empty).
5. `branch_from(branch, "main")`, `put_file(path, text, branch, f"fix({record}): {', '.join(fields)}")`.
6. No open pull request: `create_pr(pr_title(...), pr_body(...), branch, "main")`. One open and a commit was
   made: `comment(number, pr_body(...))`. One open and no commit: nothing.
7. Return `FixResult(fields, pr, url, filed=True)`. A `GitHubError` or `RuntimeError` in steps 5 and 6:
   `refused = f"the pull request could not be filed: {error}"`.

`mia_data/cli.py` builds the catalog client with `repo_token_fn(cfg, cfg.github.catalog_repo)` when
`catalog_fixes` is on, and as today when it is off.

- [ ] **Step 1: Write the failing tests**

```python
async def test_propose_fix_files_one_pull_request_with_the_debuggers_text(tmp_path):
    result = await t.a.propose_fix(1, ROUND, str(ws))
    assert result == FixResult(["data.download_url"], pr=12, url=PR_URL, filed=True)
    assert fake.branches["mia/fix/rec-1"][RECORD_PATH] == FIXED_BYTES     # byte for byte
    assert fake.pulls[12]["title"].startswith("Fix data.download_url:") and "svc" not in fake.pulls[12]["body"]

async def test_propose_fix_run_again_files_nothing_twice(tmp_path):
    fake.fail_next("PUT")                                    # the branch is made, the commit fails
    assert (await t.a.propose_fix(1, ROUND, str(ws))).refused.startswith("the pull request could not be filed")
    again = await t.a.propose_fix(1, ROUND, str(ws))
    assert again.filed and len(fake.pulls) == 1 and fake.commits("mia/fix/rec-1") == 1

async def test_a_fix_equal_to_the_branch_adds_no_commit(tmp_path): ...      # open PR, same text: no commit, no comment
async def test_a_later_fix_adds_a_commit_and_a_comment_to_the_open_pull_request(tmp_path): ...
async def test_a_fix_the_catalog_declined_is_not_filed_again(tmp_path): ...
async def test_a_fix_for_a_record_that_changed_on_main_is_dropped(tmp_path): ...
async def test_an_unreasoned_change_is_refused_and_nothing_is_written(tmp_path): ...
async def test_an_installation_that_files_no_fixes_says_what_it_would_propose(tmp_path):
    # catalog_fixes off: FixResult(["data.download_url"]) and the fake saw no write
```

- [ ] **Step 2: Run and see them fail.** `PYTHONPATH=$PWD pixi run -q python -m pytest -q tests/test_mia_activities.py -k fix`
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run `tests/test_mia_activities.py` whole; all pass.**
- [ ] **Step 5: Commit** — `data: a fix the debugger left is checked and filed as a pull request against the catalog`

---

### Task 5: The round runs it and says so

**Files:**
- Modify: `mia_data/workflows.py` (`_advise`, `_stage`, `_finish`), `mia_data/models.py` (`DatasetState`),
  `mia_data/activities.py` (`set_stage`)
- Test: `tests/test_mia_workflows.py`, `tests/test_mia_activities.py`

**Interfaces:**
- Consumes: `propose_fix`, `FixResult`, `fix_line` (Tasks 2 and 4); `DebugResult.fix` (Task 3).
- Produces: `DatasetState.fix_pr: int = 0`; the subject's data key `fix_pr` (0 when none), written by
  `set_stage` beside `waits_for`, carried by `_stage(..., fix_pr=0)` and `_finish(..., fix_pr=0)` exactly as
  `waits_for` is, and kept through a debugging cycle that starts no round (`self.stopped_fix`).

In `_advise`, after `read_debug`: when `result.fix and workflow.patched("propose-fix")`, run `propose_fix`
(`seconds=300`, `result_type=FixResult`) and append `fix_line(fix)` to what the round says: to the stop's
text when the outcome is `blocked`, to the pass's result (`_found`) when it is `rerun`. `fix_pr` is written
only when the outcome is `blocked`, `result.waits_for == RECORD` and `fix.filed`.

- [ ] **Step 1: Write the failing tests.** In the `Mocks` of `tests/test_mia_workflows.py`, add a
  `propose_fix` activity that records the call and returns `self.fix_result`, and record
  `rec("stage_fix", stage, state.fix_pr if state else 0)` in the mock `set_stage`.

```python
async def test_a_debuggers_fix_is_filed_and_the_stop_names_its_pull_request(env):
    result = DebugResult("blocked", "the link serves a stub", "change it", waits_for="record", fix=True)
    m = Mocks(debug_cycles=1, states=CROP_FAILS, debug_result=result,
              fix_result=FixResult(["data.download_url"], pr=12, url="https://github.test/pull/12", filed=True))
    async with started(env, m, signal="restart") as h:
        await run_again(env, h, m)
        await idle(h, m, "blocked")
    assert m.of("stage_fix")[-1] == ("blocked", 12)
    assert "**Proposed to the catalog:** [#12](https://github.test/pull/12): data.download_url" in m.of("set_stage")[-1][1]

async def test_a_fix_found_in_passing_is_filed_and_the_round_goes_on(env): ...   # rerun + fix: review reached, no fix_pr
async def test_a_refused_fix_leaves_the_stop_as_it_is_and_says_why(env): ...     # refused: fix_pr 0, the reason in the entry
async def test_a_debugger_with_no_fix_runs_no_propose_fix(env): ...              # m.of("propose_fix") == []
```

In `tests/test_mia_activities.py`: `set_stage` writes `fix_pr` into the subject's data and the next stage
write empties it, as the `waits_for` test beside it does.

- [ ] **Step 2: Run and see them fail.**
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run `tests/test_mia_workflows.py tests/test_mia_activities.py`; all pass, the replay tests
  among them without a new recording.** Then record a history of a round whose debugger left a fix
  (`MIA_DATA_RECORD_HISTORY=1`, `docs/development.md`, Workflow code must stay deterministic) and add its
  replay test.
- [ ] **Step 5: Commit** — `data: a round files its debugger's fix and its stop names the pull request`

---

### Task 6: The repair agent waits for the catalog

**Files:**
- Modify: `mia_buffers/repair.py` (`plan_for`, `STEP_WORDS`), `mia_buffers/config.py` (`RepairCfg`),
  `mia_buffers/sweep.py` (`_do`, a new `_catalog`, `_work`, `run`, `QUIET_STEPS`, `_patient`)
- Test: `tests/test_buffers_repair.py`, `tests/test_buffers_sweep.py`

**Interfaces:**
- Consumes: the subject's data `fix_pr` (Task 5); `GitHub.get_pr`, `issue_comments`, `check_runs` (Task 1),
  `get_file`; `mia_data.catalog.downloaded`, `record_paths`.
- Produces:
  - `repair.OUTSIDE_STEPS = ("await_fix", "await_download")`; `RepairCfg.fix_days: float = Field(default=14, gt=0)`.
  - `plan_for` for the rule `record gap`: with `fix_pr` in the subject's data,
    `[{"do": "await_fix", "pr": N}, {"do": "await_download", "pr": N}, {"do": "go"}]`; without, the `needs`
    step it gives today.
  - While a case's next step is one of `OUTSIDE_STEPS`: `case["data"]["awaits"] == "catalog"` and
    `case["data"]["needs"]` says what the catalog has to do. Both are removed when the step is done. Task 7
    reads `awaits`.

The steps, in `_catalog(case, step)` on `self.activities.gh_catalog`:

| step | result | when |
|---|---|---|
| `await_fix` | `"merged"` | the pull request's `merged` is true |
| | `Refused("the catalog closed pull request #N without merging it: <last comment of a person, 300 characters; or 'no comment'>")` | closed, not merged |
| | ``Refused("the check `<name>` failed on pull request #N")`` | a check run of its head with the conclusion `failure` |
| | `Refused("nobody at the catalog has answered pull request #N in <days> days")` | open, `updated_at` older than `fix_days` |
| | `None` | otherwise |
| `await_download` | `"it was never downloaded: a round reads the catalog's main"` | `downloaded` has no entry for the record |
| | `"the download holds the fix"` | the record's file at the entry's `record_commit` equals the file at the pull request's `merge_commit_sha` |
| | `Refused("the dataset's download has not caught up with the fix in <days> days")` | waiting longer than `fix_days` (`step.setdefault("since", self.now)`) |
| | `None` | otherwise |

Rules around them:

- Both are `QUIET_STEPS` and `_patient`: they change no subject and have their own limit.
- A `Refused` from one of them sets `data["needs"]` to the refusal's text alone, with no "was refused" before it.
- The first pass at `await_fix` writes one entry, marker `await`:
  `waits for the catalog to merge [pull request #N](<html_url>).`
- **Places.** A case with `data["awaits"]` is not counted in `self.working`, and `_work` takes no place for
  it while its next step is one of `OUTSIDE_STEPS`. When that step is done and a `go` is next, the case
  takes a place as an open case does, or waits for one to the next pass.

- [ ] **Step 1: Write the failing tests**

```python
# tests/test_buffers_repair.py
def test_a_record_stop_with_a_pull_request_waits_for_the_catalog_then_runs_again():
    rule, plan = stopped("the link serves a stub", waits_for="record", fix_pr=12)
    assert rule == "record gap"
    assert plan == [{"do": "await_fix", "pr": 12}, {"do": "await_download", "pr": 12}, {"do": "go"}]
    assert stopped("no class is named", waits_for="record")[1][0]["do"] == "needs"

# tests/test_buffers_sweep.py — the world gets a fake catalog: pulls, comments, check runs, files, downloads
def test_a_merged_fix_runs_the_dataset_again_from_the_beginning(world): ...
    # stage blocked, waits_for record, fix_pr 12; sweep: case working, data["awaits"] == "catalog",
    # one "waits for the catalog" entry; merge; sweep: repair_actions == ["go"], "awaits" gone
def test_a_fix_the_catalog_closed_needs_a_person_and_quotes_the_maintainer(world): ...
def test_a_fix_whose_check_fails_needs_a_person(world): ...
def test_a_fix_nobody_answers_for_fourteen_days_needs_a_person(world): ...
def test_a_downloaded_record_is_run_again_only_once_its_download_holds_the_fix(world): ...
def test_cases_that_wait_for_the_catalog_take_no_place(tmp_path, monkeypatch):
    world = World(tmp_path, monkeypatch, max_parallel=1)   # two datasets await the catalog, a third failed
    world.sweep()
    assert a diagnosis job was submitted for the third
def test_a_person_who_acts_ends_the_wait_for_the_catalog(world): ...   # a page action after the case opened: dropped
```

Extend the helpers `stopped(...)` and `World.stage(...)` with `fix_pr`, as they carry `waits_for`.

- [ ] **Step 2: Run and see them fail.**
  `PYTHONPATH=$PWD pixi run -q python -m pytest -q tests/test_buffers_repair.py tests/test_buffers_sweep.py`
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run the two files whole; all pass.**
- [ ] **Step 5: Commit** — `repair: a record's stop with a pull request waits for the catalog and is then run again`

---

### Task 7: The status `needs catalog`

**Files:**
- Modify: `mia_buffers/api.py` (`STATUSES`, `status_of`, `_repair_of`), `mia_buffers/activities.py`
  (`FOLLOWED_STATUSES`, `_followed_state`'s docstring), `mia_buffers/ui/dom.js` (`PILL_HELP`),
  `mia_buffers/ui/overview.js` (`STATUS_ORDER`, the help map, `SECTION_OF`, a fold and its list),
  `mia_buffers/ui/operations.js` (the counts line)
- Test: `tests/test_buffers_api.py`, `tests/test_buffers_ui.py`, the request tests in
  `tests/test_buffers_workflows.py` or wherever `_followed_state` is tested

**Interfaces:**
- Consumes: `case["data"]["awaits"]` (Task 6).
- Produces: `_repair_of` returns `awaits` with the rest; `status_of` gives `"needs catalog"` when the agent
  acts, the case is `open` or `working`, `repair["awaits"] == "catalog"` and the phase is `stopped` or
  `waiting`. That test stands before the one for `in repair`.

Help text, in `PILL_HELP`: `"needs catalog": "A fix for its catalog record was proposed to the catalog, and
it waits for that to be taken. Nothing here waits for a person."`

On the Overview the section comes after *needs human* and before *in repair*, titled *Waits for the
catalog*, and lists the subjects as the *in repair* section does, each with its case's `needs`.

- [ ] **Step 1: Write the failing tests**

```python
# tests/test_buffers_api.py: rows for the status table
("stopped", False, {"state": "working", "awaits": "catalog"}, True, "needs catalog"),
("stopped", False, {"state": "working", "awaits": "catalog"}, False, "needs human"),   # the agent only reports
("stopped", False, {"state": "gave-up", "awaits": None}, True, "needs human"),
("stopped", True, {"state": "working", "awaits": "catalog"}, True, "shelved"),
# and: GET /subjects?status=needs catalog lists a dataset whose case awaits the catalog

# the request: a dataset that reads `needs catalog` is followed
assert _followed_state({"state": "stopped", "data_stage": "blocked", "status": "needs catalog"}) == "needs catalog"
```

In `tests/test_buffers_ui.py`: the Overview renders a subject with the status `needs catalog` under the new
section, and `PILL_HELP` has the word.

- [ ] **Step 2: Run and see them fail.**
- [ ] **Step 3: Implement.** Grep for every list of the statuses (`"in repair"`) in `mia_buffers/` and
  `mia_buffers/ui/` and add the word wherever the six are listed.
- [ ] **Step 4: Run `tests/test_buffers_api.py tests/test_buffers_ui.py` and the request tests; all pass.
  `pixi run lint` (Biome checks the page's modules).**
- [ ] **Step 5: Commit** — `status: a dataset that waits for the catalog reads needs catalog`

---

### Task 8: Docs, the whole suite, the live check

**Files:**
- Modify: `docs/development.md`, `AGENTS.md`, `docs/github-app.md`, `docs/deployment.md` (the setting)

- [ ] **Step 1: `docs/development.md`.** Beside the paragraph on `waits_for`: the fix (`mia_data/fix.py`,
  `propose_fix`), `fix_pr`, the two waiting steps, their limits, places, and the status.
- [ ] **Step 2: `AGENTS.md`.** One new rule, **A broken record is fixed in the catalog, never here**: only the
  debugger writes a fix; the worker commits the debugger's text after `check_fix` and never rewrites a
  record's file; one branch and one pull request per record; a round never reads a correction the catalog
  has not merged; a wait on the catalog is a step of a case with a look and a limit. In the rule *Only a
  subject's status says that a human is needed*, add `needs catalog` to the list and say it is read from a
  case that waits for the catalog.
- [ ] **Step 3: `docs/github-app.md` and `docs/deployment.md`.** After the owner has installed the App on
  the catalog: set `github.catalog_fixes: true` in `mia.yaml` and `mia restart`; nothing else is configured.
- [ ] **Step 4: The whole suite, lint and typecheck.** `pixi run test`, `pixi run lint`, `pixi run typecheck`.
- [ ] **Step 5: Commit** — `docs: record fixes`
- [ ] **Step 6: After the user's go-ahead: merge onto `dev`, `mia restart`, and check live on dev with
  `catalog_fixes` off.** Press Restart on `marburg-macrophage-cells-nuclei-fluorescence`. Expected: the
  debugger leaves a fix for `data.download_url`; the stop's entry reads *A fix for the catalog was written
  and not filed* with that field; the dataset reads `needs human` (nothing was filed). Read the job record's
  `record.fixed.yaml` against the catalog's file: one changed link, one added evidence URL, no other line.
