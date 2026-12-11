# Host Ledger Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or
> superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Host approvals become rows of buffer-api's database, each for one dataset or for all datasets; a job
gets only the hosts approved for its dataset; the page shows and changes approvals; hosts can be approved
automatically.

**Architecture:** buffer-api owns one table, `host_approvals`, and generates csub's policy file from it (the
file stays the union of all approvals, because the broker cannot tell datasets apart). Workers stop asking
"is this host in the policy?" and ask buffer-api "which of these hosts are approved for this dataset?". A run
that stops over hosts writes them as a typed field, and the repair agent resumes it once they are approved.

**Tech Stack:** Python 3 (stdlib `sqlite3`, pydantic models, Temporal workflows and activities), the page's
plain ES modules (no build step), pytest, node for the page's module tests.

**Spec:** `docs/specs/2026-12-11-host-ledger.md` (v0.6). Read it first; section numbers below (§) are the spec's.

## Global Constraints

- Work on the branch `host-ledger` in the worktree `mia-workflows-host-ledger`. Commit each task; never push;
  the branch is merged onto `dev` only when the user says so.
- Run scripts and tests in the worktree with `PYTHONPATH=$PWD` (the shared pixi python otherwise imports the
  main checkout).
- Result dataclasses in `models.py` and workflow state are wire format: add fields with defaults, never rename
  or remove one.
- Workflow code is deterministic. If a `test_replay_*` test fails, guard the change with
  `workflow.patched("host-stop")` and re-record the fixture (`docs/development.md` says how).
- The page holds no token and has no build step. A button calls an action route; every other route the page
  uses is a read route. What a job or a record wrote is inserted as text, never as HTML.
- Worker routes of buffer-api take the bearer token; workers call them through `mia_core.registry.Registry`.
- No real paths or host names in tracked files: the check under that title in `AGENTS.md` prints nothing for
  `git diff dev`. Use `example.org`-style names in tests.
- Style: descriptive names, a plain-language docstring line on each new function, type hints, line length 120.
  Comments and docs say what the code does, never what it replaced.
- Per task, run only the tests named in the task. The full `pixi run test`, `lint` and `typecheck` run once, in
  Task 10.
- Never approved, by anybody: a GitHub host other than `raw.githubusercontent.com`, an IP address, the
  installation's own host (`HostCheck.never_approved`). `raw.githubusercontent.com` is approved only by a row
  of the dataset, never by a system row or the base policy.
- Automatic approval: off by default; exact host names only; for the one dataset; at most **5** refused hosts
  per dataset; never a host a person withdrew.
- Commit messages end with `Co-Authored-By: Claude Fable 5.2 <noreply@anthropic.com>`.

## Review Focus

Inputs the spec implies and no task's main tests exercise. Each has its test in the task named.

1. **A host written differently** (`Zenodo.ORG`, a trailing dot, a port) sent to `/hosts/actions`: it is
   refused with 422, and never stored as a second row beside `zenodo.org`. (Task 4)
2. **A malformed `/hosts/actions` body**: no hosts, both `records` and `all`, neither of them: 422, nothing
   written. (Task 4)
3. **A refused-host report for a dataset buffer-api has no catalog record for**, with automatic approval on:
   the host is recorded, nothing is approved, the answer is 200. (Task 6)
4. **A broken line in `approved-hosts.jsonl` at the upgrade**: buffer-api refuses to start, naming the line, and
   the upgrade is not marked as done. (Task 3)
5. **`?ask=` with junk** (not host names, hundreds of entries): junk is dropped, more than 64 names is a 422,
   and no junk name ever comes back in `usable`. (Task 3)

## File Structure

| File | Responsibility after this plan |
|---|---|
| `mia_buffers/ledger.py` | the `host_approvals` table and its three methods |
| `mia_core/hosts.py` | generating the policy from hosts a caller supplies; reading approved hosts straight from the database file for `mia up`; reading the old approvals file for the upgrade |
| `mia_ops/services.py` | `mia up` generates from the database, refuses a database a job can write |
| `mia_buffers/hosts.py` | the rules: is a host approved for a dataset, which hosts are usable, the card's rows, the upgrade's rows |
| `mia_buffers/api.py` | routes and writes: the upgrade at start, `/hosts/actions`, `usable`/`needs`, `approve_for`, automatic approval, the extended `GET /hosts` routes |
| `mia_core/registry.py`, `mia_data/binding.py`, `mia_data/activities.py`, `mia_data/jobspec.py`, `mia_buffers/activities.py` | a job's hosts come from `usable` |
| `mia_data/models.py`, `mia_data/workflows.py` | the hosts a run stopped on, as a field |
| `mia_buffers/repair.py`, `mia_buffers/sweep.py` | the two host rules read that field |
| `mia_buffers/ui/hosts.js` (new) | the Hosts page, a host's page, the dataset's Hosts card |
| `mia_buffers/ui/subjects.js`, `actions.js`, `operations.js`, `app.js`, `index.html`, `app.css` | wiring, the dialog's choice, the texts |

---

### Task 0: Bring the branch up to date

`dev` has moved since the branch was cut (the round's typed stop, `DatasetState.error`, is on `dev` and Task 7
builds on it).

- [ ] **Step 1:** In the worktree: `git merge dev`. Expected: a clean merge (the branch holds only this spec
  and plan).
- [ ] **Step 2:** `PYTHONPATH=$PWD pixi run pytest tests/test_buffers_hosts.py tests/test_core_policy.py -q`.
  Expected: PASS.

---

### Task 1: The approvals table, and the policy generated from it

**Files:**
- Modify: `mia_buffers/ledger.py` (schema near line 99; methods beside `put_kv`)
- Modify: `mia_core/hosts.py` (`generate_policy`, `approved_hosts`)
- Modify: `mia_ops/services.py` (`ensure_policy`)
- Test: `tests/test_buffers_ledger.py`, `tests/test_core_policy.py`, `tests/test_mia_ops_services.py`

**Interfaces:**
- Produces, `Ledger`:
  - table `host_approvals(host TEXT, record TEXT, state TEXT, at TEXT, by TEXT, kind TEXT, number INTEGER,
    round TEXT, PRIMARY KEY (host, record))`; `record` is `''` for a system approval.
  - `put_host_approvals(self, rows: list[dict], drop: Sequence[tuple[str, str]] = ()) -> None`: insert or
    replace each row by `(host, record)`, delete each `(host, record)` in `drop`, in one transaction.
  - `host_approvals(self, record: str | None = None) -> list[dict]`: every row ordered by `(host, record)`;
    with `record`, that dataset's rows and the system rows.
  - `approved_hosts(self) -> list[str]`: the distinct hosts of rows with `state = 'approved'`, sorted.
- Produces, `mia_core.hosts`:
  - `IMPORTED_KEY = "hosts_imported"` (the `kv` key the upgrade sets, Task 3).
  - `generate_policy(base_policy, policy_dir, writable=(), approved: Callable[[], list[str]] | None = None)`:
    `approved` returns the hosts to add to the base policy; `None` keeps reading `approved-hosts.jsonl`. The
    loop that reads again after writing stays, calling `approved()` both times.
  - `ledger_hosts(ledger_file: Path) -> list[str] | None`: opens the SQLite file read-only
    (`sqlite3.connect(f"file:{path}?mode=ro", uri=True)`) and returns what `Ledger.approved_hosts` would;
    `None` when the file is missing, has no `host_approvals` table, or its `kv` has no `IMPORTED_KEY` row.
  - `approval_lines(policy_dir: Path) -> list[dict]`: every line of `approved-hosts.jsonl` as its dict, checked
    as `approved_hosts` checks it today (a `PolicyError` naming the file and line). `approved_hosts` becomes
    the distinct hosts of `approval_lines`.
- Produces, `mia_ops.services.ensure_policy(stack)`: generates with
  `approved = lambda: [*hosts, *package_hosts]` where `hosts` is `ledger_hosts(<buffers service's
  local_root>/service/buffers.sqlite)` read anew on each call, falling back to `approved_hosts(policy_dir)`
  while it is `None`. Exits with `mia: paths.local_root: ...` when that `service` directory is inside, or
  contains, a path of `writable_mounts(stack)` (use `placement_problem`'s containment test).

- [ ] **Step 1: Write the failing tests**

```python
# tests/test_buffers_ledger.py
def test_host_approvals_are_one_row_per_host_and_record(tmp_path):
    ledger = Ledger(tmp_path / "l.sqlite")
    row = {"host": "a.org", "record": "rec-a", "state": "approved", "at": "2026-12-11T00:00:00Z",
           "by": "page", "kind": "dataset", "number": 3, "round": ""}
    ledger.put_host_approvals([row, {**row, "record": ""}])
    ledger.put_host_approvals([{**row, "state": "withdrawn", "by": "kr"}])
    assert [(r["record"], r["state"], r["by"]) for r in ledger.host_approvals()] == [
        ("", "approved", "page"), ("rec-a", "withdrawn", "kr")]
    assert ledger.host_approvals("rec-b") == [{**row, "record": ""}]
    assert ledger.approved_hosts() == ["a.org"]
    ledger.put_host_approvals([], drop=[("a.org", "")])
    assert ledger.approved_hosts() == []

# tests/test_core_policy.py
def test_the_policy_is_generated_from_the_hosts_it_is_given(tmp_path):  # base allows zenodo.org
    generate_policy(base, policy_dir, approved=lambda: ["b.org", "*.dl.example"])
    assert set(allowed_patterns(policy_dir)) == {"zenodo.org", "b.org", "*.dl.example", "dl.example"}

def test_a_generation_that_read_an_older_list_writes_again(tmp_path):
    answers = iter([["old.org"], ["old.org", "new.org"], ["old.org", "new.org"], ["old.org", "new.org"]])
    generate_policy(base, policy_dir, approved=lambda: next(answers))
    assert "new.org" in allowed_patterns(policy_dir)

def test_ledger_hosts_is_none_until_the_upgrade_ran(tmp_path):
    assert ledger_hosts(tmp_path / "none.sqlite") is None
    ledger = Ledger(tmp_path / "l.sqlite"); ledger.put_host_approvals([row])   # row as above
    assert ledger_hosts(tmp_path / "l.sqlite") is None
    ledger.put_kv(IMPORTED_KEY, {"at": "2026-12-11T00:00:00Z"})
    assert ledger_hosts(tmp_path / "l.sqlite") == ["a.org"]
```

In `tests/test_mia_ops_services.py`, beside `test_up_generates_the_policy_and_starts_the_broker_on_it`:
`test_up_reads_the_approved_hosts_from_the_ledger` (a ledger with the flag and one approved row: the host is in
the generated policy and a host only in the jsonl is not), `test_up_reads_the_approvals_file_until_the_upgrade_ran`
(a ledger without the flag: the jsonl host is in the policy), `test_up_refuses_a_ledger_a_worker_can_write`
(`paths.local_root` under a worker's read-write bind: exit code and a message naming `paths.local_root`).

- [ ] **Step 2:** Run them: `PYTHONPATH=$PWD pixi run pytest tests/test_buffers_ledger.py tests/test_core_policy.py tests/test_mia_ops_services.py -q -k "host_approvals or generated_from or older_list or ledger_hosts or up_reads or ledger_a_worker"`. Expected: FAIL (names not defined).
- [ ] **Step 3:** Implement the interfaces above. `ledger_hosts` reads with plain SQL; `mia_core` must not import
  `mia_buffers`.
- [ ] **Step 4:** Run the same command, then the three test files whole. Expected: PASS.
- [ ] **Step 5:** Commit: `git add mia_buffers/ledger.py mia_core/hosts.py mia_ops/services.py tests/...` with
  the message `hosts: approvals are a table of the ledger, and the policy is generated from it`.

---

### Task 2: Is a host approved for a dataset

**Files:**
- Modify: `mia_buffers/hosts.py`, `mia_core/hosts.py` (one helper)
- Test: `tests/test_buffers_hosts.py`

**Interfaces:**
- Consumes: approval rows as `Ledger.host_approvals` returns them.
- Produces, `mia_core.hosts.base_hosts(base_policy: Path) -> list[str]`: the base policy's
  `broker.allowed_hosts` (public face of `_read_base`).
- Produces, `HostCheck`:
  - `base_patterns(self) -> list[str]`: `base_hosts(self.base_policy)` plus `self.network.package_hosts`.
    Raises `OSError`/`ValueError` when the base policy cannot be read.
  - `approved_as(self, host: str, record: str, rows: list[dict], base: list[str]) -> str | None`: `"base"`,
    `"system"`, `"dataset"` or `None`, checked in that order. `base`: `missing_hosts([host], base)` is empty.
    `system`/`dataset`: an `approved` row with `record == ""` / `record == record` names the host, or names a
    pattern for which `covered(host, pattern)`. A pattern `*.<domain>` asked about is approved only by a row
    that names that pattern, or by the base. `raw.githubusercontent.com` answers `"dataset"` or `None` only.
  - `usable(self, record: str, hosts: Iterable[str], rows: list[dict], base: list[str]) -> list[str]`: of
    `hosts`, those `approved_as` something, sorted, each once; a name approved through a row's pattern is
    given as that pattern.
  - `missing(self, needed: Needed, rows: list[dict]) -> Needed`: host -> the records of `needed[host]` for
    which `approved_as` is `None`; hosts with no such record left out. (Replaces the present
    `missing(needed, approved)`.)
  - `needs(self, record: str, record_hosts: list[str], refused: list[str], rows: list[dict], base: list[str])
    -> list[dict]`: one entry per host of `self.group({record: [*record_hosts, *refused]})`:
    `{"host", "why": ["record"] | ["refused"] | ["record", "refused"], "state": "base" | "system" | "dataset" |
    "waiting", "approval": row | None}`; `approval` is the dataset's row for the host if there is one (also a
    withdrawn one), else the system row.
- Remove `HostCheck.approve` (its caller goes in Task 3).

- [ ] **Step 1: Write the failing tests** in `tests/test_buffers_hosts.py`, with the file's `check(tmp_path)`
  helper (base policy allows `zenodo.org`; give it `package_hosts=["pypi.org"]` for these):

```python
def row(host, record="", state="approved"):
    return {"host": host, "record": record, "state": state, "at": "t", "by": "page", "kind": "dataset",
            "number": 1, "round": ""}

def test_a_host_is_approved_for_a_dataset_by_the_base_a_system_row_or_its_own_row(tmp_path):
    c = check(tmp_path); base = c.base_patterns()
    rows = [row("sys.org"), row("*.fam.example"), row("own.org", "rec-a"), row("*.dl.example", "rec-a"),
            row("gone.org", "rec-a", "withdrawn")]
    as_ = lambda host, record="rec-a": c.approved_as(host, record, rows, base)
    assert [as_("zenodo.org"), as_("pypi.org"), as_("sys.org"), as_("x.fam.example")] == [
        "base", "base", "system", "system"]
    assert [as_("own.org"), as_("x.dl.example"), as_("*.dl.example")] == ["dataset", "dataset", "dataset"]
    assert [as_("own.org", "rec-b"), as_("x.dl.example", "rec-b"), as_("gone.org"), as_("other.org")] == [None] * 4

def test_raw_github_is_approved_by_the_datasets_own_row_alone(tmp_path):
    c = check(tmp_path, base_hosts=["raw.githubusercontent.com"])
    rows = [row(RAW_GITHUB), row(RAW_GITHUB, "rec-a")]
    assert c.approved_as(RAW_GITHUB, "rec-a", rows, c.base_patterns()) == "dataset"
    assert c.approved_as(RAW_GITHUB, "rec-b", rows, c.base_patterns()) is None

def test_a_name_under_an_approved_pattern_is_usable_as_the_pattern(tmp_path):
    c = check(tmp_path)
    rows = [row("*.dl.example", "rec-a"), row("own.org", "rec-a")]
    assert c.usable("rec-a", ["abc.dl.example", "own.org", "no.org"], rows, c.base_patterns()) == [
        "*.dl.example", "own.org"]

def test_needs_says_why_and_how_each_host_stands(tmp_path):
    c = check(tmp_path)
    got = c.needs("rec-a", ["zenodo.org", "own.org"], ["own.org", "wait.org"], [row("own.org", "rec-a")],
                  c.base_patterns())
    assert [(n["host"], n["why"], n["state"]) for n in got] == [
        ("own.org", ["record", "refused"], "dataset"), ("wait.org", ["refused"], "waiting"),
        ("zenodo.org", ["record"], "base")]
    assert got[0]["approval"]["by"] == "page" and got[1]["approval"] is None
```

Also rewrite `test_missing_groups_the_records_by_host` and
`test_a_records_github_urls_need_raw_github_alone_and_each_dataset_its_own_approval` for `missing(needed,
rows)`: a host approved for `rec-a` alone is still missing for `rec-b`.

- [ ] **Step 2:** `PYTHONPATH=$PWD pixi run pytest tests/test_buffers_hosts.py -q`. Expected: the new tests FAIL.
- [ ] **Step 3:** Implement. If the `check` helper takes no `base_hosts` argument, add one.
- [ ] **Step 4:** Run again. Expected: PASS.
- [ ] **Step 5:** Commit: `hosts: a host is approved for a dataset by the base policy, a system row or its own`.

---

### Task 3: buffer-api reads and writes rows, and moves the old approvals over

**Files:**
- Modify: `mia_buffers/hosts.py` (`upgrade_rows`), `mia_buffers/api.py` (`ActionBody`, the prep body,
  `_refused_hosts`, `_unapproved`, the subject view near line 1286, `_hosts_missing`, `_check_hosts`,
  `_approve_for`, `_act_on`, `main` near line 2937), `mia_core/hosts.py` (delete `approve_hosts`, `_take_back`)
- Test: `tests/test_buffers_api.py`, `tests/test_buffers_hosts.py`, `tests/test_core_hosts.py` (drop the tests
  of the deleted functions)

**Interfaces:**
- Consumes: Task 1 (`put_host_approvals`, `host_approvals`, `approved_hosts`, `generate_policy(approved=)`,
  `approval_lines`, `IMPORTED_KEY`), Task 2 (`approved_as`, `usable`, `missing`, `needs`, `base_patterns`).
- Produces, `mia_buffers.hosts.upgrade_rows(lines: list[dict], raw_github: dict[str, list[str]], needed:
  Needed, members: Callable[[str, int], list[str]], started: set[str]) -> list[dict]` (pure):
  - `lines`: `approval_lines`' dicts; `raw_github`: the `kv` entry `dataset_hosts`; `needed`: host -> records
    that need it, over every record of the newest catalog and every refused list; `members(kind, number)`: the
    records of that dataset, request or buffer; `started`: the records that have a dataset subject.
  - For each line whose host is not `raw.githubusercontent.com`: a row `{host, record, state: "approved", at,
    by, kind, number, round: ""}` (taken from the line) for each record in `needed[host]` that is in
    `members(line.kind, line.number)` or in `started`. The first line for a `(host, record)` wins.
  - For each `record, hosts` of `raw_github`: a row for each host (`kind: "dataset"`, `by`/`at` from the
    matching line if there is one, else `"page"` and the newest line's `at`).
  - Never a row with `record == ""`.
- Produces, `BufferService`:
  - `_approve(self, hosts: list[str], records: list[str] | None, *, by: str, kind: str | None, number: int |
    None, round_id: str = "") -> list[dict]`: under `self._lock`, writes an `approved` row for each
    `(host, record)` (`records=None`: one system row per host) that has no `approved` row yet, then
    regenerates the policy with `approved=lambda: [*self.ledger.approved_hosts(), *package_hosts]`. Rows are
    committed before the file is written; when generation raises `PolicyError` the rows are put back as they
    were (`drop` for those that did not exist) and the error is re-raised. Returns the rows it wrote. Task 4
    and Task 6 call it.
  - `GET /datasets/<record>/hosts[?ask=a.org,b.org]` answers `{"hosts", "approved", "usable", "needs"}`:
    `hosts` the refused list; `approved` the hosts of the dataset's `approved` rows; `usable =
    check.usable(record, [*hosts, *ask], rows, base)`; `needs` from `check.needs` with the record's hosts as
    `_needed(records=[record])` computes them, `null` when the base policy cannot be read or the record is in
    no synced catalog. `ask`: lower-cased, names that are not `is_host_or_pattern` dropped, more than 64 a 422.
  - A subject view's `hosts` is the refused hosts for which `approved_as` is `None` (and that no waiting
    pattern covers, as now); `hosts_approved` the rest of the refused list.
  - `ActionBody.approve_for: Literal["datasets", "all"] = "datasets"`, and the same field on the body of
    `POST /prep`. A start action's `approve_hosts` are written through `_approve`: with `datasets`, for each
    host the records of `needed()[host]`; with `all`, `records=None`, except `raw.githubusercontent.com`, which
    always goes to its records. The timeline entry stays one entry on the subject acted on:
    `**Hosts approved:** <hosts> for the datasets that need them by <actor>` or `... for all datasets by ...`.
  - At start (`main`): if `ledger.kv(IMPORTED_KEY)` is `None`, compute `upgrade_rows`, `put_host_approvals`,
    then `put_kv(IMPORTED_KEY, {"at": <now>, "rows": <count>})`; a `PolicyError` from `approval_lines` exits
    as the present `generate_policy` error does, with nothing written. Then generate with the ledger's hosts.
  - `_approve_for` and every read of the `kv` entry `dataset_hosts` outside the upgrade are removed.

- [ ] **Step 1: Write the failing tests**

```python
# tests/test_buffers_hosts.py
def test_the_upgrade_gives_each_approval_to_the_datasets_it_was_made_for():
    lines = [
        {"host": "a.org", "at": "t1", "by": "kr", "kind": "dataset", "number": 1},
        {"host": "b.org", "at": "t2", "by": "kr", "kind": "prep", "number": 7},
        {"host": "c.org", "at": "t3", "by": "kr", "kind": "dataset", "number": 1},
        {"host": RAW_GITHUB, "at": "t4", "by": "kr", "kind": "dataset", "number": 1},
    ]
    needed = {"a.org": ["rec-a", "rec-new"], "b.org": ["rec-a", "rec-b", "rec-c"], "c.org": ["rec-new"],
              RAW_GITHUB: ["rec-a", "rec-b"]}
    members = lambda kind, number: {("dataset", 1): ["rec-a"], ("prep", 7): ["rec-b", "rec-x"]}[kind, number]
    rows = upgrade_rows(lines, {"rec-a": [RAW_GITHUB]}, needed, members, started={"rec-a", "rec-b"})
    assert sorted((r["host"], r["record"]) for r in rows) == [
        ("a.org", "rec-a"), ("b.org", "rec-a"), ("b.org", "rec-b"), (RAW_GITHUB, "rec-a")]
    assert all(r["record"] and r["state"] == "approved" for r in rows)
    assert next(r for r in rows if r["host"] == "b.org" and r["record"] == "rec-b")["number"] == 7
```

  In `tests/test_buffers_api.py`, with the `_home` fixture's service (`BufferService(Ledger(...), token="t",
  hosts=check)`) and `call`/`act`:
  - `test_a_host_approved_at_a_start_is_approved_for_the_runs_datasets`: a `go` on `rec-a` with
    `approve_hosts: ["data.example.org"]`: the ledger holds one row `("data.example.org", "rec-a")`;
    `/hosts/missing` for `rec-b` (which names the same host) still lists it; the generated policy allows it.
  - `test_a_start_can_approve_for_all_datasets`: the same with `approve_for: "all"`: one row with
    `record == ""`; `/hosts/missing` for `rec-b` lists nothing. With `raw.githubusercontent.com` among the
    hosts: its row is `rec-a`'s.
  - `test_a_datasets_hosts_say_what_is_usable_and_how_each_stands`: `GET /datasets/rec-a/hosts?ask=...`:
    `usable` holds the asked name once it is approved for `rec-a` and not when it is approved for `rec-b`;
    `needs` has the entries of Task 2's test.
  - `test_ask_drops_junk_and_refuses_more_than_64_names` (Review Focus 5): `ask=NOT A HOST,a.org:443,ok.org`
    with `ok.org` approved: `usable == ["ok.org"]`; 65 names: status 422.
  - `test_a_failed_generation_leaves_no_row`: make `policy_dir` unwritable (as the present test of a failed
    approval does), start with `approve_hosts`: 503 and `ledger.host_approvals() == []`.
  - `test_the_upgrade_runs_once_and_keeps_the_old_file`: a service started over a jsonl with one line and a
    `dataset_hosts` entry: rows exist, `kv(IMPORTED_KEY)` is set, the jsonl and the `kv` entry are unchanged;
    a second start writes nothing new (delete one row by hand first: it stays deleted).
  - `test_a_broken_approvals_line_stops_the_upgrade` (Review Focus 4): a jsonl whose second line is `{`:
    `SystemExit` naming the file and `line 2`; `kv(IMPORTED_KEY)` is `None`; no rows.

  The start and upgrade tests need `main`'s start-up steps callable without a server: move them into
  `prepare_hosts(ledger: Ledger, check: HostCheck, service: BufferService) -> None` and test that.

- [ ] **Step 2:** `PYTHONPATH=$PWD pixi run pytest tests/test_buffers_hosts.py tests/test_buffers_api.py -q -k "upgrade or approved_at_a_start or for_all_datasets or usable or ask_drops or failed_generation or broken_approvals or hosts_missing"`. Expected: the new tests FAIL.
- [ ] **Step 3:** Implement. Existing tests that read `approved-hosts.jsonl` or `dataset_hosts` after an action
  are rewritten to read `ledger.host_approvals()`.
- [ ] **Step 4:** `PYTHONPATH=$PWD pixi run pytest tests/test_buffers_hosts.py tests/test_buffers_api.py tests/test_core_hosts.py tests/test_core_policy.py -q`. Expected: PASS.
- [ ] **Step 5:** Commit: `buffer-api: approvals are written as rows, for a run's datasets or for all`.

---

### Task 4: Approving and withdrawing without starting anything

**Files:**
- Modify: `mia_buffers/api.py` (route table near line 688, a body model, `_hosts_action`, `_withdraw`)
- Test: `tests/test_buffers_api.py`, `tests/test_buffers_ui.py` (route kind only)

**Interfaces:**
- Consumes: `BufferService._approve` (Task 3).
- Produces: route `("POST", r"^/hosts/actions$", "hosts_action", "action")` with the body
  `HostsActionBody(action: Literal["approve", "withdraw"], hosts: list[str] (1 to 20), records: list[str] = [],
  all: bool = False)`; exactly one of `records` (non-empty) and `all`.
  - approve + `all`: each host must be `is_host_or_pattern`, not `never_approved`, not
    `raw.githubusercontent.com`. Any other host is accepted, needed or not.
  - approve + `records`: additionally each host must be needed by each named record
    (`self._needed(records=records)`).
  - A host is taken as written: one that is not lower-case, has a trailing dot or a port is a 422.
  - Answer 200 `{"approved": [{"host", "record"}...]}` (also when nothing was missing) or
    `{"withdrawn": [...]}`.
  - Timeline: for each record that has a dataset subject, one entry
    `**Hosts approved:** <hosts> for this dataset by <actor>`; for a system approval, the same with
    `for all datasets` on each dataset subject for which the host was waiting. A withdrawal of dataset rows:
    `**Hosts withdrawn:** <hosts> by <actor>` on that dataset; of a system row: no entry. The actor is what
    `_actor` gives the other action routes.
  - The rows carry `kind="dataset"` and the dataset subject's number where there is one, else `kind=None`.
- Produces `BufferService._withdraw(self, hosts: list[str], records: list[str] | None, *, by: str) ->
  list[dict]`: sets the named rows that are `approved` to `withdrawn` with `at`/`by` of now, regenerates as
  `_approve` does. A host with no row (base policy, package host, never approved) is left out of the answer.

- [ ] **Step 1: Write the failing tests** in `tests/test_buffers_api.py`:
  - `test_a_host_is_approved_for_a_dataset_without_starting_anything`: `act(s, "/hosts/actions", {"action":
    "approve", "hosts": ["data.example.org"], "records": ["rec-a"]})` is 200; the row exists; the dataset's
    timeline gained `for this dataset by`; no action was recorded for the subject (`ledger` actions unchanged).
  - `test_any_host_can_be_approved_for_all_datasets`: `{"hosts": ["nobody-needs.example.org",
    "*.fam.example.org"], "all": true}`: 200, two rows with `record == ""`; afterwards
    `GET /datasets/rec-a/hosts?ask=x.fam.example.org` has `usable == ["*.fam.example.org"]`.
  - `test_a_datasets_approval_is_widened_and_survives_the_system_withdrawal`: approve for `rec-a`, approve
    `all`, withdraw `all`: `rec-a`'s row is still `approved`, the policy still allows the host, `rec-b` no
    longer has it in `usable`.
  - `test_what_is_never_approved_is_refused` (parametrized): `github.com`, `10.0.0.1`, the fixture's own host
    with `all`; `raw.githubusercontent.com` with `all`; a host `rec-a` does not need with `records`: 422 each,
    no row.
  - `test_a_host_written_differently_is_refused` (Review Focus 1), parametrized over `"Zenodo.ORG"`,
    `"a.org."`, `"a.org:443"`: 422, `ledger.host_approvals() == []`.
  - `test_a_malformed_hosts_action_is_refused` (Review Focus 2): `hosts: []`; both `records` and `all`;
    neither: 422, no row.
  - `test_a_withdrawal_keeps_who_and_when_and_can_be_approved_again`: the row reads `withdrawn` with the
    actor; the host is gone from the policy; approving again makes it `approved`; a withdrawal of a base-policy
    host answers `{"withdrawn": []}`.
  - `test_approving_what_is_approved_changes_nothing`: second call 200, `{"approved": []}`, one entry only.

  In `tests/test_buffers_ui.py`: `resolve("POST", "/hosts/actions") == "action"`.

- [ ] **Step 2:** Run with `-k "hosts_action or without_starting or all_datasets or widened or never_approved or written_differently or withdrawal or approving_what"`. Expected: FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Run `tests/test_buffers_api.py` and `tests/test_buffers_ui.py -k route`. Expected: PASS.
- [ ] **Step 5:** Commit: `buffer-api: a host is approved or withdrawn on a route of its own`.

---

### Task 5: A job gets the hosts approved for its dataset

**Files:**
- Modify: `mia_core/registry.py` (`dataset_hosts`, `add_refused_hosts`), `mia_data/binding.py`
  (`granted_hosts`), `mia_data/activities.py` (`_note_refused`, `_next_job_reaches`, `submit`, `read_match`
  near line 1319, `_reach_line`, `mia_permanent_errors` near line 205), `mia_data/jobspec.py` (the two errors,
  `check_hosts_allowed`), `mia_buffers/activities.py` (`read_binding` near line 1075), `mia_buffers/api.py`
  (`_put_refused_hosts`' answer)
- Test: `tests/test_mia_binding.py`, `tests/test_mia_activities.py`, `tests/test_buffers_activities.py`,
  `tests/test_buffers_api.py`

**Interfaces:**
- Consumes: `GET /datasets/<record>/hosts?ask=` (Task 3).
- Produces:
  - `Registry.dataset_hosts(self, record: str, ask: Sequence[str] = ()) -> dict` (sends `ask` comma-joined).
  - `PUT /datasets/<record>/hosts` body gains `round: str = ""`; its answer becomes
    `{"hosts": [...], "new": [...], "usable": [...]}`: `new` the reported names that were not on the list
    before, `usable` of the reported names those approved for the dataset now.
    `Registry.add_refused_hosts(self, record: str, hosts: list[str], round_id: str = "") -> dict` returns it.
  - `mia_data.binding.usable_hosts(noted: dict) -> list[str]` replaces `granted_hosts`: `noted["usable"]`
    without any GitHub host other than `raw.githubusercontent.com`.
  - `mia_data.jobspec.check_usable(spec: JobSpec, usable: list[str], package_hosts: list[str]) -> None`: raises
    `HostsNotAllowed(missing)` where `missing = missing_hosts(spec.allow_hosts, [*usable, *package_hosts])`.
  - Both errors expose `hosts: list[str]` (`HostsNotAllowed.missing`, `NoReachableFiles.approvable`), and
    `mia_permanent_errors` passes them on: `ApplicationError(str(error), *getattr(error, "hosts", ()),
    type=..., non_retryable=True)`. Task 7 reads them.
  - `_note_refused(self, round_id, hosts) -> dict | None` returns the route's answer (None when nothing was
    sent or the call failed) and sends `round_id`.
- Behaviour, each place of §6.2:
  - `submit`: the built spec's hosts are asked about (`ask=spec.allow_hosts`), the spec gets
    `usable_hosts(noted)` added (`with_hosts`), then `check_usable`, then the present `check_hosts_allowed`
    against the probe. On `HostsNotAllowed` the missing hosts are reported as refused before it is raised.
  - `_reach_line`: `reach` is the record's non-package URL hosts that `check_usable` would pass, then the
    rest of `usable_hosts(noted)`; empty: report the record's approvable hosts as refused, raise
    `NoReachableFiles`.
  - `read_match`: report first, then `granted = bool(answer["new"]) and not missing_hosts(named,
    answer["usable"])` (False when `answer` is None). `_next_job_reaches` is deleted.
  - `read_binding` (buffers): `noted = registry.dataset_hosts(record, ask=url_hosts)`; a `RegistryError` is
    not caught (the activity fails and Temporal retries it); `manual` is a `manual://` URL or a URL host that
    `[*usable, *package_hosts]` does not cover; `hosts` is the URL hosts, the package hosts and
    `usable_hosts(noted)`.
  - The texts of both errors say `approve it on the dataset's page (Hosts)` in place of `when the run is
    started again`.

- [ ] **Step 1: Write the failing tests**, modelled on the present tests of the same functions:
  - `tests/test_mia_binding.py`: `test_usable_hosts_never_holds_a_github_host_but_the_raw_one`.
  - `tests/test_mia_activities.py`:
    `test_a_job_is_refused_a_host_approved_for_another_dataset_alone` (the fake registry answers
    `usable: []` for a host the probe allows: `submit` raises `HostsNotAllowed`, and the registry was told the
    host was refused); `test_a_job_gets_the_pattern_its_host_lies_under` (`usable: ["*.dl.example"]`, record
    URL on `abc.dl.example`: the submitted spec's `allow_hosts` holds both);
    `test_a_match_runs_again_when_its_refused_host_is_usable_and_new` and
    `..._not_when_it_was_refused_before` (`new: []`); `test_the_reader_is_not_asked_for_when_nothing_is_usable`
    (`NoReachableFiles`, hosts reported); `test_a_host_error_carries_its_hosts` (the `ApplicationError`'s
    `details` are the hosts).
  - `tests/test_buffers_activities.py`: `test_a_binding_read_fails_when_buffer_api_cannot_be_asked`
    (`RegistryError` propagates; no `BindingInfo` with drops); `test_a_stage_job_is_not_given_a_host_approved_for_another_dataset`
    (`usable: []`: the binding is a manual drop, `hosts == []`).
  - `tests/test_buffers_api.py`: `test_a_refusal_report_says_what_is_new_and_usable`.

- [ ] **Step 2:** Run the four files with `-k "usable or another_dataset or pattern_its_host or runs_again or reader_is_not_asked or carries_its_hosts or cannot_be_asked or refusal_report"`. Expected: FAIL.
- [ ] **Step 3:** Implement. Update the fake registries in the tests to the new answers.
- [ ] **Step 4:** Run the four files whole, plus `tests/test_activity_arguments.py`. Expected: PASS.
- [ ] **Step 5:** Commit: `workers: a job is given the hosts approved for its dataset`.

---

### Task 6: Automatic approval

**Files:**
- Modify: `mia_data/config.py` (`NetworkCfg`), `mia.yaml.example`, `mia_buffers/api.py` (`_put_refused_hosts`,
  `_act_on`, `_hosts_missing`, `page_meta`)
- Test: `tests/test_buffers_api.py`

**Interfaces:**
- Consumes: `_approve` (Task 3), `needs` (Task 2).
- Produces:
  - `NetworkCfg.auto_approve: bool = False`. In `mia.yaml.example`, beside `package_hosts`: the key with a
    comment that says what it does, and that an agent job reads every directory in `agent.extra_mounts`, so
    those must hold nothing that should not leave before it is set.
  - `AUTO_LIMIT = 5` in `mia_buffers/hosts.py`.
  - `BufferService._auto_approve(self, record: str, round_id: str = "") -> list[str]`: nothing unless
    `self.hosts.network.auto_approve`. Of the dataset's `needs` entries with `state == "waiting"` it approves
    (`_approve(..., by="auto", kind="dataset", number=<its subject's number or None>, round_id=round_id)`)
    those that are an exact name, are not `raw.githubusercontent.com`, are covered by no waiting pattern, and
    have no `withdrawn` row for this dataset or for all. A host whose `why` is `["refused"]` alone is approved
    only while fewer than `AUTO_LIMIT` of the dataset's rows with `by == "auto"` are for hosts its record does
    not name.
    Returns the hosts approved. A dataset with no catalog record has no `needs` and gets nothing.
  - It is called in `_put_refused_hosts` after the list is written (before `usable` is computed for the
    answer) and in `_act_on` for each record of `needed()` before `_check_hosts`. Each call that approved
    something appends to that dataset's timeline, if it has a subject:
    `**Hosts approved:** <hosts> for this dataset, automatically` with the round as the entry's round.
  - `/hosts/missing` leaves out what `_auto_approve` would approve at the start (compute the same selection
    without writing).
  - `page_meta(cfg)["auto_approve"]: bool`.

- [ ] **Step 1: Write the failing tests** in `tests/test_buffers_api.py` (a service whose `check.network` has
  `auto_approve=True`; name the first after the run of 2026-12-07):
  - `test_a_redirect_target_is_approved_for_its_dataset_at_the_refusal`: `PUT /datasets/rec-a/hosts
    {"hosts": ["store7.example.net"], "round": "i1-e1"}` answers `usable == ["store7.example.net"]`; the row
    has `by == "auto"`, `record == "rec-a"`, `round == "i1-e1"`; `rec-b`'s
    `GET .../hosts?ask=store7.example.net` has `usable == []`; `rec-a`'s timeline says `automatically`.
  - `test_what_is_left_to_a_person_waits` (parametrized): a pattern `*.dl.example` (with a refused name under
    it, which waits too); `raw.githubusercontent.com`; a host with a `withdrawn` row for the dataset; one with
    a `withdrawn` system row; the sixth refused host after five were approved automatically: `usable` lacks
    it and it is in the subject's `hosts`.
  - `test_a_records_own_hosts_do_not_count_towards_the_five`.
  - `test_a_start_approves_the_datasets_hosts_whoever_sends_it` (parametrized over the page's `go`, a
    request's `go` with the worker token, the repair agent's `resume`): the record's URL host gets an `auto`
    row for that dataset, and `/hosts/missing` for the record lists nothing beforehand.
  - `test_nothing_is_approved_with_the_setting_off`.
  - `test_a_refusal_for_a_dataset_without_a_catalog_record_approves_nothing` (Review Focus 3): 200, the host
    is on the refused list, no row.
  - `test_meta_says_whether_hosts_are_approved_automatically`.

- [ ] **Step 2:** Run with `-k "redirect_target or left_to_a_person or count_towards or whoever_sends or setting_off or without_a_catalog_record or approved_automatically"`. Expected: FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Run `tests/test_buffers_api.py`. Expected: PASS.
- [ ] **Step 5:** Commit: `buffer-api: hosts a dataset needs are approved automatically where the installation says so`.

---

### Task 7: A run says which hosts it stopped on, and the repair agent resumes it

**Files:**
- Modify: `mia_data/models.py` (`DatasetState`, `DebugResult`, `SmokeResult`, `VerifyResult`),
  `mia_data/activities.py` (`read_debug`, the smoke and crop readers near lines 1392 and 1450, `set_stage`'s
  data near line 907), `mia_data/workflows.py` (`_finish`, `_stage`, the callers that stop over hosts),
  `mia_buffers/repair.py` (`sighting`, `stop_rule`, `plan_for`), `mia_buffers/sweep.py` (`_sighted`,
  `_hosts_approved`)
- Test: `tests/test_mia_workflows.py`, `tests/test_mia_activities.py`, `tests/test_buffers_repair.py`,
  `tests/test_buffers_sweep.py`

**Interfaces:**
- Consumes: the errors' hosts as `ApplicationError.details` (Task 5); a subject view's `hosts` (Task 3).
- Produces:
  - `DatasetState.host_stop: list[str] = field(default_factory=list)`; `DebugResult.hosts: list[str]` (the
    names of `outcome.json`'s `hosts`, at most 20); `SmokeResult.refused_host: str = ""` and
    `VerifyResult.refused_host: str = ""` (the bare host of the report's `host_not_allowed`, beside the text
    field that stays).
  - `mia_data.workflows.error_hosts(error: BaseException) -> list[str]`: the string details of the
    `ApplicationError` under an `ActivityError` whose type is `HostsNotAllowed` or `NoReachableFiles`; else
    `[]`.
  - `_finish(..., hosts: Sequence[str] = ())` and `_stage(..., hosts: Sequence[str] = ())`: `_stage` sets
    `self.state.host_stop = sorted(set(hosts))` the way it sets `self.state.error`, so every other stage write
    clears it. `set_stage` writes `"host_stop": state.host_stop` beside `"error"` in the subject's data.
  - Every `_finish` that stops over hosts passes them: a `blocked` match (`match.hosts`), a `blocked` debugger
    (`DebugResult.hosts`), the smoke read and the crop verification (`[refused_host]` when set), and the three
    `_finish(stop_stage(error), ...)` calls (`error_hosts(error)`).
  - Repair, for a dataset whose `data` has the key `host_stop` and whose list is not empty (`waiting`: a stop
    host that is in `subject["hosts"]` or covered by a pattern in it):
    - some host waiting: rule `host not approved`; the case's data holds `"hosts": <host_stop>`; `plan_for`
      text: `approve the hosts its jobs need (<the waiting hosts>) on its page, under Hosts`.
    - none waiting: rule `host approved since`, plan `[{"do": "resume"}]` from `plan_for`. `sighting` returns
      it before the `stopped_minutes` test, and `_sighted` opens its case without the `hands_off_hours` test.
      The case's data holds `"round": <the stop entry's round>` and `"hosts"`. When an earlier case of the
      subject has that rule, round and hosts, the rule is `None` (the diagnosis takes it).
    - With the key `host_stop` present, `stop_rule` skips `any(host in said ...)` and `HOSTS_RE`. Without the
      key (a stop written before this code) it reads the text as now.
  - `_hosts_approved` (a `gave-up` case of `host not approved`): with `hosts` in the case's data it closes the
    case when none of them waits; without, it tests the view as now. Exactly one `host approved since` case is
    opened for a subject per pass, whichever path sees it first.

- [ ] **Step 1: Write the failing tests**
  - `tests/test_mia_workflows.py`, beside the tests of a `blocked` match:
    `test_a_round_that_stops_over_hosts_says_which` (parametrized: a blocked match with hosts, a blocked
    debugger with hosts, a smoke read with `refused_host`, an activity that raises `HostsNotAllowed(["a.org"])`,
    one that raises `NoReachableFiles(["a.org"])`): the last `set_stage` call's state has
    `host_stop == ["a.org"]`. `test_a_round_that_stops_on_something_else_says_no_hosts`: `host_stop == []`.
  - `tests/test_mia_activities.py`: `test_the_stage_write_carries_the_hosts_of_a_stop` (the posted entry's
    data has `host_stop`); `test_a_report_names_the_refused_host_bare` (`refused_host == "store7.example.net"`
    for a report `{"host_not_allowed": {"host": "store7.example.net", "chain": [...]}}`).
  - `tests/test_buffers_repair.py`, each named after its stop, with `subject["data"]["host_stop"]`:
    `test_a_debugger_refused_a_host_that_is_approved_is_resumed`,
    `test_a_match_refused_a_third_time_is_resumed_once_its_hosts_are_approved`,
    `test_hosts_not_allowed_is_resumed_after_an_approval_on_the_card`,
    `test_no_reachable_files_is_resumed_after_an_approval_on_the_card`,
    `test_a_run_started_a_minute_ago_is_resumed_without_the_wait` (`now - since < stopped_minutes * 60`):
    each asserts `sighting(...)["rule"] == "host approved since"` and `plan_for(...) == [{"do": "resume"}]`.
    `test_a_stop_with_a_waiting_host_names_it_and_the_card` (rule `host not approved`, text holds the host and
    `Hosts`), `test_a_stop_whose_text_names_an_approved_host_and_lists_none_is_not_resumed`
    (`host_stop == []`, text `host not allowed: a.org`: rule is not a host rule),
    `test_a_stop_from_before_is_read_by_its_text` (no `host_stop` key: `host not approved` as today).
  - `tests/test_buffers_sweep.py`, beside `test_a_stop_on_an_unapproved_host_is_resumed_once_the_host_is_approved`:
    `test_a_person_who_just_acted_does_not_delay_a_resume_over_approved_hosts`,
    `test_a_second_stop_of_the_round_on_the_same_hosts_goes_to_the_diagnosis`,
    `test_one_case_resumes_a_dataset_whose_gave_up_case_held_the_hosts` (the pass opens exactly one
    `host approved since` case and the old case is `resolved`).

- [ ] **Step 2:** Run the four files with `-k "host or refused or resumed or diagnosis"`. Expected: the new
  tests FAIL.
- [ ] **Step 3:** Implement. Then run `PYTHONPATH=$PWD pixi run pytest tests/test_mia_workflows.py -q -k replay`;
  if a replay test fails, guard the new `_finish` arguments with `workflow.patched("host-stop")` and re-record.
- [ ] **Step 4:** Run the four files whole. Expected: PASS.
- [ ] **Step 5:** Commit: `data, repair: a round says which hosts it stopped on, and is resumed once they are approved`.

---

### Task 8: The Hosts card on a dataset's page, and the dialog's choice

**Files:**
- Create: `mia_buffers/ui/hosts.js`
- Modify: `mia_buffers/ui/subjects.js` (`hostsNotice`, where it is used near line 220), `actions.js`
  (`askHosts`, the texts near line 38), `flow.js` (line 768), `operations.js` (line 278), `app.css`,
  `docs/development.md` (the module table: `hosts.js`, importing `dom.js`, `api.js`, `table.js`, `job.js` only)
- Test: `tests/test_buffers_ui.py`

**Interfaces:**
- Consumes: `GET /datasets/<record>/hosts` (`needs`), `POST /hosts/actions`.
- Produces, exported from `hosts.js` (no DOM access at import):
  - `standingWords(entry) -> string`: `allowed by the base policy`; `approved for all datasets <date> by <by>`;
    `approved for this dataset <date> by <by>`, with `automatically` in place of `by auto`; `not approved`;
    for a withdrawn approval `withdrawn <date> by <by>`.
  - `cardButtons(entry) -> string[]`, in this order: `waiting`: `["For this dataset", "For all datasets"]`
    (`raw.githubusercontent.com`: the first only); `dataset`: `["For all datasets", "Withdraw"]`
    (`raw.githubusercontent.com`: `["Withdraw"]`); `system`: `[]` (withdrawn on the Hosts page); `base`: `[]`.
  - `hostsCard(record, answer, reload) -> Node`: the table of §6.5 (columns `host`, `needed because`,
    `status`); `answer.needs === null`: one line `The csub base policy cannot be read.`; no needs: no card.
    A button posts `{action, hosts: [host], records: [record]}` or `{..., all: true}` and calls `reload`.
    An approval links to `#<kind's view>/<number>` as other subject links do.
  - `sendHosts(body) -> Promise`: the one `fetch` wrapper call to `/hosts/actions` (JSON headers), used by
    Task 9 too.
- `subjects.js` draws the card for every dataset, at every stage; `hostsNotice` reads
  `A host is not approved. Approve it below, under Hosts.` and links to the card.
- `askHosts(run, send)` calls `send(hosts, approveFor)`; the dialog shows one radio group
  `Approve for (•) the datasets that need them ( ) all datasets`; each caller adds
  `approve_for: approveFor` when hosts were checked.
- `operations.js` line 278 reads: `A job needs a host nobody has approved: approve it on the dataset's page,
  under Hosts, or on the Hosts page.`

- [ ] **Step 1: Write the failing tests** in `tests/test_buffers_ui.py` (with `run_js`):
  - `test_the_hosts_card_says_how_each_host_stands_and_offers_what_fits`: over the five entries of §6.5's
    example, `standingWords` and `cardButtons` give the strings above.
  - `test_the_card_and_the_dialog_call_the_hosts_action_route`: `("POST", "/hosts/actions") in
    requested_paths()`; `has("approve_for")`; `has("the datasets that need them")`.
  - `test_no_text_sends_a_person_to_resume_for_a_host`: `not has("press Resume and check")` and
    `not has("Resume on the subject's page, and check them")`.
- [ ] **Step 2:** `PYTHONPATH=$PWD pixi run pytest tests/test_buffers_ui.py -q -k "hosts or resume_for_a_host"`. Expected: FAIL.
- [ ] **Step 3:** Implement. Open a dataset's page in headless Chromium against a local service once and look
  at the card (the memory of the UI-modules work says how).
- [ ] **Step 4:** `PYTHONPATH=$PWD pixi run pytest tests/test_buffers_ui.py -q` and `pixi run lint`. Expected: PASS.
- [ ] **Step 5:** Commit: `page: a dataset's hosts, with a button to approve each for it or for all`.

---

### Task 9: The Hosts page and a host's page

**Files:**
- Modify: `mia_buffers/api.py` (`_host_summaries`, `_host_levels`), `mia_buffers/throughput.py` (only if
  `summary` lacks a count of minutes: add `"minutes": len(minutes)`), `mia_buffers/ui/hosts.js`, `app.js`
  (`VIEWS`, routing of `#hosts/<host>`), `index.html` (the tab after Cache, a `section data-view="hosts"`),
  `app.css`
- Test: `tests/test_buffers_api.py`, `tests/test_buffers_ui.py`

**Interfaces:**
- Produces, `GET /hosts?days=7`: `{"days", "auto_approve", "hosts": [...]}`, one entry for every host that
  has a row, is an exact name of the base policy, waits for a dataset that has a subject, or has transfers in
  the window: `{"host", "scope": "base" | "system" | "datasets" | "waiting" | null, "approval": <the system
  row> | null, "rows": <count of the host's approved dataset rows>, "by": [<their distinct by>],
  "withdrawn": [<withdrawn rows>], "datasets": <how many datasets need it>, "summary": <as today> | null}`.
  `scope`: `base`, else `system` (an approved system row), else `datasets`, else `waiting`, else `null` (only
  transfers or only withdrawn rows). `datasets` is counted from one pass over the newest catalog's records
  and the refused lists per request (ponytail: one pass per request; cache by catalog ref if it shows).
  A pattern's `summary` adds up the hosts under its domain.
- Produces, `GET /hosts/<host>?days=7`: today's answer plus `"approval"` (the entry above without `summary`)
  and `"datasets": [{"record", "why", "state", "status"}]` for each dataset that needs the host or holds a row
  for it (`why`/`state` as in `needs`; `status` the subject's status, `null` without a subject).
- Produces, `hosts.js`:
  - `hostTables(answer) -> {waiting, system, single, withdrawn}`: `waiting`: scope `waiting`; `system`: scopes
    `base` and `system`; `single`: scope `datasets`; `withdrawn`: one entry per withdrawn row.
  - `speed(summary) -> number | null`: `bytes / (minutes * 60)`; `failedShare(summary) -> number | null`: the
    share of `summary.answers` for which `failedAnswer` (exported from `job.js`) holds.
  - `viewHosts(arg)`: without `arg` the page of §6.6 (the line saying whether hosts are approved
    automatically, the field `Approve a host for all datasets` with its button, the four tables with the
    columns of §6.6, each host linking to `#hosts/<host>`); with `arg` the host's page (its approval and
    buttons, the window in total and by level, the Datasets table linking to `#datasets/<record>`).
  - Buttons: Waiting: `For its datasets` (posts `records`: the datasets that wait for it), `For all datasets`;
    system rows that are not `base`: `Withdraw`; single: `For all datasets`; withdrawn: `Approve again`.

- [ ] **Step 1: Write the failing tests**
  - `tests/test_buffers_api.py`: `test_the_hosts_list_says_how_each_host_is_approved_and_what_it_carried`
    (one base host with transfers, one system row, one host approved for two datasets, one waiting, one
    withdrawn: the `scope`, `rows`, `datasets` and `summary is None` of each);
    `test_a_hosts_page_lists_the_datasets_that_need_it`.
  - `tests/test_buffers_ui.py`: `test_the_hosts_page_sorts_hosts_into_four_tables` (`hostTables` over such an
    answer); `test_speed_and_failures_are_computed_from_the_counts` (`speed({bytes: 6e9, minutes: 10}) ==
    1e7`; `failedShare({answers: {"200": 98, "503": 1, "timeout": 1}}) == 0.02`; both `null` for a null
    summary); `test_the_page_has_a_hosts_tab` (`data-tab="hosts"` in `index.html`, `("GET", "/hosts")` and
    `("GET", "/hosts/x")` requested and read routes).
- [ ] **Step 2:** Run both files with `-k "hosts_list or hosts_page or four_tables or speed_and or hosts_tab"`. Expected: FAIL.
- [ ] **Step 3:** Implement; look at both pages once in headless Chromium.
- [ ] **Step 4:** Run both files whole and `pixi run lint`. Expected: PASS.
- [ ] **Step 5:** Commit: `page: the Hosts page, and a page for each host`.

---

### Task 10: The rule, the guides, and the whole suite

**Files:**
- Modify: `AGENTS.md` (the rule "Only a person's click approves a host"), `README.md`, `docs/development.md`
  (Hosts sections; the routes; the page's module table if not done), `docs/deployment.md` (the restart of
  §6.9, `network.auto_approve`, the database's placement), `mia_buffers/ui/guide.html`
- Test: `tests/test_mia_activities.py`, `tests/test_buffers_activities.py`, `tests/test_autodev_activities.py`

- [ ] **Step 1: Write the test that keeps a job inside its dataset** (§4, §8):
  `test_a_job_writes_only_to_its_workspace_and_its_datasets_directories`, one in each file: for each kind of
  job the file's builders make (`_spec` kinds in `mia_data/jobspec.py`; `stage_job` in
  `mia_buffers/jobspec.py`; the agent job in `autodev/agent.py`), every path in `spec.rw_mounts` is
  `<work_root>/_cache/<record>`, `<raw_root>/<record>` or the job's own staged output directory, and
  `spec.rw_mounts == []` for the autodev agent job.
- [ ] **Step 2:** Run them. Expected: PASS at once (this pins what holds today). If one fails, stop and report
  it: the spec's security argument rests on it.
- [ ] **Step 3:** Rewrite the `AGENTS.md` rule under the title **A host is approved for one dataset or for
  all.** It must say, in the document's present-tense style: approvals are rows of the ledger's
  `host_approvals` that only buffer-api writes; `broker.toml` is generated from the base policy, the rows and
  the package hosts; a job gets a host only when it is approved for its dataset (`usable`), and a worker that
  cannot ask buffer-api fails and retries; a person approves on a dataset's Hosts card, on the Hosts page or
  at a start, and may approve any host for all; with `network.auto_approve` buffer-api approves exact names
  for one dataset, at most five refused hosts, never a pattern, `raw.githubusercontent.com` or a withdrawn
  host; csub lets a job given a name reach the names under it; a round that stops over hosts writes
  `host_stop`. Keep the sentences about patterns, GitHub hosts, `NoReachableFiles` and the placement of
  `policy_dir` that still hold.
- [ ] **Step 4:** Update the other documents to match; `guide.html` gets a short section on the Hosts page
  and the card.
- [ ] **Step 5:** `pixi run fmt && pixi run lint && pixi run typecheck && PYTHONPATH=$PWD pixi run test`.
  Expected: all PASS, and the `AGENTS.md` check for real paths prints nothing for `git diff dev`.
- [ ] **Step 6:** Commit: `docs: a host is approved for one dataset or for all`. Then report that the branch
  is ready; do not merge it.

## After the merge (the user's go-ahead, not part of the build)

One restart of the whole installation, buffer-api first (§6.9). Then check on dev: `kv` holds
`hosts_imported`; the Hosts page lists no host under "Approved for all datasets" other than base-policy ones;
a prepared dataset's card shows its hosts as approved for this dataset; the generated `broker.toml` still
allows every host a prepared dataset uses.
