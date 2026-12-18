# Host Slots Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or
> superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Every job that reads a dataset's files takes a slot on each host it is given, in one count that
buffer-api keeps; a host's limit starts at a default and is learned from the ledger's rows.

**Architecture:** The reservation a job already makes in its request's budget (`POST /budgets/<root>/reserve`)
also names the job's hosts and its record's address. The ledger keeps one row per slot (`host_slots`), which is
both the count and the history the limit is learned from. Dataset rounds and buffer rounds pass the hosts from
their workflows behind a patch marker; snippet rounds reserve inside their submit activity. The learned limit
is a pure function of slot rows and transfer rows, computed by buffer-api when asked.

**Tech Stack:** Python 3 (stdlib `sqlite3`, pydantic, Temporal workflows and activities), the page's plain ES
modules, pytest, node for the page's module tests.

**Spec:** `docs/specs/2026-12-18-host-slots.md` (v0.3, approved). Read it first; § numbers below are the spec's.

## Global Constraints

- Work on the branch `host-slots-spec` in the worktree `.claude/worktrees/host-slots-spec`. Commit each task;
  never push; the branch is merged onto `dev` only when the user says so.
- Run scripts and tests in the worktree with `PYTHONPATH=$PWD` (the shared pixi python otherwise imports the
  main checkout).
- Result dataclasses in `models.py` and workflow state are wire format: add fields with defaults, never rename
  or remove one. `SourcingLimits.per_source` therefore stays as a field.
- Workflow code is deterministic. Every change to what a workflow asks or holds is behind
  `workflow.patched("host-slots")`; a `test_replay_*` that fails means the guard is missing. New fixtures are
  recorded as `docs/development.md` says.
- Worker routes of buffer-api take the bearer token; workers call them through `mia_core.registry.Registry`.
- The page holds no token and has no build step; what a job wrote is inserted as text.
- No real paths or host names of the installation in tracked files; public archive names in tests are
  `example.org`-style.
- Style: descriptive names, a plain-language docstring line on each new function, type hints, line length 120.
  Comments and docs say what the code does, never what it replaced.
- The Reference, the guides and `AGENTS.md` change in the commit that changes what they describe.
- Per task, run only the tests named in the task. `pixi run fmt`, `lint`, `typecheck` and the full `test` run
  once, in Task 9.
- Values of the spec: `start` 3, `max` 12, `learn` false; full over **40%** wait share; **30** minutes of
  evidence at a level; a window of **7** days; a waiter asks every **5** minutes; a reservation with an ended
  record is closed after **15** minutes, one with no record after **30**.
- Commit messages end with `Co-Authored-By: Claude Fable 5.2 <noreply@anthropic.com>`.

## Review Focus

Inputs the spec implies and no task's main tests exercise. Each has its test in the task named.

1. **A host written differently** (`Files.Example.ORG`, the same host twice in one reservation): one slot,
   under the lowercase name. (Task 1)
2. **`max` under `start` in `mia.yaml`**: the config is refused with a message that names both. (Task 1)
3. **buffer-api down when a job asks**: the reserve activity fails and is run again; no job is submitted
   without an answer. (Tasks 3, 4)
4. **Rows that make no sense to the learner**: a slot freed before it was taken, transfer rows in minutes
   with no slot row, a slot with no end that is a month old. None raises a limit, none raises an error. (Task 7)
5. **A reservation of an older worker**, which names no hosts and no record: it is given as today, takes no
   slot, and the repair agent closes it by today's rule. (Tasks 1, 6)

---

### Task 1: Settings and the ledger's slots

**Files:**
- Modify: `mia_data/config.py` (`NetworkCfg`), `mia_buffers/ledger.py` (`SCHEMA`, `reserve`, `settle`,
  `put_transfers`), `mia_buffers/ui/reference.html` (the ledger's tables; the settings of `network`),
  `mia_buffers/ui/admin.html` (settings)
- Test: `tests/test_mia_config.py`, `tests/test_buffers_ledger.py`

**Interfaces:**
- Produces:
  - `HostSlotsCfg(start: int = 3, max: int = 12, learn: bool = False)` as `NetworkCfg.host_slots`; a validator
    refuses `max < start`.
  - Table `host_slots (host, reservation, root, kind, record, taken REAL, freed REAL, transfers INTEGER
    DEFAULT 0, PRIMARY KEY (host, reservation))` and `host_waits (host, reservation, root, at REAL, PRIMARY
    KEY (host, reservation))`.
  - `Ledger.reserve(root, reservation_id, kind, usd, caps, now=None, *, hosts: Sequence[str] = (), record:
    str = "", limits: Mapping[str, int] | None = None) -> dict`: the answer gains `host` (the host that
    refused, `""` otherwise). The budget row's `open` entry gains `record`.
  - `Ledger.slots_held() -> dict[str, int]`, `Ledger.host_slots(host: str | None = None, since: float | None
    = None) -> list[dict]`, `Ledger.host_waits(host: str | None = None, now: float | None = None) -> list[dict]`
    (waits asked within the last hour).

- [ ] **Step 1: Write the failing tests**

```python
def test_a_job_takes_a_slot_on_each_host_or_none(tmp_path):
    led = Ledger(tmp_path / "l.sqlite")
    limits = {"files.example.org": 1, "mirror.example.org": 1}
    first = led.reserve("r#1", "job-a", "crop", 0.0, {}, 100.0, hosts=["files.example.org"], record="a/crop-1",
                        limits=limits)
    assert first["ok"] and first["host"] == "" and led.slots_held() == {"files.example.org": 1}
    both = led.reserve("r#1", "job-b", "crop", 0.0, {}, 101.0, hosts=["mirror.example.org", "files.example.org"],
                       record="b/crop-1", limits=limits)
    assert (both["ok"], both["wait"], both["host"]) == (False, True, "files.example.org")
    assert "files.example.org" in both["reason"] and "1" in both["reason"]
    assert led.slots_held() == {"files.example.org": 1}  # nothing taken on the host that had room
    assert "job-b" not in led.budget("r#1")["open"] and led.budget("r#1")["running"] == 1
    assert [w["reservation"] for w in led.host_waits("files.example.org", now=102.0)] == ["job-b"]
    led.settle("r#1", "job-a")
    assert led.slots_held() == {}
    assert led.reserve("r#1", "job-b", "crop", 0.0, {}, 103.0, hosts=["mirror.example.org", "files.example.org"],
                       record="b/crop-1", limits=limits)["ok"]
    assert led.host_waits("files.example.org", now=104.0) == []
    assert led.budget("r#1")["open"]["job-b"]["record"] == "b/crop-1"


def test_a_host_is_one_slot_however_it_is_written(tmp_path):
    led = Ledger(tmp_path / "l.sqlite")
    led.reserve("r#1", "job-a", "stage", 0.0, {}, 1.0, hosts=["Files.Example.ORG", "files.example.org"],
                limits={"files.example.org": 3})
    assert led.slots_held() == {"files.example.org": 1}


def test_a_repeated_call_takes_no_second_slot_and_a_settled_id_takes_none(tmp_path):
    led = Ledger(tmp_path / "l.sqlite")
    ask = lambda at: led.reserve("r#1", "job-a", "stage", 0.0, {}, at, hosts=["files.example.org"],
                                 limits={"files.example.org": 3})
    assert ask(1.0)["ok"] and ask(2.0)["ok"] and led.slots_held() == {"files.example.org": 1}
    led.settle("r#1", "job-a")
    assert ask(3.0)["ok"] and led.slots_held() == {}  # the id is closed: given as before, nothing taken


def test_a_host_over_a_fallen_limit_gives_no_slot_until_it_has_drained(tmp_path):
    led = Ledger(tmp_path / "l.sqlite")
    for name in ("a", "b", "c"):
        led.reserve("r#1", name, "stage", 0.0, {}, 1.0, hosts=["files.example.org"], limits={"files.example.org": 3})
    ask = lambda: led.reserve("r#1", "d", "stage", 0.0, {}, 2.0, hosts=["files.example.org"],
                              limits={"files.example.org": 1})
    assert not ask()["ok"]
    led.settle("r#1", "a"), led.settle("r#1", "b")
    assert not ask()["ok"]  # one still runs, and the limit is one
    led.settle("r#1", "c")
    assert ask()["ok"]


def test_a_reservation_that_names_no_host_takes_no_slot(tmp_path):
    led = Ledger(tmp_path / "l.sqlite")
    assert led.reserve("r#1", "old", "crop", 0.0, {})["ok"] and led.slots_held() == {}
    assert "record" not in led.budget("r#1")["open"]["old"] or led.budget("r#1")["open"]["old"]["record"] == ""


def test_the_arrival_of_a_jobs_transfers_is_noted_on_its_slots(tmp_path):
    led = Ledger(tmp_path / "l.sqlite")
    led.reserve("r#1", "job-a", "stage", 0.0, {}, 60.0, hosts=["files.example.org"], record="a/stage-x",
                limits={"files.example.org": 3})
    assert [row["transfers"] for row in led.host_slots("files.example.org")] == [0]
    led.put_transfers("a/stage-x", "mia-buffers", [])
    assert [row["transfers"] for row in led.host_slots("files.example.org")] == [1]
```

In `tests/test_mia_config.py`: `test_host_slots_have_defaults_and_max_is_not_under_start` (defaults `3, 12,
False`; `{"start": 6, "max": 4}` raises a `ValidationError` whose text holds both numbers).

- [ ] **Step 2: Run them and see them fail**

Run: `PYTHONPATH=$PWD pixi run python -m pytest tests/test_buffers_ledger.py tests/test_mia_config.py -q -k "slot or host_slots or transfers_is_noted"`
Expected: FAIL (`reserve() got an unexpected keyword argument 'hosts'`).

- [ ] **Step 3: Implement**

The host check runs inside `reserve`'s transaction, after the caps: a host is full when its open rows (`freed
IS NULL`) are at or over `limits[host]`; a host missing from `limits` has no limit. The refusal's reason is
`"<host>: <held> jobs hold a slot, its limit is <limit>"`, with `wait` true. A refusal upserts `host_waits`
and the budget row's `waiting`; a grant deletes the reservation's waits. `settle` sets `freed` on the
reservation's open slot rows whether or not the budget row still holds the id. `put_transfers` sets
`transfers = 1` on the slot rows whose `record` is the job's address, also for an empty list of rows.

- [ ] **Step 4: Run the tests and see them pass**, then the whole of `tests/test_buffers_ledger.py`.

- [ ] **Step 5: Commit** (`ledger: a reservation takes a slot on each host its job is given`).

---

### Task 2: The route, the client and the limit that holds

**Files:**
- Modify: `mia_buffers/api.py` (`ReserveBody`, `_reserve`, `_hosts`, `_host_levels`, the `/meta` answer),
  `mia_core/registry.py` (`reserve`), `mia_data/models.py` (`Reservation`), `mia_buffers/ui/reference.html`
  (the routes)
- Test: `tests/test_buffers_api.py`, `tests/test_core_registry.py`

**Interfaces:**
- Consumes: Task 1's `Ledger.reserve`, `slots_held`, `host_waits`, `HostSlotsCfg`.
- Produces:
  - `ReserveBody.hosts: list[str] = []`, `ReserveBody.record: str = ""`. A host is lowercased; one that is no
    host name or pattern (`mia_core.hosts.is_host_or_pattern`) is a 422.
  - `BufferService._slot_limit(host: str) -> int`: `network.host_slots.start` (Task 7 makes it the learned
    limit when `learn` is on).
  - `Registry.reserve(root, reservation_id, kind, usd, caps, hosts: Sequence[str] = (), record: str = "") ->
    dict`.
  - `Reservation.host: str = ""`.
  - `GET /hosts`: each entry gains `slots: {"held": int, "limit": int}`. `GET /hosts/<host>` gains `slots:
    {"held", "limit", "waiting": [{"reservation", "root", "at"}]}`.
  - `GET /meta` gains `host_slots: {"start", "max", "learn"}`.

- [ ] **Step 1: Write the failing tests**: `test_a_reservation_names_its_hosts_and_is_refused_for_a_full_one`
  (three reservations of `files.example.org` are given, the fourth answers `ok: false, wait: true, host:
  "files.example.org"`; after a settle it is given), `test_a_reservation_with_a_name_that_is_no_host_is_refused`
  (`hosts: ["not a host"]` is a 422 and nothing is written), `test_the_hosts_routes_say_slots_held_and_the_limit`
  (`/hosts` entry `slots == {"held": 3, "limit": 3}`; `/hosts/files.example.org` lists the waiting
  reservation), and in `tests/test_core_registry.py` that `Registry.reserve` sends `hosts` and `record`.
- [ ] **Step 2: Run them and see them fail.**
- [ ] **Step 3: Implement.** A host with slots and no transfer rows yet is in `/hosts` too.
- [ ] **Step 4: Run** `tests/test_buffers_api.py -k "reserv or budget or hosts"` and `tests/test_core_registry.py`.
- [ ] **Step 5: Commit** (`buffer-api: a reservation names its hosts, and the hosts routes say slots and limit`).

---

### Task 3: A buffer round's stage jobs take host slots

**Files:**
- Modify: `mia_buffers/activities.py` (`reserve`, `limits`), `mia_buffers/models.py` (`SourcingLimits`),
  `mia_buffers/workflows.py` (`_slots`, `_charge`, `_job`, `_stage_job`, `_stage_held`, `_source_slot_first`),
  `mia_buffers/config.py` (`SourcingCfg.per_source` goes), `mia_buffers/ui/reference.html` (Sourcing on
  demand: the stage slot, the host slot), `mia_buffers/ui/architecture.html` (the line on `per_source`)
- Test: `tests/test_buffers_activities.py`, `tests/test_buffers_workflows.py`, `tests/test_buffers_config.py`

**Interfaces:**
- Consumes: `Registry.reserve(..., hosts, record)`, `Reservation.host`.
- Produces:
  - Activity `reserve(root, reservation_id, kind, usd, hosts: list[str] | None = None, workspace: str = "")`:
    sends the hosts without `cfg.network.package_hosts` and the record's address (`mia_core.jobrecord.address`
    of the workspace). With `hosts` None it sends none, as today.
  - `Ledger.room(root, caps, limits) -> {jobs, hosts}`, `POST /budgets/<root>/room` (worker route, body
    `{caps, hosts}`), `Registry.room(root, caps, hosts)` and the activity `slot_room(root, names) -> dict[str,
    int]`, where the name `""` is the root's `max_concurrent_jobs`: what is free now. Nothing is taken.
  - `SLOT_WAIT = timedelta(minutes=5)` and `class SlotWait(Exception)` (its text is the refusal's reason) in
    `mia_buffers/workflows.py`.

A refused try of a dataset is six activities in the round's history, and a round has no continue-as-new while
it sources. So the round's datasets do not each ask again (spec §5.3): the round looks once for all of them.

Behind `workflow.patched("host-slots")`:

- `_slots` builds `StageSlots(limits.parallel, 0)`: the round counts nothing by source.
- `_charge(key, kind, hosts, workspace)` asks once. Refused with `wait`, it marks the refusal's host (the root
  for the concurrency cap) as full in `self.room`, starts the look and raises `SlotWait`.
- `_look_for_room` runs while a name has nothing free: every `SLOT_WAIT` one `slot_room` for those names.
- `_room(hosts)`, at the top of `_source_slot_first`'s loop: wait until no name of the dataset is marked, and
  take one of what the look found.
- `_stage_held` returns the new literal `"wait"` when its job's `_charge` raised `SlotWait`, with the dataset
  `pending` and the refusal's reason; nothing was submitted. `_source_slot_first` has then released the lock
  and the stage slot (its `finally` and `async with`) and starts over.
- A job's hosts are `BindingInfo.hosts`, the ones the job is given, not `sources`.
- `SourcingCfg.per_source` goes, and with it `per_source` of `/meta` and of the Source step's line.

- [ ] **Step 1: Write the failing tests**
  - `test_a_stage_job_asks_for_the_hosts_it_is_given` (activities): the registry receives `hosts` without the
    package hosts and `record` equal to the workspace's address; `slot_room` answers what is free.
  - `test_room_is_what_the_cap_and_each_limit_leave_free` (ledger),
    `test_the_room_route_says_what_is_free_and_takes_nothing` (api).
  - `test_a_dataset_refused_a_host_gives_back_its_lock_and_its_slot_and_asks_again` (workflows): `reserve`
    answers `Reservation(False, "zenodo.org: 3 jobs hold a slot, its limit is 3", wait=True,
    host="zenodo.org")` once, then ok. Assert: no `submit` and no `slot_room` before five minutes passed;
    `release_lock` ran; the dataset reads `pending` with that reason; the round ends staged; `settle` ran once.
  - `test_one_look_serves_every_dataset_that_waits_and_only_as_many_ask_as_it_found_room_for` (workflows):
    five datasets on one host, all refused; a look that finds two slots lets two ask, the next the other three.
  - `test_a_job_over_the_roots_jobs_at_once_waits_with_nothing_in_hand` (workflows).
  - The existing `test_replay_*` of buffer rounds pass unchanged.
- [ ] **Step 2: Run them and see them fail.**
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** `tests/test_buffers_workflows.py`, `tests/test_buffers_activities.py -k reserve`,
  `tests/test_buffers_config.py`.
- [ ] **Step 5: Commit** (`buffers: a stage job takes a slot on each host it is given, and waits with nothing in hand`).

---

### Task 4: A dataset round's jobs take host slots

**Files:**
- Modify: `mia_data/activities.py` (`reserve`, a new `_slot_hosts`, `submit`), `mia_data/workflows.py` (`_job`,
  `_reserve`, `_smoke`, the trusted crop job's lock in `_crops`), `mia_buffers/ui/reference.html` (the round's
  budget wait)
- Test: `tests/test_mia_activities.py`, `tests/test_mia_workflows.py`

**Interfaces:**
- Consumes: `Registry.reserve(..., hosts, record)`, `Reservation.host`.
- Produces:
  - `Activities._slot_hosts(kind: str, args: JobArgs) -> list[str]`: the hosts `submit` gives that job beyond
    the package hosts (the spec's `allow_hosts` once the usable hosts of the dataset have joined it). `submit`
    takes its hosts from the same function, so the two cannot differ. A job given no host returns `[]`.
  - Activity `reserve(root, reservation_id, kind, usd, args: JobArgs | None = None)`: with `args`, sends
    `_slot_hosts(kind, args)` and the address of `args.workspace`.
  - `SLOT_WAIT = timedelta(minutes=5)` and `class SlotWait(Exception)` in `mia_data/workflows.py`.
  - `_job(..., give_back: bool = False)`.

Behind `workflow.patched("host-slots")`:

- `_reserve` passes the job's `JobArgs`. Refused for a host (`reservation.host`), it sleeps `SLOT_WAIT` and
  asks again, with no doubling; refused for the concurrency cap it waits as today.
- With `give_back`, a refusal with `wait` of either kind raises `SlotWait` instead of waiting.
- `_smoke` and the trusted crop job, the two that take the raw-cache lock before their first job, call that
  job with `give_back=True` in a loop: `_hold_raw`, the job; on `SlotWait` `_release_raw`, sleep `SLOT_WAIT`,
  again. The verify job that follows a crop under the same lock is given no host and waits as today.

- [ ] **Step 1: Write the failing tests**
  - `test_a_jobs_reservation_names_the_hosts_the_job_is_given` (activities): for a crop job of a dataset whose
    usable hosts are `files.example.org` and a redirect target `cdn.example.net`, the registry receives both
    and no package host; for a judge job it receives `[]`.
  - `test_a_smoke_job_refused_a_host_gives_its_lock_back_and_takes_it_again` (workflows): the order of
    activities is `take_lock`, `reserve` (refused), `release_lock`, `take_lock`, `reserve` (ok), `submit`.
  - `test_a_trusted_crop_job_refused_a_host_gives_its_lock_back` (workflows): the same for the crop job.
  - `test_a_job_without_a_lock_waits_five_minutes_for_a_host_and_asks_again` (workflows): a match job refused
    for a host twice asks three times, five minutes apart (the test environment skips time), and is submitted
    once.
  - `test_a_round_asks_again_when_buffer_api_cannot_answer` (workflows).
  - The existing `test_replay_*` of dataset rounds pass unchanged.
- [ ] **Step 2: Run them and see them fail.**
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** `tests/test_mia_workflows.py`, `tests/test_mia_activities.py -k "reserv or submit"`.
- [ ] **Step 5: Commit** (`mia-data: a job takes a slot on each host it is given, and gives its lock back when refused`).

---

### Task 5: Snippet rounds reserve, and a job delivers its transfers even when it has none

**Files:**
- Modify: `autodev/activities.py` (`submit_agent`, `await_agent`), `autodev/jobs.py` (the delivery in the
  wait), `mia_buffers/ui/reference.html` (snippet rounds; the transfers delivery)
- Test: `tests/test_autodev_activities.py`, `tests/test_autodev_jobs.py`

**Interfaces:**
- Consumes: `Registry.reserve(..., hosts, record)`, `Registry.settle`.
- Produces: nothing other tasks use.

- `submit_agent`, when the worker has a registry and the job is given hosts named on its issue's host line:
  reserves them under the root `snippets#<issue>` with the key of the job and no caps, before it submits. A
  refusal with `wait` raises a retryable error whose text is the refusal's reason, so Temporal runs the
  activity again; nothing was submitted. The workflow's code does not change.
  `# ponytail: the wait is the activity's retries, so it ends with the activity's budget; a wait in the
  workflow, as a dataset round has, is the upgrade when snippet rounds are seen to fail for it.`
- `await_agent` settles the reservation when the job has ended. A wait that fails leaves it to the repair
  agent (Task 6).
- `autodev/jobs.py` delivers a job's transfer rows whenever it has an address and a sink, also an empty list.

- [ ] **Step 1: Write the failing tests**: `test_a_snippet_job_reserves_the_hosts_of_its_issue_before_it_is_submitted`,
  `test_a_snippet_job_refused_a_host_is_not_submitted_and_the_activity_runs_again`,
  `test_a_snippet_job_settles_its_reservation_when_it_ends`, `test_an_autodev_without_a_registry_reserves_nothing`,
  and in `tests/test_autodev_jobs.py` `test_a_job_with_no_transfers_delivers_an_empty_list`.
- [ ] **Step 2: Run them and see them fail.**
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** `tests/test_autodev_activities.py tests/test_autodev_jobs.py`.
- [ ] **Step 5: Commit** (`autodev: a snippet job takes its host slots before it is submitted`).

---

### Task 6: The repair agent closes left reservations of every kind of job

**Files:**
- Modify: `mia_buffers/sweep.py` (`_left_slots`), `mia_core/registry.py` (a `job_record` lookup if none
  exists), `mia_buffers/ui/reference.html` (the repair agent's rules)
- Test: `tests/test_buffers_sweep.py`

**Interfaces:**
- Consumes: the budget row's `open[<id>] = {"kind", "usd", "at", "record"}` (Task 1), `GET /jobs/<address>`.
- Produces: `Registry.job_record(address: str) -> dict | None` (None for a 404), unless the client already
  has such a lookup.

- A reservation whose open entry names a `record`: the record is asked of buffer-api, which serves the rounds'
  records and the snippet jobs' alike. Ended `SLOT_ENDED_S` (900 s) ago: settled with what the record says the
  job cost. No record `SLOT_NEVER_S = 1800` after the entry's `at`: settled with no cost.
- A reservation whose entry names no record is closed by today's rule, unchanged.
- The report line of a closed reservation names its root and key, as today.

- [ ] **Step 1: Write the failing tests** beside `test_a_job_slot_still_held_after_its_job_ended_is_closed`:
  `test_a_left_slot_of_a_stage_job_is_closed`, `test_a_left_slot_of_a_snippet_job_is_closed`,
  `test_a_reservation_whose_job_was_never_submitted_is_closed_after_thirty_minutes` (at 29 minutes it stays),
  `test_a_reservation_whose_job_still_runs_stays`, `test_a_reservation_that_names_no_record_is_closed_by_its_key`.
- [ ] **Step 2: Run them and see them fail.**
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** `tests/test_buffers_sweep.py tests/test_buffers_repair.py`.
- [ ] **Step 5: Commit** (`repair: a reservation left open is closed by the record it names`).

---

### Task 7: The learned limit

**Files:**
- Create: `mia_buffers/hostlimits.py`, `tests/test_buffers_hostlimits.py`
- Modify: `mia_buffers/api.py` (`_slot_limit`, `_hosts`, `_host_levels`), `mia_buffers/ui/reference.html`
  (a section on a host's limit)
- Test: `tests/test_buffers_hostlimits.py`, `tests/test_buffers_api.py`

**Interfaces:**
- Consumes: `Ledger.host_slots(host, since)`, `Ledger.transfers(since_minute, until_minute, host)`,
  `HostSlotsCfg`.
- Produces:
  - `hostlimits.EVIDENCE_MINUTES = 30`, `FULL_SHARE = 0.4`, `WINDOW_DAYS = 7`.
  - `hostlimits.levels(slots: list[dict], transfers: list[dict], now: float) -> list[dict]`: one entry per
    level seen, ascending: `{"level": int, "minutes": int, "wait_share": float | None, "full": bool | None}`
    (`full` None under `EVIDENCE_MINUTES`).
  - `hostlimits.learned(levels: list[dict], start: int, most: int) -> tuple[int, str]`: the limit and the
    sentence of why (§5.5, §5.8).
  - `BufferService._slot_limit(host)` answers the learned limit when `network.host_slots.learn` is on.
  - `GET /hosts` entries: `slots` gains `learned`. `GET /hosts/<host>`: `slots` gains `learned`, `why`,
    `levels`.

The rules, from §5.5:

- A minute's level is its slot-seconds over 60, rounded to the nearest whole number (`throughput.level` does
  this for connections).
- A minute is evidence when every slot that overlaps it is freed and has `transfers` set, and the host's
  transfer rows of that minute hold `connection_seconds + asked_wait_seconds + backoff_seconds > 0`.
- `wait_share = waited / (waited + connection_seconds)` over the evidence minutes of a level, `waited =
  asked_wait_seconds + backoff_seconds`.
- `limit = lowest full level - 1` when a level is full, else `max(start, highest clean level + 1)`; never
  under 1 or over `most`.

- [ ] **Step 1: Write the failing tests** in `tests/test_buffers_hostlimits.py`, with a helper that builds
  slot rows and transfer rows for "`n` slots held for `m` minutes with wait share `s`":
  - `test_a_host_with_no_rows_starts_at_start`: `learned([], 3, 12) == (3, ...)`.
  - `test_thirty_clean_minutes_at_the_limit_give_one_more_and_twenty_nine_do_not`: 30 minutes at 3 with share
    0.1 give 4; 29 give 3.
  - `test_a_full_level_holds_the_limit_one_below_it`: clean at 3 to 7, 0.44 at 8 gives 7; with 0.39 at 8 gives 9.
  - `test_the_lowest_full_level_decides`: full at 4, clean at 5 and 6 gives 3.
  - `test_the_limit_stays_within_one_and_most`: full at 1 gives 1; clean at 12 gives 12.
  - `test_a_minute_is_no_evidence_while_a_job_runs_or_its_transfers_are_missing`: an open slot, and a freed
    slot with `transfers` 0, give no minutes at any level.
  - `test_a_minute_nobody_read_in_is_no_evidence`.
  - `test_a_handover_within_a_minute_makes_no_level_above_the_limit`: three slots, one ends at second 30 as
    the next begins: the level is 3.
  - `test_rows_that_make_no_sense_raise_nothing`: a slot freed before it was taken, transfer rows in minutes
    with no slot, a month-old slot with no end: no error, the limit is `start`.
  - `test_the_figures_of_the_spec`: levels with the wait shares of §2 (0.05, 0.15, 0.20, 0.17, 0.18, 0.34,
    0.38, 0.44, 0.44, 0.60 at 1 to 10) give 7.
  - In `tests/test_buffers_api.py`: `test_the_learned_limit_is_shown_and_holds_only_with_learn` (with `learn`
    off a host clean at 3 for 30 minutes still refuses a fourth job and `/hosts/<host>` says `limit: 3,
    learned: 4`; with it on the fourth is given).
- [ ] **Step 2: Run them and see them fail.**
- [ ] **Step 3: Implement.** The sentence of why: `"<limit>: at <level> its jobs waited <share>% of their
  time, over <minutes> minutes"` for a full level, `"<limit>: not yet used at <limit> for 30 minutes"`
  otherwise. buffer-api keeps a computed limit for a minute.
- [ ] **Step 4: Run** `tests/test_buffers_hostlimits.py`, `tests/test_buffers_api.py -k "hosts or reserv"`.
- [ ] **Step 5: Commit** (`buffer-api: a host's limit is learned from its slots and its transfers`).

---

### Task 8: The page

**Files:**
- Modify: `mia_buffers/ui/hosts.js` (the Hosts page's columns, a host's page, the dataset's Hosts card),
  `mia_buffers/ui/flow.js` (the Source step's line on limits), `mia_buffers/api.py`
  (`GET /datasets/<record>/hosts`), `mia_buffers/ui/guide.html` (Hosts), `mia_buffers/ui/reference.html` (The
  page)
- Test: `tests/test_buffers_ui.py`, `tests/test_buffers_api.py`

**Interfaces:**
- Consumes: `slots` of `GET /hosts` and `GET /hosts/<host>` (Tasks 2, 7), `host_slots` of `GET /meta`.
- Produces: `sourcing` of `GET /meta` holds `parallel` alone (`per_source` goes with the line of the Source step
  that read it). Each entry of `needs` in `GET /datasets/<record>/hosts` gains `slots: {"held", "limit",
  "waiting": bool}`, `waiting` true when a reservation of the dataset's open round waits for that host.

- The Hosts page: a column `jobs` reading `<held> of <limit>`, sortable by held.
- A host's page: a line `<held> of <limit> jobs hold a slot`, the learned limit and its sentence of why, a
  table of the levels (level, minutes of evidence, wait share, clean or full, or "too few minutes"), and the
  waiting reservations with their root linked (`#find/<number>`).
- A dataset's Hosts card: a column `jobs` reading `<held> of <limit>`, with "this dataset waits" where
  `waiting` is true.
- The Source step's line reads `(<parallel> jobs at once; a host's limit is on the Hosts page)`, the last
  words a link to `#hosts`.

- [ ] **Step 1: Write the failing tests**: `test_the_hosts_page_says_jobs_held_and_the_limit`,
  `test_a_hosts_page_gives_the_learned_limit_its_reason_and_its_levels`,
  `test_the_hosts_card_says_which_host_the_dataset_waits_for`,
  `test_the_source_step_points_to_the_hosts_page_for_limits`, and in `tests/test_buffers_api.py`
  `test_a_datasets_hosts_say_slots_and_whether_it_waits`.
- [ ] **Step 2: Run them and see them fail.**
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** `tests/test_buffers_ui.py`, `tests/test_buffers_api.py -k hosts`; `pixi run lint` for
  the page's modules.
- [ ] **Step 5: Commit** (`page: a host's slots and limit are on the Hosts page, its own page and a dataset's card`).

---

### Task 9: The rule in AGENTS.md, the whole suite, and the check on dev

**Files:**
- Modify: `AGENTS.md` (a rule under "Rules that will bite you"; the sentence on `sourcing.per_source` in the
  rule on the raw cache if it names it), `docs/specs/2026-12-18-host-slots.md` (Build notes: what the build
  settled)

- [ ] **Step 1:** Add the rule: every job that reads a dataset's files reserves with its hosts before it is
  submitted, the reservation is the last thing it takes, no job waits for a host with a lock in hand, and
  anything new that reads a host asks the same way.
- [ ] **Step 2:** `pixi run fmt`, `pixi run lint`, `pixi run typecheck`, `pixi run test`. All clean.
- [ ] **Step 3:** `git diff dev | grep -n` for the installation's paths and hosts prints nothing.
- [ ] **Step 4: Commit.**
- [ ] **Step 5 (after the merge, on the user's word):** the check of §8 on dev: a preparation request and a
  buffer round on one archive; no slot given while the archive holds its limit; both get slots; a worker
  restart in the middle loses no slot and leaves none behind; the Hosts page shows the learned limit move.
