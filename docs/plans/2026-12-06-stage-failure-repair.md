# A failed stage reaches the repair agent: Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or
> superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A dataset whose stage job fails in a buffer round gets a repair case, a diagnosis, and where the
dataset is the cause a `go` whose note says what failed, so that the buffer's next round plans a binding that
stages.

**Architecture:** A pure rule in `mia_buffers/repair.py` says whether a board row is a failed stage. The sweep
reads the boards of each buffer's newest version once it is `staged` or `serving`, asks the worker what it
holds about the stage (`Activities.failed_stage`) and opens a case of kind `dataset`, rule `stage failed`.
The case's diagnosis job gets its own question and a `stage/` evidence directory; its answer is reduced to one
`go` with a note (cause `data`) or to a `leave` step that ends the case without touching the dataset's status.
The debugger's and the match agent's prompts say how a failed read is reproduced.

**Tech stack:** Python (the sweep is one Temporal activity; sqlite ledger behind buffer-api), pytest.

**Spec:** `docs/specs/2026-12-06-stage-failure-repair.md` (v0.5, approved 2026-12-06 with the defaults of §10)

## Global constraints

- Nothing decides by a row's `reason` or any other prose: the trigger is the board status, the version's
  state, the job record's `outcome`, two hashes and the cases' typed fields.
- A stage-failed case never ends `gave-up` unless its `go` was sent: a case that ran nothing ends `resolved`
  or `dropped`, and the dataset's status stays `done`.
- The repair agent sends a dataset only a `go`, as `repair-advice`, with the dataset's revision and the key
  `repair/<case>/<step>`. It sends a buffer nothing.
- Everything a decision rests on comes from what the worker computed or buffer-api stores. `stage.json` is the
  stage job's output: read with `read_untrusted`, cut to `STAGE_JSON_LIMIT`, shown to the agent as data.
- No workflow, activity result dataclass, stage table, ledger table or route changes. No replay fixture moves.
- Worker-loaded code: built on the branch `stage-failure-repair` in its worktree, merged onto `dev` on the
  user's go-ahead, then `mia restart`. No real paths or hostnames in tracked files.
- Tests: the files this plan touches, not the full suite; `pixi run lint` and `pixi run typecheck` before the
  merge. Test names say the behaviour; a fixture taken from §2 of the spec is named `incident_2026_12_06`.
- Style of `AGENTS.md`: descriptive names, a plain line on each function, line length 120, no history in
  comments.

## Review focus

1. A `go` buffer-api refuses (the dataset moved between the diagnosis and the send) ends the case `dropped`,
   not `gave-up`, and the dataset does not read `needs human` (Task 5:
   `test_a_go_the_dataset_no_longer_takes_drops_the_case`).
2. A diagnosis answer that cannot be read, or that contradicts itself, runs nothing and leaves the dataset
   `done` (Task 4: `test_a_go_beside_another_cause_or_a_needs_is_not_kept`; Task 5:
   `test_an_unreadable_answer_about_a_failed_stage_drops_the_case`).
3. A row whose round files or job record are gone (an old round, a record that was never written) is skipped
   without an error in the sweep's report (Task 3: `test_a_row_the_worker_holds_nothing_about_is_skipped`).
4. Two buffers fail the same dataset in one sweep: one case, and the second row is judged again when that case
   has ended (Task 3: `test_two_buffers_failing_one_dataset_open_one_case`).
5. In `report` mode a case is opened, its report is kept, and no diagnosis job is submitted (Task 3:
   `test_in_report_mode_a_failed_stage_opens_a_case_and_submits_nothing`).

---

### Task 1: the rule

**Files:** `mia_buffers/repair.py`; test `tests/test_buffers_repair.py`.

**Produces:**

- `STAGE_FAILED = "stage failed"`: the rule of such a case and the `what` of its sighting.
- `STAGE_READ = ("staged", "serving")`: the states of a newest version whose board is read.
- `CASE_DAYS = 30` and `ACTIVE = ("open", "working", "waiting")` move here from `sweep.py`, which imports them.
- `STEP_WORDS["leave"] = "leave the dataset as it is"`.
- `at_weekly_limit(earlier: Sequence[dict], limit: int, now: float) -> bool`: true when the cases hold `limit`
  diagnoses (`"diagnosis" in case["data"]`, `case["updated"]` within seven days) or `limit` steps whose `do` is
  `go`, `resume`, `snippets_go` or `revise` with `at` within seven days. The same counts as
  `Sweep._remedies` and the check in `Sweep._diagnose`.
- `stage_sighting(item: dict, cfg: RepairCfg, now: float) -> dict | None`, where `item` is
  `{version, row, job, held, dataset, subject, actions, earlier}`:
  - `version`: a row of `GET /buffers` (`id`, `latest_event.kind`, `superseded_by`);
  - `row`: its board row (`record`, `status`, `reason`, `job`, `updated_at`);
  - `job`: the job record at `row["job"]`, or None;
  - `held`: what `Activities.failed_stage` returned (Task 2), or None;
  - `dataset`: the dataset's registry row, or None; `subject`: its subject view, or None;
  - `actions`: the dataset's actions; `earlier`: the dataset's cases.

  It returns `{"what": STAGE_FAILED, "rule": STAGE_FAILED, "seen": f"failed to stage for buffer
  {version['id']}: {reason}"}` with the reason cut as `entry_text` cuts, when every line of spec §5.1 holds,
  else None:
  1. `version["superseded_by"] is None` and `version["latest_event"]["kind"] in STAGE_READ`;
  2. `row["status"] == "failed"`, `job` is not None, `job["outcome"]["state"] == "EXIT"` and its `exit_code`
     is neither 0 nor None;
  3. `subject` is not None, `subject["stage"] == "done"`, `standing(subject) != "shelved"`,
     `dataset["state"] == "prepared"`;
  4. `held` is not None and `held["binding_hash"] == dataset["binding_hash"]`;
  5. `now - row["updated_at"] < CASE_DAYS * 86400`;
  6. no case in `earlier` has `data["job"] == row["job"]`;
  7. no case in `earlier` has `data["artifact"] == held["artifact"]`, a `data["left"]` (Task 5) and a
     `data["diagnosis"]["cause"]` other than `passing`;
  8. `not at_weekly_limit(earlier, cfg.max_remedies, now)`;
  9. no case in `earlier` is in `ACTIVE`, and `last_person(actions)` is None or older than
     `cfg.hands_off_hours`.

- [ ] **Tests first.** One builder `failed_stage_item(**changes)` gives the first row of spec §2 (record
  `air-ug-intestinal-parasites-phonecamera-boxes`, version `i28161271-e1796507077818` at `staged`, job outcome
  `{"state": "EXIT", "exit_code": 1}`, both hashes equal). Tests:
  - `test_incident_2026_12_06_a_stage_job_that_failed_is_sighted`: the item as built; `seen` starts
    `failed to stage for buffer i28161271-e1796507077818: stage job 156179567 exited with code 1`. The same for
    the other three rows of §2 by their reasons: all four are sighted, the 502 too.
  - `test_a_row_that_failed_for_another_reason_than_its_job_is_not_sighted`: outcome `DONE`/0 (a revoke, a
    refused registration); `job=None`; `status="servable"`.
  - `test_only_the_newest_version_is_read_once_it_went_on`: kind `sourcing`, `planning`, `retired`;
    `superseded_by` set.
  - `test_a_job_that_staged_another_binding_than_the_dataset_has_is_not_sighted`: `held.binding_hash` differs;
    `held=None`.
  - `test_a_dataset_that_is_not_prepared_at_rest_is_not_sighted`: stage `review`; shelved; state `stopped`;
    `subject=None`.
  - `test_a_row_past_thirty_days_is_not_sighted`: `updated_at = NOW - 31 * 86400`.
  - `test_a_job_is_looked_at_once`: an earlier resolved case with the same `data.job`.
  - `test_a_conclusion_that_a_rerun_changes_nothing_holds_for_the_artifact`: an earlier case of another job
    with the same `artifact`, `left` set and cause `definition` or `data`: None. The same with cause
    `passing`, and one with no `left` (it ended before its diagnosis): sighted.
  - `test_a_dataset_at_its_weekly_limit_waits`: three earlier diagnoses within seven days: None; the same
    cases eight days old: sighted. Three `go` steps likewise.
  - `test_a_dataset_a_person_just_acted_on_or_with_a_case_in_work_is_left`.
- [ ] Run `pixi run pytest tests/test_buffers_repair.py -q`: the new tests fail on the import.
- [ ] Implement; run again: pass. `tests/test_buffers_sweep.py -q` still passes (the moved constants).
- [ ] Commit: `repair: the rule that says a board row is a failed stage`.

### Task 2: what the worker holds about a stage

**Files:** `mia_buffers/activities.py`; test `tests/test_buffers_activities.py`.

**Produces:** `Activities.failed_stage(self, round_id: str, record: str, job_key: str) -> dict | None`, a
plain method (no activity): what the round's own files say about the record's stage, or None when the round
holds no binding copy or no plan row for it.

```python
{"artifact": self._artifact(round_id, record),
 "binding_hash": sha256 of the round's binding copy (the value `_artifact` hashes),
 "binding": the copy's text,
 "row": self._row(round_id, record),          # the plan row: plan_rule, voxel_size_nm, fit, planned, weight
 "report": the text of stage.json in `<staged dir's parent>/.building-<artifact>-<job_key>`,
           read with read_untrusted within STAGE_JSON_LIMIT; None when that directory is gone}
```

- [ ] **Tests first**, beside the existing `read_stage` tests and with their round fixture:
  `test_failed_stage_gives_the_rounds_binding_hash_artifact_and_report` (the hash equals
  `hashlib.sha256` of the fixture's binding copy, `artifact` equals `activities._artifact(...)`, `report` is the
  written text), `test_failed_stage_without_its_build_has_no_report`, and
  `test_failed_stage_of_a_record_the_round_does_not_hold_is_none`.
- [ ] Run them: fail. Implement. Run: pass.
- [ ] Commit: `buffers: what a round holds about a record's stage, for the repair agent`.

### Task 3: the sweep sights a failed stage

**Files:** `mia_buffers/sweep.py`, `mia_buffers/diagnose.py` (`case_dir`), `mia_core/registry.py`
(`buffers(record=None)`); test `tests/test_buffers_sweep.py`.

**Consumes:** `stage_sighting`, `STAGE_FAILED`, `STAGE_READ`, `CASE_DAYS`, `ACTIVE` (Task 1);
`Activities.failed_stage` (Task 2).

**Produces:**

- `diagnose.case_dir(cfg: Config, case_id: int) -> Path`: `<work_root>/repair/case-<id>`; `workspace_of`
  builds on it.
- `Registry.buffers(self, record: str | None = None) -> list[dict]`: with `record`, `GET /buffers?record=`,
  whose rows carry that record's `board` row.
- `Sweep._failed_stages(self, views: list[dict], skipped: set[str]) -> None`, called from `run` after the
  stuck subjects and before the cases are advanced; nothing when `"dataset"` or `"buffer"` is in `skipped`.
  For each version of `registry.buffers()` with `superseded_by is None` and a `latest_event.kind` in
  `STAGE_READ`, and each `failed` row of `registry.buffer_datasets(version["id"])` that names a job: the job
  record (`round_records(work_root, f"issue-<number>/<version id>")[row["job"]]`), the dataset's subject from
  `views`, `registry.dataset(record)`, `activities.failed_stage(version["id"], record, job["key"])`, the
  dataset's actions (`registry.timeline`) and its cases; then `stage_sighting`. A sighting opens
  `_open("dataset", number, record, STAGE_FAILED, data)` with

  ```python
  {"seen": found["seen"], "what": STAGE_FAILED, "revision": subject["revision"], "buffer": version["id"],
   "job": row["job"], "artifact": held["artifact"], "report": held["report"] is not None,
   "plan": [{"do": "diagnose"}], "steps": []}
  ```

  and writes `held["report"]`, when there is one, to `case_dir(cfg, case["id"]) / "stage.json"`. Each row is
  one `_try`, so a row the worker cannot read costs one line of the report's errors only when it raises; a
  `failed_stage` of None is a skip.
- The test world: `World.failed_row(record="rec-a", version_state="staged", outcome=None, held=None) -> int`
  puts a prepared dataset at `done` (its number is returned), a buffer spec with one version whose newest
  event is `version_state`, a `failed` board row naming a finished job record, and what
  `world.activities.failed_stage` answers for it (default: the dataset row's `binding_hash`, artifact `"a1"`,
  a report).

- [ ] **Tests first:**
  - `test_a_failed_stage_opens_a_case_about_its_dataset_and_keeps_the_report`: after `world.sweep()` one case,
    kind `dataset`, rule `stage failed`, `data.buffer`, `data.job`, `data.artifact == "a1"`; `stage.json` is in
    the case's directory.
  - `test_in_report_mode_a_failed_stage_opens_a_case_and_submits_nothing`.
  - `test_a_row_the_worker_holds_nothing_about_is_skipped`: `failed_stage` answers None: no case, and
    `report["errors"] == []`.
  - `test_two_buffers_failing_one_dataset_open_one_case`.
  - `test_a_worker_that_is_down_keeps_the_agent_off_failed_stages`: the buffers queue has no worker.
  - `test_a_failed_stage_is_sighted_again_when_its_weekly_limit_has_passed`: three earlier diagnosed cases of
    the dataset; a sweep opens nothing; a sweep eight days later, the board unchanged, opens the case.
  - `test_a_failed_row_is_never_sighted_after_thirty_days`: the case of the row is deleted from the 30-day
    read by sweeping 31 days later, the board unchanged: no new case.
- [ ] Run: fail. Implement. Run `pixi run pytest tests/test_buffers_sweep.py -q`: pass.
- [ ] Commit: `repair: a failed stage is sighted and gets a case about its dataset`.

### Task 4: the diagnosis of a failed stage

**Files:** `mia_buffers/diagnose.py`; test `tests/test_buffers_repair.py` (where `reduce_outcome` is tested).

**Produces:**

- `CAUSES` gains `"definition"`.
- `STAGE_QUESTION: str`: the question of spec §5.3. It must say, in this order: what the subject is (a
  prepared dataset whose stage job failed in a buffer round; the buffer went on without it); the evidence,
  file by file, as the table of §5.3; what a stage does with a binding (crops shared among a record's raws by
  planes; a filter is tested per draw and hands no share to another raw; `labelled` rejects a draw whose
  labels are all background and every draw of a raw with no label); what the agent cannot know (a reader's or
  the harness's message is a claim about files it has not seen, names the first read that failed, and
  suggests remedies nobody tested); the causes with one line each; the menu (`go` with a `note`, or nothing);
  the note's four parts in §5.3's order with its rule (*name no change to the binding or the reader; quote a
  suggested remedy as the message's claim*); the answer's JSON object as in `QUESTION`.
- `write_stage_evidence(workspace: Path, stage: dict) -> None`: writes `evidence/stage/` from
  `{job, report, binding, row, dataset, boards}`: `job.json` (`_job_view`), `stage.json` (omitted when
  `report` is None), `binding.yaml`, `rule.json` (`row["plan_rule"]` and `row["voxel_size_nm"]`),
  `plan-row.json`, `dataset.json`, `boards.json`. `write_evidence` gains `question: str = QUESTION`.
- `reduce_stage_outcome(outcome: dict) -> dict`: the shape `reduce_outcome` returns. `plan` is
  `[{"do": "go", "note": note}]` when the cause is `data`, the first remedy with `do == "go"` has a non-empty
  note and `needs` is empty; else `[]`. Never more than one step.

- [ ] **Tests first:**
  - `test_a_failed_stages_diagnosis_keeps_one_go_with_its_note_for_the_cause_data`.
  - `test_a_go_beside_another_cause_or_a_needs_is_not_kept`: cause `passing` with a `go`; cause `data` with a
    `go` and a `needs`; cause `data` with a `go` without a note; two `go`s (one kept); `resume`, `cancel`,
    `close` (none kept).
  - `test_the_cause_definition_is_kept_and_an_unknown_one_is_unknown`.
  - `test_the_stage_evidence_is_written_and_says_when_the_report_is_gone`: with `report=None` no `stage.json`
    and the other six files.
  - `test_the_stage_question_tells_the_agent_what_it_cannot_know`: `STAGE_QUESTION` holds `stage/stage.json`,
    `definition`, and the sentence that a suggested remedy is a claim.
- [ ] Run: fail. Implement. Run `pixi run pytest tests/test_buffers_repair.py -q`: pass.
- [ ] Commit: `repair: the question, the evidence and the reduction for a failed stage`.

### Task 5: the sweep carries the case out

**Files:** `mia_buffers/sweep.py`; test `tests/test_buffers_sweep.py`.

**Consumes:** `STAGE_QUESTION`, `write_stage_evidence`, `reduce_stage_outcome`, `case_dir` (Tasks 3, 4).

**Produces**, all for a case whose `rule == STAGE_FAILED` and nothing for any other:

- `"leave"` joins `QUIET_STEPS`. A step `{"do": "leave", "state": "resolved" | "dropped", "text": str}` sets
  `data["left"] = {"state", "text"}` and ends the case in that state with `text` as its note. It writes no
  entry of its own: the diagnosis's entry said it.
- `_advance`: the case is "moved on by itself" only when the dataset's revision changed, not for standing at
  `done`.
- `Sweep._row_stands(self, case: dict) -> bool`: the version `data["buffer"]` is still the newest of its
  buffer and `staged` or `serving`, and its board row for the case's record is `failed` and names
  `data["job"]`. `_do` asks it before a `diagnose` that has no `diagnosis_job` yet and before a `go`; false
  ends the case `dropped` with the note `the round it failed in is over`. It is not asked while a diagnosis
  job runs.
- The case's first step writes the start entry `f"{data['seen']}. Doing: diagnose it."` (marker `start`),
  which a case that begins with a diagnosis does not get today.
- `_diagnose`: the evidence is `write_evidence(..., question=STAGE_QUESTION)` plus `write_stage_evidence` (the
  job record at `data["job"]`, the kept `stage.json` of `case_dir`, `activities.failed_stage` for binding and
  row, `registry.dataset`, `registry.buffers(record=...)` without the case's own version); the answer goes
  through `reduce_stage_outcome`. With a `go` the plan is that `go`. Without one the plan is one `leave`:
  `resolved` for the causes `passing` and `definition`, else `dropped`, its text the diagnosis's `needs` or
  `the diagnosis proposes no remedy`. The entry reads `Diagnosis (<cause>): <diagnosis>` then `Doing: run it
  again from the beginning.` or `What it would take: <text>` or, for `resolved`, `Nothing is run.`
- A `Refused` step (an unreadable answer, a `go` buffer-api answers 409 or 422, a limit) ends the case
  `dropped` with the refusal as its note, and writes no "could not repair this" entry.
- After the `go` the case is `waiting` and `_outcome` and `_not_helped` are as they are: a round that stops
  ends the case `gave-up`.

- [ ] **Tests first**, each on `world.failed_row()`:
  - `test_a_binding_at_fault_is_run_again_with_the_diagnosis_as_its_note`: sweep, `world.answer({"diagnosis":
    …, "cause": "data", "remedies": [{"do": "go", "note": "Failed to stage for buffer …"}]})`, sweep. The
    dataset's last action is `("go", "repair-advice", note)` with the dataset's revision; its timeline holds
    the start entry and the diagnosis entry in that order; the case is `waiting`; the evidence directory holds
    `stage/stage.json` and `question.md` begins as `STAGE_QUESTION`.
  - `test_a_passing_cause_runs_nothing_and_resolves_the_case`, and the same for `definition`: no action as
    `repair` or `repair-advice`, case `resolved`, `data.left.state == "resolved"`, and the dataset's subject
    reads status `done`.
  - `test_a_diagnosis_that_needs_a_person_drops_the_case_and_the_dataset_stays_done`: cause `record` with a
    `needs`: case `dropped`, the entry holds `What it would take:`, status `done`, no `needs human`.
  - `test_a_diagnosis_that_contradicts_itself_runs_nothing`: cause `passing` with a `go`: resolved, no action.
  - `test_an_unreadable_answer_about_a_failed_stage_drops_the_case`.
  - `test_a_go_the_dataset_no_longer_takes_drops_the_case`: after the diagnosis is collected the dataset is
    at `review`; the `go` is not in its actions: case `dropped`, not `gave-up`.
  - `test_a_round_cancelled_before_the_diagnosis_takes_its_case_with_it`: the version's newest event becomes
    `retired` before the first sweep that would submit: `dropped`, nothing submitted. And
    `test_a_round_cancelled_during_the_diagnosis_sends_no_go`: the job is collected and its reservation
    settled (`/budgets` shows the spend), then the case is `dropped`.
  - `test_a_dataset_somebody_ran_before_the_agent_acted_resolves_the_case`.
  - `test_a_rework_that_stops_ends_the_case_and_is_sighted_as_a_stopped_dataset`: after the `go`, the
    dataset is staged to `failed`: the case is `gave-up`, and the next sweep opens a case of the dataset's
    stopped kind.
  - `test_a_conclusion_is_not_asked_for_again_by_the_next_round`: after a `definition` case, a second version
    with a new failed job of the same artifact opens nothing; after a `passing` case it opens one.
  - `test_a_defect_found_in_a_failed_stage_is_reported_and_the_dataset_left`: cause `defect` with a `defect`
    object: the `report_defect` step runs as it does today, then the `leave`, state `dropped`.
- [ ] Run: fail. Implement. Run `pixi run pytest tests/test_buffers_sweep.py tests/test_buffers_repair.py -q`:
  pass.
- [ ] Commit: `repair: a failed stage's case is diagnosed, run again or left as it is`.

### Task 6: the rework reproduces what failed

**Files:** `mia_data/prompts/advise.md`, `mia_data/prompts/match.md`; tests `tests/test_mia_jobspec.py`,
`tests/test_mia_workflows.py`.

**Produces:** in `advise.md`, a section for a round whose history holds a repair agent's entry about a failed
stage, with the three steps of spec §5.5: what a probe has to be (it reads the member that failed; it keeps
the comparison that failed, the worked example being a draft of two planes with an ordinary file first and the
named file second, each paired with its raw, run through `harness describe --binding <draft> --snippets
./snapshot --record record.yaml --planes 2`; `harness smoke` reads one patch of plane 0 of the first raw and
reaches no later file); the two words `reproduced` and `not reproduced`, and that a clean probe is never
called passed; look past the named file; carry the probe in the briefing as a read the new binding must make.
In `match.md`, where the agent ends: a briefing that names such a read is run, files in the same order, with
the reader and parameters proposed, and a request to autodev for a reader names the file as one its test must
read after an ordinary one.

- [ ] **Test first:** `test_the_debugger_prompt_says_how_a_failed_stage_is_reproduced` beside
  `test_match_prompt_names_pins_and_outcomes`: `advise.md` holds `--planes 2`, `not reproduced` and
  `plane 0`; `match.md` holds the sentence about the briefing's read.
- [ ] Spec §5.6 was read from the code, not run: in `tests/test_mia_workflows.py`, find the test of a `go` on
  a dataset at `done` or add `test_a_go_on_a_prepared_dataset_revokes_and_quarantines_nothing` (the
  `revoke_dataset` activity is not called, the saved set stays on the state, the row reads `in-progress`).
  If it does not hold, stop and say so before anything else is built on it.
- [ ] Run: the prompt test fails. Write both prompts. Run `pixi run pytest tests/test_mia_jobspec.py -q` and
  the one workflow test: pass.
- [ ] Commit: `prompts: the debugger reproduces a failed stage before it briefs`.

### Task 7: the documents

**Files:** `AGENTS.md`, `docs/development.md`, `mia_buffers/ui/guide.html`,
`docs/specs/2026-12-06-stage-failure-repair.md`.

- [ ] `AGENTS.md`, the repair agent's rule: one sentence that a failed stage of a prepared dataset is a case
  about the dataset, always diagnosed, answered only by a `go` with a note for the cause `data`, and never a
  `needs human` on a dataset at `done`. `docs/development.md`, where the repair agent is described: the
  sighting's conditions, what makes a failure the same, the `leave` step. The guide, after "A failed dataset
  does not join merely because the buffer version was approved": the repair agent looks at it and, where the
  dataset is the cause, has it prepared again for the next version.
- [ ] The spec's status line: built, with the date.
- [ ] The check of `AGENTS.md` for real paths and hostnames, run on `git diff dev`, is empty. `pixi run lint`;
  `pixi run typecheck`; `pixi run pytest tests/test_buffers_repair.py tests/test_buffers_sweep.py
  tests/test_buffers_activities.py tests/test_mia_jobspec.py tests/test_mia_workflows.py
  tests/test_buffers_ui.py -q`.
- [ ] Commit: `docs: a failed stage reaches the repair agent`.

## After the last task

Nothing here is done without the user's word: merge `stage-failure-repair` onto `dev`, remove the worktree and
the branch, `mia restart`, and check that no pending activity or cluster job was lost. Then, on dev, the first
sweep is expected to open cases for the failed rows of `i28161271-e1796507077818` that are within 30 days and
whose datasets hold the binding that failed; their diagnoses are read before anything else is concluded.
