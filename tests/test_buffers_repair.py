"""The repair agent's rules against the incidents they come from (spec cleaner §2, §4.3 to §4.5)."""

import json
from datetime import UTC, datetime

from mia_buffers.config import RepairCfg
from mia_buffers.models import MAX_POLL_MINUTES, PARKED
from mia_buffers.repair import (
    ALL_KINDS,
    SNIPPETS,
    STAGE_FAILED,
    at_weekly_limit,
    entry_text,
    evidence_findings,
    last_person,
    plan_for,
    plan_words,
    service_findings,
    sighting,
    stage_sighting,
    standing,
)
from mia_data.jobspec import HostsNotAllowed, NoReachableFiles

NOW = 1_800_000_000.0
CFG = RepairCfg()
QUEUES = {"mia-data": ["dataset"], "mia-buffers": ["buffer", "prep"], "snippets": [SNIPPETS]}
HEALTHY = {"temporal": True, "queues": {"mia-data": True, "mia-buffers": True, "snippets": True}}


def at(minutes_ago: float) -> str:
    return datetime.fromtimestamp(NOW - minutes_ago * 60, UTC).isoformat()


def findings(health=HEALTHY, workers=None, schedules=(), checkout="b" * 40, pause=False):
    found = service_findings(health, workers or {}, list(schedules), checkout, pause, QUEUES, NOW)
    return {finding["id"]: finding for finding in found}


def test_a_healthy_installation_has_no_finding():
    workers = {"mia-data": {"commit": "c" * 40, "code": "b" * 40}, "mia-buffers": {"commit": None, "code": None}}
    schedules = [{"id": "keeper", "every_s": 1800.0, "last": NOW - 1700}, {"id": "new", "every_s": 600.0, "last": None}]
    assert findings(workers=workers, schedules=schedules) == {}


def test_temporal_away_is_the_one_finding_and_stops_everything():
    found = findings(health={"temporal": False, "queues": {}}, pause=True)
    assert list(found) == ["temporal"] and found["temporal"]["kinds"] == [*ALL_KINDS, SNIPPETS]


def test_a_queue_without_a_worker_skips_the_kinds_its_worker_runs():
    # the snippets and autodev workers were dead for two days; six datasets looked slow
    health = {"temporal": True, "queues": {"mia-data": True, "mia-buffers": False, "snippets": False}}
    found = findings(health=health)
    assert found["worker snippets"]["kinds"] == [SNIPPETS] and found["worker mia-buffers"]["kinds"] == [
        "buffer",
        "prep",
    ]
    assert "worker mia-data" not in found


def test_incident_2026_11_17_a_snippets_worker_on_old_code_owes_a_restart_and_holds_its_issues():
    """The snippets worker ran the code of an earlier commit for seven hours: every agent job that ended in an
    error failed its workflow task for good, four snippets issues read `working` with no job, and their
    datasets read `developing`. A worker that says what it started on is compared like any other."""
    old = {"commit": "a" * 40, "code": "0" * 16}
    found = findings(workers={"snippets": old, "mia-data": {"commit": "c" * 40, "code": "b" * 40}})
    assert list(found) == ["restart snippets"] and found["restart snippets"]["kinds"] == [SNIPPETS]
    assert "mia restart snippets" in found["restart snippets"]["text"]


def test_a_worker_on_another_commit_than_the_checkout_owes_a_restart():
    old = {"commit": "a" * 40, "code": "0" * 16}  # the code it loaded is not the checkout's (`b…`) any more
    found = findings(workers={"mia-data": old, "mia-buffers": {"commit": "c" * 40, "code": "b" * 40}})
    assert list(found) == ["restart mia-data"] and found["restart mia-data"]["kinds"] == ["dataset"]
    assert (
        "`aaaaaaa`" in found["restart mia-data"]["text"] and "mia restart mia-data" in found["restart mia-data"]["text"]
    )
    assert findings(workers={"mia-data": old}, checkout=None) == {}  # the checkout cannot be read


def test_incident_2026_11_26_a_worker_row_of_a_service_that_left_the_installation_owes_no_restart():
    """The ledger kept the last heartbeat of an `autodev` service that `mia.yaml` no longer names. Once the
    checkout's code moved on, every sweep said that worker owed a restart, which nobody could give it."""
    old = {"commit": "a" * 40, "code": "0" * 16}
    assert findings(workers={"autodev": old, "mia-data": {"commit": "c" * 40, "code": "b" * 40}}) == {}


def test_a_schedule_three_intervals_late_and_the_pause_are_findings():
    found = findings(schedules=[{"id": "mia-data-poll", "every_s": 120.0, "last": NOW - 400}], pause=True)
    assert found["schedule mia-data-poll"]["kinds"] == [] and found["pause"]["kinds"] == [*ALL_KINDS, SNIPPETS]


def item(phase="working", stage="developing", kind="dataset", minutes=45.0, run="open", jobs=(), party=None, **more):
    subject = {"kind": kind, "number": 224, "key": "rec-a", "stage": stage, "phase": phase, "revision": 3}
    subject["shelved"] = None
    entry = {
        "at": at(minutes),
        "stage": stage,
        "round": "i224-e9",
        "body": "**Stage:** `data:x`\n\nwhy it stopped <!-- m -->",
    }
    open_run = {"status": "RUNNING", "run_id": "run-1", "task": None, "activities": []}
    return {
        "subject": subject,
        "entries": [entry],
        "actions": [],
        "run": {**open_run, **more} if run == "open" else run,
        "jobs": list(jobs),
        "party": party,
    }


def test_a_working_subject_is_not_looked_at_before_the_quiet_time():
    assert sighting(item(minutes=29, run=None), CFG, NOW) is None


def test_no_run_behind_a_working_subject_is_cancelled_and_run_again():
    # empiar-10554 read `developing` for four days with nothing running
    evidence = item(run=None)
    found = sighting(evidence, CFG, NOW)
    assert found["rule"] == "no run" and "no open run" in found["seen"] and "45 min" in found["seen"]
    assert [step["do"] for step in plan_for(found, evidence)] == ["cancel", "kill_jobs", "resume"]
    request = item(kind="prep", stage="requested", run=None)
    assert [step["do"] for step in plan_for(sighting(request, CFG, NOW), request)][-1] == "resume"
    buffer = item(kind="buffer", stage="sourcing", run=None)  # a buffer round takes no resume: it is planned again
    assert [step["do"] for step in plan_for(sighting(buffer, CFG, NOW), buffer)][-1] == "go"
    assert (
        sighting(item(run={"status": "TERMINATED", "run_id": "r", "task": None, "activities": []}), CFG, NOW)["rule"]
        == "no run"
    )


def test_incident_2026_12_04_a_request_that_waits_for_its_datasets_is_no_case():
    """prep-27786707 stopped with 43 of 50 datasets prepared and three waiting for a person, which is what a
    request does. No rule covered a request, so a diagnosis job was run to say that it had stopped on purpose,
    and the case read "Cause not known" and "gave up". A request at rest has one remedy, the recheck."""
    waits = item(kind="prep", phase="stopped", stage="stopped", party={"working": False, "settled": False})
    assert sighting(waits, CFG, NOW) is None
    behind = item(kind="prep", phase="stopped", stage="stopped", party={"working": False, "settled": True})
    assert sighting(behind, CFG, NOW)["rule"] == "request behind"
    # nor is one whose run is open while none of its datasets is in a round: it follows them until its time is up
    following = item(kind="prep", stage="requested", party={"working": False, "settled": False})
    assert sighting(following, CFG, NOW) is None
    assert sighting(item(kind="prep", stage="requested", run=None), CFG, NOW)["rule"] == "no run"  # its own run


def test_a_run_whose_workflow_task_keeps_failing_is_stopped_and_run_again():
    # every workflow task failed for 94 minutes after the checkout changed under the workers
    evidence = item(task=40)
    found = sighting(evidence, CFG, NOW)
    assert found["rule"] == "frozen run" and "40 times" in found["seen"]
    assert (
        plan_words(plan_for(found, evidence)) == "force-stop the run, then end the round's cluster jobs, then resume it"
    )


def test_an_activity_that_retries_for_ever_says_which_and_why():
    # `read_feedback` was never registered on the worker and retried for six hours
    unregistered = {
        "type": "read_feedback",
        "attempt": 412,
        "failure": "Activity function read_feedback is not registered",
    }
    evidence = item(activities=[unregistered])
    found = sighting(evidence, CFG, NOW)
    assert found["rule"] == "activity retrying" and "attempt 412" in found["seen"]
    (step,) = plan_for(found, evidence)
    assert step["do"] == "needs" and "restart the worker" in step["text"] and "`read_feedback`" in step["text"]
    refused = {"type": "put_dataset", "attempt": 30, "failure": "RegistryError: 503 Service Unavailable"}
    evidence = item(activities=[refused])
    assert plan_for(sighting(evidence, CFG, NOW), evidence) == [{"do": "wait", "hours": 1.0}, {"do": "diagnose"}]
    odd = {"type": "save", "attempt": 30, "failure": "PermissionError: [Errno 13] Permission denied"}
    evidence = item(activities=[odd])
    assert plan_for(sighting(evidence, CFG, NOW), evidence) == [{"do": "diagnose"}]


def test_a_subject_with_something_going_on_is_not_quiet():
    assert sighting(item(jobs=[{"address": "issue-224/i224-e9/crops-1", "live": True}]), CFG, NOW) is None
    assert sighting(item(activities=[{"type": "await_job", "attempt": 1, "failure": ""}]), CFG, NOW) is None
    assert sighting(item(party={"working": True}), CFG, NOW) is None  # autodev's agent round is running


def test_a_round_refused_a_job_slot_waits_for_one_and_is_not_quiet():
    # 2026-12-13: 178 datasets queued for their requests' 20 job slots read `in repair`; three were cancelled as hung
    def waiting(minutes_ago):
        return {**item(minutes=150), "slot": NOW - minutes_ago * 60}

    assert sighting(waiting(20), CFG, NOW) is None  # it asks again within MAX_POLL_MINUTES of the refusal
    assert sighting(waiting(MAX_POLL_MINUTES + CFG.quiet_minutes - 1), CFG, NOW) is None
    late = sighting(waiting(MAX_POLL_MINUTES + CFG.quiet_minutes + 1), CFG, NOW)  # it never asked again
    assert late["what"] == "quiet" and late["rule"] is None and "told to wait for a job slot 61 min ago" in late["seen"]


def test_a_working_subject_with_nothing_going_on_goes_to_the_diagnosis():
    evidence = item(jobs=[{"address": "issue-224/i224-e9/crops-1", "live": False}], party={"working": False})
    found = sighting(evidence, CFG, NOW)
    assert (
        found == {"what": "quiet", "rule": None, "seen": found["seen"]} and "no job, activity or party" in found["seen"]
    )
    assert plan_for(found, evidence) == [{"do": "diagnose"}]


def test_a_stopped_subject_is_seen_after_the_stopped_time_with_its_own_words():
    assert sighting(item(phase="stopped", stage="blocked", minutes=10), CFG, NOW) is None
    found = sighting(item(phase="stopped", stage="blocked", minutes=120), CFG, NOW)
    assert found["what"] == "stopped" and found["seen"] == "stopped at `blocked` 2.0 h ago: why it stopped"


def test_what_is_a_persons_turn_or_done_is_never_stuck():
    for phase in ("waiting", "done", "not started"):
        assert sighting(item(phase=phase, minutes=10_000, run=None), CFG, NOW) is None
    held = item(phase="stopped", stage="blocked", minutes=10_000, run=None)
    held["subject"]["shelved"] = {"reason": "later"}
    assert sighting(held, CFG, NOW) is None


def test_findings_across_subjects():
    frozen = [item(task=9), {**item(task=12), "subject": {"kind": "dataset", "key": "rec-b"}}]
    (found,) = evidence_findings(frozen, CFG.pend_hours, NOW)
    assert found["id"] == "tasks dataset" and found["kinds"] == ["dataset"] and "rec-a, rec-b" in found["text"]
    assert evidence_findings([item(task=9)], CFG.pend_hours, NOW) == []  # one frozen run is that run's problem
    refused = {"type": "put_dataset", "attempt": 30, "failure": "connection refused"}
    (found,) = evidence_findings([item(activities=[refused]), item(activities=[refused])], CFG.pend_hours, NOW)
    assert found["id"] == "service" and found["kinds"] == []
    waiting = {"address": "issue-9/i9-e1/crops-1", "state": "PENDING", "submitted": NOW - 7 * 3600, "live": True}
    fresh = {**waiting, "submitted": NOW - 3600}
    (found,) = evidence_findings([item(jobs=[waiting, fresh])], CFG.pend_hours, NOW)
    assert found["id"] == "cluster queue" and "1 jobs" in found["text"]


def test_entry_text_and_the_last_person():
    long = {"body": "**Result:** `data:developing`\n\n**blocked**: " + "x" * 700 + "\n<!-- mia-data: stage -->"}
    assert (
        entry_text(long).startswith("**blocked**: xxx")
        and entry_text(long).endswith("…")
        and len(entry_text(long)) == 601
    )
    actions = [{"actor": "page", "at": at(300)}, {"actor": "prep:7", "at": at(200)}, {"actor": "repair", "at": at(5)}]
    assert last_person(actions) == NOW - 200 * 60 and last_person([{"actor": "debugger", "at": at(1)}]) is None


# --- stopped rounds: which remedy a stop calls for (spec §4.5, the incidents of §2 B) ---


def stopped(
    said,
    party=None,
    worker=None,
    earlier=(),
    minutes=120.0,
    hosts=(),
    approved=(),
    error="",
    host_stop=None,
    waits_for="",
    fix_pr=0,
):
    evidence = item(phase="stopped", stage="failed" if error else "blocked", minutes=minutes, party=party)
    # the class of the activity error that ended the round, what outside a round its stop waits for, and the
    # catalog pull request that proposes the record's fix
    evidence["subject"]["data"] = {"error": error, "waits_for": waits_for, "fix_pr": fix_pr}
    if host_stop is not None:  # the hosts the round stopped on; a stop written before rounds said so has no key
        evidence["subject"]["data"]["host_stop"] = list(host_stop)
    evidence["subject"]["hosts"] = list(hosts)  # the hosts its jobs were refused that no one approved yet
    evidence["subject"]["hosts_approved"] = list(approved)  # ... and those the policy allows by now
    evidence["entries"][0]["body"] = f"**Result:** `data:developing`\n\n**blocked**: {said}"
    evidence |= {"worker": worker, "earlier": list(earlier), "retry_hours": CFG.retry_hours}
    found = sighting(evidence, CFG, NOW)
    return found and (found["rule"], plan_for(found, evidence))


AUTODEV_STOPPED = {"issue": 72, "state": "open", "stopped": True, "pr": None, "mergeable": None, "last_word": ""}


def test_autodevs_failed_run_is_asked_for_again_once_per_issue():
    # air-ug-…: "Refusing to create empty bundle"
    said = "mia-snippets issue #72: autodev stopped before it opened a pull request."
    party = {
        **AUTODEV_STOPPED,
        "last_word": "### snippets: stopped **Error:** agent job 155317003 ended EXIT (exit 1)",
    }
    rule, plan = stopped(said, party)
    assert rule == "autodev's run failed"
    assert plan == [{"do": "snippets_go", "issue": 72}, {"do": "await_autodev", "issue": 72}, {"do": "resume"}]
    before = [{"rule": rule, "data": {"steps": [{"do": "snippets_go", "issue": 72}]}}]
    assert stopped(said, party, earlier=before)[1] == [{"do": "diagnose"}]
    other = [{"rule": rule, "data": {"steps": [{"do": "snippets_go", "issue": 49}]}}]
    assert stopped(said, party, earlier=other)[1][0]["do"] == "snippets_go"  # another issue's try does not count


def test_a_reader_whose_agent_job_ended_at_its_time_limit_is_diagnosed_not_asked_for_again():
    # zenodo-10652021, 2026-12-11: the reader's agent was ended at its one-hour limit, asked for again, and ended
    # there again; empiar-10554: agent job ended EXIT (exit 140)
    said = "mia-snippets issue #72: autodev stopped before it opened a pull request."
    by_lsf = "(exit 141; LSF: TERM_RUNLIMIT: job killed after reaching LSF run time limit)"
    for ended in (by_lsf, "(exit 140)"):
        party = {
            **AUTODEV_STOPPED,
            "last_word": f"### snippets: stopped **Error:** agent job 156507085 ended EXIT {ended}",
        }
        assert stopped(said, party) == ("time limit", [{"do": "diagnose"}])


def test_a_reader_autodevs_agent_did_not_write_is_diagnosed_not_asked_for_again():
    # zenodo-20547754, 2026-12-11: a reader that fits was merged after the round's pin; autodev's agent said so
    # and made no commits, was asked again, said the same, and the dataset rested for a person
    said = "mia-snippets issue #214: autodev stopped before it opened a pull request."
    last = "### snippets: stopped **Error:** the agent made no commits; its summary is above"
    assert stopped(said, {**AUTODEV_STOPPED, "issue": 214, "answered": True, "last_word": last}) == (
        "no reader written",
        [{"do": "diagnose"}],
    )


def test_a_merge_refused_for_conflicts_asks_autodev_to_merge_main():
    # empiar-10070 waited seven hours at `merging` for a pull request that could not merge
    party = {**AUTODEV_STOPPED, "pr": 44, "mergeable": False, "last_word": "Approved, but merging failed: conflicts"}
    rule, plan = stopped("snippet PR #44: its issue has `snippets:needs-human`", party)
    assert rule == "merge conflict" and [step["do"] for step in plan] == ["revise", "await_autodev", "resume"]
    spent = {**party, "last_word": "Needs a human: revision limit (3) reached; merging failed: conflicts"}
    rule, plan = stopped("snippet PR #44: its issue has `snippets:needs-human`", spent)
    # with the pull request closed the round has no reader to keep: it starts over, on today's readers
    assert rule == "merge conflict" and [step["do"] for step in plan] == ["close", "go"] and plan[0]["pr"] == 44


def test_a_pull_request_that_merged_after_the_stop_runs_the_dataset_again_once():
    # zenodo-8235843: stopped on autodev's needs-human 46 seconds before autodev's next try merged the pull request
    said = "snippet PR #230: its issue has `snippets:needs-human`. Its last comment: merging failed: 405"
    party = {"issue": 229, "state": "closed", "stopped": True, "pr": 230, "mergeable": None, "merged": True}
    # resumed: the round finds the merge and saves the crops that were approved, with no job
    assert stopped(said, party) == ("merged since", [{"do": "resume"}])
    before = [{"rule": "merged since", "data": {"party": {"issue": 229, "pr": 230}}}]
    assert stopped(said, party, earlier=before)[1] == [{"do": "diagnose"}]
    # a stop that came after the merge is not about the merge: the crops at the merge commit failed
    assert stopped("the merge commit's crops failed; nothing is saved", party)[0] != "merged since"
    # and a pull request that is still open is the conflict rule's, or nobody's
    assert stopped(said, {**party, "state": "open", "merged": False})[0] != "merged since"


def test_autodev_at_its_revision_limit_goes_to_the_diagnosis():
    party = {**AUTODEV_STOPPED, "pr": 53, "mergeable": True, "last_word": "Needs a human: revision limit (3) reached"}
    assert stopped("snippet PR #53: its issue has `snippets:needs-human`", party) == (
        "revision limit",
        [{"do": "diagnose"}],
    )
    assert stopped("autodev left nothing", {**AUTODEV_STOPPED, "pr": 53, "mergeable": True}) == (
        None,
        [{"do": "diagnose"}],
    )


def test_a_passing_cause_is_run_again_later_and_at_most_twice():
    # EBI: timeouts, truncated bodies, a 403 after hours of good answers
    for said in (
        "download failed: read timed out",
        "IncompleteRead(0 bytes read)",
        "HTTP 403 for https://ftp.example.org/x",
    ):
        assert stopped(said) == ("passing cause", [{"do": "wait", "hours": 2.0}, {"do": "resume"}]), said
    once = [{"rule": "passing cause", "data": {}}]
    assert stopped("read timed out", earlier=once)[1] == [{"do": "wait", "hours": 12.0}, {"do": "resume"}]
    assert stopped("read timed out", earlier=once * 2)[1] == [{"do": "diagnose"}]


def test_a_stop_of_the_workers_own_is_run_again_once_the_worker_runs_a_new_commit():
    # a 310 KB binding in a comment: GitHubError 422, fixed and restarted the same day
    said, new, old = "422 body is too long (maximum is 65536 characters)", NOW - 3600, NOW - 3 * 3600
    error = "ApplicationError"
    assert stopped(said, worker={"commit": "new", "since": new}, error=error) == ("fixed since", [{"do": "resume"}])
    assert stopped(said, worker={"commit": "old", "since": old}, error=error)[0] is None  # no new commit since
    tried = [{"rule": "fixed since", "data": {"commit": "new"}}]
    assert stopped(said, worker={"commit": "new", "since": new}, earlier=tried, error=error)[1] == [{"do": "diagnose"}]


def test_a_stop_that_quotes_an_error_name_is_not_the_workers_own():
    """Incident 2026-12-11, marburg-macrophage-cells: the debugger's stop quoted the harness's `ReadError`, and
    the restart on a new commit resumed a dataset that waited for a person to fix its record."""
    said = "**Debugger:** the URL answers with a 1110-byte stub (smoke: 'ReadError: unexpected end of data')."
    assert stopped(said, worker={"commit": "new", "since": NOW - 3600}) == (None, [{"do": "diagnose"}])


def test_what_only_a_person_can_settle_says_so():
    rule, (step,) = stopped("smoke failed (host not allowed: ftp.example.org, s3.example.org)")
    assert rule == "host not approved" and "ftp.example.org, s3.example.org" in step["text"] and step["do"] == "needs"
    rule, (step,) = stopped("Someone has to decide what class the two label arrays mark", waits_for="record")
    assert rule == "record gap" and step["do"] == "needs"
    assert stopped("crops job 9 ended EXIT (exit 140)") == ("time limit", [{"do": "diagnose"}])
    assert stopped("the crops do not match the annotation") == (None, [{"do": "diagnose"}])


def test_a_match_that_was_refused_a_host_waits_for_the_host_not_for_its_record():
    """Incident 2026-11-17: every URL of a record redirected to an S3 host the match agent's job was refused. Its
    stop began `match blocked:` and quoted the harness, so the repair agent asked for a corrected catalog record."""
    said = (
        "match blocked: Add the host `s3.example.org` to the hosts this job may reach: all three zips redirect "
        "there. `harness list` failed with `HostNotAllowed: host 's3.example.org' is not allowed`."
    )
    rule, (step,) = stopped(said, hosts=["cdn.example.org", "s3.example.org"])
    assert rule == "host not approved" and step["do"] == "needs" and "cdn.example.org, s3.example.org" in step["text"]
    assert stopped(said) == (None, [{"do": "diagnose"}])  # no host waits, and the round named no record
    assert stopped("no class is named", hosts=["s3.example.org"], waits_for="record")[0] == "record gap"


def test_a_stop_waits_for_its_record_when_the_round_says_so_whatever_its_text_says():
    """Incident 2026-12-08, marburg-macrophage-cells: the match stopped for a download link only the record
    could correct, behind a debugger's paragraph longer than the part of a stop the rules read. No rule named
    it, so an agent was paid to say what the round had said, and the dataset would not have run again when its
    record changed. The round says what its stop waits for; its words say nothing."""
    said = "**Debugger:** " + "Two earlier match jobs, both blocked. " * 40 + "**blocked**: match blocked: change it"
    rule, (step,) = stopped(said, waits_for="record")
    assert rule == "record gap" and step["do"] == "needs"
    assert stopped("match blocked: Someone has to decide the label classes") == (None, [{"do": "diagnose"}])


def test_a_stop_that_names_an_approved_host_is_not_resumed_for_that():
    """Incident 2026-12-08, dryad-3xsj3txht: its debugger said no byte could be fetched and named the record's
    host, which its jobs had been refused once and a person had approved since. The repair agent took the name
    for the cause and resumed the dataset into the same stop. What a stop says never tells that an approval
    lifted it: the pass that finds a waiting dataset's hosts approved resumes it (`MiaRepair._hosts_approved`)."""
    said = "**Debugger:** No byte of this dataset can be fetched: `data.example.org` answers 401 without a token."
    assert stopped(said, approved=["data.example.org"]) == (None, [{"do": "diagnose"}])
    assert stopped("no class is named", approved=["data.example.org"], waits_for="record")[0] == "record gap"
    assert stopped(said, hosts=["data.example.org"])[0] == "host not approved"  # it still waits for a click


def test_a_reader_whose_job_could_reach_no_file_waits_for_the_host():
    """2026-11-19, RV-PBS: files on raw.githubusercontent.com alone, which the reader's job was not granted.
    The round says so before autodev is asked, in the words a refused host is known by."""
    rule, (step,) = stopped(str(NoReachableFiles(["raw.githubusercontent.com"])))
    assert rule == "host not approved" and step["do"] == "needs" and "(raw.githubusercontent.com)" in step["text"]
    assert stopped(str(NoReachableFiles([]))) == (None, [{"do": "diagnose"}])  # nothing a click could approve


RESUMED = ("host approved since", [{"do": "resume"}])


def test_a_debugger_refused_a_host_that_is_approved_is_resumed():
    """Incident 2026-12-08, dryad-3xsj3txht: its debugger named the record's host, which a person had approved
    since. The round says which hosts it stopped on, so their approval is what resumes it, not the stop's words."""
    said = "**Debugger:** No byte of this dataset can be fetched: `data.example.org` refused this job."
    assert stopped(said, approved=["data.example.org"], host_stop=["data.example.org"]) == RESUMED


def test_a_match_refused_a_third_time_is_resumed_once_its_hosts_are_approved():
    """2026-12-07: a match refused a redirect target three times in its round stopped `blocked`; a person
    approved the host and nothing resumed it."""
    said = "match blocked: Add the host `s3.example.org` to the hosts this job may reach: all three zips redirect"
    assert stopped(said, approved=["s3.example.org"], host_stop=["s3.example.org"]) == RESUMED
    # once per round and hosts: a round that stops on them again after its resume goes to the diagnosis
    before = [{"rule": "host approved since", "data": {"round": "i224-e9", "hosts": ["s3.example.org"]}}]
    assert stopped(said, approved=["s3.example.org"], host_stop=["s3.example.org"], earlier=before) == (
        None,
        [{"do": "diagnose"}],
    )
    other = [{"rule": "host approved since", "data": {"round": "i224-e8", "hosts": ["s3.example.org"]}}]
    assert stopped(said, approved=["s3.example.org"], host_stop=["s3.example.org"], earlier=other) == RESUMED


def test_hosts_not_allowed_is_resumed_after_an_approval_on_the_card():
    said = str(HostsNotAllowed(["a.example.org"]))
    assert stopped(said, approved=["a.example.org"], host_stop=["a.example.org"]) == RESUMED


def test_no_reachable_files_is_resumed_after_an_approval_on_the_card():
    said = str(NoReachableFiles(["raw.githubusercontent.com"]))
    assert stopped(said, approved=["raw.githubusercontent.com"], host_stop=["raw.githubusercontent.com"]) == RESUMED


def test_a_run_started_a_minute_ago_is_resumed_without_the_wait():
    """With `network.auto_approve` a refused host may be approved for the dataset as the job reports it: what
    the round stopped on is approved when the stop is written, and nothing is gained by waiting."""
    assert 1.0 < CFG.stopped_minutes
    said = "match blocked: refused s3.example.org"
    assert stopped(said, minutes=1.0, approved=["s3.example.org"], host_stop=["s3.example.org"]) == RESUMED


def test_a_stop_with_a_waiting_host_names_it_and_the_card():
    hosts = ["*.example.org", "other.example.net"]  # what waits for the dataset: a pattern covers the stop's host
    rule, (step,) = stopped("match blocked: refused", hosts=hosts, host_stop=["cdn.example.net", "s3.example.org"])
    assert rule == "host not approved" and step["do"] == "needs"
    assert step["text"] == "approve the hosts its jobs need (s3.example.org) on its page, under Hosts"


def test_a_stop_whose_text_names_an_approved_host_and_lists_none_is_not_resumed():
    said = "smoke failed (host not allowed: a.org)"
    for waits in ({"approved": ["a.org"]}, {"hosts": ["a.org"]}):  # the field decides, the words never do
        assert stopped(said, host_stop=[], **waits)[0] not in ("host not approved", "host approved since")


def test_a_stop_on_a_host_nobody_recorded_is_not_resumed():
    """buffer-api keeps no pattern its jobs were not refused a name under, and a note of the hosts may fail: a
    stop host in neither list was never approved, so only positive evidence resumes the round."""
    said = "**Debugger:** every file is on a server of its own under cdn.example.org"
    assert stopped(said, host_stop=["*.cdn.example.org"]) == (None, [{"do": "diagnose"}])
    assert stopped(said, minutes=1.0, host_stop=["*.cdn.example.org"]) is None  # and no early look either
    # a name under an approved pattern is approved; a host of the stop that is not keeps the round where it is
    assert stopped(said, approved=["*.example.org"], host_stop=["a.example.org"]) == RESUMED
    assert stopped(said, approved=["a.example.org"], host_stop=["a.example.org", "b.example.net"])[0] is None


def test_a_case_over_hosts_names_the_round_when_its_stop_entry_names_none():
    """With no round on the stop entry the case's round falls back to the newest round of the timeline, so that
    a later look at its jobs is about that round and not about none."""
    evidence = item(phase="stopped", stage="blocked", minutes=1.0)
    evidence["subject"]["data"] = {"host_stop": ["s3.example.org"]}
    evidence["subject"]["hosts_approved"] = ["s3.example.org"]
    evidence["entries"][0]["round"] = None
    evidence |= {"round": "i224-e9", "earlier": []}
    found = sighting(evidence, CFG, NOW)
    assert (found["rule"], found["round"]) == ("host approved since", "i224-e9")


def test_a_stop_from_before_is_read_by_its_text():
    rule, (step,) = stopped("smoke failed (host not allowed: a.example.org)")
    assert rule == "host not approved" and "(a.example.org)" in step["text"] and "under Hosts" in step["text"]


def test_a_stop_on_hosts_and_its_record_waits_for_the_click_first():
    """A debugger may name the hosts it was refused and say the stop waits for the record: no round passes
    without the hosts, so the click comes first; once they are approved and the round was resumed over them, the
    record is what it waits for, not a diagnosis."""
    said = "**Debugger:** the record's link is wrong, and a.example.org refused the job"
    both = {"host_stop": ["a.example.org"], "waits_for": "record"}
    assert stopped(said, hosts=["a.example.org"], **both)[0] == "host not approved"
    assert stopped(said, approved=["a.example.org"], **both) == RESUMED
    before = [{"rule": "host approved since", "data": {"round": "i224-e9", "hosts": ["a.example.org"]}}]
    assert stopped(said, approved=["a.example.org"], earlier=before, **both)[0] == "record gap"


def test_a_stop_on_hosts_whose_record_fix_is_filed_waits_for_the_catalog_once_they_are_approved():
    """A round resumed before the catalog took the fix would stop on the record again: once the hosts are
    approved the stop is the record gap that waits for the catalog, with no early look; a waiting host still
    comes first."""
    said = "**Debugger:** the record's link is wrong, and a.example.org refused the job"
    both = {"host_stop": ["a.example.org"], "waits_for": "record", "fix_pr": 12}
    assert stopped(said, hosts=["a.example.org"], **both)[0] == "host not approved"
    rule, plan = stopped(said, approved=["a.example.org"], **both)
    assert rule == "record gap" and [step["do"] for step in plan] == ["await_fix", "await_download", "go"]
    assert stopped(said, minutes=1.0, approved=["a.example.org"], **both) is None


def test_a_round_its_budget_refused_is_left_to_a_person_and_not_diagnosed():
    """Incident 2026-11-16: a request for 154 datasets used its budget up after 20, and the repair agent ran its
    diagnosing agent on each of the other 134 to learn what their stop said already."""
    refusal = "root JaneliaSciComp/mia-buffers#27657338: usd 100.00 reserved or spent + 5.00 would exceed max_usd"
    rule, (step,) = stopped(f"root budget: {refusal} 100\n\nThe dataset rests at `data:blocked`.")
    assert rule == "budget used up" and step["do"] == "needs" and "would exceed max_usd 100)" in step["text"]
    assert stopped(f"root budget: {refusal} 500")[0] == "budget used up"  # not the 500 of a passing cause


def test_left_over_snippet_work_is_named_by_why_it_is_left():
    from mia_buffers.repair import leftover_reason

    def reason(phase="stopped", stage="blocked", days=1.0, labels=(), newer=False, shelved=None):
        view = {"phase": phase, "shelved": shelved, "stage": stage, "updated": NOW - days * 86400}
        return leftover_reason(view, set(labels), newer, CFG.leftover_days, NOW)

    assert reason(phase="done", stage="done") == "its dataset is prepared through another reader"
    assert reason(shelved={"reason": "later"}) == "its dataset is shelved"
    assert reason(newer=True) == "its dataset has opened a newer snippets issue"
    assert reason(days=4) == "its dataset has rested at `blocked` for 4 days" and reason(days=2) is None
    assert reason(phase="done", stage="cancelled", days=4) == "its dataset has rested at `cancelled` for 4 days"
    assert reason(phase="working", stage="developing", days=9) is None
    assert reason(phase="done", stage="done", labels=["snippets:working"]) is None  # autodev is at work on it
    assert leftover_reason(None, set(), False, CFG.leftover_days, NOW) is None  # no dataset of ours behind it


# --- the diagnosis' answer: what the worker keeps of it (spec §4.6, §4.7) ---


def test_the_agents_answer_is_found_fenced_or_bare():
    from mia_buffers.diagnose import parse_outcome

    assert parse_outcome('Done.\n```json\n{"diagnosis": "x", "cause": "data"}\n```')["cause"] == "data"
    assert parse_outcome('I think {"diagnosis": "y"} is it')["diagnosis"] == "y"
    assert (
        parse_outcome("no JSON here") is None
        and parse_outcome('{"cause": "data"}') is None
        and parse_outcome("") is None
    )


def test_a_wait_whose_hours_are_no_number_is_an_hour_and_one_beyond_every_float_the_limit():
    """An agent's answer is JSON, which holds NaN and whole numbers of any size: a wait until NaN never ends."""
    from mia_buffers.diagnose import parse_outcome, reduce_outcome

    answer = '{"diagnosis": "d", "remedies": [{"do": "wait", "hours": NaN}, {"do": "wait", "hours": 1%s}]}' % (
        "0" * 400
    )
    outcome = parse_outcome(answer)
    assert outcome is not None and outcome["remedies"][0]["hours"] != outcome["remedies"][0]["hours"]
    assert reduce_outcome(outcome, "dataset", None)["plan"] == [
        {"do": "wait", "hours": 1.0},
        {"do": "wait", "hours": 48.0},
    ]
    odd = [{"do": "wait", "hours": hours} for hours in (float("inf"), float("-inf"), True, "3", 3)]
    kept = reduce_outcome({"diagnosis": "d", "remedies": odd[:4]}, "dataset", None)["plan"]
    assert [step["hours"] for step in kept] == [48.0, 0.5, 1.0, 1.0]
    assert reduce_outcome({"diagnosis": "d", "remedies": odd[4:]}, "dataset", None)["plan"] == [
        {"do": "wait", "hours": 3.0}
    ]


def test_only_remedies_on_the_menu_are_kept_with_the_cases_own_issue_and_pull_request():
    from mia_buffers.diagnose import reduce_outcome

    asked = [
        {"do": "revise", "pr": 999},  # the number is the agent's: the case's own is used
        {"do": "snippets_go", "issue": 1},
        {"do": "wait", "hours": 500},
        {"do": "recheck"},  # a dataset takes no recheck
        {"do": "shelve"},
        "go",
    ]
    outcome = {
        "diagnosis": "d <!-- x -->",
        "cause": "magic",
        "remedies": asked,
        "defect": {"title": "t", "evidence": "e"},
    }
    kept = reduce_outcome(outcome, "dataset", {"issue": 72, "pr": 44})
    assert kept["plan"] == [
        {"do": "revise", "issue": 72, "pr": 44},
        {"do": "await_autodev", "issue": 72},
        {"do": "snippets_go", "issue": 72, "pr": 44},
        {"do": "await_autodev", "issue": 72},
        {"do": "wait", "hours": 48.0},
    ]
    assert (
        kept["cause"] == "unknown"
        and kept["defect"] == {"title": "t", "evidence": "e"}
        and "<!--" not in kept["diagnosis"]
    )
    none = reduce_outcome({"diagnosis": "d", "remedies": [{"do": "close"}, {"do": "revise"}]}, "dataset", None)
    assert none["plan"] == [] and none["defect"] is None  # no snippets issue behind the case: nothing to close
    request = reduce_outcome(
        {"diagnosis": "d", "remedies": [{"do": "stop"}, {"do": "go"}, {"do": "recheck"}]}, "prep", None
    )
    # a request is never set going from scratch by the repair agent: a proposed go is a resume of it
    assert [step["do"] for step in request["plan"]] == ["stop", "kill_jobs", "resume", "recheck"]
    resumed = reduce_outcome(
        {"diagnosis": "d", "remedies": [{"do": "cancel"}, {"do": "resume", "note": "dropped"}]}, "dataset", None
    )
    assert resumed["plan"] == [{"do": "cancel"}, {"do": "kill_jobs"}, {"do": "resume"}]  # on the menu; no note
    buffer = reduce_outcome({"diagnosis": "d", "remedies": [{"do": "resume"}]}, "buffer", None)
    assert buffer["plan"] == []  # a buffer round takes none


def test_a_buffer_spec_is_never_stopped_by_the_repair_agent():
    from mia_buffers.diagnose import reduce_outcome

    evidence = item(kind="buffer", stage="sourcing", task=40)
    found = sighting(evidence, CFG, NOW)
    (step,) = plan_for(found, evidence)  # a stop retires every buffer of the spec, also one that is served
    assert found["rule"] == "frozen run" and step["do"] == "needs" and "Force stop" in step["text"]
    asked = {"diagnosis": "d", "remedies": [{"do": "stop"}, {"do": "cancel"}, {"do": "wait", "hours": 1}, {"do": "go"}]}
    assert [step["do"] for step in reduce_outcome(asked, "buffer", None)["plan"]] == [
        "cancel",
        "wait",
        "kill_jobs",
        "go",
    ]
    # a round that was ended has its jobs seen dead before a go, whatever lies between the two
    assert [step["do"] for step in reduce_outcome(asked, "dataset", None)["plan"]] == [
        "stop",
        "cancel",
        "wait",
        "kill_jobs",
        "go",
    ]


def test_a_decision_reads_the_phase_and_a_held_subject_stands_shelved():
    assert standing({"phase": "stopped", "shelved": None}) == "stopped"
    assert standing({"phase": "stopped", "shelved": {"by": "ann", "at": 1.0, "reason": "later"}}) == "shelved"


REASONS = [
    "stage job 156179567 exited with code 1",
    "stage job 156179568 exited with code 1: ValueError: label dtype float32 is not an integer type",
    "stage job 156179569 exited with code 1: no crop passed the filters (content, labelled)",
    "stage job 156179570 exited with code 1: 502 Bad Gateway",
]
BUFFER = "i28161271-e1796507077818"


def failed_stage_item(**changes):
    """The first row of the stage-failure spec §2: a stage job that exited 1, on the newest version at `staged`."""
    item = {
        "version": {"id": BUFFER, "latest_event": {"kind": "staged"}, "superseded_by": None},
        "row": {
            "record": "air-ug-intestinal-parasites-phonecamera-boxes",
            "status": "failed",
            "reason": REASONS[0],
            "job": "stage/156179567",
            "updated_at": NOW - 3600,
        },
        "job": {"outcome": {"state": "EXIT", "exit_code": 1}},
        "held": {"artifact": "a" * 16, "binding_hash": "b" * 16},
        "dataset": {"state": "prepared", "binding_hash": "b" * 16},
        "subject": {"stage": "done", "phase": "done", "shelved": None},
        "actions": [],
        "earlier": [],
    }
    for key, value in changes.items():
        if isinstance(value, dict) and isinstance(item[key], dict):
            item[key] = {**item[key], **value}
        else:
            item[key] = value
    return item


def sighted(**changes):
    return stage_sighting(failed_stage_item(**changes), CFG, NOW)


def an_earlier_case(**data):
    return {"state": "resolved", "updated": NOW - 86400, "data": data}


def test_incident_2026_12_06_a_stage_job_that_failed_is_sighted():
    found = sighted()
    assert found == {
        "what": STAGE_FAILED,
        "rule": STAGE_FAILED,
        "seen": f"failed to stage for buffer {BUFFER}: {REASONS[0]}",
    }
    for reason in REASONS:
        assert sighted(row={"reason": reason})["seen"] == f"failed to stage for buffer {BUFFER}: {reason}"


def test_a_long_reason_is_cut_as_an_entry_is():
    assert sighted(row={"reason": "x " * 1000})["seen"].endswith("…")


def test_a_row_that_failed_for_another_reason_than_its_job_is_not_sighted():
    assert sighted(job={"outcome": {"state": "DONE", "exit_code": 0}}) is None
    assert sighted(job={"outcome": {"state": "EXIT", "exit_code": None}}) is None
    assert sighted(job=None) is None
    assert sighted(row={"status": "servable"}) is None


def test_a_dataset_that_waits_for_a_host_or_for_its_next_attempt_is_not_sighted():
    """The row of a dataset that is staged again links the job that gave up, and calls for nobody."""
    for status in PARKED:
        assert sighted(row={"status": status}) is None


def test_only_the_newest_version_is_read_once_it_went_on():
    for kind in ("sourcing", "planning", "retired"):
        assert sighted(version={"latest_event": {"kind": kind}}) is None
    assert sighted(version={"superseded_by": "i1-2"}) is None
    assert sighted(version={"latest_event": {"kind": "serving"}}) is not None


def test_a_job_that_staged_another_binding_than_the_dataset_has_is_not_sighted():
    assert sighted(held={"binding_hash": "c" * 16}) is None
    assert sighted(held=None) is None


def test_a_dataset_that_is_not_prepared_at_rest_is_not_sighted():
    assert sighted(subject={"stage": "review", "phase": "waiting"}) is None
    assert sighted(subject={"shelved": {"reason": "later"}}) is None
    assert sighted(dataset={"state": "stopped"}) is None
    assert sighted(subject=None) is None


def test_a_row_past_thirty_days_is_not_sighted():
    assert sighted(row={"updated_at": NOW - 31 * 86400}) is None


def test_a_job_is_looked_at_once():
    assert sighted(earlier=[an_earlier_case(job="stage/156179567")]) is None
    assert sighted(earlier=[an_earlier_case(job="stage/1")]) is not None


def test_a_conclusion_that_a_rerun_changes_nothing_holds_for_the_artifact():
    artifact = "a" * 16
    for cause in ("definition", "data"):
        case = an_earlier_case(job="stage/1", artifact=artifact, left=True, diagnosis={"cause": cause})
        assert sighted(earlier=[case]) is None
    for cause in ("passing", "service"):
        transient = an_earlier_case(job="stage/1", artifact=artifact, left=True, diagnosis={"cause": cause})
        assert sighted(earlier=[transient]) is not None
    assert sighted(earlier=[an_earlier_case(job="stage/1", artifact=artifact, left=True, diagnosis=None)]) is None
    ended_early = an_earlier_case(job="stage/1", artifact=artifact, diagnosis={"cause": "data"})
    assert sighted(earlier=[ended_early]) is not None


def test_a_dataset_at_its_weekly_limit_waits():
    for age_days, expected in ((1, None), (8, True)):
        cases = [
            {"state": "resolved", "updated": NOW - age_days * 86400, "data": {"job": f"j{n}", "diagnosis": {}}}
            for n in range(3)
        ]
        assert (sighted(earlier=cases) is not None) == bool(expected)
        steps = [
            {
                "state": "resolved",
                "updated": NOW - 86400,
                "data": {"job": f"j{n}", "steps": [{"do": "go", "at": NOW - age_days * 86400}]},
            }
            for n in range(3)
        ]
        assert (sighted(earlier=steps) is not None) == bool(expected)
    assert not at_weekly_limit([], 3, NOW) and at_weekly_limit([], 0, NOW)


def test_a_dataset_a_person_just_acted_on_or_with_a_case_in_work_is_left():
    assert sighted(actions=[{"actor": "person", "at": at(30)}]) is None
    assert sighted(actions=[{"actor": "person", "at": at(60 * 5)}]) is not None
    assert sighted(actions=[{"actor": "repair", "at": at(30)}]) is not None
    for state in ("open", "working", "waiting"):
        assert sighted(earlier=[{"state": state, "updated": NOW, "data": {"job": "other"}}]) is None


def _stage_answer(cause, remedies, needs=""):
    return {"diagnosis": "d", "cause": cause, "remedies": remedies, "needs": needs}


def test_a_failed_stages_diagnosis_keeps_one_go_with_its_note_for_the_cause_data():
    from mia_buffers.diagnose import reduce_stage_outcome

    kept = reduce_stage_outcome(_stage_answer("data", [{"do": "go", "note": "Failed to stage."}]))
    assert kept["plan"] == [{"do": "go", "note": "Failed to stage."}]
    assert kept["cause"] == "data" and kept["diagnosis"] == "d" and kept["needs"] == ""


def test_a_go_beside_another_cause_or_a_needs_is_not_kept():
    from mia_buffers.diagnose import reduce_stage_outcome

    go = {"do": "go", "note": "n"}
    for outcome in (
        _stage_answer("passing", [go]),
        _stage_answer("data", [go], needs="a person looks"),
        _stage_answer("data", [{"do": "go"}]),
        _stage_answer("data", [{"do": "go"}, go]),
        _stage_answer("data", [{"do": "resume"}, {"do": "cancel"}, {"do": "close"}]),
    ):
        assert reduce_stage_outcome(outcome)["plan"] == []
    two = reduce_stage_outcome(_stage_answer("data", [go, {"do": "go", "note": "m"}]))
    assert two["plan"] == [go]


def test_the_cause_definition_is_kept_and_an_unknown_one_is_unknown():
    from mia_buffers.diagnose import reduce_stage_outcome

    assert reduce_stage_outcome(_stage_answer("definition", []))["cause"] == "definition"
    assert reduce_stage_outcome(_stage_answer("made-up", []))["cause"] == "unknown"


def test_the_stage_evidence_is_written_and_says_when_the_report_is_gone(tmp_path):
    from mia_buffers.diagnose import write_stage_evidence

    stage = {
        "job": {"job_id": "7", "logs": {"stderr": "boom"}},
        "report": '{"errors": ["x"]}',
        "binding": "reasons: none\n",
        "row": {"plan_rule": {"patch": 64}, "voxel_size_nm": [8, 8, 8], "weight": 1},
        "dataset": {"id": "d"},
        "boards": [{"buffer": "b"}],
    }
    write_stage_evidence(tmp_path, stage)
    folder = tmp_path / "evidence" / "stage"
    assert sorted(path.name for path in folder.iterdir()) == [
        "binding.yaml",
        "boards.json",
        "dataset.json",
        "job.json",
        "plan-row.json",
        "rule.json",
        "stage.json",
    ]
    assert (folder / "stage.json").read_text() == '{"errors": ["x"]}'
    assert json.loads((folder / "rule.json").read_text()) == {"plan_rule": {"patch": 64}, "voxel_size_nm": [8, 8, 8]}
    assert json.loads((folder / "job.json").read_text())["logs"] == {"stderr": "boom"}
    gone = tmp_path / "gone"
    write_stage_evidence(gone, {**stage, "report": None})
    assert not (gone / "evidence" / "stage" / "stage.json").exists()
    assert len(list((gone / "evidence" / "stage").iterdir())) == 6


def test_the_stage_question_tells_the_agent_what_it_cannot_know():
    from mia_buffers.diagnose import STAGE_QUESTION

    assert "stage/stage.json" in STAGE_QUESTION and "`definition`" in STAGE_QUESTION
    assert "remedy it suggests is a claim" in STAGE_QUESTION


def test_a_record_stop_with_a_pull_request_waits_for_the_catalog_then_runs_again():
    rule, plan = stopped("the link serves a stub", waits_for="record", fix_pr=12)
    assert rule == "record gap"
    assert plan == [{"do": "await_fix", "pr": 12}, {"do": "await_download", "pr": 12}, {"do": "go"}]
    assert plan_words(plan) == (
        "wait until the catalog has merged the fix, then wait until the dataset's download holds the fix, "
        "then run it again from the beginning"
    )
    assert stopped("no class is named", waits_for="record")[1][0]["do"] == "needs"
    assert stopped("no class is named", waits_for="record", fix_pr="12")[1][0]["do"] == "needs"  # no number


def test_a_gateway_that_does_not_take_the_key_is_a_finding_that_holds_every_subject():
    text = "the model gateway refuses the installation's key"
    found = service_findings(HEALTHY, {}, [], "b" * 40, False, QUEUES, NOW, gateway=text)
    assert found == [{"id": "gateway", "text": text, "kinds": [*ALL_KINDS, SNIPPETS]}]
    assert service_findings(HEALTHY, {}, [], "b" * 40, False, QUEUES, NOW, gateway=None) == []
