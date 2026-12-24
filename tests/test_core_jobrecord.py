import gzip
import json
import os
import subprocess
import time
from types import SimpleNamespace

import pytest
from layout_helpers import layout_of

from mia_core import jobrecord
from mia_core.jobrecord import (
    TRANSCRIPT_FILE,
    keep_result,
    reduce_stream,
    write_finished,
    write_submitted,
)

SECRET = "sk-ant-api03-abcdefghij"


def line(kind, **fields):
    return json.dumps({"type": kind, **fields})


def assistant(*blocks, parent=None):
    return line("assistant", message={"content": list(blocks)}, parent_tool_use_id=parent)


STREAM = "\n".join(
    [
        line("system", subtype="hook_started", hook_name="x"),
        line("system", subtype="init", model="claude-opus"),
        assistant({"type": "thinking", "thinking": "look at the record first"}),
        assistant({"type": "tool_use", "id": "t1", "name": "Read", "input": {"file_path": "record.yaml"}}),
        line("user", message={"content": [{"type": "tool_result", "tool_use_id": "t1", "content": "TOOL-OUTPUT-1"}]}),
        assistant({"type": "tool_use", "id": "t2", "name": "Write", "input": {"content": "x" * 5000}}),
        line(
            "user",
            message={"content": [{"type": "tool_result", "tool_use_id": "t2", "is_error": True, "content": "OUT-2"}]},
        ),
        line("rate_limit_event", rate_limit_info={}),
        "not json at all",
        '["a list"]',
        assistant({"type": "text", "text": f"the key is {SECRET}"}, parent="t9"),
        line("result", subtype="success", result="done", total_cost_usd=0.25, num_turns=3, duration_ms=1200),
    ]
)


def test_reduce_stream_keeps_the_conversation_and_drops_tool_output():
    reduced = reduce_stream(STREAM)
    assert (reduced["model"], reduced["cost_usd"], reduced["num_turns"]) == ("claude-opus", 0.25, 3)
    roles = [turn["role"] for turn in reduced["turns"]]
    assert roles == ["thinking", "tool", "tool", "assistant"]
    read, write, said = reduced["turns"][1:]
    assert read == {"role": "tool", "name": "Read", "input": {"file_path": "record.yaml"}, "error": False}
    assert write["error"] is True
    assert write["input"]["content"] == "x" * 2000 + "… (3000 more characters)"
    assert said["sub"] is True
    assert "TOOL-OUTPUT-1" not in json.dumps(reduced) and "OUT-2" not in json.dumps(reduced)


def test_reduce_stream_keeps_the_tokens_of_each_model_and_the_first_request():
    """The counts are read from `modelUsage`: the line's `usage` can hold the last request alone."""
    opus = {"inputTokens": 104, "outputTokens": 47836, "cacheReadInputTokens": 5450678, "costUSD": 3.47}
    opus.update(cacheCreationInputTokens=137868, cacheCreationEphemeral5mInputTokens=0)
    opus.update(cacheCreationEphemeral1hInputTokens=137868, contextWindow=1000000)
    haiku = {"inputTokens": 13416, "outputTokens": 621, "costUSD": 0.01}
    first = {"input_tokens": 2, "cache_creation_input_tokens": 30000, "cache_read_input_tokens": 2798}
    stream = "\n".join(
        [
            line("assistant", message={"content": [], "usage": {"input_tokens": 9}}, parent_tool_use_id="t1"),
            line("assistant", message={"content": [], "usage": first}),
            line("assistant", message={"content": [], "usage": {"input_tokens": 5}}),
            line("result", usage={"cache_creation_input_tokens": 2294}, modelUsage={"opus": opus, "haiku": haiku}),
        ]
    )
    reduced = reduce_stream(stream)
    assert reduced["first_request_tokens"] == 32800  # the main agent's first answer, not a sub-agent's
    assert reduced["tokens"]["opus"] == {
        "input": 104,
        "output": 47836,
        "cache_read": 5450678,
        "cache_write": 137868,
        "cache_write_5m": 0,
        "cache_write_1h": 137868,
        "cost_usd": 3.47,
    }
    assert reduced["tokens"]["haiku"] == {"input": 13416, "output": 621, "cost_usd": 0.01}


@pytest.mark.parametrize(
    "usage, kept",
    [
        (None, {}),
        ("a string", {}),
        ([{"inputTokens": 1}], {}),
        ({"opus": "no table", "haiku": []}, {}),
        ({"opus": {"inputTokens": -1, "outputTokens": True, "costUSD": "free"}}, {}),
        ({"opus": {"inputTokens": 3, "outputTokens": 2.5, "cacheReadInputTokens": None}}, {"opus": {"input": 3}}),
    ],
)
def test_reduce_stream_keeps_what_it_can_read_of_the_tokens(usage, kept):
    """A result line is a job's output: a count that is no whole number is left out, and the rest is kept."""
    odd_answer = line("assistant", message={"content": [], "usage": {"input_tokens": "many"}})
    reduced = reduce_stream(odd_answer + "\n" + line("result", total_cost_usd=0.5, modelUsage=usage))
    assert (reduced["tokens"], reduced["first_request_tokens"], reduced["cost_usd"]) == (kept, None, 0.5)


def test_reduce_stream_of_a_run_with_no_result_line_holds_no_tokens():
    reduced = reduce_stream(line("assistant", message={"content": [], "usage": {"input_tokens": 7}}))
    assert (reduced["tokens"], reduced["first_request_tokens"], reduced["cost_usd"]) == ({}, 7, None)


@pytest.mark.parametrize("text", ["", "{", '{"type": "assistant", "message": 3}\n{"type": "user"}', "\x00\x01"])
def test_reduce_stream_survives_a_broken_stream(text):
    assert reduce_stream(text)["turns"] == []


def test_address_is_the_workspace_under_work_root(tmp_path):
    root = tmp_path / "work"
    assert layout_of(root).address(root / "issue-3" / "i3-e4" / "match-1") == "issue-3/i3-e4/match-1"
    assert layout_of(root).address(tmp_path / "elsewhere" / "match-1") is None
    assert layout_of(root).address(root) is None and layout_of(root).address(root / "_jobs" / "x") is None


def _read(path):
    return json.loads(gzip.decompress(path.read_bytes()))


def test_both_halves_make_one_record(tmp_path, monkeypatch):
    root, workspace = tmp_path / "work", tmp_path / "work" / "issue-3" / "i3-e4" / "match-1"
    (workspace / ".csub" / "jobs" / "777").mkdir(parents=True)
    (workspace / ".csub" / "jobs" / "777" / "stdout").write_text("out-tail")
    (workspace / "prompt.md").write_text("Match this dataset.")
    (workspace / "claude.jsonl").write_text(STREAM)
    request = {"command": "claude -p …", "cpus": 2, "env": {"ANTHROPIC_API_KEY": SECRET}, "shell": True}
    write_submitted(
        layout_of(root),
        workspace,
        service="mia-data",
        key="k1",
        job_id="777",
        request=request,
        submit={"queue": "local", "estimated_max_cost_usd": 0.1},
        prompt_file="prompt.md",
        transcript_file="claude.jsonl",
    )
    path = layout_of(root).record_file("issue-3/i3-e4/match-1")
    first = _read(path)
    assert first["schema"] == 1 and first["request"]["env"] == ["ANTHROPIC_API_KEY"] and "outcome" not in first
    assert first["submit"]["queue"] == "local" and first["request"]["command"] == "claude -p …"
    used = {"max_mem": "2048.0 MB"}
    write_finished(layout_of(root), workspace, job_id="777", outcome={"state": "DONE", "exit_code": 0}, usage=used)
    record = _read(path)
    assert record["outcome"] == {"state": "DONE", "exit_code": 0} and record["usage"] == used
    assert record["logs"] == {"stdout": "out-tail", "stderr": ""}
    assert record["agent"]["prompt"] == "Match this dataset." and len(record["agent"]["turns"]) == 4
    assert record["agent"]["turns"][-1]["text"] == "the key is [redacted]"
    assert SECRET.encode() not in gzip.decompress(path.read_bytes())


def test_a_cut_off_stream_still_gets_its_outcome(tmp_path, monkeypatch):
    root, workspace = tmp_path / "work", tmp_path / "work" / "j"
    workspace.mkdir(parents=True)
    (workspace / "claude.jsonl").write_text(STREAM[: STREAM.index("rate_limit_event")])
    write_submitted(
        layout_of(root), workspace, service="s", key="k", job_id="5", request={}, transcript_file="claude.jsonl"
    )
    write_finished(layout_of(root), workspace, job_id="5", outcome={"state": "EXIT", "exit_code": 137})
    record = _read(layout_of(root).record_file("j"))
    assert record["outcome"]["state"] == "EXIT" and "usage" not in record
    assert [turn["role"] for turn in record["agent"]["turns"]] == ["thinking", "tool", "tool"]


def test_the_end_without_a_first_half_writes_what_it_has(tmp_path, monkeypatch):
    root, workspace = tmp_path / "work", tmp_path / "work" / "j"
    workspace.mkdir(parents=True)
    write_finished(layout_of(root), workspace, job_id="5", outcome={"state": "DONE", "exit_code": 0})
    record = _read(layout_of(root).record_file("j"))
    assert record["outcome"]["state"] == "DONE" and "agent" not in record and "request" not in record


def test_nothing_is_written_outside_work_root_and_nothing_raises(tmp_path, monkeypatch):
    root = tmp_path / "work"
    write_submitted(layout_of(root), tmp_path / "elsewhere", service="s", key="k", job_id="5", request={})
    write_finished(layout_of(root), tmp_path / "elsewhere", job_id="5", outcome={})
    write_submitted(None, tmp_path / "x", service="s", key="k", job_id="5", request={})
    assert not (root / "_jobs").exists()
    (root).mkdir()
    (root / "_jobs").write_text("a file where the directory should be")
    write_submitted(layout_of(root), root / "j", service="s", key="k", job_id="5", request={})  # logged, not raised
    write_finished(layout_of(root), root / "j", job_id="5", outcome={})


def test_usage_is_each_figure_csub_reports_with_its_unit():
    status = SimpleNamespace(max_mem_mb=16076.8, mem_limit_mb=15360.0, cpu_time_s=6, run_time_s=14.0, avg_mem_mb=None)
    assert jobrecord.usage_of(status) == {
        "max_mem": "16076.8 MB",
        "memlimit": "15360.0 MB",
        "cpu_used": "6.0 s",
        "run_time": "14.0 s",
    }
    # no status (LSF and csub forgot the job), a csub that reports no figures, and anything that is not a number
    assert jobrecord.usage_of(None) == {} and jobrecord.usage_of(SimpleNamespace(state="DONE")) == {}
    assert jobrecord.usage_of(SimpleNamespace(max_mem_mb="lots", run_time_s=True)) == {}


def test_keep_result_copies_the_last_line_and_keeps_the_exit_status(tmp_path):
    agent = f"(printf 'first\\nsecond\\n{{\"result\": 1}}\\n'; exit 7) > {TRANSCRIPT_FILE}"
    script = f'{agent}\n{keep_result("claude.json")}\nrc=$?\necho "$rc" > exit_code\n'
    subprocess.run(["bash", "-c", script], cwd=tmp_path, check=True)
    assert (tmp_path / "exit_code").read_text().strip() == "7"
    assert json.loads((tmp_path / "claude.json").read_text()) == {"result": 1}


def test_the_end_without_a_first_half_keeps_no_transfers(tmp_path, monkeypatch):
    root, ws = tmp_path / "work", tmp_path / "work" / "r1" / "job-1"
    (ws / "transfers").mkdir(parents=True)
    line = {"minute": int(time.time() // 60), "host": "a.org", "requests": 1, "bytes": 5}
    (ws / "transfers" / "5-1.jsonl").write_text(json.dumps(line))
    assert (
        jobrecord.write_finished(layout_of(root), ws, job_id="9", outcome={"state": "DONE"}) is None
    )  # nobody knows them
    record = json.loads(gzip.decompress((root / "_jobs" / "r1" / "job-1.json.gz").read_bytes()))
    assert "transfers_refused" in record and "transfers" not in record


def test_transfers_that_cannot_be_read_still_leave_the_end(tmp_path, monkeypatch):

    def broken(*args, **kwargs):
        raise OverflowError("planted")

    monkeypatch.setattr(jobrecord, "collect", broken)
    root, ws = tmp_path / "work", tmp_path / "work" / "r1" / "job-1"
    ws.mkdir(parents=True)
    assert jobrecord.write_finished(layout_of(root), ws, job_id="9", outcome={"state": "DONE"}) is None
    record = json.loads(gzip.decompress((root / "_jobs" / "r1" / "job-1.json.gz").read_bytes()))
    assert record["outcome"] == {"state": "DONE"} and record["finished_at"] and record["transfers_refused"]


def test_a_second_end_keeps_the_transfers_of_the_first(tmp_path, monkeypatch):
    root, ws = tmp_path / "work", tmp_path / "work" / "r1" / "job-1"
    (ws / "transfers").mkdir(parents=True)
    line = {"minute": int(time.time() // 60), "host": "a.org", "requests": 1, "bytes": 5}
    (ws / "transfers" / "5-1.jsonl").write_text(json.dumps(line))
    write_submitted(layout_of(root), ws, service="s", key="k", job_id="9", request={"allow_hosts": ["a.org"]})
    first = jobrecord.write_finished(layout_of(root), ws, job_id="9", outcome={"state": "DONE"})
    assert [row["bytes"] for row in first] == [5]
    (ws / "transfers" / "5-1.jsonl").write_text(json.dumps({**line, "bytes": 7}))
    (ws / "transfers" / "6-1.jsonl").write_text("not a row")
    assert jobrecord.write_finished(layout_of(root), ws, job_id="9", outcome={"state": "DONE"}) == first
    record = json.loads(gzip.decompress((root / "_jobs" / "r1" / "job-1.json.gz").read_bytes()))
    assert record["transfers"] == first and record["transfers_dropped"] == 0


def test_records_that_ended_lately_are_listed(tmp_path):
    root = tmp_path / "work"
    ended = {"finished_at": "x"}
    for where, extra in (("r1/a", {**ended, "transfers": [{"host": "a.org"}]}), ("r1/b", {}), ("r1/old", ended)):
        jobrecord._store(layout_of(root).record_file(where), {"service": "dep", **extra})
    os.utime(layout_of(root).record_file("r1/old"), (1.0, 1.0))
    assert [where for where, _ in jobrecord.ended_since(layout_of(root), time.time() - 60)] == ["r1/a"]
    assert list(jobrecord.ended_since(layout_of(tmp_path / "nothing"), 0.0)) == []


def test_a_key_is_scrubbed_from_a_records_keys_as_from_its_values():
    key = "sk-TESTKEY0000000000000000"
    scrubbed = jobrecord._scrub({key: "x", "a": [{"b": f"t {key}", f"env {key}": {key: 1}}]})
    assert key not in json.dumps(scrubbed)
    assert scrubbed == {"[redacted]": "x", "a": [{"b": "t [redacted]", "env [redacted]": {"[redacted]": 1}}]}
    assert key not in json.dumps(jobrecord._scrub({"line": json.dumps({"text": f"printed\n{key}"})}))
