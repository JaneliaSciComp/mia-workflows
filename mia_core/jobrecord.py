"""The record every cluster job leaves: what was sent, what the cluster answered, how the job ended and what it
used, and for an agent its prompt and its conversation with every tool output dropped.

One gzipped JSON file per job, `<records_root>/<workspace relative to work_root>.json.gz` (the layout's
`record_file`), written by the job runner in two halves (at submit, at the end of the wait) and by nothing else.
No job mounts the records root. Writing is best effort: a record that cannot be written is logged and never
fails a submit or a wait."""

from __future__ import annotations

import dataclasses
import gzip
import json
import logging
import re
import time
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from .layout import Layout
from .transfers import collect
from .untrusted import SECRET_RE, read_untrusted, write_atomic

log = logging.getLogger(__name__)

SCHEMA = 1
LOG_BYTES = 64 << 10  # the end of a job's stdout and of its stderr
PROMPT_BYTES = 1 << 20
# ponytail: an agent's stream is read whole (a judge's holds every image it looked at); a line-by-line read when
# streams outgrow this.
STREAM_BYTES = 256 << 20
INPUT_CHARS = 2000  # a string of a tool call's input is cut here
JOB_ID_RE = re.compile(r"[A-Za-z0-9._-]{1,64}")
# what LSF says a job used: csub's figure, the record's name for it, its unit
USAGE_FIELDS = (
    ("max_mem_mb", "max_mem", "MB"),
    ("avg_mem_mb", "avg_mem", "MB"),
    ("mem_limit_mb", "memlimit", "MB"),
    ("cpu_time_s", "cpu_used", "s"),
    ("run_time_s", "run_time", "s"),
)
# the tokens an agent run counted for one model: the record's name for a count, and the result line's
TOKEN_FIELDS = (
    ("input", "inputTokens"),
    ("output", "outputTokens"),
    ("cache_read", "cacheReadInputTokens"),
    ("cache_write", "cacheCreationInputTokens"),
    ("cache_write_5m", "cacheCreationEphemeral5mInputTokens"),
    ("cache_write_1h", "cacheCreationEphemeral1hInputTokens"),
)
REQUEST_FIELDS = ("input_tokens", "cache_creation_input_tokens", "cache_read_input_tokens")  # what a request sent
MODELS_KEPT = 16  # a run names a model or two; a result line that names more is cut here
STREAM_FLAGS = "--output-format stream-json --verbose"  # how an agent command prints its whole conversation
TRANSCRIPT_FILE = "claude.jsonl"  # where an agent job's script keeps that stream, in its workspace


def keep_result(result_file: str, stream_file: str = TRANSCRIPT_FILE) -> str:
    """The shell lines that follow `claude -p … --output-format stream-json … > <stream_file>` in a job script:
    the stream's last line is the result object `--output-format json` prints, so it is copied to `result_file`, where the result
    is read from; the agent's exit status is left as `$?` for the script's own `rc=$?`."""
    return f'rc=$?\ntail -n 1 {stream_file} > {result_file}\n(exit "$rc")'


def read_record(paths: Layout, where: str) -> dict:
    """The record at address `where` as stored; {} when there is none, it cannot be read or `where` is no address."""
    try:
        return _load(paths.record_file(where))
    except ValueError:
        return {}


def transferred_bytes(paths: Layout, workspace: str | Path) -> int:
    """The body bytes of the transfers in the record of the job that ran in `workspace`: what the job runner read
    from the job's transfer files when the job ended. 0 for a job with no record, or none of its transfers in it."""
    where = paths.address(workspace)
    rows = _load(paths.record_file(where)).get("transfers") if where else None
    counts = [row.get("bytes") for row in rows if isinstance(row, dict)] if isinstance(rows, list) else []
    return sum(count for count in counts if type(count) is int and count >= 0)


def job_link(page_url: str, where: str) -> str:
    """The page's view of the record at address `where`."""
    return f"{page_url.rstrip('/')}/#job/{where}"


def round_records(paths: Layout, under: str) -> dict[str, dict]:
    """The records at the addresses under `under` (a round's workspace relative to the work root): address ->
    record as stored."""
    directory = paths.record_dir(under)
    found = {
        f"{under}/{path.name.removesuffix('.json.gz')}": _load(path) for path in sorted(directory.glob("*.json.gz"))
    }
    return {address: record for address, record in found.items() if record}


def ended_since(paths: Layout, since: float) -> Iterator[tuple[str, dict]]:
    """(address, record) of each record of `paths` last written at or after `since` (a time.time() value; a
    record is written last when its job ends) that has a `finished_at`."""
    directory = paths.record_dir()
    # ponytail: stats every record ever written, and nothing deletes one, so the walk grows without end; skip a
    # round's directory whose own modification time is older than `since` once a worker's start feels it.
    for path in sorted(directory.rglob("*.json.gz")):
        try:
            if path.stat().st_mtime < since:
                continue
        except OSError:
            continue
        record = _load(path)
        if record.get("finished_at"):
            yield path.relative_to(directory).as_posix().removesuffix(".json.gz"), record


def open_records(paths: Layout, under: str) -> list[dict]:
    """The records of that round that have no end: jobs whose wait never saw them finish. Each as stored, with
    its `address`."""
    records = round_records(paths, under)
    return [{**record, "address": address} for address, record in records.items() if "finished_at" not in record]


def _now() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds")


def _scrub(value: Any) -> Any:
    """`value` with everything that looks like a credential replaced, in every string at any depth, a dict's
    keys among them."""
    if isinstance(value, str):
        return SECRET_RE.sub("[redacted]", value)
    if isinstance(value, dict):
        return {_scrub(key): _scrub(item) for key, item in value.items()}
    if isinstance(value, list | tuple):
        return [_scrub(item) for item in value]
    return value


def _plain(value: Any) -> dict | None:
    """csub's answer to a submit as a plain dict, whatever object the client returned."""
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        return dataclasses.asdict(value)
    if isinstance(value, dict):
        return dict(value)
    return dict(vars(value)) if hasattr(value, "__dict__") else None


def _load(path: Path) -> dict:
    try:
        with gzip.open(path, "rt") as handle:
            record = json.load(handle)
    except (OSError, ValueError, EOFError):
        return {}
    return record if isinstance(record, dict) else {}


def _store(path: Path, record: dict) -> None:
    write_atomic(path, gzip.compress(json.dumps(_scrub(record), default=str).encode(), mtime=0))


def write_submitted(
    paths: Layout | None,
    workspace: str | Path,
    *,
    service: str,
    key: str,
    job_id: str,
    request: dict,
    submit: Any = None,
    prompt_file: str | None = None,
    transcript_file: str | None = None,
) -> None:
    """The first half, when a job is submitted: the request as it went to csub (its `env` as names only: a value
    can be an API key) and csub's answer. `prompt_file` and `transcript_file` name, relative to the workspace,
    an agent's prompt and its stream; the second half reads them."""
    try:
        where = paths.address(workspace) if paths else None
        if where is None or paths is None:
            return
        sent = {name: value for name, value in request.items() if name not in ("env", "shell", "session", "cwd")}
        sent["env"] = sorted(request.get("env") or {})
        record = {
            "schema": SCHEMA,
            "service": service,
            "key": key,
            "job_id": str(job_id),
            "workspace": where,
            "submitted_at": _now(),
            "request": sent,
            "submit": _plain(submit),
            "prompt_file": prompt_file,
            "transcript_file": transcript_file,
        }
        _store(paths.record_file(where), record)
    except Exception:  # best effort: a record never fails a submit
        log.warning("job record of %s (submit) was not written", workspace, exc_info=True)


def write_finished(
    paths: Layout | None, workspace: str | Path, *, job_id: str, outcome: dict, usage: dict | None = None
) -> list[dict] | None:
    """The second half, when the wait saw the job end: how it ended, what LSF says it used (`usage_of`; left
    out when there is none), the ends of its stdout and stderr, and for an agent its prompt and reduced
    conversation. Without a first half (its write failed) it writes what it has. It also keeps the job's
    transfer rows (`mia_core.transfers.collect`), once: a record that holds them keeps them on a later end. It
    returns the rows the stored record holds, none for a job that made no transfer, and None when nobody knows
    what the job transferred: its transfer files could not be read, or the record was not stored."""
    try:
        where = paths.address(workspace) if paths else None
        if where is None or paths is None:
            return None
        path, job_dir = paths.record_file(where), Path(workspace)
        record = _load(path) or {"schema": SCHEMA, "job_id": str(job_id), "workspace": where}
        record["finished_at"], record["outcome"] = _now(), outcome
        if usage:
            record["usage"] = usage
        if JOB_ID_RE.fullmatch(str(job_id)):
            logs = f".csub/jobs/{job_id}"
            record["logs"] = {
                name: read_untrusted(job_dir, f"{logs}/{name}", LOG_BYTES, tail=True) or ""
                for name in ("stdout", "stderr")
            }
        if transcript := record.get("transcript_file"):
            agent = reduce_stream(read_untrusted(job_dir, str(transcript), STREAM_BYTES) or "")
            prompt = record.get("prompt_file")
            agent["prompt"] = (read_untrusted(job_dir, str(prompt), PROMPT_BYTES) or "") if prompt else ""
            record["agent"] = agent
        if not any(name in record for name in ("transfers", "transfers_dropped", "transfers_refused")):
            request = record.get("request")
            hosts = request.get("allow_hosts") if isinstance(request, dict) else None
            try:
                record.update(collect(job_dir, hosts, time.time()))
            except Exception:  # job output is untrusted: its transfers never cost the record its end
                log.warning("transfers of %s could not be read", workspace, exc_info=True)
                record["transfers_refused"] = "the job's transfer files could not be read"
        _store(path, record)
        return None if "transfers_refused" in record else record.get("transfers", [])
    except Exception:  # best effort: a record never fails a wait
        log.warning("job record of %s (end) was not written", workspace, exc_info=True)
        return None


def _cut(value: Any, depth: int = 0) -> Any:
    """A tool call's input with each string cut at INPUT_CHARS, saying how much was cut."""
    if isinstance(value, str):
        over = len(value) - INPUT_CHARS
        return value if over <= 0 else f"{value[:INPUT_CHARS]}… ({over} more characters)"
    if depth > 8:
        return "…"
    if isinstance(value, dict):
        return {str(key): _cut(item, depth + 1) for key, item in value.items()}
    if isinstance(value, list):
        return [_cut(item, depth + 1) for item in value]
    return value if isinstance(value, int | float | bool) or value is None else str(value)[:INPUT_CHARS]


def _blocks(message: Any) -> list[dict]:
    content = message.get("content") if isinstance(message, dict) else None
    return [block for block in content if isinstance(block, dict)] if isinstance(content, list) else []


def _whole(value: Any) -> int | None:
    """A count as a job's output gives it: a whole number that is not negative, else None."""
    return value if isinstance(value, int) and not isinstance(value, bool) and value >= 0 else None


def _tokens(usage: Any) -> dict[str, dict]:
    """The result line's `modelUsage` as the counts a record keeps, per model: each count that is there as a
    whole number, and the model's cost. The line's `usage` is not read: it has no place for a second model and
    can hold the last request alone."""
    kept: dict[str, dict] = {}
    for model, figures in list(usage.items())[:MODELS_KEPT] if isinstance(usage, dict) else []:
        if not isinstance(model, str) or not isinstance(figures, dict):
            continue
        counts: dict[str, int | float] = {
            name: figures[field] for name, field in TOKEN_FIELDS if _whole(figures.get(field)) is not None
        }
        cost = figures.get("costUSD")
        if isinstance(cost, int | float) and not isinstance(cost, bool):
            counts["cost_usd"] = float(cost)
        if counts:
            kept[model[:INPUT_CHARS]] = counts
    return kept


def _request_tokens(message: Any) -> int | None:
    """What one request sent, from the usage of its answer: the tokens read new, written to the cache and read
    from it. None for an answer that gives none of the three."""
    usage = message.get("usage") if isinstance(message, dict) else None
    counts = [_whole(usage.get(name)) for name in REQUEST_FIELDS] if isinstance(usage, dict) else []
    return sum(count for count in counts if count is not None) if any(c is not None for c in counts) else None


def reduce_stream(text: str) -> dict:
    """An agent's `--output-format stream-json` output as the conversation worth keeping: every assistant text
    and thinking block whole, every tool call as its name and input, and no tool output (a failed call is
    marked), with what the run counted: its cost, its turns, the size of its first request and the tokens of
    each model. Hook, rate-limit and other bookkeeping lines are dropped. The stream is a job's output: a line
    that is not the JSON expected is skipped."""
    turns: list[dict] = []
    calls: dict[str, dict] = {}
    found: dict[str, Any] = {"model": "", "cost_usd": None, "num_turns": None, "duration_ms": None}
    found.update(first_request_tokens=None, tokens={})
    for line in text.splitlines():
        try:
            event = json.loads(line)
        except (ValueError, RecursionError):
            continue
        if not isinstance(event, dict):
            continue
        kind, sub = event.get("type"), bool(event.get("parent_tool_use_id"))
        if kind == "system" and event.get("subtype") == "init" and isinstance(event.get("model"), str):
            found["model"] = event["model"]
        elif kind == "assistant":
            if found["first_request_tokens"] is None and not sub:
                found["first_request_tokens"] = _request_tokens(event.get("message"))
            for block in _blocks(event.get("message")):
                turn: dict[str, Any] | None = None
                if block.get("type") == "text" and block.get("text"):
                    turn = {"role": "assistant", "text": str(block["text"])}
                elif block.get("type") == "thinking" and block.get("thinking"):
                    turn = {"role": "thinking", "text": str(block["thinking"])}
                elif block.get("type") == "tool_use":
                    turn = {"role": "tool", "name": str(block.get("name")), "input": _cut(block.get("input"))}
                    turn["error"] = False
                    calls[str(block.get("id"))] = turn
                if turn is not None:
                    if sub:  # a sub-agent's turn, in the order it came
                        turn["sub"] = True
                    turns.append(turn)
        elif kind == "user":
            for block in _blocks(event.get("message")):
                if block.get("type") == "tool_result" and block.get("is_error"):
                    calls.get(str(block.get("tool_use_id")), {})["error"] = True
        elif kind == "result":
            cost, usage = event.get("total_cost_usd"), event.get("modelUsage")
            if isinstance(cost, int | float) and not isinstance(cost, bool):
                found["cost_usd"] = float(cost)
            for name in ("num_turns", "duration_ms"):
                if isinstance(event.get(name), int):
                    found[name] = event[name]
            found["tokens"] = _tokens(usage)
            if not found["model"] and isinstance(usage, dict):
                found["model"] = next((key for key in usage if isinstance(key, str)), "")
    return {**found, "turns": turns}


def usage_of(status: object) -> dict:
    """What LSF says a job used, from csub's last status of it: each figure LSF has, as text with its unit
    (peak and average memory, the memory limit, CPU and run time). Empty for no status and for a csub that
    reports none."""
    figures = ((name, unit, getattr(status, field, None)) for field, name, unit in USAGE_FIELDS)
    return {
        name: f"{value:.1f} {unit}"
        for name, unit, value in figures
        if isinstance(value, int | float) and not isinstance(value, bool)
    }
