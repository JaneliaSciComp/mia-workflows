"""The evidence directory a judge job reads, and the job's command (spec autonomous-gates §4).

The worker assembles `<job workspace>/evidence/`: the gate's question, the artifacts under judgement and the
deterministic facts about them, listed with their sha256 in `evidence.json` so the assessment records what the
judge saw. Nothing from the author's workspace enters unless the caller lists that exact file: the author's
result, prompt and reasoning stay out. The job is `claude -p` with read-only tools over that directory."""

from __future__ import annotations

import hashlib
import json
import re
import shlex
import shutil
from collections.abc import Collection, Mapping
from dataclasses import dataclass
from pathlib import Path, PurePosixPath

from mia_core.jobrecord import STREAM_FLAGS, TRANSCRIPT_FILE, keep_result
from mia_core.untrusted import read_untrusted

from .request import fenced_text as fenced_text  # one definition, in the file a judge's job runs by itself
from .schema import MAX_FINDINGS, Verdict, parse_verdict, uncovered

EVIDENCE_DIR = "evidence"
QUESTION_FILE = "question.md"
LIST_FILE = "evidence.json"
MAX_FILE_BYTES = 64 << 20
PROGRAM_FILE = "judge_request.py"  # a named judge's program in its workspace: a copy of `PROGRAM_SOURCE`
PROGRAM_SOURCE = Path(__file__).with_name("request.py")
JUDGE_NAME_RE = re.compile(r"[a-z0-9][a-z0-9._-]{0,63}")  # a named judge, as the configuration names one
JUDGE_TOOLS = "Read,Glob,Grep"  # what a judge may do: look. No Bash, no Write, no network of its own.


class IndependenceError(ValueError):
    """An evidence item would come from the author's own workspace without being an allowed artifact."""


@dataclass(frozen=True)
class Evidence:
    """Where the evidence is, what is in it (rel -> sha256) and the digest the assessment records."""

    dir: Path
    files: dict[str, str]
    digest: str


def _check_rel(rel: str) -> PurePosixPath:
    path = PurePosixPath(rel)
    if not rel or path.is_absolute() or ".." in path.parts or rel in (QUESTION_FILE, LIST_FILE):
        raise ValueError(f"bad evidence path {rel!r}")
    return path


def _check_source(source: Path, author_workspace: Path | None, allowed: set[Path]) -> Path:
    resolved = source.resolve()
    if author_workspace is not None and resolved.is_relative_to(author_workspace.resolve()) and resolved not in allowed:
        raise IndependenceError(
            f"{source} is inside the author's workspace {author_workspace} and not a listed artifact"
        )
    if not resolved.is_file():
        raise ValueError(f"evidence source {source} is not a file")
    if resolved.stat().st_size > MAX_FILE_BYTES:
        raise ValueError(f"evidence source {source} is over {MAX_FILE_BYTES} bytes")
    return resolved


def build(
    workspace: Path,
    question: str,
    items: Mapping[str, bytes | Path],
    *,
    author_workspace: Path | None = None,
    allowed_author_files: Collection[Path] = (),
) -> Evidence:
    """Write `<workspace>/evidence/` from scratch: `question.md`, every item at its relative path (bytes as given,
    a Path copied, never linked), and `evidence.json` listing them. Every check runs before anything is written."""
    allowed = {path.resolve() for path in allowed_author_files}
    sources = {}
    for rel, item in items.items():
        _check_rel(rel)
        if isinstance(item, Path):
            sources[rel] = _check_source(item, author_workspace, allowed)
        elif len(item) > MAX_FILE_BYTES:
            raise ValueError(f"evidence item {rel!r} is over {MAX_FILE_BYTES} bytes")
    workspace = Path(workspace)
    if workspace.is_symlink() or (workspace / EVIDENCE_DIR).is_symlink():
        raise IndependenceError(f"{workspace} is or holds a symlink: a judge workspace is created by the worker alone")
    dest = workspace / EVIDENCE_DIR
    if dest.exists():
        shutil.rmtree(dest)
    dest.mkdir(parents=True)
    files = {}
    (dest / QUESTION_FILE).write_text(question)
    files[QUESTION_FILE] = hashlib.sha256(question.encode()).hexdigest()
    for rel, item in items.items():
        target = dest / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        if isinstance(item, Path):
            shutil.copyfile(sources[rel], target)
            files[rel] = hashlib.sha256(target.read_bytes()).hexdigest()
        else:
            target.write_bytes(item)
            files[rel] = hashlib.sha256(item).hexdigest()
    listing = json.dumps({"schema": 1, "files": dict(sorted(files.items()))}, indent=1).encode()
    (dest / LIST_FILE).write_bytes(listing)
    return Evidence(dest, files, hashlib.sha256(listing).hexdigest())


def evidence_digest(workspace: Path) -> str:
    """The digest of an evidence directory built earlier (sha256 of its evidence.json); "" when there is none."""
    data = read_untrusted(Path(workspace) / EVIDENCE_DIR, LIST_FILE, 16 << 20, binary=True)
    return hashlib.sha256(data).hexdigest() if data is not None else ""


def crop_ids(workspace: Path) -> list[str]:
    """The crops of a crop set's evidence, sorted and each once: the folders its listed files are in
    (`<crop>/raw.png`). None when the workspace holds no readable list."""
    try:
        listed = json.loads(read_untrusted(Path(workspace) / EVIDENCE_DIR, LIST_FILE, 16 << 20) or "")["files"]
        return sorted({parts[0] for rel in listed if len(parts := PurePosixPath(rel).parts) > 1})
    except (ValueError, KeyError, TypeError, RecursionError):
        return []


CACHE_FIVE_MINUTES = "CLAUDE_CODE_PROMPT_CACHE_TTL=5m"  # Claude Code's setting for the lifetime of its cache writes


def command(model: str, max_budget_usd: float) -> str:
    """The judge's shell command, run with the job workspace as cwd: Claude Code over `evidence/` with read-only
    tools, its whole conversation in claude.jsonl (for the job's record) and the result object in claude.json.
    The hosts that answer for a model are the job runner's to give: the gateway's, or with no gateway those of
    the csub policy's [agents] table. A judge's requests follow each other within
    minutes, so its prompt cache is the one that lasts five minutes, which costs less to write than the hour's;
    the setting stands in the command because a job's environment holds only what the csub policy names."""
    return (
        f'{CACHE_FIVE_MINUTES} claude -p "$(cat {EVIDENCE_DIR}/{QUESTION_FILE})" --model {shlex.quote(model)} '
        f"--max-budget-usd {max_budget_usd} {STREAM_FLAGS} \\\n"
        f'  --allowedTools "{JUDGE_TOOLS}" --tools "{JUDGE_TOOLS}" --restricted --strict-mcp-config \\\n'
        f"  --add-dir {EVIDENCE_DIR} > {TRANSCRIPT_FILE} 2> claude.err\n" + keep_result("claude.json")
    )


def program_command(name: str, model: str, max_tokens: int = 8000) -> str:
    """A named judge's shell command, run with the job workspace as cwd: the program the worker copied there
    (`PROGRAM_FILE`) makes one request with the whole evidence and prints the result object, which is kept where
    Claude Code's is. The gateway's address and key are the job runner's to give."""
    return (
        f"python3 {PROGRAM_FILE} --name {shlex.quote(name)} --model {shlex.quote(model)} "
        f"--max-tokens {max_tokens} > {TRANSCRIPT_FILE} 2> claude.err\n" + keep_result("claude.json")
    )


def named_judge(workspace: Path) -> str:
    """The name of the judge that wrote claude.json, as its program says; "" for Claude Code's result, which
    names none, and for anything that is no judge's name."""
    try:
        name = json.loads(read_untrusted(Path(workspace), "claude.json", 4 << 20) or "").get("judge")
    except (ValueError, RecursionError, AttributeError):
        return ""
    return name if isinstance(name, str) and JUDGE_NAME_RE.fullmatch(name) else ""


def read_claude_json(workspace: Path) -> tuple[str, float | None, str]:
    """(the agent's final message, total_cost_usd, the model id) from claude.json; untrusted, any shape may be
    there, and anything off is ("", None, "")."""
    try:
        data = json.loads(read_untrusted(Path(workspace), "claude.json", 4 << 20) or "")
    except (ValueError, RecursionError):
        return "", None, ""
    if not isinstance(data, dict) or not isinstance(data.get("result"), str):
        return "", None, ""
    cost = data.get("total_cost_usd")
    usage = data.get("modelUsage")
    model = next((key for key in usage if isinstance(key, str)), "") if isinstance(usage, dict) else ""
    return data["result"], float(cost) if isinstance(cost, (int, float)) and not isinstance(cost, bool) else None, model


def read_verdict(workspace: Path, crops: bool) -> tuple[Verdict, float | None, str]:
    """(the verdict a judge left in its workspace, what the job cost, the model that answered). A missing or
    unreadable verdict is an `escalate` that says so, never an error. So is a verdict of the crops gate (`crops`)
    whose findings are not exactly the set's crops, one each (`uncovered`): what the judge did say is kept as its
    findings."""
    text, cost, model = read_claude_json(workspace)
    listed = crop_ids(workspace) if crops else []
    try:
        verdict = parse_verdict(text, max(MAX_FINDINGS, len(listed)))
    except ValueError as error:
        verdict = Verdict("escalate", 0.0, (), f"unreadable verdict: {str(error)[:400]}")
    if crops and verdict.verdict != "escalate" and (gap := uncovered(verdict, listed)):
        verdict = Verdict("escalate", 0.0, verdict.findings, gap)
    return verdict, cost, model
