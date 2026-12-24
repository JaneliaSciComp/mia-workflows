"""The `mia-data` command line: health checks, labels, the worker, the poll schedule, a
synchronous crop test for snippet PRs and storage maintenance (deployments start and stop with
`pixi run mia`). Heavy imports happen inside the commands that need them.
"""

from __future__ import annotations

import argparse
import asyncio
import dataclasses
import json
import logging
import os
import re
import shutil
import signal
import subprocess
import sys
import time
from collections.abc import Awaitable, Callable
from datetime import timedelta
from fnmatch import fnmatchcase
from pathlib import Path
from typing import TYPE_CHECKING, Any

import yaml

from autodev.auth import bot_login, repo_token_fn, token_fn
from autodev.cli import _client, _setup_logging, apply_schedule, run_checks
from autodev.github import GitHub
from mia_core.fs import require_local_dir, require_secret_file
from mia_core.gateway import route_problems
from mia_core.layout import mounts
from mia_core.registry import report_worker
from mia_core.temporal import job_workers, until_stopped
from mia_core.transfers import TRANSFERS_ENV

from .config import load_config

if TYPE_CHECKING:
    from .activities import Activities
    from .config import Config

log = logging.getLogger("mia_data")


def _lsf_queues() -> set[str] | None:
    """The cluster's LSF queue names, or None where bqueues is not installed (then the check is skipped)."""
    if not (bqueues := shutil.which("bqueues")):
        return None
    out = subprocess.run([bqueues, "-w"], capture_output=True, text=True, timeout=60).stdout.splitlines()
    return {line.split()[0] for line in out[1:] if line.strip()}


def _gh(cfg: Config, repo: str, tokens: Callable[[], str | None] | None = None) -> GitHub:
    return GitHub(repo, tokens or token_fn(cfg), api_url=cfg.github.api_url)


def _csub_problems(cfg: Config, probe: Any, lsf_queues: set[str] | None) -> list[str]:
    """Everything in the broker policy (`csub probe`) that would stop every mia-data job: a package host, the
    agent, env vars, mounts, queues. Each message says what to change in the base policy. A dataset's own hosts
    are not looked at: they are approved in the ledger, for the dataset or for all."""
    from .binding import missing_hosts
    from .jobspec import HARNESS_ENV

    problems = [
        f"package host not allowed: {host} (add it to the base policy)"
        for host in missing_hosts(cfg.network.package_hosts, list(probe.allowed_hosts))
    ]
    problems += route_problems(cfg.gateway, probe)
    every_job_env = (*HARNESS_ENV, TRANSFERS_ENV)  # the job runner sets TRANSFERS_ENV for every job
    if missing := [var for var in every_job_env if not any(fnmatchcase(var, pattern) for pattern in probe.env_allow)]:
        problems.append(
            f'env not allowed: {", ".join(missing)} (broker.toml [broker]: add "MIA_HARNESS_*" to env_allow)'
        )
    problems += _mount_problems(cfg, probe)
    problems += _queue_problems(probe, lsf_queues)
    return problems


def _mount_problems(cfg: Config, probe: Any) -> list[str]:
    """The directories every job mounts must be under the policy's allowed_roots and away from $HOME, which
    csub never mounts."""
    mounted = [cfg.harness.dir, *(path for name, path in cfg.paths.shared().items() if name != "records_root")]
    problems = []
    if outside := [
        str(directory)
        for directory in mounted
        if not any(directory.is_relative_to(root) for root in probe.allowed_roots)
    ]:
        problems.append(
            f"outside allowed_roots: {', '.join(outside)} (broker.toml [broker]: add "
            f"{', '.join(json.dumps(directory) for directory in outside)} to allowed_roots)"
        )
    home = Path.home().resolve()
    if inside := [
        str(directory) for directory in mounted if directory.is_relative_to(home) or home.is_relative_to(directory)
    ]:
        problems.append(
            f"under or containing the home directory {home}, which csub never mounts: {', '.join(inside)} "
            "(move it out of $HOME)"
        )
    return problems


def _queue_problems(probe: Any, lsf_queues: set[str] | None) -> list[str]:
    """A policy queue table named after a queue LSF does not have fails every submit with "No such queue".
    Skipped (None) where bqueues is not installed."""
    if lsf_queues is None:
        return []
    if missing := [name for name, queue in probe.queues.items() if not queue.get("gpu") and name not in lsf_queues]:
        return [
            f"not an LSF queue: {', '.join(missing)} (broker.toml: name the CPU [queues.<name>] tables and "
            f"[limits] cpu_short_queue/cpu_default_queue after real queues from `bqueues`, e.g. short, local)"
        ]
    return []


async def cmd_check(cfg: Config, args: argparse.Namespace) -> int:
    """Try every external dependency and print one ok/BAD line per check."""
    from autodev.jobs import csub_client

    from .jobspec import harness_env, harness_pin

    def repo_check(repo: str) -> Callable[[], Awaitable[str]]:
        async def check():
            gh = _gh(cfg, repo)
            try:
                info = (await gh.request("GET", f"/repos/{repo}")).json()
            finally:
                await gh.aclose()
            return f"{info['full_name']} as {await bot_login(cfg)}"

        return check

    async def temporal():
        from temporalio.api.workflowservice.v1 import DescribeNamespaceRequest

        client = await _client(cfg)
        await client.workflow_service.describe_namespace(DescribeNamespaceRequest(namespace=cfg.temporal.namespace))
        return f"{cfg.temporal.address} ns={cfg.temporal.namespace}"

    async def csub():
        probe = await asyncio.to_thread(csub_client(cfg.deployment).probe)
        lsf_queues = await asyncio.to_thread(_lsf_queues)
        if bad := _csub_problems(cfg, probe, lsf_queues):
            raise RuntimeError("; ".join(bad))
        return f"broker user {probe.user}, {len(cfg.network.package_hosts)} package hosts ok"

    async def dirs():
        # the work root holds what lies in it; a root with a place of its own is probed there
        written = [cfg.paths.state_dir, cfg.paths.work_root, *(path for _, path in mounts("mia_data", cfg.paths))]
        for directory in written:
            probe_file = directory / ".write-test"
            probe_file.touch()
            probe_file.unlink()
        return ", ".join(str(directory) for directory in written)

    async def pin():
        commit, digest = harness_pin(cfg)
        if not (python := harness_env(cfg)).is_file() or not os.access(python, os.X_OK):
            raise RuntimeError(
                f"{python} is missing or not executable: run `cd harness && pixi install` in harness.dir"
            )
        return f"{commit[:12]} env {digest[:12]}"

    def local_root_check(root: Path) -> Callable[[], Awaitable[str]]:
        async def check():
            require_local_dir(root)
            probe_file = root / "locks" / ".write-test"
            probe_file.parent.mkdir(parents=True, exist_ok=True)
            probe_file.touch()
            probe_file.unlink()
            return str(root)

        return check

    def service_token_check(token_file: Path) -> Callable[[], Awaitable[str]]:
        async def check():
            require_secret_file(token_file)
            return str(token_file)

        return check

    # the repositories a round reads; `data_repo` only names workflows and budget roots, and nothing asks it
    repos = [(f"github {kind}", repo_check(getattr(cfg.github, f"{kind}_repo"))) for kind in ("snippets", "catalog")]
    rows = [*repos, ("temporal", temporal), ("csub broker", csub), ("directories", dirs), ("harness pin", pin)]
    if cfg.paths.local_root:
        rows.append(("local root", local_root_check(cfg.paths.local_root)))
    if cfg.service and cfg.service.token_file:
        rows.append(("service token", service_token_check(cfg.service.token_file)))
    return await run_checks(rows)


async def cmd_crops_by_snippet(cfg: Config, args: argparse.Namespace) -> int:
    """List every published crop made with the named snippet, from the dataset manifests."""
    for manifest in sorted(cfg.paths.storage_root.glob("*/manifest.json")):
        for crop in json.loads(manifest.read_text())["crops"]:
            if any(snippet.get("name") == args.name for snippet in crop.get("snippets") or []):
                print(manifest.parent.name, crop["crop_id"], str(crop.get("withdrawn", False)).lower())
    return 0


async def cmd_reindex(cfg: Config, args: argparse.Namespace) -> int:
    """Rebuild manifest.json for one dataset or all of them, using the harness checkout's WITHDRAWN.yaml."""
    from .activities import withdrawn_snippets
    from .publish import reindex

    withdrawn = withdrawn_snippets(cfg.harness.dir)
    root = cfg.paths.storage_root
    datasets = [root / args.dataset] if args.dataset else sorted(path for path in root.iterdir() if path.is_dir())
    for dataset_dir in datasets:
        print(f"{dataset_dir.name}: {reindex(dataset_dir, withdrawn)} crop(s)")
    return 0


async def run_test_pr(activities: Activities, pr: int, binding_file: Path, record_id: str) -> int:
    """Run the test crops on a snippets PR's head with a binding from disk, synchronously, and post the
    `mia-data/crops` status and a result comment on the PR. Returns 0 if the crops passed.

    Used by `mia-data test-pr` for snippets developed by hand, outside a dataset round."""
    from . import catalog
    from .activities import write_atomic
    from .binding import check_binding, https
    from .catalog import ID_RE
    from .crop_test import judge, run_crop_test
    from .jobspec import SHA_RE, harness_pin
    from .models import Pins

    if not ID_RE.fullmatch(record_id):
        raise ValueError(f"bad record id {record_id!r}")
    cfg, gh_snippets, gh_catalog = activities.cfg, activities.gh_snippets, activities.gh_catalog
    head = (await gh_snippets.get_pr(pr))["head"]["sha"]
    round_id = f"i0-e{int(pr)}-{head[:7]}"
    round_dir = activities._round_dir(round_id)
    binding = yaml.safe_load(binding_file.read_text())
    arrays = [
        array
        for key in ("raw", "labels")
        if isinstance(binding, dict) and isinstance(binding.get(key), list)
        for array in binding[key]
    ]
    for array in arrays:
        if isinstance(array, dict) and isinstance(array.get("urls"), list):  # check_binding's s3:// -> https rewrite
            array["urls"] = [https(url) if isinstance(url, str) else url for url in array["urls"]]
    if isinstance(binding, dict):
        binding["snippets_commit"] = head  # the head under test, whatever the file says
    text = yaml.safe_dump(binding, sort_keys=False)
    if (round_dir / "binding.yaml").is_file() and (
        round_dir / "binding.yaml"
    ).read_text() != text:  # its jobs would be reused
        print(f"{head} was already tested with another binding ({round_dir}); push a new head to test this one")
        return 1  # the head's status stays as it is
    await activities.set_crop_status(head, "pending", None, "crop test running")
    try:
        entry = (await catalog.downloaded(gh_catalog)).get(record_id) or {}
        record_commit = str(entry.get("record_commit") or "")
        note = ""
        if not SHA_RE.fullmatch(record_commit):
            record_commit = await gh_catalog.get_ref_sha("main")
            note = (
                f" `{record_id}` is not in the downloads state: its record was read at the catalog's main, "
                f"`{record_commit}`."
            )
        if (path := (await catalog.record_paths(gh_catalog)).get(record_id)) is None:
            raise ValueError(f"{record_id}: no record on the catalog's main")
        record = await catalog.record(gh_catalog, path, record_commit)
        pins = Pins(record_id, record_commit, head, *harness_pin(cfg))
        if errors := check_binding(binding, record, set((await activities._names(head)).offered), pins=pins):
            print("binding check failed:", *errors, sep="\n  ")
            await activities.set_crop_status(head, "failure", None, "binding check failed")
            return 1
        write_atomic(round_dir / "record.yaml", yaml.safe_dump(record, sort_keys=False))
        write_atomic(round_dir / "binding.yaml", text)
        write_atomic(round_dir / "pins.json", json.dumps(dataclasses.asdict(pins)))
        verify, _, jobs = await run_crop_test(
            activities,
            issue=0,
            round_id=round_id,
            pins=pins,
            sha=head,
            trusted=False,
            binding_path=str(round_dir / "binding.yaml"),
            seed=f"test-pr-{pr}-{head}",
        )
        passed, failed_jobs = judge(verify, jobs)
        summary = f"{verify.ok_count} of {verify.n} crops verified"
        body = "\n".join(
            [
                f"Crop test of `{head}` with `{record_id}`: **{'passed' if passed else 'failed'}**, {summary}; "
                f"the crop job fetched {verify.bytes_fetched} bytes.{note}",
                *(f"- {line}" for line in failed_jobs + verify.errors),
            ]
        )
        marker = cfg.marker(f"test-pr {head}")
        body = f"{activities._clean(body)}\n\n{marker}"
        if posted := await activities._bot_comment(
            gh_snippets, pr, marker
        ):  # a rerun: the comment shows the latest result
            if posted.get("body") != body:
                await gh_snippets.edit_comment(posted["id"], body)
        else:
            posted = await gh_snippets.comment(pr, body)
        url = posted.get("html_url")
        await activities.set_crop_status(head, "success" if passed else "failure", url, summary)
    except Exception as error:  # never leave the required status pending
        await activities.set_crop_status(head, "error", None, activities._clean(f"{type(error).__name__}: {error}"))
        raise
    print(f"PR #{pr} at {head}: {'passed' if passed else 'failed'}, {summary}: {url}")
    if (current := (await gh_snippets.get_pr(pr))["head"]["sha"]) != head:
        print(f"the PR head moved to {current} during the test; the status is on {head} only")
    return 0 if passed else 1


def _github_clients(cfg: Config) -> tuple[GitHub, GitHub, GitHub]:
    """Clients for the data, snippets and catalog repos, in the order Activities takes them. The catalog is
    public, so its client reads with the tokens the others use."""
    tokens, github_cfg = token_fn(cfg), cfg.github
    return (
        _gh(cfg, github_cfg.data_repo, tokens),
        _gh(cfg, github_cfg.snippets_repo, tokens),
        _gh(cfg, github_cfg.catalog_repo, tokens),
    )


def _catalog_writer(cfg: Config) -> GitHub | None:
    """The client that files record fixes, with tokens of the installation on the catalog repository; None
    where the installation files none. Only a fix's writes go through it, so a catalog that has not installed
    the App, or takes it away, costs a round nothing but its fix."""
    catalog = cfg.github.catalog_repo
    return _gh(cfg, catalog, repo_token_fn(cfg, catalog)) if cfg.github.catalog_fixes else None


async def cmd_test_pr(cfg: Config, args: argparse.Namespace) -> int:
    from autodev.jobs import CsubJobs

    from .activities import Activities

    clients = _github_clients(cfg)
    try:
        activities = Activities(
            cfg,
            *clients,
            jobs=CsubJobs(cfg.deployment, cfg.paths.state("jobs"), paths=cfg.paths, gateway=cfg.gateway),
            bot=await bot_login(cfg),
        )
        return await run_test_pr(activities, args.pr, Path(args.binding), args.record)
    finally:
        for gh in clients:
            await gh.aclose()


async def cmd_worker(cfg: Config, args: argparse.Namespace) -> int:
    """Run the Temporal workers until SIGTERM: one for workflows and short activities, one for the long-running
    job waits."""

    from autodev.jobs import CsubJobs

    from .activities import Activities
    from .workflows import MiaDataDataset, MiaDataPoll

    client = await _client(cfg)
    clients, writer = _github_clients(cfg), _catalog_writer(cfg)
    bot = await bot_login(cfg)
    activities = Activities(
        cfg,
        *clients,
        jobs=CsubJobs(cfg.deployment, cfg.paths.state("jobs"), paths=cfg.paths, gateway=cfg.gateway),
        bot=bot,
        client=client,
        catalog_writer=writer,
    )
    main_worker, await_worker = job_workers(
        client,
        cfg.temporal,
        cfg.task_queue,
        cfg.await_queue,
        workflows=[MiaDataDataset, MiaDataPoll],
        activities=activities.all(),
        watch=activities.await_job,
    )
    task = asyncio.current_task()
    assert task is not None  # we are inside the worker coroutine
    asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, task.cancel)
    log.info(
        "worker up as %s: %s ns=%s queues %s, %s",
        bot,
        cfg.temporal.address,
        cfg.temporal.namespace,
        cfg.task_queue,
        cfg.await_queue,
    )
    # the code this worker's activities were loaded from: the repair agent says when a restart is owed
    report = asyncio.create_task(report_worker(activities.registry, cfg.task_queue, log, paths=cfg.paths))
    try:
        async with main_worker, await_worker:
            await until_stopped(main_worker, await_worker)
    except asyncio.CancelledError:
        log.info("worker shutting down")
    finally:
        report.cancel()
        for gh in (*clients, *([writer] if writer else [])):
            await gh.aclose()
    return 0


async def cmd_schedule(cfg: Config, args: argparse.Namespace) -> int:
    """Create or update the Temporal schedule that runs MiaDataPoll every poll interval."""
    from temporalio.client import (
        Schedule,
        ScheduleActionStartWorkflow,
        ScheduleIntervalSpec,
        ScheduleOverlapPolicy,
        SchedulePolicy,
        ScheduleSpec,
    )

    from .workflows import MiaDataPoll

    client = await _client(cfg)
    schedule_id = f"{cfg.deployment}-poll"
    schedule = Schedule(
        action=ScheduleActionStartWorkflow(MiaDataPoll.run, id=f"{cfg.deployment}-poll-run", task_queue=cfg.task_queue),
        spec=ScheduleSpec(intervals=[ScheduleIntervalSpec(every=timedelta(minutes=cfg.temporal.poll_minutes))]),
        policy=SchedulePolicy(overlap=ScheduleOverlapPolicy.SKIP),
    )
    print(f"{await apply_schedule(client, schedule_id, schedule)} schedule {schedule_id}")
    return 0


async def cmd_collect_judge_set(cfg: Config, args: argparse.Namespace) -> int:
    """Build a crop-judge evaluation set, `Layout.judge_set(<set>)`, from rounds whose crop and verify workspaces
    are still on disk: the crop sets a person gave a verdict on, or with `--judged <n>` the newest n the live crop
    judge judged, with a person's verdict or none. A person's verdict on a snippet PR head is the verdict on the
    crop set made from that head. An item is `<set>/<item>/evidence/`, built by the function a
    round builds its judge's evidence with, and `expected.json`: the person's newest verdict (`verdict`, null
    where there is none), the category `<modality family>/<label kind>`, the dataset, the evidence's digest, the
    presented one (what a judge program sends of it) and, where an assessment of the live judge has that
    evidence's digest, what it said then (`judged_then`). A set that is collected again keeps a verdict a person
    gave an item. Rounds whose workspaces are gone are listed as skipped."""
    from mia_core.judge.evidence import build as build_evidence
    from mia_core.judge.policy import set_commit
    from mia_core.judge.request import presented_digest
    from mia_core.judge.schema import prompt_text
    from mia_core.registry import Registry
    from mia_core.untrusted import read_untrusted

    from .activities import installation_words
    from .gallery import crop_evidence

    if cfg.service is None:
        print("service.url is not set: no registry to read the verdicts from", file=sys.stderr)
        return 1
    out = cfg.paths.judge_set(args.set)
    out.mkdir(parents=True, exist_ok=True)
    registry = Registry.from_config(cfg.service)
    rows: list[dict] = []
    while True:  # the newest first, a thousand at a time, which is the most the route gives
        page = registry.assessments(gate="crops", limit=1000, before=rows[-1]["id"] if rows else None)
        rows += page
        if len(page) < 1000 or len(rows) >= 50_000:
            break
    person: dict[str, dict] = {}  # the newest verdict a person gave each crop set
    on_head: dict[str, dict] = {}  # snippets commit (12 hex digits) -> the newest a person gave that PR head
    judged: dict[str, list[dict]] = {}  # what the live judge said of each set, the newest first
    for row in rows:
        subject = row.get("subject") or {}
        kind, ref, by = subject.get("kind"), str(subject.get("ref") or ""), str(row.get("by", ""))
        human = by.startswith("human:") and row.get("verdict") in ("approve", "reject")
        if kind == "crop_set" and human:
            person.setdefault(ref, row)
        elif kind == "crop_set" and by == "judge":
            judged.setdefault(ref, []).append(row)
        elif kind == "pr_head" and human:
            on_head.setdefault(ref[:12], row)

    def said_by_a_person(ref: str) -> dict | None:
        """A person's verdict on the set: one given the set, else one given the snippet PR head it was made
        from, where the verdict on a new snippet's crops is recorded."""
        return person.get(ref) or on_head.get((set_commit(ref) or ("",))[0])

    with_verdict = [ref for ref in dict.fromkeys([*person, *judged]) if said_by_a_person(ref)]
    chosen = list(judged)[: args.judged] if args.judged is not None else with_verdict[: args.limit]
    made, rejected, verdicts = 0, 0, 0
    datasets: set[int] = set()
    for ref in chosen:
        round_id, _, test_id = ref.partition(":")
        issue_match, commit = re.match(r"i(\d+)-", round_id), set_commit(test_id)
        if not issue_match or not commit:
            print(f"skipped {ref}: not a round's crop set")
            continue
        sha12, attempt = commit  # a job's workspace is <kind>-<attempt>, and the kind ends with the whole commit
        dataset = int(issue_match.group(1))
        round_ws = cfg.paths.round(dataset, round_id)
        crop_ws = next(iter(sorted(round_ws.glob(f"crop-{sha12}*-{attempt}"))), None)
        verify_ws = next(iter(sorted(round_ws.glob(f"verify-{sha12}*-{attempt}"))), None)
        record_file = cfg.paths.state("rounds") / round_id / "record.yaml"
        if not (crop_ws and verify_ws and record_file.is_file()):
            print(f"skipped {ref}: workspaces or record not on disk under {round_ws}")
            continue
        try:
            verify = json.loads(read_untrusted(verify_ws, "verify.json", 16 << 20) or "")  # a job wrote it
            verified = [
                {"crop_id": crop["crop_id"], "files": crop["files"]}
                for crop in verify.get("crops") or []
                if crop.get("ok")
            ]
            crops, items = crop_evidence(crop_ws, verify_ws, verified, record_file, installation_words(cfg))
        except (OSError, ValueError, KeyError) as error:
            print(f"skipped {ref}: {type(error).__name__}: {error}")
            continue
        binding = yaml.safe_load(items["binding.yaml"]) or {}  # bytes the builder dumped
        record = yaml.safe_load(record_file.read_text()) or {}
        family = ((record.get("imaging") or {}).get("modality") or ["unknown"])[0]
        kinds = sorted({str(label.get("segmentation_type") or "unknown") for label in binding.get("labels") or []})
        category = f"{family}/{'+'.join(kinds) or 'none'}"
        item = out / ref.replace(":", "_").replace("/", "_")
        try:
            before = json.loads((item / "expected.json").read_text())
        except (OSError, ValueError):
            before = {}
        built = build_evidence(item, f"{prompt_text('crops')}\n{crops}", items, author_workspace=round_ws / "match-1")
        said = said_by_a_person(ref) or (before if before.get("verdict") else {})  # a verdict given here stays
        expected = {
            "verdict": said.get("verdict"),
            "category": category,
            "by": said.get("by"),
            "subject": ref,
            "at": said.get("at"),
            "dataset": dataset,
            "evidence_digest": built.digest,
            "presented_digest": presented_digest(built.dir),
        }
        then = next((row for row in judged.get(ref, []) if row.get("evidence_digest") == built.digest), None)
        if then is not None:  # the live judge's answer on exactly this evidence
            expected["judged_then"] = {key: then.get(key) for key in ("verdict", "confidence", "model", "at")}
        (item / "expected.json").write_text(json.dumps(expected))
        print(f"{item.name}\t{category}\t{expected['verdict'] or 'no verdict'}\t{len(verified)} crops")
        made, datasets = made + 1, datasets | {dataset}
        rejected, verdicts = rejected + (expected["verdict"] == "reject"), verdicts + bool(expected["verdict"])
    print(
        f"{made} items in {out}: {rejected} rejected by a person, {verdicts} with a person's verdict, "
        f"of {len(datasets)} datasets"
    )
    return 0


async def cmd_judge_compare(cfg: Config, args: argparse.Namespace) -> int:
    """Run each named judge over each item of an evaluation set and report them against a person's verdict
    (`mia_data.compare`). `current` is the judge of the `judge` block, any other name one of `judge.judges`.
    Every run is a job of this service, charged to the budget root `judge-set:<set>`; a run that is kept and
    whose model, question, presented evidence and program are the same is not made again, unless `--again`.
    `--expect <item> approve|reject` writes a person's verdict on an item instead, names the item's evidence and
    no judge's answer, and makes the report again. The report is `report.md` in the set."""
    from autodev.jobs import CsubJobs
    from mia_core.registry import Registry

    from . import compare

    set_dir = cfg.paths.judge_set(args.set)
    report = set_dir / "report.md"
    # each judge's model as it is set now: a kept run of another model is in no figure of the report
    configured = {compare.CURRENT: cfg.judge.model, **{name: judge.model for name, judge in cfg.judge.judges.items()}}
    if not compare.items(set_dir):
        print(f"{set_dir} holds no item: `collect-judge-set {args.set}` makes the set", file=sys.stderr)
        return 1
    if args.expect:
        item, verdict = args.expect
        try:
            if verdict not in ("approve", "reject"):
                raise ValueError(f"a person's verdict is approve or reject, not {verdict!r}")
            evidence = compare.expect(set_dir, item, verdict)
        except ValueError as error:
            print(error, file=sys.stderr)
            return 1
        report.write_text(compare.render(compare.summarize(set_dir, configured)))
        print(f"{item}: a person's {verdict}\nits evidence: {evidence}\nthe report was made again: {report}")
        return 0
    unknown = [name for name in args.judge if name != compare.CURRENT and name not in cfg.judge.judges]
    if unknown or not args.judge or cfg.service is None:
        said = (
            f"no judge of judge.judges is named {', '.join(unknown)}"
            if unknown
            else "name the judges to run: --judge current, --judge <a name of judge.judges>"
            if not args.judge
            else "service.url is not set: no budget to charge the runs to"
        )
        print(said, file=sys.stderr)
        return 1
    judges = {name: configured[name] for name in args.judge}
    pairs = compare.due(set_dir, judges, args.again)
    print(f"{len(pairs)} runs due of {len(compare.items(set_dir)) * len(judges)}")
    jobs = CsubJobs(cfg.deployment, cfg.paths.state("jobs"), paths=cfg.paths, gateway=cfg.gateway)
    nonce = str(time.time()) if args.again else ""  # a run made anew is another job than the one kept
    missed = await compare.run_due(cfg, jobs, Registry.from_config(cfg.service), args.set, pairs, judges, nonce)
    text = compare.render(compare.summarize(set_dir, configured))
    report.write_text(text)
    print(text, end="")
    return 1 if missed else 0


def _set_name(name: str) -> str:
    """An evaluation set's name as an argument: one name, which the layout places."""
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]*", name):
        raise argparse.ArgumentTypeError(f"{name!r} is no set's name: letters, digits, . _ - (a set is no path)")
    return name


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="mia-data", description=__doc__)
    parser.add_argument("--config", help="path to mia.yaml (default: $MIA_CONFIG or ./mia.yaml)")
    sub = parser.add_subparsers(dest="cmd", required=True)
    sub.add_parser("check", help="verify GitHub, Temporal, csub policy, directories and the harness pin")
    sub.add_parser("crops-by-snippet", help="list crops made with a snippet").add_argument("name")
    sub.add_parser("reindex", help="rebuild manifest.json with current WITHDRAWN marks").add_argument(
        "dataset", nargs="?"
    )
    test_pr = sub.add_parser("test-pr", help="run the test crops on a snippets PR head and post mia-data/crops")
    test_pr.add_argument("pr", type=int)
    test_pr.add_argument("--binding", required=True, help="binding YAML to test (e.g. the PR's examples/<record>.yaml)")
    test_pr.add_argument("--record", required=True, help="catalog record id")
    sub.add_parser("worker", help="run the Temporal workers (main and await queues)")
    sub.add_parser("schedule", help="manage the poll Schedule").add_argument("action", choices=["apply"])
    collect = sub.add_parser(
        "collect-judge-set",
        help="build a crop-judge evaluation set from the crop sets a person or the live judge gave a verdict on",
    )
    collect.add_argument("set", type=_set_name, help="the set's name: it lies under the work root")
    collect.add_argument("--limit", type=int, help="at most N crop sets with a person's verdict")
    collect.add_argument("--judged", type=int, help="the newest N crop sets the live judge judged, in their place")
    compare = sub.add_parser(
        "judge-compare", help="run named judges over an evaluation set, as jobs, and report them against a person"
    )
    compare.add_argument("set", type=_set_name, help="the set's name, as `collect-judge-set` was given it")
    compare.add_argument("--judge", action="append", default=[], help="`current` or a name of judge.judges; repeat")
    compare.add_argument("--again", action="store_true", help="run the named judges anew, whatever is kept")
    compare.add_argument(
        "--expect", nargs=2, metavar=("ITEM", "VERDICT"), help="write a person's verdict (approve or reject) on an item"
    )
    args = parser.parse_args(argv)
    cfg = load_config(args.config)
    _setup_logging(cfg, args.cmd if args.cmd == "worker" else None)
    commands = {
        "check": cmd_check,
        "crops-by-snippet": cmd_crops_by_snippet,
        "reindex": cmd_reindex,
        "worker": cmd_worker,
        "test-pr": cmd_test_pr,
        "schedule": cmd_schedule,
        "collect-judge-set": cmd_collect_judge_set,
        "judge-compare": cmd_judge_compare,
    }
    return asyncio.run(commands[args.cmd](cfg, args))


if __name__ == "__main__":
    sys.exit(main())
