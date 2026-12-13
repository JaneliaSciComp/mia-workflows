"""The `mia-buffers` command line: `plan` (offline planner), `serve` (buffer-api), `register` (plan → buffer) and
the deployment's `worker`, `schedule` and `init-labels` (which read mia_buffers.yaml)."""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import shutil
import signal
import socket
import subprocess
import sys
from datetime import timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any

import httpx

from autodev.auth import bot_login
from autodev.cli import _client, _setup_logging, apply_schedule, run_checks
from mia_core.fs import require_local_dir, require_secret_file
from mia_core.registry import Registry, RegistryError, read_token, report_worker
from mia_core.temporal import DRAIN, until_stopped
from mia_data.cli import _gh, _github_clients, _mirror_gh
from mia_data.jobspec import harness_env, harness_pin

from .config import PREP_STAGES, STAGES, load_config
from .drop import cached_files
from .jobspec import catalog_snapshot
from .plan import build_plan, load_records, plan_hash
from .spec import SpecError, load_spec, spec_hash

log = logging.getLogger("mia_buffers")

if TYPE_CHECKING:
    from autodev.github import GitHub

    from .config import Config


def catalog_head(catalog_dir: Path) -> str | None:
    """The checkout's HEAD commit, or None when the directory is not a git checkout."""
    result = subprocess.run(["git", "-C", str(catalog_dir), "rev-parse", "HEAD"], capture_output=True, text=True)
    return result.stdout.strip() if result.returncode == 0 else None


def _raw(args: argparse.Namespace) -> int:
    """Print a raw cache's files as `<cache entry>\t<upstream name>` and, with --to, link or copy each under its
    name."""
    files = cached_files(args.cache_dir)
    for name, entry in files:
        print(f"{entry}\t{name}")
        if args.to:
            target = args.to / name
            target.parent.mkdir(parents=True, exist_ok=True)
            if target.is_symlink():  # a link of an earlier run: never written through, which would reach the cache
                target.unlink()
            if args.copy:
                shutil.copyfile(entry, target)
            else:  # a real file there is left alone, and this fails
                target.symlink_to(entry.resolve())
    if not files:
        print(f"{args.cache_dir}: no file is cached whole here", file=sys.stderr)
    return 0 if files else 1


def _plan(args: argparse.Namespace) -> int:
    try:
        spec = load_spec(args.spec)
    except SpecError as error:
        print(f"spec refused: {error}", file=sys.stderr)
        return 1
    head = catalog_head(args.catalog_dir)
    if head != spec.catalog.ref and not args.allow_ref_mismatch:
        print(
            f"catalog checkout is at {head or 'no commit'} but the spec pins {spec.catalog.ref}; "
            "check out that commit or pass --allow-ref-mismatch",
            file=sys.stderr,
        )
        return 1
    plan = build_plan(
        spec, spec_hash(args.spec), head if head == spec.catalog.ref else None, load_records(args.catalog_dir)
    )
    if args.json:
        args.json.write_text(json.dumps(plan.to_dict(), indent=1))
    print(plan.render_markdown(), end="")
    return 0 if plan.valid else 2


def _serve(args: argparse.Namespace) -> int:
    from .api import serve

    serve(load_config(args.config))
    return 0


def _register(args: argparse.Namespace) -> int:
    from .register import recipe_for, register

    try:
        spec = load_spec(args.spec)
    except SpecError as error:
        print(f"spec refused: {error}", file=sys.stderr)
        return 1
    try:
        token = read_token(args.token_file) if args.token_file else None
    except RegistryError as error:
        print(error.message, file=sys.stderr)
        return 1
    plan_text = args.plan.read_text()
    plan = json.loads(plan_text)
    commit, digest = harness_pin(load_config(args.config))
    axes = plan.get("axes") or "yx"
    try:
        out = register(
            args.url,
            args.buffer,
            plan,
            spec,
            args.staged_root,
            tensorizer=args.tensorizer,
            recipe=recipe_for(spec, tensorizer=args.tensorizer, harness_commit=commit, env_digest=digest, axes=axes),
            plan_hash=args.plan_hash or plan_hash(plan_text),
            token=token,
        )
    except RegistryError as error:
        print(f"{args.url}: {error.message}", file=sys.stderr)
        return 1
    print(json.dumps(out, indent=1))
    return 0 if out["registered"] else 2


async def cmd_worker(cfg: Config, args: argparse.Namespace | None = None) -> int:
    """Run the Temporal workers until SIGTERM: one for the workflows and short activities, one for the job waits,
    one for the mirror's passes."""
    from temporalio.worker import Worker

    from autodev.jobs import CsubJobs
    from mia_data.mirror import Mirror, mirror_worker
    from mia_data.workflows import MiaMirror

    from .activities import Activities
    from .mirror import buffer_issue, prep_issue, request_page, spec_page, stage_labels
    from .workflows import MiaBuffer, MiaCacheKeeper, MiaPrep, MiaRepair

    client = await _client(cfg)
    clients = _github_clients(cfg)
    bot = await bot_login(cfg)
    activities = Activities(
        cfg,
        *clients,
        jobs=CsubJobs(cfg.deployment, cfg.paths.state_dir / "jobs", work_root=cfg.paths.work_root),
        bot=bot,
        client=client,
    )
    # the buffer and request issues' mirror (spec webapp-actions §7)
    openers = {"buffer": buffer_issue(cfg), "prep": prep_issue(cfg)}  # a subject created on the page has no issue
    pages = {"buffer": spec_page(cfg), "prep": request_page(cfg)}
    mirror_gh = _mirror_gh(cfg, clients[0])
    mirror = Mirror(mirror_gh, activities.registry, bot, stage_labels(cfg), openers, pages)
    main_worker = Worker(
        client,
        task_queue=cfg.task_queue,
        workflows=[MiaBuffer, MiaCacheKeeper, MiaRepair, MiaPrep, MiaMirror],
        activities=activities.all(),
        max_concurrent_activities=8,
        graceful_shutdown_timeout=DRAIN,
    )
    mirror_passes = mirror_worker(client, cfg.mirror_queue, mirror.mirror)
    await_worker = Worker(
        client,
        task_queue=cfg.await_queue,
        activities=[activities.await_job],
        max_concurrent_activities=20,
        graceful_shutdown_timeout=DRAIN,
    )
    task = asyncio.current_task()
    assert task is not None  # we are inside the worker coroutine
    asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, task.cancel)
    print(
        f"worker up as {bot}: {cfg.temporal.address} ns={cfg.temporal.namespace} queues {cfg.task_queue}, {cfg.await_queue}, {cfg.mirror_queue}"
    )
    # the code this worker's activities were loaded from: the repair agent says when a restart is owed
    report = asyncio.create_task(report_worker(activities.registry, cfg.task_queue, log, work_root=cfg.paths.work_root))
    try:
        async with main_worker, await_worker, mirror_passes:
            await until_stopped(main_worker, await_worker, mirror_passes)
    except asyncio.CancelledError:
        print("worker shutting down")
    finally:
        report.cancel()
        for gh in (*clients, mirror_gh):
            await gh.aclose()
    return 0


async def delete_schedule(client: Any, schedule_id: str) -> bool:
    """Delete a Temporal schedule; False when there is none."""
    from temporalio.service import RPCError, RPCStatusCode

    try:
        await client.get_schedule_handle(schedule_id).delete()
    except RPCError as error:
        if error.status != RPCStatusCode.NOT_FOUND:
            raise
        return False
    return True


async def terminate_runs(client: Any, workflow_type: str, reason: str) -> list[str]:
    """Terminate every open run of a workflow type in the client's namespace; the ids of those it ended. One that
    ended by itself meanwhile is not among them."""
    from temporalio.service import RPCError, RPCStatusCode

    ended = []
    async for run in client.list_workflows(f'WorkflowType="{workflow_type}" AND ExecutionStatus="Running"'):
        try:
            await client.get_workflow_handle(run.id, run_id=run.run_id).terminate(reason=reason)
        except RPCError as error:
            if error.status != RPCStatusCode.NOT_FOUND:
                raise
            continue
        ended.append(run.id)
    return ended


UNANSWERED_SCHEDULES = ("poll", "cleaner")  # schedules of workflow types that no worker registers
UNANSWERED_SWEEP = "MiaCleaner"  # a workflow type no worker registers whose activity, `sweep`, this worker has


async def cmd_schedule(cfg: Config, args: argparse.Namespace | None = None) -> int:
    """Create or update the Temporal schedules of MiaCacheKeeper (every `keeper.minutes`) and MiaRepair (every
    `repair.minutes`; deleted while `repair.mode` is `off`). First it deletes a `<deployment>-poll` and a
    `<deployment>-cleaner` schedule if one exists: no worker registers the workflow type either starts (nothing
    polls GitHub for a command, and the repair agent's sweep is `MiaRepair`). Then it terminates every open run
    of `MiaCleaner`, whose `sweep` activity this worker would carry out beside the sweep of a `MiaRepair` run
    (spec overview §6); a sweep that is terminated loses nothing, since each step of a case is sent at most once
    per key and the next sweep reads the cases as they are. Only then is the repair agent's schedule created.
    Each step can be done again, so a call that was interrupted is finished by the next."""
    from temporalio.client import (
        Schedule,
        ScheduleActionStartWorkflow,
        ScheduleIntervalSpec,
        ScheduleOverlapPolicy,
        SchedulePolicy,
        ScheduleSpec,
    )

    from .workflows import MiaCacheKeeper, MiaRepair

    client = await _client(cfg)
    for name in UNANSWERED_SCHEDULES:
        if await delete_schedule(client, f"{cfg.deployment}-{name}"):
            print(f"deleted schedule {cfg.deployment}-{name}")
    for run_id in await terminate_runs(client, UNANSWERED_SWEEP, "no worker registers this workflow type"):
        print(f"terminated {run_id}")
    passes: list[tuple[str, Any, int]] = [("keeper", MiaCacheKeeper.run, cfg.keeper.minutes)]
    if cfg.repair.mode == "off":
        if await delete_schedule(client, f"{cfg.deployment}-repair"):
            print(f"deleted schedule {cfg.deployment}-repair")
    else:
        passes.append(("repair", MiaRepair.run, cfg.repair.minutes))
    for name, run, minutes in passes:
        schedule_id = f"{cfg.deployment}-{name}"
        schedule = Schedule(
            action=ScheduleActionStartWorkflow(run, id=f"{schedule_id}-run", task_queue=cfg.task_queue),
            spec=ScheduleSpec(intervals=[ScheduleIntervalSpec(every=timedelta(minutes=minutes))]),
            policy=SchedulePolicy(overlap=ScheduleOverlapPolicy.SKIP),
        )
        print(f"{await apply_schedule(client, schedule_id, schedule)} schedule {schedule_id}")
    return 0


async def cmd_init_labels(cfg: Config, args: argparse.Namespace | None = None) -> int:
    """Create the stage labels of buffers (`buffer:*`) and preparation requests (`prep:*`) on the issue repo."""
    gh = _gh(cfg, cfg.github.buffers_repo)
    # stage labels only: they filter issue lists and the mirror sets them; nothing reads a label as a command
    labels = {cfg.label(kind): value for kind, value in STAGES.items()}
    labels |= {cfg.prep_label(kind): value for kind, value in PREP_STAGES.items()}
    try:
        for name, (color, description) in labels.items():
            if await gh.ensure_label(name, color, description):
                print(f"created {name}")
    finally:
        await gh.aclose()
    return 0


async def cmd_check(cfg: Config, args: argparse.Namespace | None = None) -> int:
    """Try every external dependency and print one ok/BAD line per check."""

    def repo_check(repo: str):
        async def check():
            gh = _gh(cfg, repo)
            try:
                info = (await gh.request("GET", f"/repos/{repo}")).json()
            finally:
                await gh.aclose()
            return f"{info['full_name']} as {await bot_login(cfg)}"

        return check

    def write_probe(directory: Path) -> None:
        directory.mkdir(parents=True, exist_ok=True)
        probe_file = directory / ".write-test"
        probe_file.touch()
        probe_file.unlink()

    async def temporal():
        from temporalio.api.workflowservice.v1 import DescribeNamespaceRequest

        client = await _client(cfg)
        await client.workflow_service.describe_namespace(DescribeNamespaceRequest(namespace=cfg.temporal.namespace))
        return f"{cfg.temporal.address} ns={cfg.temporal.namespace}"

    async def dirs():
        paths = cfg.paths
        written = (paths.state_dir, paths.work_root, paths.raw_root, paths.staged_root)
        for directory in written:
            write_probe(directory)
        if not os.access(paths.storage_root, os.R_OK):
            raise RuntimeError(f"{paths.storage_root} is not readable")
        return ", ".join(str(directory) for directory in (*written, paths.storage_root))

    async def local_root():
        if cfg.paths.local_root is None:
            raise RuntimeError("set paths.local_root in mia.yaml (host-local disk)")
        require_local_dir(cfg.paths.local_root)
        write_probe(cfg.paths.local_root / "locks")
        return str(cfg.paths.local_root)

    async def service_token():
        if cfg.service.token_file is None:
            raise RuntimeError("set service.token_file in mia.yaml and run `mia init-token`")
        require_secret_file(cfg.service.token_file)
        return str(cfg.service.token_file)

    async def harness():
        commit, digest = harness_pin(cfg)
        tensorizer = cfg.harness.dir / "tensorizers" / cfg.sourcing.tensorizer / "tensorizer.yaml"
        if not tensorizer.is_file():
            raise RuntimeError(f"{tensorizer} is missing")
        return f"{commit[:12]} env {digest[:12]} tensorizer {cfg.sourcing.tensorizer}"

    async def harness_stage():
        """The harness environment runs, and its checkout has the `stage` subcommand the stage jobs run."""
        command = [str(harness_env(cfg)), "-c", "import sys; from mia_harness.cli import main; sys.exit(main())"]
        try:
            result = subprocess.run([*command, "stage", "--help"], capture_output=True, text=True, timeout=120)
        except OSError as error:
            raise RuntimeError(f"cannot run the harness environment's python: {error}") from error
        if result.returncode:
            raise RuntimeError(f"`harness stage --help` exited {result.returncode}: {result.stderr.strip()[-300:]}")
        return f"{cfg.harness.dir} has `harness stage`"

    async def buffer_api():
        url = f"{cfg.service.url}/buffers/_check_/status"
        status = httpx.get(url, timeout=10).status_code
        if status not in (200, 404):  # 404: a reachable service does not know this buffer
            raise RuntimeError(f"{url} answered {status}")
        return cfg.service.url

    repos = [
        (f"github {kind}", repo_check(getattr(cfg.github, f"{kind}_repo")))
        for kind in ("buffers", "datasets", "snippets", "catalog")
    ]
    # ponytail: no csub row; mia-data's check covers the same broker policy. Add one when the deployments get
    # separate policies.
    return await run_checks(
        [
            *repos,
            ("temporal", temporal),
            ("directories", dirs),
            ("local root", local_root),
            ("service token", service_token),
            ("harness", harness),
            ("harness stage", harness_stage),
            ("buffer-api", buffer_api),
        ]
    )


async def catalog_sync(cfg: Config, gh: GitHub, registry: Registry, ref: str | None = None) -> tuple[str, int]:
    """Load the catalog repo's records at `ref` (default: main's head) into the registry; (ref, record count)."""
    ref = ref or await gh.get_ref_sha("main")
    snapshot = await asyncio.to_thread(catalog_snapshot, cfg, ref, gh.tokens)
    records = load_records(snapshot)
    await asyncio.to_thread(registry.put_records, ref, records)
    return ref, len(records)


async def cmd_catalog_sync(cfg: Config, args: argparse.Namespace) -> int:
    """Load the catalog repo's records at `--ref` (default: main's head) into the registry."""
    gh = _gh(cfg, cfg.github.catalog_repo)
    try:
        with Registry.from_config(cfg.service) as registry:
            ref, count = await catalog_sync(cfg, gh, registry, args.ref)
    except RegistryError as error:
        print(error.message, file=sys.stderr)
        return 1
    finally:
        await gh.aclose()
    print(f"synced {ref} ({count} records)")
    return 0


async def cmd_assets_sync(cfg: Config, args: argparse.Namespace) -> int:
    """Run one cache keeper pass here, without Temporal (`--dry-run`: report, change nothing on disk). A pass that
    may evict runs only where the workers' lock directory is: elsewhere it would not see a running job's lock."""
    from dataclasses import asdict

    from autodev.jobs import CsubJobs

    from .activities import Activities

    locks = cfg.paths.local_root / "locks" if cfg.paths.local_root else None
    if not args.dry_run and not (locks and locks.is_dir()):
        print(
            f"refusing to evict on {socket.gethostname()}: {locks or 'paths.local_root/locks'} does not exist, so the "
            "workers' raw-cache locks are not here. Run it on the host `mia up` started the workers on, or pass "
            "--dry-run.",
            file=sys.stderr,
        )
        return 2

    clients = _github_clients(cfg)
    try:
        activities = Activities(
            cfg,
            *clients,
            jobs=CsubJobs(cfg.deployment, cfg.paths.state_dir / "jobs", work_root=cfg.paths.work_root),
            bot=await bot_login(cfg),
        )
        report = await activities.keep(dry_run=args.dry_run)
    finally:
        for gh in clients:
            await gh.aclose()
    for name, value in asdict(report).items():
        print(f"{name}: {value}")
    return 1 if report.errors else 0


async def cmd_datasets_sync(cfg: Config, args: argparse.Namespace) -> int:
    """Ask buffer-api to rescan the datasets mia-data prepared and reconcile its registry."""
    try:
        with Registry.from_config(cfg.service) as registry:
            counts = registry.sync_datasets()
    except RegistryError as error:
        print("a datasets sync is running; try again" if error.status == 409 else error.message, file=sys.stderr)
        return 1
    print(", ".join(f"{name} {count}" for name, count in counts.items()))
    return 0


async def cmd_retire(cfg: Config, args: argparse.Namespace) -> int:
    """Release a buffer's references and archive its draws by hand, then write its `retired` event (buffer-api then
    refuses its consumers). The issue's stage stays as it is: this is a `buffer:retire` without the workflow."""
    try:
        with Registry.from_config(cfg.service) as registry:
            retired = registry.retire(args.buffer)
            registry.event(args.buffer, "retired", detail=f"by hand; archive {retired.get('archive') or 'none'}")
    except RegistryError as error:
        print(error.message, file=sys.stderr)
        return 1
    print(json.dumps(retired))
    return 0


def _deployment(args: argparse.Namespace) -> int:
    """Run a command that needs mia_buffers.yaml and Temporal."""
    cfg = load_config(args.config)
    _setup_logging(cfg, args.command if args.command == "worker" else None)
    command = {
        "worker": cmd_worker,
        "schedule": cmd_schedule,
        "init-labels": cmd_init_labels,
        "check": cmd_check,
        "catalog": cmd_catalog_sync,
        "datasets": cmd_datasets_sync,
        "assets": cmd_assets_sync,
        "retire": cmd_retire,
    }[args.command]
    return asyncio.run(command(cfg, args))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="mia-buffers")
    sub = parser.add_subparsers(dest="command", required=True)
    plan = sub.add_parser("plan", help="turn a buffer spec and a catalog checkout into a plan (markdown on stdout)")
    plan.add_argument("spec", type=Path)
    plan.add_argument(
        "--catalog-dir", type=Path, required=True, help="a checkout of the catalog repo at the spec's ref"
    )
    plan.add_argument("--json", type=Path, help="also write plan.json here")
    plan.add_argument(
        "--allow-ref-mismatch", action="store_true", help="plan even when the checkout is not at catalog.ref"
    )
    plan.set_defaults(func=_plan)
    raw = sub.add_parser(
        "raw", help="list a record's raw cache (<raw_root>/<record id>) under the files' upstream names"
    )
    raw.add_argument("cache_dir", type=Path)
    raw.add_argument("--to", type=Path, help="also make this folder, with a symlink to each file under its name")
    raw.add_argument("--copy", action="store_true", help="with --to: copy each file instead of linking it")
    raw.set_defaults(func=_raw)
    reg = sub.add_parser("register", help="register a plan's staged volumes with a running buffer-api")
    reg.add_argument("plan", type=Path, help="plan.json from `mia-buffers plan --json`")
    reg.add_argument("spec", type=Path)
    reg.add_argument("--staged-root", type=Path, required=True, help="<root>/<record id>/stage.json per record")
    reg.add_argument("--url", required=True, help="buffer-api base URL")
    reg.add_argument("--buffer", required=True, help="buffer id")
    reg.add_argument("--token-file", type=Path, help="the service's worker token (needed when buffer-api has one)")
    reg.add_argument("--tensorizer", default="muvit-2d")
    reg.add_argument("--config", help="path to mia.yaml, for the harness pin (default: $MIA_CONFIG or ./mia.yaml)")
    reg.add_argument("--plan-hash", help="the plan's hash (default: sha256 of the plan file's text)")
    reg.set_defaults(func=_register)
    for name, help_text in (
        ("serve", "run buffer-api, the sampler and ledger for buffers (spec §5)"),
        ("worker", "run the Temporal workers (main and await queues)"),
        ("schedule", "create or update the keeper Schedule (and delete a stray poll Schedule)"),
        ("init-labels", "create the buffer:* labels on the issue repo"),
        (
            "check",
            "verify GitHub repos, Temporal, directories, the local root, the token, the harness (and its stage) and "
            "buffer-api",
        ),
    ):
        command = sub.add_parser(name, help=help_text)
        command.add_argument(
            "--config", help="path to mia_buffers.yaml (default: $MIA_BUFFERS_CONFIG or ./mia_buffers.yaml)"
        )
        if name == "schedule":
            command.add_argument("action", choices=["apply"])
        command.set_defaults(func=_serve if name == "serve" else _deployment)
    for name, help_text in (
        ("catalog", "the catalog repo's records"),
        ("datasets", "the datasets mia-data prepared"),
        ("assets", "the raw and staged roots (one cache keeper pass: syncs, stale builds, evictions)"),
    ):
        group = sub.add_parser(name, help=f"sync {help_text} into buffer-api's registry")
        sync = group.add_subparsers(dest="action", required=True).add_parser("sync", help=f"sync {help_text}")
        sync.add_argument("--config", help="path to mia.yaml (default: $MIA_CONFIG or ./mia.yaml)")
        if name == "catalog":
            sync.add_argument("--ref", help="catalog commit to load (default: head of main)")
        if name == "assets":
            sync.add_argument("--dry-run", action="store_true", help="report what would be removed; remove nothing")
        sync.set_defaults(func=_deployment)
    retire = sub.add_parser("retire", help="release a buffer's references and archive its draws (buffer-api)")
    retire.add_argument("buffer", help="buffer id (the round id, i<issue>-e<event>)")
    retire.add_argument("--config", help="path to mia.yaml (default: $MIA_CONFIG or ./mia.yaml)")
    retire.set_defaults(func=_deployment)
    args = parser.parse_args(argv)
    return int(args.func(args))


if __name__ == "__main__":
    sys.exit(main())
