"""A service's workers, what Temporal knows of the workers on a task queue, and how a worker stops and says it
is alive."""

from __future__ import annotations

import asyncio
import functools
from collections.abc import Awaitable, Callable, Sequence
from datetime import timedelta
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from temporalio.client import Client
    from temporalio.worker import Worker

    from .config import TemporalCfg

# What a worker that is told to stop (SIGTERM, `mia down`) gives its running activities to finish. One still
# running then is cancelled and handed back to Temporal, which gives it to the next worker at once; a worker
# that is killed leaves each to its timeout.
DRAIN = timedelta(seconds=10)
SLOT_WAIT = timedelta(minutes=5)  # how long a round that was told to wait for a slot sleeps before it looks for room
# the longest it sleeps between two looks: under the 30 minutes after which the repair agent reads a round with
# no fresh look as quiet (`MAX_POLL_MINUTES` in mia_buffers/models.py)
SLOT_WAIT_MAX = timedelta(minutes=20)
BEAT_S = 20.0  # how often an activity under `heartbeats` says it is alive
BEAT_TIMEOUT = timedelta(
    minutes=2
)  # the `heartbeat_timeout` to give such an activity: a dead worker is noticed in this


def job_workers(
    client: Client,
    settings: TemporalCfg,
    task_queue: str,
    await_queue: str,
    *,
    activities: list,
    watch: Callable,
    workflows: Sequence = (),
) -> tuple[Worker, Worker]:
    """A service's two workers: its workflows and activities on the main queue, and `watch`, the activity that
    waits for one cluster job, on the await queue, so that jobs being waited for take no place from the rest.
    Each runs as many activities at once as the settings say (`max_activities`, `max_awaits`)."""
    from temporalio.worker import Worker

    main = Worker(
        client,
        task_queue=task_queue,
        workflows=list(workflows),
        activities=activities,
        max_concurrent_activities=settings.max_activities,
        graceful_shutdown_timeout=DRAIN,
    )
    awaits = Worker(
        client,
        task_queue=await_queue,
        activities=[watch],
        max_concurrent_activities=settings.max_awaits,
        graceful_shutdown_timeout=DRAIN,
    )
    return main, awaits


def turn_worker(client: Client, settings: TemporalCfg, turn_queue: str, *, turns: Sequence[Callable]) -> Worker:
    """The worker of `turns`, the activities in which a round waits for its turn, on a queue of its own with
    `max_turns` places: however many rounds wait, none takes the place of an activity that watches a job."""
    from temporalio.worker import Worker

    return Worker(
        client,
        task_queue=turn_queue,
        activities=list(turns),
        max_concurrent_activities=settings.max_turns,
        graceful_shutdown_timeout=DRAIN,
    )


async def until_stopped(*workers: Any) -> None:
    """Wait until this task is cancelled (the worker process's SIGTERM), then stop the workers together: all
    take no new task from that moment and share one DRAIN. Left to `async with`, each would drain after the
    other, and the last would go on starting activities meanwhile."""
    try:
        await asyncio.Event().wait()
    finally:
        await asyncio.gather(*(worker.shutdown() for worker in workers))


def heartbeats[**Args, Result](run: Callable[Args, Awaitable[Result]]) -> Callable[Args, Awaitable[Result]]:
    """An activity that tells Temporal it is alive while it runs. With `heartbeat_timeout=BEAT_TIMEOUT` where the
    workflow calls it, a worker that died mid-activity is noticed in that time and not at the activity's own
    timeout. Called outside an activity (a test, a command line) it runs as it is."""

    @functools.wraps(run)
    async def wrapper(*args: Args.args, **kwargs: Args.kwargs) -> Result:
        from temporalio import activity

        if not activity.in_activity():
            return await run(*args, **kwargs)

        async def beat() -> None:
            while True:
                activity.heartbeat()
                await asyncio.sleep(BEAT_S)

        beating = asyncio.create_task(beat())
        try:
            return await run(*args, **kwargs)
        finally:
            beating.cancel()

    wrapper.__dict__["beats"] = True  # the tests hold each such activity against the `beats` of its call
    return wrapper


async def last_poll(client: Any, namespace: str, task_queue: str) -> float | None:
    """When a worker last polled the workflow task queue, in Unix seconds by Temporal's clock; None when Temporal
    remembers no poller (it forgets one about five minutes after its last poll)."""
    from temporalio.api.enums.v1 import TaskQueueType
    from temporalio.api.taskqueue.v1 import TaskQueue
    from temporalio.api.workflowservice.v1 import DescribeTaskQueueRequest

    answer = await client.workflow_service.describe_task_queue(
        DescribeTaskQueueRequest(
            namespace=namespace,
            task_queue=TaskQueue(name=task_queue),
            task_queue_type=TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW,
        )
    )
    polls = [poller.last_access_time.seconds + poller.last_access_time.nanos / 1e9 for poller in answer.pollers]
    return max(polls, default=None)


def this_round() -> tuple[str, str]:
    """The workflow the running activity belongs to, as (Temporal namespace, workflow id): what a wait for a slot
    is noted with, so that buffer-api can tell the round when one is freed. ("", "") outside an activity."""
    from temporalio import activity

    if not activity.in_activity():
        return "", ""
    info = activity.info()
    return info.workflow_namespace or "", info.workflow_id or ""


def slot_wait(quiet: int) -> timedelta:
    """How long a round that waits for a slot sleeps before its next look, after `quiet` looks in a row that
    found nothing free: SLOT_WAIT, doubling up to SLOT_WAIT_MAX. A look is a timer and an activity in the round's
    history, so a wait of weeks on a host that stays full costs a quarter of what a steady look would."""
    return min(SLOT_WAIT * 2 ** min(quiet, 8), SLOT_WAIT_MAX)
