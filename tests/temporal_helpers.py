"""Shared helpers for tests that run a workflow on Temporal's test server."""

from __future__ import annotations

import asyncio

from temporalio import activity
from temporalio.api.enums.v1 import EventType
from temporalio.client import WorkflowHandle

TASK_DUE = (EventType.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, EventType.EVENT_TYPE_WORKFLOW_TASK_STARTED)
ACTIVITY_ENDED = (
    EventType.EVENT_TYPE_ACTIVITY_TASK_COMPLETED,
    EventType.EVENT_TYPE_ACTIVITY_TASK_FAILED,
    EventType.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT,
    EventType.EVENT_TYPE_ACTIVITY_TASK_CANCELED,
)


class Held:
    """Counts the mock activities a test holds at a gate, so `settled` tells them from work in flight. Each is
    counted for the run that started it: a run that continued as new leaves its held activities behind."""

    @property
    def runs(self) -> list[str]:
        """The run of each held activity ("" for one held outside an activity)."""
        return self.__dict__.setdefault("_runs", [])

    @property
    def held(self) -> int:
        return len(self.runs)

    def held_in(self, run: str) -> int:
        """How many activities of the run `run` are held."""
        return self.runs.count(run) + self.runs.count("")

    def keep(self) -> str:
        """Count the calling activity as held; `self.runs.remove` of the answer ends that."""
        run = activity.info().workflow_run_id if activity.in_activity() else ""
        self.runs.append(run or "")
        return run or ""

    async def hold(self, gate: asyncio.Event) -> None:
        """Wait at `gate`, counted as held until it opens."""
        run = self.keep()
        try:
            await gate.wait()
        finally:
            self.runs.remove(run)


async def settled(handle: WorkflowHandle, mocks: Held, timeout: float = 10.0) -> None:
    """Wait until the run can do nothing more by itself: no workflow task is due, and every activity it waits
    for is one the test holds at a gate. Whatever the run would do without the test's help has then happened, so
    an assert that something did not happen is about the workflow and not about how fast the machine is. A timer
    the run started is not work in flight: it fires only when the test skips time."""
    for _ in range(int(timeout / 0.02)):
        due, running = False, 0
        events = (await handle.fetch_history()).events
        run = events[0].workflow_execution_started_event_attributes.original_execution_run_id
        for event in events:
            if event.event_type in TASK_DUE:
                due = True
            elif event.event_type == EventType.EVENT_TYPE_WORKFLOW_TASK_COMPLETED:
                due = False
            elif event.event_type == EventType.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED:
                running += 1
            elif event.event_type in ACTIVITY_ENDED:
                running -= 1
        if not due and running == mocks.held_in(run):  # read after the history: a gate opened before the call counts
            return
        await asyncio.sleep(0.02)
    raise AssertionError(f"the workflow never settled: {running} activities open, {mocks.held_in(run)} held at a gate")
