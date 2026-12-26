"""Whether a host rests: its newest jobs each gave up on it, so it takes one job at a time and none before a wait.

Pure arithmetic over the ledger's slot rows and transfer rows of one host: no ledger, no clock, and nothing stored.
Evidence is a job that asked the host and has ended: one with no transfer row for the host says nothing of it.
"""

from __future__ import annotations

from .throughput import unanswered

RUN = 3  # a host rests once this many of its newest jobs in a row gave up on it
SHORTEST_S = 15 * 60  # a rest's wait is at least this long
LONGEST_S = 24 * 3600  # and at most this long
SERVED_S = 3600  # a job that has held its slot this long was served: no host that is down keeps a job that long


def gave_up(rows: list[dict]) -> bool:
    """Whether a job gave up on the host these transfer rows of it are about: a request it never got served
    (`final`) counts an attempt the host did not answer (`throughput.unanswered`) or a `429`, the patience for a
    rate limit run out."""
    return any(unanswered(outcome) or outcome == "429" for row in rows for outcome in row["final"])


def rest(slots: list[dict], transfers: list[dict], now: float) -> dict | None:
    """The host's rest, None when it does not rest: {since, until, jobs}. `slots` are its slot rows
    (`Ledger.host_slots`), `transfers` its transfer rows of the same days. The host rests when its RUN newest
    ended jobs that asked it each gave up on it (`gave_up`), and no job has held a slot on it for SERVED_S.
    `since` is when the first job of that run of failures ended, `jobs` how many are in the run, and `until`
    is when the next job may start: after the newest of them ended, as long as the host has been failing,
    which is from `since` to that end, at least SHORTEST_S and at most LONGEST_S. Jobs that give up together
    are one outage and make a short wait; each job that gives up after a wait makes the next wait longer."""
    if any(slot.get("freed") is None and now - slot["taken"] >= SERVED_S for slot in slots):
        return None
    asked: dict[str, list[dict]] = {}
    for row in transfers:
        asked.setdefault(row["job"], []).append(row)
    ended = sorted(
        (slot["freed"], gave_up(asked[slot["record"]]))
        for slot in slots
        if slot.get("freed") is not None and slot.get("record") in asked
    )
    run = 0
    while run < len(ended) and ended[-1 - run][1]:
        run += 1
    if run < RUN:
        return None
    since, newest = ended[-run][0], ended[-1][0]
    return {"since": since, "until": newest + min(max(newest - since, SHORTEST_S), LONGEST_S), "jobs": run}
