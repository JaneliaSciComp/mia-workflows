"""How many jobs a host takes at once, read from what its jobs did: the slots they held and their transfers.

Pure arithmetic over the ledger's slot rows and transfer rows of one host: no ledger, no clock. It labels no
answer of a host: a level is full by the share of their time its jobs spent waiting, as the harness measured it.
A level is judged by its newest evidence, and a full level is tried again after a while, so a limit rises as
readily as it falls.
"""

from __future__ import annotations

from collections import defaultdict

from .throughput import level

EVIDENCE_MINUTES = 30  # a level counts once the host has this many minutes of evidence at it
FULL_SHARE = 0.4  # a level is full when its jobs waited more than this share of their time
WINDOW_DAYS = 7  # evidence is this old at most
RETRY_HOURS = 6  # a full level is tried again this long after its newest evidence


def levels(slots: list[dict], transfers: list[dict], now: float) -> list[dict]:
    """What the host's jobs did at each number of slots held, lowest first: {level, minutes, wait_share, full}.
    `slots` are its slot rows (`Ledger.host_slots`), `transfers` its transfer rows of the same days. A minute's
    level is the mean number of slots held over it, rounded. A minute is evidence when every slot held in it is
    freed and its job's transfers have arrived, and the host's rows of the minute hold connection time or
    waiting; any other minute counts for no level. `minutes` are all of the level's, `wait_share` is over its
    newest EVIDENCE_MINUTES, and `full` is None under EVIDENCE_MINUTES. `again`: the level is full and on trial,
    and its `wait_share` is the one it was full by (`_verdict`)."""
    oldest = now - WINDOW_DAYS * 86400
    held: dict[int, float] = defaultdict(float)  # minute -> slot-seconds
    open_minutes: set[int] = set()  # a job still runs in it, or its transfers have not arrived
    for slot in slots:
        freed = slot.get("freed")
        start, end = max(slot["taken"], oldest), now if freed is None else min(freed, now)
        for minute in range(int(start // 60), int(end // 60) + 1 if end > start else 0):
            seconds = min(end, (minute + 1) * 60) - max(start, minute * 60)
            if seconds <= 0:
                continue
            if freed is None or not slot.get("transfers"):
                open_minutes.add(minute)
            held[minute] += seconds
    read: dict[int, list[float]] = defaultdict(lambda: [0.0, 0.0])  # minute -> [waited, connected]
    for row in transfers:
        read[row["minute"]][0] += (row.get("asked_wait_seconds") or 0) + (row.get("backoff_seconds") or 0)
        read[row["minute"]][1] += row.get("connection_seconds") or 0
    found: dict[int, list[tuple[int, float, float]]] = defaultdict(list)  # level -> (minute, waited, connected)
    for minute, seconds in held.items():
        waited, connected = read.get(minute, (0.0, 0.0))
        if minute in open_minutes or waited + connected <= 0 or level(seconds) < 1:
            continue
        found[level(seconds)].append((minute, waited, connected))
    return [_judged(slots_held, sorted(minutes, reverse=True), now) for slots_held, minutes in sorted(found.items())]


def _judged(slots_held: int, minutes: list[tuple[int, float, float]], now: float) -> dict:
    """One level's entry from its minutes of evidence, newest first."""
    full, again, share = _verdict(minutes, now)
    return {"level": slots_held, "minutes": len(minutes), "wait_share": share, "full": full, "again": again}


def _verdict(minutes: list[tuple[int, float, float]], now: float) -> tuple[bool | None, bool, float]:
    """What a level's minutes of evidence, newest first, say of it: (full, on trial, wait share). Its wait
    share is over its newest EVIDENCE_MINUTES, and it is full over FULL_SHARE; under EVIDENCE_MINUTES there
    is no verdict. A full level is on trial once its newest evidence is over RETRY_HOURS old. It stays on
    trial, with the share it was full by, while a pause that long lies among its newest EVIDENCE_MINUTES:
    the minutes since the pause are too few to say what the level is like now, however clean they are."""
    newest, pause = minutes[:EVIDENCE_MINUTES], RETRY_HOURS * 60
    waited, connected = sum(minute[1] for minute in newest), sum(minute[2] for minute in newest)
    share = waited / (waited + connected)
    since = next((at for at in range(1, len(newest)) if newest[at - 1][0] - newest[at][0] > pause), None)
    if since is not None:
        was_full, _, was_share = _verdict(minutes[since:], now)  # the level before the pause, itself on trial or not
        if was_full:
            return True, True, was_share
    full = share > FULL_SHARE if len(minutes) >= EVIDENCE_MINUTES else None
    return full, bool(full) and now / 60 - newest[0][0] > pause, share


def learned(found: list[dict], start: int, most: int) -> tuple[int, str]:
    """The host's limit from its `levels`, and one sentence of why. One below its lowest full level that is not
    on trial; with none, one above its highest clean level and at least `start`. Whichever it is, no more than
    its lowest level on trial: levels are tried again one at a time, from the lowest. Never under 1 or over
    `most`."""
    counted = [at for at in found if at["full"] is not None]
    full = next((at for at in counted if at["full"] and not at["again"]), None)
    clean = max((at["level"] for at in counted if not at["full"]), default=0)
    if full is not None:
        limit = min(max(full["level"] - 1, 1), most)
        share = round(full["wait_share"] * 100)
        why = (
            f"at {full['level']} its jobs waited {share}% of their time, over its last {EVIDENCE_MINUTES} minutes there"
        )
    else:
        limit = min(max(start, clean + 1, 1), most)
        why = "no host gets more" if clean >= limit else f"not yet used at {limit} for {EVIDENCE_MINUTES} minutes"
    trial = next((at for at in counted if at["again"]), None)
    if trial is not None and trial["level"] <= limit:
        limit, share = trial["level"], round(trial["wait_share"] * 100)
        why = f"tried again, {RETRY_HOURS} hours after its jobs waited {share}% of their time at {limit}"
    return limit, f"{limit}: {why}"
