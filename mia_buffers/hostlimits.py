"""How many jobs a host takes at once, read from what its jobs did: the slots they held and their transfers.

Pure arithmetic over the ledger's slot rows and transfer rows of one host: no ledger, no clock. It labels no
answer of a host: a level is full by the share of their time its jobs spent waiting, as the harness measured it.
"""

from __future__ import annotations

from collections import defaultdict

from .throughput import level

EVIDENCE_MINUTES = 30  # a level counts once the host has this many minutes of evidence at it
FULL_SHARE = 0.4  # a level is full when its jobs waited more than this share of their time
WINDOW_DAYS = 7  # evidence is this old at most


def levels(slots: list[dict], transfers: list[dict], now: float) -> list[dict]:
    """What the host's jobs did at each number of slots held, lowest first: {level, minutes, wait_share, full}.
    `slots` are its slot rows (`Ledger.host_slots`), `transfers` its transfer rows of the same days. A minute's
    level is the mean number of slots held over it, rounded. A minute is evidence when every slot held in it is
    freed and its job's transfers have arrived, and the host's rows of the minute hold connection time or
    waiting; any other minute counts for no level. `full` is None under EVIDENCE_MINUTES."""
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
    found: dict[int, list[float]] = defaultdict(lambda: [0, 0.0, 0.0])  # level -> [minutes, waited, connected]
    for minute, seconds in held.items():
        waited, connected = read.get(minute, (0.0, 0.0))
        if minute in open_minutes or waited + connected <= 0 or level(seconds) < 1:
            continue
        at = found[level(seconds)]
        at[0], at[1], at[2] = at[0] + 1, at[1] + waited, at[2] + connected
    return [
        {
            "level": slots_held,
            "minutes": int(minutes),
            "wait_share": waited / (waited + connected),
            "full": waited / (waited + connected) > FULL_SHARE if minutes >= EVIDENCE_MINUTES else None,
        }
        for slots_held, (minutes, waited, connected) in sorted(found.items())
    ]


def learned(found: list[dict], start: int, most: int) -> tuple[int, str]:
    """The host's limit from its `levels`, and one sentence of why: one below its lowest full level, else one
    above its highest clean level and at least `start`; never under 1 or over `most`."""
    counted = [at for at in found if at["full"] is not None]
    full = next((at for at in counted if at["full"]), None)
    if full is not None:
        limit = min(max(full["level"] - 1, 1), most)
        share, minutes = round(full["wait_share"] * 100), full["minutes"]
        return limit, f"{limit}: at {full['level']} its jobs waited {share}% of their time, over {minutes} minutes"
    clean = max((at["level"] for at in counted), default=0)
    limit = min(max(start, clean + 1, 1), most)
    if clean >= limit:
        return limit, f"{limit}: no host gets more"
    return limit, f"{limit}: not yet used at {limit} for {EVIDENCE_MINUTES} minutes"
