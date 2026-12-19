"""A host's limit, read from the slots its jobs held and their transfers (spec host-slots §5.5)."""

from __future__ import annotations

from mia_buffers.hostlimits import learned, levels

NOW = 1_800_000_000.0 - 1_800_000_000.0 % 60  # on a minute
DAY = 86400


def used(count, minutes, share, hours_ago=1.0, transfers=1):
    """`count` slots held for `minutes` minutes that began `hours_ago`, their jobs waiting `share` of their time:
    (slot rows, transfer rows)."""
    start = NOW - hours_ago * 3600
    slots = [{"taken": start, "freed": start + minutes * 60, "transfers": transfers} for _ in range(count)]
    rows = [
        {
            "minute": int(start // 60) + minute,
            "connection_seconds": 60 * (1 - share),
            "asked_wait_seconds": 20 * share,
            "backoff_seconds": 40 * share,
        }
        for minute in range(minutes)
    ]
    return slots, rows


def limit(*uses, start=3, most=12):
    """The limit learned from uses two hours apart (`used` arguments without `hours_ago`)."""
    slots, rows = [], []
    for turn, use in enumerate(uses, 1):
        more_slots, more_rows = used(*use, hours_ago=2 * turn)
        slots, rows = slots + more_slots, rows + more_rows
    return learned(levels(slots, rows, NOW), start, most)


def test_a_host_with_no_rows_starts_at_start():
    assert learned([], 3, 12) == (3, "3: not yet used at 3 for 30 minutes")


def test_thirty_clean_minutes_at_the_limit_give_one_more_and_twenty_nine_do_not():
    assert limit((3, 30, 0.1)) == (4, "4: not yet used at 4 for 30 minutes")
    assert limit((3, 29, 0.1))[0] == 3
    assert levels(*used(3, 29, 0.1), NOW)[0] | {"wait_share": 0} == {
        "level": 3,
        "minutes": 29,
        "wait_share": 0,
        "full": None,
    }


def test_a_full_level_holds_the_limit_one_below_it():
    clean = [(held, 30, 0.1) for held in range(3, 8)]
    assert limit(*clean, (8, 62, 0.44)) == (7, "7: at 8 its jobs waited 44% of their time, over 62 minutes")
    assert limit(*clean, (8, 62, 0.39))[0] == 9


def test_the_lowest_full_level_decides():
    assert limit((4, 30, 0.5), (5, 30, 0.1), (6, 30, 0.1))[0] == 3


def test_the_limit_stays_within_one_and_most():
    assert limit((1, 30, 0.9))[0] == 1
    assert limit((12, 30, 0.1)) == (12, "12: no host gets more")
    assert limit((14, 30, 0.9), most=12)[0] == 12  # a limit that fell left more held than any host gets


def test_a_minute_is_no_evidence_while_a_job_runs_or_its_transfers_are_missing():
    slots, rows = used(3, 40, 0.1)
    running = [*slots[:2], {**slots[2], "freed": None}]
    assert levels(running, rows, NOW) == []
    assert levels(*used(3, 40, 0.1, transfers=0), NOW) == []  # a job that was killed delivers none


def test_a_minute_nobody_read_in_is_no_evidence():
    slots, rows = used(3, 40, 0.1)
    assert [at["minutes"] for at in levels(slots, rows[:10], NOW)] == [10]
    idle = [{**row, "connection_seconds": 0, "asked_wait_seconds": 0, "backoff_seconds": 0} for row in rows]
    assert levels(slots, idle, NOW) == []


def test_a_handover_within_a_minute_makes_no_level_above_the_limit():
    slots, rows = used(3, 40, 0.1)
    slots[2]["freed"] = slots[2]["taken"] + 20 * 60 + 30  # one job ends half way through a minute
    slots.append({**slots[2], "taken": slots[2]["freed"], "freed": slots[0]["freed"]})  # as the next begins
    assert [(at["level"], at["minutes"]) for at in levels(slots, rows, NOW)] == [(3, 40)]


def test_rows_that_make_no_sense_raise_nothing():
    slots = [
        {"taken": NOW - 100, "freed": NOW - 500, "transfers": 1},  # freed before it was taken
        {"taken": NOW - 30 * DAY, "freed": None, "transfers": 0},  # a month old, never freed
        {"taken": NOW + 600, "freed": NOW + 900, "transfers": 1},  # a clock that ran ahead
    ]
    rows = [{"minute": int(NOW // 60) - 5000, "connection_seconds": 30}, {"minute": 7}]  # minutes with no slot
    assert learned(levels(slots, rows, NOW), 3, 12)[0] == 3
    assert levels([], rows, NOW) == []


def test_evidence_is_seven_days_old_at_most():
    slots, rows = used(4, 60, 0.9, hours_ago=7 * 24 + 0.5)  # its last half hour is within the week
    assert [(at["level"], at["minutes"], at["full"]) for at in levels(slots, rows, NOW)] == [(4, 30, True)]
    assert levels(*used(4, 60, 0.9, hours_ago=8 * 24), NOW) == []


def test_the_figures_of_the_spec():
    """§2: the wait shares measured against Zenodo at one to ten jobs. It is full at eight."""
    shares = (0.05, 0.15, 0.20, 0.17, 0.18, 0.34, 0.38, 0.44, 0.44, 0.60)
    assert limit(*((held, 30, share) for held, share in enumerate(shares, 1)))[0] == 7
