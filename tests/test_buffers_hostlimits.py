"""A host's limit, read from the slots its jobs held and their transfers (spec host-slots §5.5)."""

from __future__ import annotations

import pytest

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


def limit(*uses, start=3, most=12, apart=0.55):
    """The limit learned from uses that began `apart` hours after each other, the first one last (`used`
    arguments without `hours_ago`; a use is half an hour long at most)."""
    slots, rows = [], []
    for turn, use in enumerate(uses, 1):
        more_slots, more_rows = used(*use, hours_ago=apart * turn)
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
        "again": False,
    }


def test_a_full_level_holds_the_limit_one_below_it():
    clean = [(held, 30, 0.1) for held in range(3, 8)]
    why = "7: at 8 its jobs waited 44% of their time, over its last 30 minutes there"
    assert limit(*clean, (8, 30, 0.44)) == (7, why)
    assert limit(*clean, (8, 30, 0.39))[0] == 9


def test_a_level_is_judged_by_its_newest_thirty_minutes():
    assert limit((2, 30, 0.1), (2, 30, 0.9), (2, 30, 0.9))[0] == 3  # the host has stopped refusing
    assert limit((2, 30, 0.9), *[(2, 30, 0.1)] * 9)[0] == 1  # and here it has begun to, after five clean hours
    mixed = levels(*(sum(parts, []) for parts in zip(used(2, 10, 0.1, 1), used(2, 30, 0.9, 2), strict=True)), NOW)
    assert (mixed[0]["minutes"], mixed[0]["full"]) == (40, True)  # ten clean minutes and the twenty before them


def test_a_full_level_is_tried_again_six_hours_after_its_last_job():
    clean = used(3, 30, 0.1, 1)

    def after(*uses):
        slots, rows = (sum(parts, []) for parts in zip(clean, *uses, strict=True))
        return learned(levels(slots, rows, NOW), 3, 12)

    assert after(used(4, 30, 0.9, 5.5))[0] == 3  # its last job at four ended five hours ago
    tried = (4, "4: tried again, 6 hours after its jobs waited 90% of their time at 4")
    assert after(used(4, 30, 0.9, 7)) == tried
    assert after(used(4, 30, 0.9, 7), used(4, 10, 0.1, 0.5)) == tried  # still on trial
    assert after(used(4, 30, 0.9, 7), used(4, 30, 0.1, 0.5))[0] == 5  # thirty clean minutes: it goes on up
    assert after(used(4, 30, 0.9, 7), used(4, 30, 0.8, 0.5))[0] == 3  # thirty full ones: down for six hours more
    assert after(used(5, 30, 0.9, 7))[0] == 4  # a level on trial above the next one changes nothing


@pytest.mark.parametrize(("new_minutes", "expected"), [(0, 4), (1, 4), (10, 4), (29, 4), (30, 5)])
def test_a_trial_ends_with_thirty_new_minutes_however_clean_the_first_ones_are(new_minutes, expected):
    """A level that was just full, at 41%: one clean minute brings its newest thirty under 40%."""
    parts = [used(3, 30, 0.1, 1), used(4, 30, 0.41, 7)]
    parts += [used(4, new_minutes, 0.0, 0.5)] if new_minutes else []
    slots, rows = (sum(part, []) for part in zip(*parts, strict=True))
    found = levels(slots, rows, NOW)
    assert learned(found, 3, 12)[0] == expected
    assert found[-1]["again"] is (new_minutes < 30) and found[-1]["full"] is (new_minutes < 30)


def test_a_level_on_trial_caps_the_limit_below_a_full_level_above_it():
    slots, rows = (sum(part, []) for part in zip(used(2, 30, 0.9, 7), used(5, 30, 0.9, 1), strict=True))
    assert learned(levels(slots, rows, NOW), 3, 12) == (
        2,
        "2: tried again, 6 hours after its jobs waited 90% of their time at 2",
    )


def _limit_of(*uses):
    """The limit learned from `used` results, with start 3 and at most 12."""
    slots, rows = (sum(part, []) for part in zip(*uses, strict=True))
    return learned(levels(slots, rows, NOW), 3, 12)[0]


def test_levels_on_trial_are_tried_one_at_a_time_from_the_lowest():
    both = [used(2, 30, 0.9, 9), used(3, 30, 0.9, 8)]
    assert _limit_of(*both) == 2  # two and three were full, and both are on trial
    assert _limit_of(*both, used(2, 30, 0.1, 1)) == 3  # two is clean now: three is tried
    assert _limit_of(*both, used(2, 30, 0.8, 1)) == 1  # two is full again: three is not tried
    assert _limit_of(*both, used(2, 30, 0.1, 2), used(3, 30, 0.1, 1)) == 4


def test_a_clean_level_above_one_on_trial_does_not_pass_it():
    assert _limit_of(used(2, 30, 0.9, 7), used(3, 30, 0.1, 1), used(4, 30, 0.1, 2)) == 2


def test_a_trial_goes_on_over_a_second_pause():
    twice = [used(4, 30, 0.9, 20), used(4, 10, 0.0, 13), used(4, 10, 0.0, 0.5)]  # ten minutes, twice, hours apart
    assert _limit_of(used(3, 30, 0.1, 1), *twice) == 4
    assert levels(*(sum(part, []) for part in zip(*twice, strict=True)), NOW)[0]["again"] is True


def test_a_level_on_trial_is_listed_as_such():
    assert [at["again"] for at in levels(*used(4, 30, 0.9, 7), NOW)] == [True]
    assert [at["again"] for at in levels(*used(4, 30, 0.9, 5), NOW)] == [False]
    assert [at["again"] for at in levels(*used(4, 30, 0.1, 7), NOW)] == [False]  # a clean level stays clean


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
