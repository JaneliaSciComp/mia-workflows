"""What a buffer round's state is where it leaves the workflow: rows as numbers by position (spec
round-state-from-the-plan §4.3)."""

import json
import random

from mia_buffers import workflows
from mia_buffers.models import ROW_STATUSES, ROW_STEPS, ROW_WHYS, DatasetStatus, pack, unpack


def pool(count: int) -> list[DatasetStatus]:
    """The rows of a pool as a plan leaves them."""
    return [DatasetStatus(f"r{at}", f"g{at % 7}", False, weight=1 / count, position=at) for at in range(count)]


def test_rows_come_back_from_their_numbers_whatever_they_hold():
    """`unpack(pack(rows))` is the rows, for rows in every status, step and `why`; a row is at most 25 bytes of
    the state whatever it holds, and a dataset as the plan left it is an empty list."""
    rng = random.Random(7)
    rows = pool(2000)
    for row in rows[:1900]:
        row.status, row.step, row.why = rng.choice(ROW_STATUSES), rng.choice(ROW_STEPS), rng.choice(ROW_WHYS)
        row.volumes, row.rebuilds, row.tries = rng.randrange(100_000), rng.randrange(100), rng.randrange(1000)
        row.in_pass = rng.random() < 0.5
    packed = pack(rows)
    assert unpack(packed, pool(2000)) == rows
    assert packed[1900:] == [[]] * 100
    assert max(len(json.dumps(numbers, separators=(",", ":"))) + 1 for numbers in packed) <= 25


def test_a_row_that_lacks_its_last_numbers_has_their_defaults():
    """A number added at the end of a row later reads as its default in a state from before."""
    (row,) = unpack([[7, 0, 3]], pool(1))
    assert row == DatasetStatus("r0", "g0", False, status="servable", volumes=3, weight=1.0, position=0)
    assert pack([row]) == [[7, 0, 3]]


def test_every_word_a_round_puts_on_a_row_has_a_number_that_stays():
    """A number keeps its meaning: the tables begin as they were first written, and hold every status a row
    can have and every `why` the round writes."""
    statuses = ("pending", "waiting-dataset", "waiting-drop", "waiting-lock", "waiting-slot", "blocked")
    assert ROW_STATUSES[:10] == (*statuses, "staging", "servable", "failed", "dropped")
    assert ROW_STEPS[:6] == ("", "drop", "reuse", "wait", "start", "job")
    assert ROW_WHYS[:12] == ("", "go", "cancelled", "retired", "raw-gone", *statuses, "staging")
    assert {*workflows.SETTLED, *workflows.GATE_WAITING} <= set(ROW_STATUSES)
    assert {*workflows.WHYS.values(), *workflows.GATE_WAITING} <= set(ROW_WHYS)
