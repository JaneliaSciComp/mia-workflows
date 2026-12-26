"""The rule that rests a host whose jobs keep giving up on it (spec stage-retries §5.3)."""

import random

from mia_buffers.hostrest import LONGEST_S, SERVED_S, SHORTEST_S, rest

HOUR = 3600.0


def job(name, taken, freed, final=None, asked=True):
    """One job's slot row on the host and, when it asked the host, its transfer row: (slot, rows)."""
    slot = {"record": name, "taken": taken, "freed": freed, "transfers": 1}
    rows = [{"job": name, "minute": int(taken // 60), "final": final or {}}] if asked else []
    return slot, rows


def resting(jobs, now):
    return rest([slot for slot, _ in jobs], [row for _, rows in jobs for row in rows], now)


def test_a_host_that_answers_503_to_everything_gets_one_job_at_a_time():
    """Incident 2026-12-23: six jobs were started on a host that answered nothing but 503. After three gave up
    the fourth waits 15 minutes, and each job that gives up after a wait makes the next wait longer, to a day."""
    jobs = [job(f"j{n}", n * 60.0, 1800.0 + n * 10, {"503": 1}) for n in range(3)]
    found = resting(jobs, 2000.0)
    assert found == {"since": 1800.0, "until": 1820.0 + SHORTEST_S, "jobs": 3}
    at, waits = found["until"], []
    for n in range(3, 12):  # each next job starts when the wait is over and gives up half an hour later
        jobs.append(job(f"j{n}", at, at + 1800.0, {"503": 6}))
        found = resting(jobs, at + 1800.0)
        waits.append(found["until"] - (at + 1800.0))
        at = found["until"]
    assert waits[:3] == [2720.0, 7240.0, 16280.0]  # 45 minutes, two hours, four and a half
    assert waits == sorted(waits) and waits[-1] == LONGEST_S


def test_ten_jobs_that_give_up_in_one_outage_rest_their_host_for_15_minutes_not_a_day():
    jobs = [job(f"j{n}", 0.0, 1700.0 + n, {"connect": 1}) for n in range(10)]
    found = resting(jobs, 1800.0)
    assert (found["jobs"], found["until"] - 1709.0) == (10, SHORTEST_S)


def test_a_job_that_ends_without_giving_up_ends_the_rest():
    failing = [job(f"j{n}", 0.0, 100.0 + n, {"timeout": 2}) for n in range(3)]
    assert resting(failing, 200.0) is not None
    assert resting([*failing, job("served", 150.0, 300.0)], 400.0) is None
    # a request that ended on a 404 after it was dropped once is given up, but not on the host: `final` says 404
    assert resting([*failing, job("missing", 150.0, 300.0, {"404": 1})], 400.0) is None


def test_a_job_that_holds_its_slot_for_an_hour_was_served():
    failing = [job(f"j{n}", 0.0, 100.0 + n, {"dropped": 1}) for n in range(3)]
    held = job("long", 1100.0, None, asked=False)  # its transfers arrive when it ends
    assert resting([*failing, held], 1100.0 + SERVED_S - 1) is not None
    assert resting([*failing, held], 1100.0 + SERVED_S) is None


def test_a_job_that_ended_and_never_asked_the_host_says_nothing_of_it():
    """One that failed first on another host, read from the raw cache, or is an agent that never fetched."""
    failing = [job(f"j{n}", 0.0, 100.0 + n, {"dropped": 1}) for n in range(3)]
    assert resting([*failing, job("elsewhere", 150.0, 300.0, asked=False)], 400.0) is not None
    assert resting([*failing[:2], job("elsewhere", 0.0, 50.0, asked=False)], 400.0) is None  # two are not three


def test_a_429_given_up_counts_and_a_404_does_not():
    assert resting([job(f"j{n}", 0.0, 100.0 + n, {"429": 1}) for n in range(3)], 200.0) is not None
    assert resting([job(f"j{n}", 0.0, 100.0 + n, {"404": 1}) for n in range(3)], 200.0) is None


def test_no_wait_is_shorter_than_15_minutes_or_longer_than_a_day():
    """Over any sequence of job endings: a rest's next job is never before 15 minutes after the newest job that
    gave up and never later than 24 hours after it, and a host whose newest job did not give up does not rest."""
    for seed in range(2000):
        draw = random.Random(seed)
        endings = [(draw.uniform(1, 5 * 86400), draw.random() < 0.7) for _ in range(draw.randint(1, 40))]
        jobs = [job(f"j{n}", 0.0, freed, {"503": 1} if failed else {}) for n, (freed, failed) in enumerate(endings)]
        newest = max(endings)
        found = resting(jobs, newest[0] + 1)
        if found is None:
            continue
        assert newest[1] and found["since"] <= newest[0], seed
        assert SHORTEST_S - 1e-6 <= found["until"] - newest[0] <= LONGEST_S + 1e-6, seed  # sums of floats
