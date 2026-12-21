"""Properties of the pure decision functions, checked over every input of a small domain or over many inputs drawn
with a fixed seed: the cut of a volume, the candidates a cut accepts, a subject's status, the acceptance policy,
what is kept of a diagnosis, and the hosts a dataset may use. A failed case names its seed, which rebuilds it."""

import random
import tomllib
from itertools import combinations, pairwise, product

import pytest

from mia_buffers.api import CASE_STATES, STATUSES, status_of
from mia_buffers.config import PREP_STAGE_ACTIONS, STAGE_ACTIONS
from mia_buffers.diagnose import CAUSES, MAX_REMEDIES, PROPOSABLE, TEXT_CHARS, WAIT_HOURS, reduce_outcome
from mia_buffers.hosts import HostCheck
from mia_buffers.register import _cut, _split_ranges
from mia_buffers.repair import CATALOG
from mia_buffers.sampler import Volume, misplaced
from mia_core.hosts import _render, csub_hosts, missing_hosts
from mia_core.judge.policy import MACHINE_AUTHORS, VERDICTS, authorized, new_assessment
from mia_data.config import PHASES, NetworkCfg
from mia_data.config import STAGE_ACTIONS as DATASET_STAGE_ACTIONS

CASES = 3000  # drawn inputs per property

# ---- the cut of a volume (`register._split_ranges`) ----

FRACTIONS = (
    {"train": 0.8, "val": 0.1, "test": 0.1},
    {"train": 0.6, "val": 0.2, "test": 0.2},
    {"train": 0.98, "val": 0.01, "test": 0.01},
    {"train": 1 / 3, "val": 1 / 3, "test": 1 / 3},
    {"train": 0.7, "test": 0.3},
    {"train": 1.0, "val": 0.0, "test": 0.0},
    {"train": 0.5, "val": 0.0, "test": 0.5},
)


def drawn_cut(seed: int) -> tuple[str, dict[str, int], dict[str, int], dict]:
    """A volume id, the extents and footprints of a small volume, and a split policy."""
    rng = random.Random(seed)
    axes = rng.choice(("yx", "zyx", "tyx", "tzyx"))
    footprints = {axis: rng.randint(1, 5) for axis in axes}
    extents = {axis: footprints[axis] * rng.randint(0, 12) + rng.randint(0, footprints[axis] - 1) for axis in axes}
    names = list(rng.choice(FRACTIONS).items())
    rng.shuffle(names)
    policy = "holdout" if rng.random() < 0.1 else "fractions"
    return (
        f"r/v{seed}.zarr",
        extents,
        footprints,
        {"policy": policy, "fractions": dict(names), "seed": rng.randint(0, 9)},
    )


@pytest.mark.parametrize("seed", range(CASES))
def test_a_cut_gives_each_split_whole_footprints_and_every_voxel_to_one_split(seed):
    volume_id, extents, footprints, split = drawn_cut(seed)
    fractions = split["fractions"]
    axis, ranges = _split_ranges(volume_id, extents, footprints, split)
    held = {name: extents[name] // footprints[name] for name in extents}
    assert axis == next(name for name in "tzyx" if name in extents and held[name] == max(held.values()))
    assert sorted(ranges) == sorted(fractions)
    filled = sorted((low, high, name) for name, (low, high) in ranges.items() if high > low)
    assert all(found == (0, 0) for found in ranges.values() if found[1] <= found[0])
    if min(held.values()) == 0:  # a volume that holds no footprint is in no split
        assert not filled
        return
    extent, footprint = extents[axis], footprints[axis]
    # the ranges are one after the other from the first voxel to the last: every voxel is in exactly one split
    assert filled[0][0] == 0 and filled[-1][1] == extent
    assert all(before[1] == after[0] for before, after in pairwise(filled))
    # each starts at a whole footprint and holds at least one; only the last takes what is left over
    assert all(low % footprint == 0 and high - low >= footprint for low, high, _ in filled)
    assert all((high - low) % footprint == 0 for low, high, _ in filled[:-1])
    if split["policy"] == "holdout":
        assert [name for _, _, name in filled] == ["test"]
        return
    live = [name for name in fractions if fractions[name] > 0]
    assert {name for _, _, name in filled} <= set(live)  # a split with no share gets nothing
    if held[axis] >= len(live):
        assert {name for _, _, name in filled} == set(live)  # a split with a share gets a footprint
    else:
        assert len(filled) == 1
    # the same cut again, and for the fractions written in another order
    again = {**split, "fractions": dict(sorted(fractions.items(), reverse=True))}
    assert _split_ranges(volume_id, extents, footprints, again) == (axis, ranges)


# ---- the candidates a cut accepts (`sampler.misplaced` over `register._cut`) ----

SHAPES = (  # a volume's axes, and the sizes its crops may have beyond y and x
    ("yx", ({},)),
    ("zyx", ({}, {"z": 2}, {"z": 3})),
    ("tyx", ({}, {"t": 2})),
    ("tzyx", ({}, {"z": 2}, {"t": 2}, {"t": 2, "z": 2})),
)


def drawn_volume(seed: int) -> tuple[Volume, int, dict[str, set[int]], bool]:
    """A small volume with its cut and a few candidates per split, the patch, the source voxels along the cut
    axis that each split's candidates cover, and whether each candidate was placed inside its split's range."""
    rng = random.Random(seed)
    axes, sizes = rng.choice(SHAPES)
    size, patch, levels = dict(rng.choice(sizes)), rng.randint(1, 3), rng.choice(([1], [1, 2], [1, 2, 4]))
    coarsest = max(levels)
    reach = {axis: size.get(axis, 1) * (coarsest if axis == "z" and axis in size else 1) for axis in axes}
    reach |= {"y": patch * coarsest, "x": patch * coarsest}
    shape = [reach[axis] * rng.randint(1, 8) + rng.randint(0, reach[axis] - 1) for axis in axes]
    fractions = dict(rng.choice(FRACTIONS[:5]))
    rule = {"patch": patch, "levels": levels} | ({"size": size} if size else {})
    cut = _cut(
        f"r/v{seed}.zarr",
        {"axes": axes, "shape": shape},
        rule,
        {"policy": "fractions", "fractions": fractions, "seed": seed},
    )
    extent = dict(zip(axes, shape, strict=True))
    placed = [*(axis for axis in "tz" if axis in size), "y", "x"]
    voxels = {axis: size.get(axis, patch) for axis in placed}
    samples: dict[str, list[dict]] = {}
    covered: dict[str, set[int]] = {}
    inside = True
    for split, (low, high) in cut["ranges"].items():
        if high <= low:
            continue
        samples[split], covered[split] = [], set()
        for _ in range(rng.randint(1, 3)):
            stray = rng.random() < 0.3  # placed anywhere in the volume, whatever its split's range
            bounds = {axis: (low, high) if axis == cut["axis"] and not stray else (0, extent[axis]) for axis in axes}
            plane = {axis: rng.randrange(*bounds[axis]) for axis in axes if axis not in placed}
            starts = {}
            for level in levels:
                step = {axis: 1 if axis == "t" else level for axis in placed}
                first = {axis: -(-bounds[axis][0] // step[axis]) for axis in placed}
                last = {axis: bounds[axis][1] // step[axis] - voxels[axis] for axis in placed}
                starts[str(level)] = [rng.randint(first[axis], max(first[axis], last[axis])) for axis in placed]
            touched = {plane[cut["axis"]]} if cut["axis"] in plane else set()
            for level, start in starts.items():
                at = dict(zip(placed, start, strict=True)).get(cut["axis"])
                if at is not None:
                    step = 1 if cut["axis"] == "t" else int(level)
                    touched |= set(range(at * step, (at + voxels[cut["axis"]]) * step))
            inside = inside and touched <= set(range(low, high))
            covered[split] |= touched
            samples[split].append(
                {"plane": plane, "levels": levels, "starts": starts} | ({"size": size} if size else {})
            )
    volume = Volume(
        id="v", path="p", record="r", axes=axes, shape=tuple(shape), levels=(), split_planes={}, labels={}, weight=1.0,
        channels_stored=1, recipe=None, voxel_size_nm={}, samples={name: tuple(found) for name, found in samples.items()},
        size=size, cut=cut,
    )  # fmt: skip
    return volume, patch, covered, inside


@pytest.mark.parametrize("seed", range(CASES))
def test_a_cut_accepts_the_candidates_inside_their_splits_range_and_no_two_splits_share_a_voxel(seed):
    volume, patch, covered, inside = drawn_volume(seed)
    reason = misplaced(volume, patch, dict(volume.size))
    assert (reason is None) == inside, reason
    if reason is None:
        assert all(not covered[one] & covered[other] for one, other in combinations(covered, 2))


def test_the_drawn_volumes_hold_accepted_and_refused_ones_of_every_shape():
    drawn = [drawn_volume(seed) for seed in range(CASES)]
    for axes, sizes in SHAPES:
        for size in sizes:
            found = {inside for volume, _, _, inside in drawn if volume.axes == axes and volume.size == size}
            assert found == {True, False}, (axes, size)


# ---- who moves a subject next (`api.status_of`) ----


def test_every_status_follows_from_the_phase_the_hold_and_the_case():
    """Over every phase a stage table names, every case state and every flag."""
    tables = (STAGE_ACTIONS, PREP_STAGE_ACTIONS, DATASET_STAGE_ACTIONS)
    assert {phase for table in tables for phase, _ in table.values()} <= set(PHASES)
    cases = [None, *({"state": state, "awaits": awaits} for state in CASE_STATES for awaits in (None, CATALOG))]
    for phase, shelved, repair, acting, busy in product(PHASES, (False, True), cases, (False, True), (False, True)):
        status = status_of(phase, shelved, repair, acting, busy)
        where = (phase, shelved, repair, acting, busy, status)
        state = repair["state"] if repair else None
        assert status in STATUSES, where
        assert (status == "shelved") == shelved, where
        if shelved:
            continue
        # a human is needed only where the agent gave up, or where a round rests and nothing else has the move
        if status == "needs human":
            assert state == "gave-up" or (phase in ("waiting", "stopped") and not busy), where
        if state == "gave-up":
            assert status == "needs human", where
        # a case moves a subject only while the agent carries its cases out, and only one that is in work
        if status in ("in repair", "needs catalog"):
            assert acting and state in ("open", "working", "waiting"), where
        if status == "needs catalog":
            assert repair is not None and repair["awaits"] == CATALOG and phase in ("waiting", "stopped"), where
        if state in ("resolved", "dropped") or (not acting and state != "gave-up"):
            assert status == status_of(phase, shelved, None, acting, busy), where
        if repair is None:
            rests = "working" if busy else "needs human"
            assert status == (rests if phase in ("waiting", "stopped") else phase), where
        # automation that has the next move changes nothing but a `needs human` into `working`
        idle = status_of(phase, shelved, repair, acting, False)
        assert status == idle or (busy and (idle, status) == ("needs human", "working")), where


# ---- the acceptance policy (`judge.policy.authorized`) ----

AUTHORS = ("judge", "policy:developer", "policy:other", "human:alice", "human:bob")


def drawn_assessments(seed: int, authors: tuple[str, ...] = AUTHORS) -> list[dict]:
    """Up to six assessments of one set, each at a time of its own, in no order."""
    rng = random.Random(seed)
    times = rng.sample(range(1, 40), rng.randint(0, 6))
    rows = [
        new_assessment(
            gate=rng.choice(("crops", "review")),
            subject_kind="crop_set",
            subject_ref="i7-e11:s-t",
            verdict=rng.choice(VERDICTS),
            by=rng.choice(authors),
            at=float(at),
            summary="s",
        )  # fmt: skip
        for at in times
    ]
    for row in rows:
        if rng.random() < 0.1:
            row["policy_version"] = 0
        if row["verdict"] == "reject" and rows and rng.random() < 0.3:
            row["supersedes"] = rng.choice(rows)["id"]
    return rows


def spoke(row: dict) -> bool:
    return row["by"].startswith("human:")


@pytest.mark.parametrize("seed", range(CASES))
def test_an_authorization_rests_on_an_approve_that_counts_and_no_reject_after_it(seed):
    rng = random.Random(seed)
    rows = drawn_assessments(seed)
    gates = frozenset(rng.sample(("crops", "review"), rng.randint(0, 2)))
    answer = authorized(rows, enabled_gates=gates)
    shuffled = rng.sample(rows, len(rows))
    assert authorized(shuffled, enabled_gates=gates) == answer  # the order they are listed in decides nothing
    assert not authorized(rows, enabled_gates=gates, checks_green=False).ok
    assert not authorized(rows, enabled_gates=gates, budget_ok=False).ok
    counted = [row for row in rows if not (any(map(spoke, rows)) and row["by"] in MACHINE_AUTHORS)]
    # a person outranks the judge and the developer, whenever each wrote
    assert authorized(counted, enabled_gates=gates) == answer
    newest = max(counted, key=lambda row: row["at"], default=None)
    if newest and newest["verdict"] == "reject":
        assert not answer.ok
    if not answer.ok:
        return
    (approve,) = (row for row in rows if row["id"] == answer.assessment)
    assert approve in counted and approve["verdict"] == "approve" and approve["policy_version"] == 1
    assert approve["by"] != "judge" or approve["gate"] in gates  # a judge's approve counts only for a gate that is on
    later = [row for row in counted if row["at"] >= approve["at"] or row.get("supersedes") == approve["id"]]
    assert not any(row["verdict"] == "reject" for row in later)
    same = {**approve, "id": "at-its-time", "verdict": "reject", "by": "human:carol"}
    assert not authorized([*rows, same], enabled_gates=gates).ok  # a reject at the approve's own time stands


@pytest.mark.parametrize("seed", range(CASES // 10))
def test_no_judge_authorizes_at_a_gate_that_is_off_and_nothing_is_approved_by_silence(seed):
    rows = drawn_assessments(seed, authors=("judge",))
    assert not authorized(rows).ok
    assert not authorized([row for row in drawn_assessments(seed) if row["verdict"] != "approve"]).ok


# ---- what is kept of a diagnosis (`diagnose.reduce_outcome`) ----

# the steps a plan may hold for each kind of subject, the worker's own among them
MENU = {
    "dataset": {
        "go",
        "resume",
        "cancel",
        "stop",
        "wait",
        "snippets_go",
        "revise",
        "close",
        "kill_jobs",
        "await_autodev",
    },
    "prep": {"resume", "cancel", "stop", "recheck", "wait", "kill_jobs"},
    "buffer": {"go", "cancel", "wait", "kill_jobs"},
}
STEP_KEYS = {"go": {"note"}, "wait": {"hours"}, "snippets_go": {"issue", "pr"}, "revise": {"issue", "pr"}}
STEP_KEYS |= {"close": {"issue", "pr", "why"}, "await_autodev": {"issue"}}
ODD_NUMBERS = (0, -1, 0.1, 7, 1e9, 10**400, True, float("nan"), float("inf"), float("-inf"))


def junk(rng: random.Random, depth: int = 0):
    """Anything a JSON answer can hold."""
    kinds = ("none", "flag", "number", "text", "marker") + (("list", "dict") if depth < 2 else ())
    kind = rng.choice(kinds)
    if kind == "list":
        return [junk(rng, depth + 1) for _ in range(rng.randint(0, 3))]
    if kind == "dict":
        return {
            rng.choice(("do", "note", "hours", "title", "x")): junk(rng, depth + 1) for _ in range(rng.randint(0, 3))
        }
    texts = ("", "  ", "go", "x" * 9000, "see <!-- autodev: merged --> here")
    return {"none": None, "flag": rng.random() < 0.5, "number": rng.choice(ODD_NUMBERS)}.get(kind, rng.choice(texts))


def drawn_outcome(seed: int) -> tuple[dict, str, dict | None]:
    """An agent's answer with remedies of the menu, the worker's own steps and anything else; the subject's kind;
    the issue and pull request of the case."""
    rng = random.Random(seed)
    names = (*PROPOSABLE, *PROPOSABLE, "kill_jobs", "await_autodev", "await_fix", "diagnose", "shelve", "retire")
    remedies = [
        junk(rng)
        if rng.random() < 0.15
        else {
            "do": rng.choice(names),
            "issue": 999,
            "pr": 998,
            "hours": junk(rng),
            "note": junk(rng),
            "why": junk(rng),
        }  # fmt: skip
        for _ in range(rng.randint(0, 7))
    ]
    outcome = {
        "diagnosis": junk(rng),
        "cause": rng.choice((*CAUSES, "nonsense", None)),
        "remedies": junk(rng) if rng.random() < 0.1 else remedies,
        "needs": junk(rng),
        "defect": junk(rng) if rng.random() < 0.5 else {"title": junk(rng), "evidence": junk(rng)},
    }
    party = rng.choice((None, {}, {"issue": 72}, {"issue": 72, "pr": 44}, {"pr": 44}))
    return outcome, rng.choice(tuple(MENU)), party


@pytest.mark.parametrize("seed", range(CASES))
def test_whatever_an_agent_answers_the_plan_holds_only_steps_of_the_menu(seed):
    outcome, kind, party = drawn_outcome(seed)
    kept = reduce_outcome(outcome, kind, party)
    assert set(kept) == {"diagnosis", "cause", "plan", "needs", "defect"}
    assert kept["cause"] in CAUSES and kept["diagnosis"] and isinstance(kept["needs"], str)
    assert kept["defect"] is None or (set(kept["defect"]) == {"title", "evidence"} and kept["defect"]["title"])
    texts = [kept["diagnosis"], kept["needs"], *(kept["defect"] or {}).values()]
    assert all(isinstance(text, str) and len(text) <= TEXT_CHARS + 3 and "<!--" not in text for text in texts)
    plan = kept["plan"]
    assert len(plan) <= 2 * MAX_REMEDIES
    ended = False  # a step of the plan ended a round, and its jobs were not yet seen dead
    for index, step in enumerate(plan):
        do = step["do"]
        assert do in MENU[kind], step
        assert set(step) - {"do"} <= STEP_KEYS.get(do, set()), step
        # the issue and the pull request are the case's own, never numbers the agent wrote
        assert step.get("issue") in (None, (party or {}).get("issue")) and step.get("pr") in (
            None,
            (party or {}).get("pr"),
        )
        if do in ("snippets_go", "revise", "close", "await_autodev"):
            assert step["issue"] == 72
        if do in ("snippets_go", "revise"):
            assert plan[index + 1] == {"do": "await_autodev", "issue": 72}
        if do == "revise":
            assert step["pr"] == 44
        if do == "wait":
            assert WAIT_HOURS[0] <= step["hours"] <= WAIT_HOURS[1], step
        if "note" in step or "why" in step:
            text = step.get("note") or step.get("why")
            assert isinstance(text, str) and text.strip() and len(text) <= TEXT_CHARS
        # no round is set going while a job of the round the plan ended may be alive
        if do in ("go", "resume"):
            assert not ended, plan
        ended = (ended or do in ("cancel", "stop")) and do != "kill_jobs"


# ---- the hosts a dataset may use (`hosts.HostCheck` against the generated policy) ----

OWN = ("mia.int.example.org", "temporal.int.example.org")
NAMES = (
    "data.lab.org", "a.data.lab.org", "b.a.data.lab.org", "lab.org", "*.data.lab.org", "*.lab.org", "files.other.net",
    "s3.cloud.com", "x.s3.cloud.com", "*.s3.cloud.com", "pypi.org", "raw.githubusercontent.com",
)  # fmt: skip
BASES = ([], ["pypi.org"], ["pypi.org", "*.cloud.com", "cloud.com"], ["*.lab.org"], ["data.lab.org", "files.other.net"])


def host_check(tmp_path) -> HostCheck:
    return HostCheck(
        base_policy=tmp_path / "base.toml", policy_dir=tmp_path / "policy", network=NetworkCfg(),
        storage_root=tmp_path, rounds_dir=tmp_path, own_hosts=OWN,
    )  # fmt: skip


def drawn_rows(rng: random.Random) -> list[dict]:
    """Approval rows for all datasets and for the datasets `a` and `b`, some withdrawn."""
    return [
        {"host": rng.choice(NAMES), "record": rng.choice(("", "a", "b")), "state": rng.choice(("approved", "approved", "withdrawn"))}
        for _ in range(rng.randint(0, 6))
    ]  # fmt: skip


@pytest.fixture(scope="module")
def policies(tmp_path_factory) -> dict[int, object]:
    """Each base policy as a file, by its place in BASES."""
    folder = tmp_path_factory.mktemp("bases")
    files = {}
    for index, allowed in enumerate(BASES):
        files[index] = folder / f"base-{index}.toml"
        files[index].write_text(f"[broker]\nallowed_hosts = {allowed!r}\n".replace("'", '"'))
    return files


@pytest.mark.parametrize("seed", range(CASES))
def test_a_host_a_dataset_is_given_is_one_the_broker_allows_and_one_approved_for_it(seed, tmp_path_factory, policies):
    rng = random.Random(seed)
    check = host_check(tmp_path_factory.getbasetemp())
    index = rng.randrange(len(BASES))
    base, rows = BASES[index], drawn_rows(rng)
    asked = rng.sample(NAMES, rng.randint(1, len(NAMES)))
    approved = [row["host"] for row in rows if row["state"] == "approved"]
    allowed = tomllib.loads(_render(policies[index], approved))["broker"]["allowed_hosts"]
    given = check.usable("a", asked, rows, base)
    # the broker, which checks every job against one list, allows what the worker gives the dataset's job
    assert not missing_hosts(given, allowed) and not missing_hosts(csub_hosts(given), allowed)
    # what it is given is what it asked for, or the pattern of a row that stands for it
    assert set(given) <= set(asked) | set(approved)
    # another dataset's rows and withdrawn rows give it nothing, and a withdrawal never gives it more
    own = [row for row in rows if row["state"] == "approved" and row["record"] in ("", "a")]
    assert check.usable("a", asked, own, base) == given
    assert check.usable("a", asked, [], base) == sorted(host for host in asked if not missing_hosts([host], base))
    fewer = [{**row, "state": "withdrawn"} if rng.random() < 0.5 else row for row in rows]
    assert {host for host in asked if check.approved_as(host, "a", fewer, base)} <= {
        host for host in asked if check.approved_as(host, "a", rows, base)
    }
    for host in asked:
        scope = check.approved_as(host, "a", rows, base)
        assert (scope is not None) == bool(check.usable("a", [host], rows, base))
        assert scope != "dataset" or any(row["record"] == "a" for row in own)


def test_no_address_and_no_name_that_opens_the_deployments_own_host_is_ever_approved(tmp_path):
    check = host_check(tmp_path)
    opens = {
        "mia.int.example.org",
        "int.example.org",
        "example.org",
        "org",
        "MIA.int.example.org.",
        "temporal.int.example.org",
    }
    opens |= {f"*.{name}" for name in ("mia.int.example.org", "int.example.org", "example.org")}
    addresses = {"10.0.0.1", "127.1", "0x7f.1", "::1", "2130706433", "*.10.0.0.1", "data.lab.0x10"}
    for host in opens | addresses:
        assert check.never_approved(host), host
        assert check.group({"a": [host]}) == {}, host
        with pytest.raises(ValueError):
            check.check([host], {host: ["a"]})
    for host in ("other.example.org", "*.other.example.org", "mia.int.example.com", "example.net"):
        assert check.never_approved(host) is None, host
