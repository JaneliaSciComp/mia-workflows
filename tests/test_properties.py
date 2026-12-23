"""Properties of the pure decision functions, checked over every input of a small domain or over many inputs drawn
with a fixed seed: the cut of a volume, the candidates a cut accepts, a subject's status, the acceptance policy,
what is kept of a diagnosis, and the hosts a dataset may use. Each says what the function must answer, worked out
here another way, and not only what it must never answer."""

import random
import tomllib
from collections.abc import Callable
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


def every_seed(check: Callable, *given: object, cases: int = CASES) -> None:
    """Run `check(seed, *given)` for each seed. A failure carries the seed, and `check(<seed>)` is that case alone."""
    for seed in range(cases):
        try:
            check(seed, *given)
        except Exception as error:
            error.add_note(f"seed {seed} of {check.__name__}")
            raise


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
    split = {"policy": policy, "fractions": dict(names), "seed": rng.randint(0, 9)}
    return f"r/v{seed}.zarr", extents, footprints, split


def a_cut(seed: int) -> None:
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


def test_a_cut_gives_each_split_whole_footprints_and_every_voxel_to_one_split():
    every_seed(a_cut)


# ---- the candidates a cut accepts (`sampler.misplaced` over `register._cut`) ----

SHAPES = (  # a volume's axes, and the sizes its crops may have beyond y and x
    ("yx", ({},)),
    ("zyx", ({}, {"z": 2}, {"z": 3})),
    ("tyx", ({}, {"t": 2})),
    ("tzyx", ({}, {"z": 2}, {"t": 2}, {"t": 2, "z": 2})),
)


def read_along(descriptor: dict, axes: str, axis: str) -> set[int]:
    """The source voxels along `axis` that a reader of the descriptor takes, as the harness places a crop
    (`Pyramid.locate`): the index its `plane` names, or at each of its levels the voxels from the start its
    `starts` name, over its own `patch` along y and x and its own `size` along t and z. A level never scales time."""
    deep = descriptor.get("size") or {}
    if axis in descriptor["plane"]:
        return {descriptor["plane"][axis]}
    placed = [name for name in axes if name in "yx" or name in deep]
    voxels = descriptor["patch"] if axis in "yx" else deep[axis]
    found: set[int] = set()
    for level in descriptor["levels"]:
        step = 1 if axis == "t" else level
        start = descriptor["starts"][str(level)][placed.index(axis)]
        found |= set(range(start * step, (start + voxels) * step))
    return found


def drawn_volume(seed: int) -> tuple[Volume, int]:
    """A small volume with its cut and a few whole descriptors per split, and the buffer's patch. Most descriptors
    lie inside their split's range; some are placed anywhere in the volume, and some have a patch of their own."""
    rng = random.Random(seed)
    axes, sizes = rng.choice(SHAPES)
    size, patch, levels = dict(rng.choice(sizes)), rng.randint(1, 3), rng.choice(([1], [1, 2], [1, 2, 4]))
    coarsest = max(levels)
    reach = {axis: size.get(axis, 1) * (coarsest if axis == "z" and axis in size else 1) for axis in axes}
    reach |= {"y": patch * coarsest, "x": patch * coarsest}
    shape = [reach[axis] * rng.randint(1, 8) + rng.randint(0, reach[axis] - 1) for axis in axes]
    rule = {"patch": patch, "levels": levels} | ({"size": size} if size else {})
    split = {"policy": "fractions", "fractions": dict(rng.choice(FRACTIONS[:5])), "seed": seed}
    cut = _cut(f"r/v{seed}.zarr", {"axes": axes, "shape": shape}, rule, split)
    extent = dict(zip(axes, shape, strict=True))
    placed = [*(axis for axis in "tz" if axis in size), "y", "x"]
    samples: dict[str, tuple[dict, ...]] = {}
    for name, (low, high) in cut["ranges"].items():
        found = []
        for _ in range(rng.randint(1, 3) if high > low else 0):
            stray = rng.random() < 0.2  # placed anywhere in the volume, whatever its split's range
            own = patch if rng.random() < 0.85 else max(1, patch + rng.choice((-1, 1, 2)))
            voxels = {axis: size.get(axis, own) for axis in placed}
            bounds = {axis: (low, high) if axis == cut["axis"] and not stray else (0, extent[axis]) for axis in axes}
            starts = {}
            for level in levels:
                step = {axis: 1 if axis == "t" else level for axis in placed}
                first = {axis: -(-bounds[axis][0] // step[axis]) for axis in placed}
                last = {axis: bounds[axis][1] // step[axis] - voxels[axis] for axis in placed}
                starts[str(level)] = [rng.randint(first[axis], max(first[axis], last[axis])) for axis in placed]
            found.append(
                {
                    "plane": {axis: rng.randrange(*bounds[axis]) for axis in axes if axis not in placed},
                    "centre_nm": [0.0] * (2 + ("z" in size)),
                    "levels": levels,
                    "patch": own,
                    "starts": starts,
                }
                | ({"size": size} if size else {})
            )
        if found:
            samples[name] = tuple(found)
    volume = Volume(
        id="v", path="p", record="r", axes=axes, shape=tuple(shape), levels=(), split_planes={}, labels={}, weight=1.0,
        channels_stored=1, recipe=None, voxel_size_nm={}, samples=samples, size=size, cut=cut,
    )  # fmt: skip
    return volume, patch


def reads_its_split(volume: Volume, patch: int) -> tuple[bool, bool]:
    """Whether a reader of the volume's descriptors stays inside the volume and each split's range, and whether
    every descriptor has the buffer's patch: what `misplaced` has to find out."""
    assert volume.cut is not None
    stays = True
    for split, candidates in volume.samples.items():
        low, high = volume.cut["ranges"][split]
        for candidate in candidates:
            for axis in volume.axes:
                read = read_along(candidate, volume.axes, axis)
                within = (low, high) if axis == volume.cut["axis"] else (0, volume.extent(axis))
                stays = stays and min(read) >= max(0, within[0]) and max(read) < min(within[1], volume.extent(axis))
    return stays, all(candidate["patch"] == patch for found in volume.samples.values() for candidate in found)


def a_volume(seed: int) -> None:
    volume, patch = drawn_volume(seed)
    assert volume.cut is not None
    stays, alike = reads_its_split(volume, patch)
    reason = misplaced(volume, patch, dict(volume.size))
    assert (reason is None) == (stays and alike), reason
    if reason is not None:
        return
    # what the readers of two splits take never meets
    read = {
        split: set().union(*(read_along(candidate, volume.axes, volume.cut["axis"]) for candidate in candidates))
        for split, candidates in volume.samples.items()
    }
    assert all(not read[one] & read[other] for one, other in combinations(read, 2))


def test_a_cut_accepts_the_volumes_whose_readers_stay_in_their_split_and_no_two_splits_share_a_voxel():
    every_seed(a_volume)


def test_the_drawn_volumes_hold_accepted_and_refused_ones_of_every_shape():
    drawn = [drawn_volume(seed) for seed in range(CASES)]
    found = {(volume.axes, str(volume.size), *reads_its_split(volume, patch)) for volume, patch in drawn}
    for axes, sizes in SHAPES:
        for size in sizes:  # accepted, refused for its range, and refused for its patch alone
            assert {(axes, str(size), *kind) for kind in ((True, True), (False, True), (True, False))} <= found


# ---- who moves a subject next (`api.status_of`) ----


def test_every_status_follows_from_the_phase_the_hold_and_the_case():
    """Over every phase a stage table names, every case state and every flag."""
    tables = (STAGE_ACTIONS, PREP_STAGE_ACTIONS, DATASET_STAGE_ACTIONS)
    assert {phase for table in tables for phase, _ in table.values()} <= set(PHASES)
    cases = [None, *({"state": state, "awaits": awaits} for state in CASE_STATES for awaits in (None, CATALOG))]
    seen = set()
    for phase, shelved, repair, acting, busy in product(PHASES, (False, True), cases, (False, True), (False, True)):
        status = status_of(phase, shelved, repair, acting, busy)
        where = (phase, shelved, repair, acting, busy, status)
        state = repair["state"] if repair else None
        rests = phase in ("waiting", "stopped")
        seen.add(status)
        assert status in STATUSES, where
        assert (status == "shelved") == shelved, where
        if shelved:
            continue
        # a case in work moves the subject while the agent carries its cases out: one with a step running at any
        # phase, an open one until the subject is done, one that waits where the subject rests
        works = acting and (
            state == "working" or (state == "open" and phase not in ("done", "not started")) or (state == "waiting" and rests)
        )  # fmt: skip
        # the catalog has the move where the case's next step waits for it and the subject rests
        catalog = works and state != "waiting" and repair is not None and repair["awaits"] == CATALOG and rests
        assert (status == "needs catalog") == catalog, where
        assert (status == "in repair") == (works and not catalog), where
        if works:
            continue
        # a human is needed where the agent gave up, and where a round rests and nothing else has the move
        assert (status == "needs human") == (state == "gave-up" or (rests and not busy)), where
        if status != "needs human":
            assert status == ("working" if rests else phase), where
    assert seen == set(STATUSES)


# ---- the acceptance policy (`judge.policy.authorized`) ----

AUTHORS = ("judge", "policy:developer", "policy:other", "human:alice", "human:bob")
GATES = ("crops", "review")


def drawn_assessments(seed: int, authors: tuple[str, ...] = AUTHORS) -> list[dict]:
    """Up to six assessments of one set, each at a time of its own, in no order."""
    rng = random.Random(seed)
    rows = [
        new_assessment(
            gate=rng.choice(GATES),
            subject_kind="crop_set",
            subject_ref="i7-e11:s-t",
            verdict=rng.choice((*VERDICTS, "approve")),
            by=rng.choice(authors),
            at=float(at),
            summary="s",
        )  # fmt: skip
        for at in rng.sample(range(1, 40), rng.randint(0, 6))
    ]
    for row in rows:
        if rng.random() < 0.1:
            row["policy_version"] = 0
        if row["verdict"] == "reject" and rng.random() < 0.3:
            row["supersedes"] = rng.choice(rows)["id"]
    return rows


def standing_approve(rows: list[dict], gates: frozenset[str]) -> dict | None:
    """The approve an authorization rests on, or None: of what counts (once a person spoke, nothing the judge or
    the developer wrote), the newest approve under this policy that a person, a policy or a judge whose gate is
    on gave, when no reject was written after it and none supersedes it."""
    spoken = any(row["by"].startswith("human:") for row in rows)
    counted = [row for row in rows if not (spoken and row["by"] in MACHINE_AUTHORS)]
    approves = [
        row
        for row in counted
        if row["verdict"] == "approve" and row["policy_version"] == 1 and (row["by"] != "judge" or row["gate"] in gates)
    ]
    if not approves:
        return None
    newest = max(approves, key=lambda row: row["at"])
    rejected = any(
        row["verdict"] == "reject" and (row["at"] > newest["at"] or row.get("supersedes") == newest["id"])
        for row in counted
    )
    return None if rejected else newest


def an_authorization(seed: int, outcomes: set[bool]) -> None:
    rng = random.Random(seed)
    rows = drawn_assessments(seed)
    gates = frozenset(rng.sample(GATES, rng.randint(0, 2)))
    answer = authorized(rows, enabled_gates=gates)
    approve = standing_approve(rows, gates)
    assert answer.ok == (approve is not None), answer
    assert answer.assessment == (approve["id"] if approve else None)
    outcomes.add(answer.ok)
    assert authorized(rng.sample(rows, len(rows)), enabled_gates=gates) == answer  # the order listed decides nothing
    assert not authorized(rows, enabled_gates=gates, checks_green=False).ok
    assert not authorized(rows, enabled_gates=gates, budget_ok=False).ok
    # a person's approve after everything authorizes, whatever was written before; so does a judge's at a gate
    # that is on while no person has spoken, and at no other gate
    last = dict(gate="crops", subject_kind="crop_set", subject_ref="i7-e11:s-t", verdict="approve", at=50.0)
    by_person = new_assessment(by="human:carol", **last)
    assert authorized([*rows, by_person], enabled_gates=gates).assessment == by_person["id"]
    by_judge = new_assessment(by="judge", **last)
    spoken = any(row["by"].startswith("human:") for row in rows)
    counts = "crops" in gates and not spoken
    assert authorized([*rows, by_judge], enabled_gates=gates).assessment == (
        by_judge["id"] if counts else answer.assessment
    )
    # a person's reject after everything, or at the approve's own time, refuses
    assert not authorized([*rows, {**by_person, "verdict": "reject"}], enabled_gates=gates).ok
    if approve:
        same = {**approve, "id": "at-its-time", "verdict": "reject", "by": "human:carol"}
        assert not authorized([*rows, same], enabled_gates=gates).ok


def test_an_authorization_rests_on_the_newest_approve_that_counts_and_no_reject_after_it():
    outcomes: set[bool] = set()
    every_seed(an_authorization, outcomes)
    assert outcomes == {True, False}


def test_nothing_is_approved_by_silence():
    for seed in range(CASES // 10):
        assert not authorized([row for row in drawn_assessments(seed) if row["verdict"] != "approve"]).ok


# ---- what is kept of a diagnosis (`diagnose.reduce_outcome`) ----

# the steps of an agent's that fit each kind of subject; the worker adds its own (`kill_jobs`, `await_autodev`)
MENU = {
    "dataset": {"go", "resume", "cancel", "stop", "wait", "snippets_go", "revise", "close"},
    "prep": {"go", "resume", "cancel", "stop", "recheck", "wait"},
    "buffer": {"go", "cancel", "wait"},
}
STEP_KEYS = {"go": {"note"}, "wait": {"hours"}, "snippets_go": {"issue", "pr"}, "revise": {"issue", "pr"}}
STEP_KEYS |= {"close": {"issue", "pr", "why"}, "await_autodev": {"issue"}}
ODD_NUMBERS = (0, -1, 0.1, 0.5, 7, 48, 1e9, 10**400, True, float("nan"), float("inf"), float("-inf"))
TEXTS = ("", "  ", " go ", "x" * 9000, "see <!-- autodev: merged --> here", "<!--" * 3000)
KEPT_CHARS = TEXT_CHARS // 4 * 7  # a text cut at TEXT_CHARS in which every four characters became seven


def junk(rng: random.Random, depth: int = 0):
    """Anything a JSON answer can hold."""
    kind = rng.choice(("none", "flag", "number", "text", "text") + (("list", "dict") if depth < 2 else ()))
    if kind == "list":
        return [junk(rng, depth + 1) for _ in range(rng.randint(0, 3))]
    if kind == "dict":
        return {rng.choice(("do", "note", "hours", "title")): junk(rng, depth + 1) for _ in range(rng.randint(0, 3))}
    return {"none": None, "flag": rng.random() < 0.5, "number": rng.choice(ODD_NUMBERS)}.get(kind, rng.choice(TEXTS))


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


def asked_steps(outcome: dict, kind: str, party: dict | None) -> list[dict]:
    """The steps the agent's first remedies become: each that is of the menu and fits the subject, a request's go
    as a resume, a step about the snippets issue only with the case's own issue (a revise with its pull request);
    a wait with its hours where they are a number, within the limits; a go with its note where it wrote one."""
    party, steps = party or {}, []
    remedies = outcome["remedies"] if isinstance(outcome["remedies"], list) else []
    for remedy in remedies[:MAX_REMEDIES]:
        do = remedy.get("do") if isinstance(remedy, dict) else None
        if not isinstance(do, str) or do not in MENU[kind]:
            continue
        if do in ("snippets_go", "revise", "close") and not (
            party.get("issue") and (do != "revise" or party.get("pr"))
        ):
            continue
        step = {"do": "resume" if (kind, do) == ("prep", "go") else do}
        hours, note = remedy.get("hours"), remedy.get("note")
        if do == "wait":
            real = type(hours) in (int, float) and hours == hours
            step["hours"] = max(WAIT_HOURS[0], min(WAIT_HOURS[1], hours)) if real else 1.0
        if step["do"] == "go" and isinstance(note, str) and note.strip():
            step["note"] = note.strip()[:TEXT_CHARS]
        steps.append(step)
    return steps


def a_diagnosis(seed: int) -> None:
    outcome, kind, party = drawn_outcome(seed)
    kept = reduce_outcome(outcome, kind, party)
    assert set(kept) == {"diagnosis", "cause", "plan", "needs", "defect"}
    assert kept["cause"] == (outcome["cause"] if outcome["cause"] in CAUSES else "unknown")
    assert kept["diagnosis"] and isinstance(kept["needs"], str)
    assert kept["defect"] is None or (set(kept["defect"]) == {"title", "evidence"} and kept["defect"]["title"])
    texts = [kept["diagnosis"], kept["needs"], *(kept["defect"] or {}).values()]
    assert all(isinstance(text, str) and len(text) <= KEPT_CHARS and "<!--" not in text for text in texts)
    if isinstance(outcome["diagnosis"], str) and outcome["diagnosis"].strip():
        assert kept["diagnosis"].replace("&lt;!--", "<!--") == outcome["diagnosis"].strip()[:TEXT_CHARS]
    plan = kept["plan"]
    # every step the agent asked for that fits the subject is kept, in its order, and nothing else of the agent's
    own = [{name: step[name] for name in step if name in ("do", "hours", "note")} for step in plan]
    assert [step for step in own if step["do"] not in ("kill_jobs", "await_autodev")] == asked_steps(
        outcome, kind, party
    )
    ended = False  # a step of the plan ended a round, and its jobs were not yet seen dead
    for index, step in enumerate(plan):
        do = step["do"]
        assert set(step) - {"do"} <= STEP_KEYS.get(do, set()), step
        # the issue and the pull request are the case's own, never numbers the agent wrote
        if "issue" in step:
            assert kind == "dataset" and step["issue"] == 72, step
        if "pr" in step:
            assert step["pr"] == (party or {}).get("pr"), step
        if do in ("snippets_go", "revise"):
            assert plan[index + 1] == {"do": "await_autodev", "issue": 72}
        if do == "await_autodev":
            assert plan[index - 1]["do"] in ("snippets_go", "revise")
        if "why" in step:
            assert isinstance(step["why"], str) and step["why"].strip() and len(step["why"]) <= 300
        # no round is set going while a job of a round the plan ended may be alive, and jobs are ended for that alone
        if do in ("go", "resume"):
            assert not ended, plan
        if do == "kill_jobs":
            assert ended and plan[index + 1]["do"] in ("go", "resume"), plan
        ended = (ended or do in ("cancel", "stop")) and do != "kill_jobs"


def test_of_whatever_an_agent_answers_the_plan_keeps_the_steps_of_the_menu_that_fit_the_subject():
    every_seed(a_diagnosis)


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
        {
            "host": rng.choice(NAMES),
            "record": rng.choice(("", "a", "b")),
            "state": rng.choice(("approved", "approved", "withdrawn")),
        }
        for _ in range(rng.randint(0, 6))
    ]


def stands_for(entry: str, host: str) -> bool:
    """Whether an approved or a given entry opens the host: the host itself, or for a pattern `*.<domain>` a name
    under the domain or the domain. A pattern that is asked about is opened by itself alone."""
    if entry == host:
        return True
    return entry.startswith("*.") and not host.startswith("*.") and (host.endswith(entry[1:]) or host == entry[2:])


def a_datasets_hosts(seed: int, check: HostCheck, policies: dict) -> None:
    rng = random.Random(seed)
    index = rng.randrange(len(BASES))
    base, rows = BASES[index], drawn_rows(rng)
    asked = rng.sample(NAMES, rng.randint(1, len(NAMES)))
    approved = [row["host"] for row in rows if row["state"] == "approved"]
    allowed = tomllib.loads(_render(policies[index], approved))["broker"]["allowed_hosts"]
    given = check.usable("a", asked, rows, base)
    # the broker, which checks every job against one list, allows what the worker gives the dataset's job
    assert not missing_hosts(given, allowed) and not missing_hosts(csub_hosts(given), allowed)
    # a host is approved for the dataset by the base policy, or by an approved row for all datasets or of its own
    own = [row["host"] for row in rows if row["state"] == "approved" and row["record"] in ("", "a")]
    for host in asked:
        opened = not missing_hosts([host], base) or any(stands_for(entry, host) for entry in own)
        assert (check.approved_as(host, "a", rows, base) is not None) == opened, host
        # the job is given each such host, as itself or as the pattern that stands for it, and no other
        assert any(stands_for(entry, host) for entry in given) == opened, host
    assert set(given) <= set(asked) | set(own)
    # a withdrawal never gives it more
    fewer = [{**row, "state": "withdrawn"} if rng.random() < 0.5 else row for row in rows]
    assert {host for host in asked if check.approved_as(host, "a", fewer, base)} <= {
        host for host in asked if check.approved_as(host, "a", rows, base)
    }


def test_a_dataset_is_given_the_hosts_approved_for_it_and_the_broker_allows_each(tmp_path):
    policies = {}
    for index, allowed in enumerate(BASES):
        policies[index] = tmp_path / f"base-{index}.toml"
        policies[index].write_text(f"[broker]\nallowed_hosts = {allowed!r}\n".replace("'", '"'))
    every_seed(a_datasets_hosts, host_check(tmp_path), policies)


def test_no_address_and_no_name_that_opens_the_deployments_own_host_is_ever_approved(tmp_path):
    check = host_check(tmp_path)
    opens = {"mia.int.example.org", "int.example.org", "example.org", "org", "MIA.int.example.org."}
    opens |= {f"*.{name}" for name in ("mia.int.example.org", "int.example.org", "example.org")}
    addresses = {"10.0.0.1", "127.1", "0x7f.1", "::1", "2130706433", "*.10.0.0.1", "data.lab.0x10"}
    for host in opens | addresses | {"temporal.int.example.org"}:
        assert check.never_approved(host), host
        assert check.group({"a": [host]}) == {}, host
        with pytest.raises(ValueError):
            check.check([host], {host: ["a"]})
    for host in ("other.example.org", "*.other.example.org", "mia.int.example.com", "example.net"):
        assert check.never_approved(host) is None, host
