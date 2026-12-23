"""What the page's lists are made of: one page of a list, the dataset join, the plan's summary."""

import pytest

from mia_buffers.explore import Page, page_query, paged

ROWS = [
    {"id": "b", "bytes": 5, "state": "ready"},
    {"id": "a", "bytes": None, "state": "evicted"},
    {"id": "c", "bytes": 9, "state": "ready"},
    {"id": "d", "state": "fetching"},
]
KEYS = {"id": lambda row: row["id"], "bytes": lambda row: row.get("bytes")}


def test_no_limit_means_the_whole_list_as_before() -> None:
    assert page_query({}, KEYS) is None
    assert page_query({"sort": "id"}, KEYS) is None  # a worker's call never names a limit


def test_page_query_reads_and_checks_its_fields() -> None:
    page = page_query({"limit": "2", "offset": "4", "sort": "bytes", "dir": "desc", "q": " Ready "}, KEYS)
    assert page == Page(limit=2, offset=4, sort="bytes", descending=True, text="ready")
    assert page_query({"limit": "50"}, KEYS) == Page(limit=50, offset=0, sort=None, descending=False, text="")
    for bad in ({"limit": "0"}, {"limit": "201"}, {"limit": "x"}, {"limit": "5", "offset": "-1"}):
        with pytest.raises(ValueError):
            page_query(bad, KEYS)
    with pytest.raises(ValueError, match="sort must be one of"):
        page_query({"limit": "5", "sort": "nope"}, KEYS)
    with pytest.raises(ValueError, match="dir must be asc or desc"):
        page_query({"limit": "5", "dir": "up"}, KEYS)


def ids(rows: list[dict]) -> str:
    return "".join(row["id"] for row in rows)


def test_a_page_is_sorted_cut_and_counted() -> None:
    rows, total = paged(ROWS, Page(2, 0, "id", False, ""), KEYS)
    assert (ids(rows), total) == ("ab", 4)
    rows, total = paged(ROWS, Page(2, 2, "id", False, ""), KEYS)
    assert (ids(rows), total) == ("cd", 4)
    assert paged(ROWS, Page(2, 9, "id", False, ""), KEYS) == ([], 4)  # past the end: empty, the total still true
    assert ids(paged(ROWS, Page(9, 0, None, False, ""), KEYS)[0]) == "bacd"  # no sort: the list's own order


def test_a_missing_value_sorts_last_in_either_direction() -> None:
    assert ids(paged(ROWS, Page(9, 0, "bytes", False, ""), KEYS)[0]) == "bcad"
    assert ids(paged(ROWS, Page(9, 0, "bytes", True, ""), KEYS)[0]) == "cbad"


def test_search_matches_any_value_of_the_haystack_without_case() -> None:
    haystack = lambda row: (row["id"], row.get("state"))  # noqa: E731
    rows, total = paged(ROWS, Page(9, 0, "id", False, "read"), KEYS, haystack)
    assert (ids(rows), total) == ("bc", 2)
    assert paged(ROWS, Page(9, 0, "id", False, "zzz"), KEYS, haystack) == ([], 0)


def test_mixed_types_in_a_column_do_not_break_the_sort() -> None:
    mixed = [{"id": "a", "bytes": "12"}, {"id": "b", "bytes": 3}]
    assert ids(paged(mixed, Page(9, 0, "bytes", False, ""), KEYS)[0]) == "ba"  # numbers before text


# --- a plan as the designer shows it: one page of its rows and the numbers over all of them

from mia_buffers.explore import PREPARATIONS, decision_of, plan_view, shown_state  # noqa: E402
from mia_buffers.plan import NO_LABELLED_FIT, NO_LABELS  # noqa: E402
from mia_buffers.spec import Weighting  # noqa: E402


def plan_row(record: str, **fields) -> dict:
    row = {
        "id": record,
        "path": f"p/{record}",
        "dims": "2D",
        "modality_group": "TEM",
        "admitted": True,
        "rule": "selected",
    }
    row |= {"fit": {"ok": True, "reason": "fits"}, "positions": 0, "weight": 0.0, "bytes": None, "channels": 1}
    return row | {"prepared": "prepared", "splits": {}} | fields


PLAN = {
    "rows": [
        plan_row("c", admitted=False, rule="not prepared", prepared="unprepared", bytes=30, positions=7),
        plan_row("a", positions=10, weight=0.75, bytes=100, planned_bytes=40),
        plan_row("e", admitted=False, rule="record unreadable: boom", fit=None, prepared="unprepared"),
        plan_row("b", positions=5, weight=0.25, bytes=50, planned_bytes=2, modality_group="confocal"),
        plan_row("d", fit={"ok": False, "reason": "footprint 4096 px exceeds the 1024 px array"}, prepared="stopped"),
    ],
    "excluded": {"dims 3D not in ['2D']": 4, "license unknown and allow_unknown is false": 2},
    "n_seen": 11,
}
DATASETS = {
    "a": {
        "title": "Alpha",
        "licence": "CC0-1.0",
        "issue": 7,
        "raw": {"state": "ready", "bytes": 9},
        "levels_keys": ["p256-l1-2"],
    },
    "b": {"title": "Beta", "licence": "MIT", "raw": {"state": "fetching", "bytes": None}, "levels_keys": []},
}
STAGED_AS = {"2D": "p256-l1-2"}  # the levels key a record of each dimensionality is staged under
ALL = Page(50, 0, None, False, "")
WEIGHTING = Weighting(scheme="proportional")  # a dataset's share is its positions' share of all that fit


def test_a_row_decision_is_its_first_reason_in_the_planners_words() -> None:
    by_id = {row["id"]: decision_of(row) for row in PLAN["rows"]}
    assert by_id["a"] == {"group": "pool", "reason": "fits"}
    assert by_id["c"] == {"group": "not prepared", "reason": "fits; dataset is unprepared"}
    assert by_id["d"]["group"] == "footprint too large" and by_id["e"]["group"] == "record unreadable"
    assert decision_of(plan_row("x", admitted=False, rule="something new", fit=None))["group"] == "something new"
    for reason in (NO_LABELS, NO_LABELLED_FIT):  # both reasons of the labelled filter are one group
        assert decision_of(plan_row("y", fit={"ok": False, "reason": reason}))["group"] == "no label"


def test_the_plan_summary_counts_over_every_row() -> None:
    summary = plan_view(PLAN, DATASETS, STAGED_AS, ALL, WEIGHTING)["summary"]
    assert (summary["fitting"], summary["pool"], summary["prepared"], summary["in_progress"]) == (3, 2, 2, 0)
    assert (summary["unprepared"], summary["needs_human"], summary["not_prepared"]) == (1, 0, 1)
    assert (summary["bytes_fitting"], summary["bytes_pool"]) == (180, 150)  # the datasets' size upstream
    assert summary["bytes_staged"] == 42  # what the pool's planned crops hold once staged, uncompressed
    assert "bytes_to_fetch" not in summary  # a stage reads what its crops touch: no dataset is fetched
    assert (summary["dims"], summary["capacity"]) == (["2D"], 22)
    assert [(step["label"], step["value"], step.get("remaining")) for step in summary["funnel"]] == [
        ("dims not selected", 4, 7),
        ("licence unknown", 2, 5),
        ("record unreadable", 1, 4),
        ("footprint too large", 1, 3),
        ("not prepared", 1, 2),
        ("in the pool", 2, None),
    ]
    assert summary["by_modality"] == [{"label": "TEM", "value": 2}, {"label": "confocal", "value": 1}]


def test_the_shares_of_a_plan_are_over_every_dataset_that_fits_as_if_all_were_prepared() -> None:
    """The plan weighs the prepared datasets alone ("a" 0.75, "b" 0.25). The page shows what the definition would
    give each dataset that fits once all are prepared: "c", which is not, has its share, and the prepared ones
    less than today. A dataset that does not fit has none."""
    view = plan_view(PLAN, DATASETS, STAGED_AS, ALL, WEIGHTING)
    summary = view["summary"]
    assert {row["id"]: round(row["share"] * 22) for row in view["rows"]} == {"a": 10, "b": 5, "c": 7}
    assert summary["top_share"] == 10 / 22
    assert [(bar["label"], round(bar["value"] * 22)) for bar in summary["share_by_modality"]] == [
        ("TEM", 17),
        ("confocal", 5),
    ]
    assert [(row["id"], row["prepared"]) for row in summary["heaviest"]] == [
        ("a", "prepared"),
        ("c", "unprepared"),
        ("b", "prepared"),
    ]
    by_share = plan_view(PLAN, DATASETS, STAGED_AS, Page(50, 0, "share", True, ""), WEIGHTING)
    assert [row["id"] for row in by_share["rows"]] == ["a", "c", "b"]


def test_the_plan_rows_are_joined_sorted_and_cut() -> None:
    view = plan_view(PLAN, DATASETS, STAGED_AS, ALL, WEIGHTING)
    assert [row["id"] for row in view["rows"]] == ["a", "b", "c"] and view["total"] == 3  # the plan's order
    by_decision = plan_view(PLAN, DATASETS, STAGED_AS, Page(50, 0, "decision", True, ""), WEIGHTING)
    assert [row["id"] for row in by_decision["rows"]] == ["c", "a", "b"]  # what is not prepared, then the pool
    first = view["rows"][0]
    assert (first["title"], first["licence"], first["issue"], first["staged_here"]) == ("Alpha", "CC0-1.0", 7, True)
    assert first["fits"] and first["in_pool"] and first["decision"]["group"] == "pool"
    assert view["rows"][2]["title"] == "" and view["rows"][2]["raw"] is None  # a record the registry knows nothing of
    page = plan_view(PLAN, DATASETS, STAGED_AS, Page(2, 2, "dataset", False, ""), WEIGHTING)
    assert [row["id"] for row in page["rows"]] == ["c"] and page["total"] == 3
    assert [
        row["id"] for row in plan_view(PLAN, DATASETS, STAGED_AS, Page(50, 0, None, False, "beta"), WEIGHTING)["rows"]
    ] == ["b"]
    assert view["summary"]["fitting"] == 3


def test_a_dataset_row_names_what_its_record_lacks() -> None:
    """What a record lacks is the same for every buffer: a data URL (no round can run), an array shape or a voxel
    size (no plan can place a crop in it without assuming). The Datasets list flags each and filters by it."""
    import copy

    from mia_buffers.explore import facets, lacks_filter, record_row
    from mia_buffers.plan import load_records
    from tests.test_buffers_plan import CATALOG

    path, whole = next((p, r) for p, r in load_records(CATALOG) if "u937" in p)
    assert record_row(path, whole)["lacks"] == []

    def changed(edit) -> list[str]:
        record = copy.deepcopy(whole)
        edit(record)
        return record_row(path, record)["lacks"]

    def no_shapes(record: dict) -> None:
        for array in record["technical"]["arrays"]:
            array.pop("shape", None)

    def no_voxels(record: dict) -> None:
        record["imaging"]["voxel_size_nm"] = {}

    def no_urls(record: dict) -> None:
        record["data"] = {}
        record["technical"].pop("sample", None)
        for array in record["technical"]["arrays"]:
            array["path_pattern"] = "file.tif"

    assert changed(no_shapes) == ["array shape"] and changed(no_voxels) == ["voxel size"]
    assert changed(lambda record: (no_shapes(record), no_voxels(record))) == ["array shape", "voxel size"]
    assert "data URL" in changed(no_urls)
    assert record_row(path, {"id": "x", "technical": "not a mapping"})["lacks"] == ["readable record"]
    assert record_row(None, {"id": "gone"})["lacks"] == []  # in no synced catalog: nothing is known of its record
    rows = [{"lacks": []}, {"lacks": ["array shape"]}, {"lacks": ["array shape", "voxel size"]}]
    plain = {name: None for name in ("state", "modality", "dims", "licence")}
    counts = facets([{**plain, **row} for row in rows])["lacks"]
    assert counts == {"anything": 2, "nothing": 1, "array shape": 2, "voxel size": 1}
    assert list(counts)[:2] == ["anything", "nothing"]  # the two that are about every lack come first
    assert lacks_filter(rows, "nothing") == [{"lacks": []}]


def test_a_dataset_whose_record_lacks_something_is_not_listed_in_a_buffers_plan() -> None:
    """Buffer creation lists the datasets a definition can use. One its patch does not fit is counted where
    datasets leave; one the planner could not place because of its record (no array shape, no voxel size,
    unreadable) is a matter for the Datasets list, and is counted for the link there as well."""
    listed = plan_view(PLAN, DATASETS, STAGED_AS, ALL, WEIGHTING)
    assert [row["id"] for row in listed["rows"]] == ["a", "b", "c"] and listed["total"] == 3
    assert listed["summary"]["record_lacks"] == 1  # "e", whose record is unreadable; "d" is too small
    for reason in ("no array shape", "voxel size unknown"):
        plan = {
            **PLAN,
            "rows": [
                dict(row, fit={"ok": False, "reason": reason}) if row["id"] == "d" else row for row in PLAN["rows"]
            ],
        }
        assert plan_view(plan, DATASETS, STAGED_AS, ALL, WEIGHTING)["summary"]["record_lacks"] == 2, reason


def test_a_plan_row_shows_the_status_of_its_dataset() -> None:
    """Who has to act is the status the list shows, never the plan's word for the row."""
    assert (
        plan_view(PLAN, DATASETS, {"2D": "p512-l1"}, ALL, WEIGHTING)["rows"][0]["staged_here"] is False
    )  # staged at another geometry
    stopped = {**PLAN, "rows": [dict(row, prepared="stopped") if row["id"] == "c" else row for row in PLAN["rows"]]}
    view = plan_view(stopped, {**DATASETS, "c": {"state": "needs human"}}, STAGED_AS, ALL, WEIGHTING)
    assert view["summary"]["needs_human"] == 1
    assert {row["id"]: row["state"] for row in view["rows"]}["c"] == "needs human"


def test_a_list_shows_a_dataset_by_its_facts_and_else_by_its_status() -> None:
    """spec overview §3.4: `prepared`, `revoked`, `shelved` and `unprepared` are what holds of the data; for
    every other dataset the list has its subject's status, and its row's word when it has no subject."""
    for fact in ("prepared", "revoked", "shelved"):
        assert shown_state({"state": fact, "status": "needs human"}) == fact
    assert shown_state({}) == "unprepared"
    assert shown_state({"state": "in-progress", "status": "working"}) == "working"
    assert shown_state({"state": "in-progress", "status": "needs human"}) == "needs human"  # it waits for a verdict
    assert shown_state({"state": "stopped", "status": "in repair"}) == "in repair"
    assert shown_state({"state": "stopped", "status": "done"}) == "done"  # a person ended its round
    assert shown_state({"state": "stopped"}) == "stopped"


def test_a_prepare_step_lists_the_datasets_at_one_point_of_their_preparation() -> None:
    """The three choices share out every row (a stopped, shelved or revoked dataset is unprepared), as the
    summary's three counts do; the choice narrows the rows and leaves the numbers alone."""
    states = {"a": "prepared", "b": "in-progress", "c": "stopped", "d": "shelved"}
    plan = {**PLAN, "rows": [dict(row, prepared=states.get(row["id"], "unprepared")) for row in PLAN["rows"]]}
    listed = {
        choice: [row["id"] for row in plan_view(plan, DATASETS, STAGED_AS, ALL, WEIGHTING, preparation=choice)["rows"]]
        for choice in PREPARATIONS
    }
    assert listed == {"unprepared": ["c"], "in-progress": ["b"], "prepared": ["a"]}  # "d" does not fit
    narrowed = plan_view(plan, DATASETS, STAGED_AS, ALL, WEIGHTING, preparation="unprepared")
    assert [row["id"] for row in narrowed["rows"]] == ["c"] and narrowed["total"] == 1
    summary = narrowed["summary"]
    assert (summary["fitting"], summary["prepared"], summary["in_progress"], summary["unprepared"]) == (3, 1, 1, 1)


def test_the_plan_sorts_by_where_each_dataset_stands() -> None:
    """A buffer's Prepare step sorts by stage, to bring the datasets of one stage together; one never started is
    last. The search narrows the rows and leaves the numbers alone."""
    stages = {**DATASETS, "a": {"stage": "review"}, "b": {"stage": "blocked"}, "c": {}}
    by_stage = plan_view(PLAN, stages, STAGED_AS, Page(50, 0, "stage", False, ""), WEIGHTING)
    assert [(row["id"], row["stage"]) for row in by_stage["rows"]] == [("b", "blocked"), ("a", "review"), ("c", None)]
    # a row carries what the Datasets list shows of a dataset, under the names it has there
    last = by_stage["rows"][-1]
    assert (last["state"], last["modality"]) == (last["prepared"], last["modality_group"])
    assert {"reason", "staged", "lacks", "gaps", "updated_at"} <= set(last)
    for name in ("crops", "staged", "updated"):  # and sorts by each of its columns
        assert plan_view(PLAN, stages, STAGED_AS, Page(50, 0, name, False, ""), WEIGHTING)["total"] == 3
    assert plan_view(PLAN, DATASETS, STAGED_AS, Page(50, 0, None, False, "zzz"), WEIGHTING)["summary"]["fitting"] == 3
