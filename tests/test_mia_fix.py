"""A record fix (spec record-fixes §5.2, §5.3): which fields changed, whether the fix may be filed, its words."""

import datetime
from pathlib import Path

import pytest
import yaml

from mia_data.fix import Change, FixRefused, changed_fields, check_fix, fix_line, pr_body, pr_title, record_path
from mia_data.models import FixResult

SOURCE = (Path(__file__).parent / "fixtures" / "mia" / "records" / "bbbc034-hipsc-nuclei-3d.yaml").read_text()
OLD_URL = "https://data.broadinstitute.org/bbbc/BBBC034/BBBC034_v1_dataset.zip"
NEW_URL = "https://data.broadinstitute.org/bbbc/BBBC034/whole/BBBC034_v1_dataset.zip"
URL_LINE = f"download_url: {OLD_URL}"  # the link is also in the record's sample paths
LINK = [{"field": "data.download_url", "why": "serves 1,110 bytes", "evidence": ["describe: size 1110"]}]


def fixed(old: str, new: str, text: str = SOURCE) -> str:
    assert text.count(old) == 1, old
    return text.replace(old, new)


def refusal(text: str, entries: object = LINK) -> str:
    with pytest.raises(FixRefused) as refused:
        check_fix(SOURCE, text, entries)
    return str(refused.value)


def test_a_changed_link_is_one_change_with_its_reason():
    """Incident 2026-12-08, marburg-macrophage-cells: the record's link served a stub of the archive."""
    (change,) = check_fix(SOURCE, fixed(URL_LINE, f"download_url: {NEW_URL}"), LINK)
    assert (change.field, change.was, change.now) == ("data.download_url", OLD_URL, NEW_URL)
    assert change.why == "serves 1,110 bytes" and change.evidence == ["describe: size 1110"]


def test_a_rewrapped_line_is_no_changed_field():
    rewrapped = yaml.safe_dump(yaml.safe_load(SOURCE), sort_keys=False, allow_unicode=True, width=60)
    assert rewrapped != SOURCE and changed_fields(yaml.safe_load(SOURCE), yaml.safe_load(rewrapped)) == []


def test_changed_fields_are_dotted_paths_with_list_positions():
    before = {"a": {"b": 1, "c": [{"d": 1}, {"d": 2}]}, "e": [1, 2], "gone": 1}
    after = {"a": {"b": 1, "c": [{"d": 1}, {"d": 3}]}, "e": [1, 2, 3], "new": None}
    assert changed_fields(before, after) == ["a.c.1.d", "e", "gone", "new"]


def test_a_change_with_no_reason_refuses_the_fix():
    two = fixed("download_method: http", "download_method: s3", fixed(URL_LINE, f"download_url: {NEW_URL}"))
    assert refusal(two) == "no reason is given for `data.download_method`"


def test_an_entry_above_a_field_covers_it():
    two = fixed("download_method: http", "download_method: s3", fixed(URL_LINE, f"download_url: {NEW_URL}"))
    changes = check_fix(SOURCE, two, [{"field": "data", "why": "both were wrong", "evidence": []}])
    assert [change.field for change in changes] == ["data.download_method", "data.download_url"]
    assert {change.why for change in changes} == {"both were wrong"}


def test_a_fix_that_moves_the_file_is_refused():
    moved = fixed("dimensionality: 3D", "dimensionality: 2D")
    entries = [{"field": "imaging.dimensionality", "why": "it is one plane", "evidence": []}]
    assert refusal(moved, entries) == "a fix that moves the record's file is not filed yet"


def test_a_fix_may_not_add_a_comment_or_a_second_document():
    assert refusal(fixed(URL_LINE, f"download_url: {NEW_URL}  # trust me")) == "the fixed record adds a comment"
    assert (
        refusal(fixed(URL_LINE, f"download_url: {NEW_URL}") + "# a note for whoever reads this\n")
        == "the fixed record adds a comment"
    )
    assert (
        refusal(fixed(URL_LINE, f"download_url: {NEW_URL}") + "---\nid: another\n")
        == "the fixed record is not one YAML mapping"
    )
    assert refusal("- a\n- list\n") == "the fixed record is not one YAML mapping"
    assert refusal("a: [unclosed\n") == "the fixed record is not one YAML mapping"


def test_a_fix_may_not_add_what_has_the_shape_of_a_credential():
    """The catalog is public and the fixed record is committed as the debugger wrote it."""
    keyed = fixed(URL_LINE, f"download_url: {NEW_URL}?token=sk-TESTKEY0000000000000000")
    assert refusal(keyed) == "the fixed record adds what has the shape of a credential"


def test_a_link_with_a_fragment_is_no_comment():
    check_fix(SOURCE, fixed(URL_LINE, f"download_url: {NEW_URL}#files"), LINK)


def test_a_fix_that_changes_nothing_or_the_id_is_refused():
    assert refusal(SOURCE) == "the fixed record changes nothing"
    renamed = fixed("id: bbbc034-hipsc-nuclei-3d", "id: another-record")
    assert refusal(renamed, [{"field": "id", "why": "x", "evidence": []}]) == (
        "a fix may not change the record's id or schema_version"
    )
    assert refusal(SOURCE + "x" * 300_000) == "the fixed record is larger than a record may be"


def test_reasons_that_are_no_list_of_changes_refuse_the_fix():
    for entries in (None, "data.download_url", [{"why": "no field"}], [["data.download_url"]]):
        assert refusal(fixed(URL_LINE, f"download_url: {NEW_URL}"), entries) == "record_fix is not a list of changes"


def test_the_records_path_follows_its_dimensionality_and_first_modality():
    assert record_path(yaml.safe_load(SOURCE)) == "datasets/3D/fluorescence-other/bbbc034-hipsc-nuclei-3d.yaml"


def test_the_pull_requests_text_names_each_field_and_nothing_of_this_installation():
    changes = [
        Change("data.download_url", OLD_URL, NEW_URL, "the old link serves a stub", ["describe: size 1110"] * 12),
        Change("provenance.evidence_urls", ["a"], ["a", NEW_URL], "the new link is added", []),
    ]
    record = yaml.safe_load(SOURCE)
    assert pr_title(record, changes) == f"Fix data.download_url, provenance.evidence_urls: {record['short_name']}"
    body = pr_body(changes)
    assert f"**`data.download_url`**\n- was: `{OLD_URL}`\n- now: `{NEW_URL}`\n- why: the old link serves a stub" in body
    assert body.count("describe: size 1110") == 10  # at most ten evidence lines per field
    assert "**`provenance.evidence_urls`**" in body
    marked = pr_body([Change("notes", None, "x" * 900, "<!-- mia: stage --> why", ["@someone look"])])
    assert "<!--" not in marked and "x" * 301 not in marked and "@someone" not in marked


def test_the_rounds_line_says_what_became_of_the_fix():
    filed = FixResult(["data.download_url", "notes"], pr=12, url="https://github.test/o/r/pull/12", filed=True)
    assert fix_line(filed) == (
        "**Proposed to the catalog:** [#12](https://github.test/o/r/pull/12): `data.download_url`, `notes`"
    )
    assert fix_line(FixResult(["notes"])) == (
        "**A fix for the catalog was written and not filed** (this installation files none): `notes`"
    )
    assert fix_line(FixResult(refused="the fixed record changes nothing")) == (
        "**The fix for the catalog was refused:** the fixed record changes nothing"
    )


def test_a_stop_that_waits_for_an_open_fix_names_it_without_fields():
    waiting = FixResult(pr=12, url="https://github.test/pull/12", filed=True)
    assert fix_line(waiting) == "**Proposed to the catalog:** [#12](https://github.test/pull/12)"
    assert fix_line(FixResult()) == ""


def test_a_field_name_a_job_chose_is_shown_on_one_line_and_notifies_nobody():
    hostile = SOURCE + '"a `key`\\n@someone <!-- x -->": 1\n'
    refused = refusal(hostile, [])
    assert refused.startswith("no reason is given for `a 'key'") and "\n" not in refused
    assert "@someone" not in refused and "<!--" not in refused
    (change,) = check_fix(SOURCE, hostile, [{"field": "a `key`\n@someone <!-- x -->", "why": "w", "evidence": []}])
    assert "`" not in change.field and "\n" not in change.field and "@someone" not in change.field


def test_a_value_json_cannot_write_is_shown_as_it_reads():
    values = {datetime.date(2019, 1, 2): [b"raw", {("a", "b"): 1}]}
    body = pr_body([Change("released", None, datetime.date(2019, 1, 2), "w", []), Change("odd", None, values, "", [])])
    assert "- now: `2019-01-02`" in body and "raw" in body


def test_text_a_parsed_record_does_not_show_refuses_the_fix():
    twice = SOURCE + "extra: read by nobody\nextra: shown\n"
    assert refusal(twice, [*LINK, {"field": "extra"}]) == "the fixed record names a key twice"
    anchored = fixed(URL_LINE, f"download_url: &read_by_nobody {NEW_URL}")
    assert refusal(anchored) == "the fixed record uses an anchor or an alias"
    grown = SOURCE + "a: &a [x, x]\nb: &b [*a, *a]\nc: [*b, *b]\n"  # each alias doubles what the record holds
    assert refusal(grown, [{"field": "a"}, {"field": "b"}, {"field": "c"}]) == (
        "the fixed record uses an anchor or an alias"
    )


def test_text_the_parser_gives_up_on_is_no_record():
    for broken in ("released: 2019-13-45\n", f"deep: {'[' * 3000}{']' * 3000}\n"):
        assert refusal(SOURCE + broken, [{"field": "released"}, {"field": "deep"}]) == (
            "the fixed record is not one YAML mapping"
        )


def test_a_jobs_words_reference_no_issue_and_a_value_is_shown_as_it_is():
    changes = [Change("data.download_url", "https://h.test/a#3", "https://user@h.test/a#4", "fixes #12, o/r#7", ["#3"])]
    body = pr_body(changes)
    assert "- was: `https://h.test/a#3`\n- now: `https://user@h.test/a#4`" in body
    said = body.split("- why:")[1]
    assert "#12" not in said and "#7" not in said and "#3" not in said
    assert "#12" not in pr_title({"id": "r"}, [Change("a #12", 1, 2)])


OURS = ["/shared/work", "svc.example.org", "i1-e98"]


def test_words_that_name_this_installation_are_left_out_of_the_reasons():
    entries = [
        {
            "field": "data.download_url",
            "why": "the log /shared/work/i1-e98/advise-1/log.txt of round i1-e98 shows a stub",
            "evidence": ["http://svc.example.org:8765/#job/a", "describe: size 1110"],
        }
    ]
    (change,) = check_fix(SOURCE, fixed(URL_LINE, f"download_url: {NEW_URL}"), entries, OURS)
    assert change.why == "the log … of round … shows a stub" and change.evidence == ["…", "describe: size 1110"]


def test_a_fixed_record_that_names_this_installation_is_refused():
    local = fixed(URL_LINE, "download_url: file:///shared/work/_raw/a.zip")
    with pytest.raises(FixRefused, match="names a path, a host or a job of this installation"):
        check_fix(SOURCE, local, LINK, OURS)
