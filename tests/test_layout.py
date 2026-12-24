"""The layout: one class names every directory of an installation, and each setting moves one of them."""

import ast
import copy
from pathlib import Path

import pytest

from autodev.config import PathsCfg as AutodevPaths
from mia_buffers.config import PathsCfg as BuffersPaths
from mia_core.config import layouts_disagree, service_config
from mia_core.layout import Layout, mounts
from mia_data.config import PathsCfg as DataPaths


def paths(**given):
    return Layout(**{"work_root": "/w", "state_dir": "/s", **given})


def test_with_no_new_setting_every_directory_is_where_it_is_today():
    p = paths()
    assert (p.raw("r"), p.record_file("issue-1/i1-e2/match-1")) == (
        Path("/w/_cache/r"),
        Path("/w/_jobs/issue-1/i1-e2/match-1.json.gz"),
    )
    assert (p.snippets_snapshot("a"), p.snippet_catalog("a"), p.harness_snapshot("c"), p.catalog("r")) == (
        Path("/w/_snapshots/a"),
        Path("/w/_snippet_catalogs/a"),
        Path("/w/_harness/c"),
        Path("/w/_catalog/r"),
    )
    assert (p.evidence(7), p.round(1, "i1-e2"), p.repair_case(3)) == (
        Path("/w/_evidence/issue-7"),
        Path("/w/issue-1/i1-e2"),
        Path("/w/repair/case-3"),
    )


def test_each_setting_moves_its_directory_and_nothing_else():
    p = paths(raw_root="/raw", records_root="/rec", inputs_root="/in", evidence_root="/ev")
    assert (p.raw("r"), p.record_file("repair/case-3/diagnose-0")) == (
        Path("/raw/r"),
        Path("/rec/repair/case-3/diagnose-0.json.gz"),
    )
    assert (p.snippets_snapshot("a"), p.snippet_catalog("a"), p.harness_snapshot("c"), p.catalog("r")) == (
        Path("/in/snippets/a"),
        Path("/in/snippet-catalogs/a"),
        Path("/in/harness/c"),
        Path("/in/catalog/r"),
    )
    assert p.evidence(7) == Path("/ev/issue-7") and p.round(1, "i1-e2") == Path("/w/issue-1/i1-e2")


def test_a_root_given_with_a_url_gives_its_defaults_a_url():
    p = paths(work_root={"path": "/w", "url": "https://b/w"})
    assert (p.raw_root_url, p.records_root_url) == ("https://b/w/_cache", "https://b/w/_jobs")
    assert p.link(Path("/w/_cache/r")) == "https://b/w/_cache/r"


def test_an_address_never_leaves_its_root():
    p = paths()
    assert p.record_dir("issue-1/i1-e2") == Path("/w/_jobs/issue-1/i1-e2") and p.record_dir() == Path("/w/_jobs")
    with pytest.raises(ValueError):
        p.record_dir("issue-1/../..")
    assert p.address("/w/issue-1/i1-e2/match-1") == "issue-1/i1-e2/match-1" and p.address("/x/y") is None
    with pytest.raises(ValueError):
        p.record_file("../etc/passwd")


def test_a_workspace_among_the_records_has_no_address():
    assert paths().address("/w/_jobs/issue-1") is None and paths().address("/w") is None
    assert paths(records_root="/rec").address("/w/_jobs/issue-1") == "_jobs/issue-1"


def test_the_other_workspaces_are_under_the_work_root():
    p = paths()
    assert (p.subject(4), p.subject_address(4, "i4-e9"), p.test_pr("12", "abc")) == (
        Path("/w/issue-4"),
        "issue-4/i4-e9",
        Path("/w/test-pr/12/abc"),
    )
    assert p.snippet_round("o__r", 5, "k1", 2) == Path("/w/o__r/issue-5/k1/round-2")


def test_an_evaluation_set_and_its_runs_are_apart_under_the_work_root():
    p = paths()
    assert p.judge_set("first") == Path("/w/judge-sets/first")
    assert p.judge_run("first", "i7-e11_i7-e11-abc", "astra") == Path("/w/judge-runs/first/i7-e11_i7-e11-abc/astra")
    assert p.address(p.judge_run("first", "item", "astra")) == "judge-runs/first/item/astra"  # a run leaves a record
    for bad in ("", "..", "a/b", "/abs", ".hidden"):
        with pytest.raises(ValueError, match="one name"):
            p.judge_set(bad)
        with pytest.raises(ValueError, match="one name"):
            p.judge_run("first", bad, "astra")


def test_what_lies_under_the_state_and_the_host_local_root_is_named_too():
    p = paths(local_root="/l")
    assert (p.state("rounds"), p.locks, p.ledger_file) == (
        Path("/s/rounds"),
        Path("/l/locks"),
        Path("/l/service/buffers.sqlite"),
    )
    assert (paths().locks, paths().ledger_file) == (None, None)
    with pytest.raises(ValueError):
        p.state("elsewhere")


def test_the_roots_jobs_fill_leave_out_the_state_and_the_host_local_root():
    p = paths(local_root="/l", inputs_root="/in")
    assert set(p.directories()) == set(p.shared()) | {"state_dir", "local_root"}
    assert p.shared() == {
        "work_root": Path("/w"),
        "records_root": Path("/w/_jobs"),
        "raw_root": Path("/w/_cache"),
        "inputs_root": Path("/in"),
        "evidence_root": Path("/w/_evidence"),
    }
    assert "inputs_root" not in paths().directories()


MANIFEST = {
    "github": {"auth": "token", "snippets_repo": "o/s"},
    "paths": {"state_root": "/state", "work_root": "/w", "storage_root": "/c", "staged_root": "/st"},
    "services": {
        "mia-data": {"app": "mia-data"},
        "buffers": {"app": "mia-buffers"},
        "snippets": {"app": "autodev", "github": {"repo": "o/s"}, "paths": {"work_root": "/snips"}},
    },
}


def manifest(**blocks):
    """MANIFEST with `blocks` laid over its services' blocks."""
    changed = copy.deepcopy(MANIFEST)
    for name, block in blocks.items():
        changed["services"][name].update(block)
    return changed


def test_services_that_share_a_directory_must_name_the_same_one():
    assert layouts_disagree(MANIFEST) == []
    lines = layouts_disagree(manifest(**{"mia-data": {"paths": {"raw_root": "/elsewhere"}}}))
    assert len(lines) == 1 and all(word in lines[0] for word in ("raw_root", "mia-data", "buffers", "/elsewhere"))
    assert len(layouts_disagree(manifest(buffers={"paths": {"storage_root": "/other"}}))) == 1


def test_the_snippets_service_reads_the_evidence_where_mia_data_leaves_it():
    assert layouts_disagree(manifest(snippets={"agent": {"evidence_dir": "/w/_evidence"}})) == []
    lines = layouts_disagree(manifest(snippets={"agent": {"evidence_dir": "/other"}}))
    assert len(lines) == 1 and all(word in lines[0] for word in ("evidence_root", "mia-data", "snippets"))


def test_only_the_snippets_service_is_asked_for_its_evidence():
    changed = copy.deepcopy(MANIFEST)
    changed["services"]["code"] = {"app": "autodev", "github": {"repo": "o/code"}, "agent": {"evidence_dir": "/own"}}
    assert layouts_disagree(changed) == []


def test_a_buffers_service_learns_the_paths_of_the_snippets_service():
    theirs = service_config(MANIFEST, "buffers")["snippets_paths"]
    assert (theirs["work_root"], theirs["state_dir"]) == ("/snips", "/state/snippets")
    assert "snippets_paths" not in service_config(MANIFEST, "mia-data")


def test_each_services_paths_are_a_layout_with_its_own_roots():
    given = {"work_root": "/w", "state_dir": "/s", "storage_root": "/c"}
    data, buffers = DataPaths(**given), BuffersPaths(**given, staged_root="/st")
    assert data.shared()["storage_root"] == Path("/c") and data.raw("r") == Path("/w/_cache/r")
    assert buffers.shared()["staged_root"] == Path("/st") and buffers.raw_root == Path("/w/_cache")
    assert AutodevPaths(work_root="/w").record_file("o__r/issue-1/k/round-1") == Path(
        "/w/_jobs/o__r/issue-1/k/round-1.json.gz"
    )


PACKAGES = ("mia_core", "autodev", "mia_data", "mia_buffers", "mia_ops")


def test_only_the_layout_joins_a_name_onto_a_root():
    """No module but the layout puts a name under a root, a state directory or an evidence directory: a
    directory built somewhere else is one no setting moves."""
    repo, found = Path(__file__).parent.parent, []
    for package in PACKAGES:
        for module in sorted((repo / package).rglob("*.py")):
            if module == repo / "mia_core" / "layout.py":
                continue
            for node in ast.walk(ast.parse(module.read_text())):
                if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Div):
                    named = isinstance(node.right, ast.JoinedStr) or (
                        isinstance(node.right, ast.Constant) and isinstance(node.right.value, str)
                    )
                    if named and ast.unparse(node.left).endswith(("_root", "state_dir", "evidence_dir")):
                        found.append(f"{module.relative_to(repo)}:{node.lineno}: {ast.unparse(node)}")
    assert not found, "\n".join(found)


def test_a_worker_binds_each_root_it_uses():
    apart = {name: f"/{name}" for name in ("raw_root", "records_root", "inputs_root", "evidence_root", "storage_root")}
    apart |= {"work_root": "/w", "state_dir": "/s", "local_root": "/l"}
    rw = [("--rw", Path(f"/{name}")) for name in ("raw_root", "records_root", "inputs_root", "evidence_root")]
    assert mounts("mia_data", DataPaths(**apart)) == [*rw, ("--rw", Path("/storage_root"))]
    buffers = mounts("mia_buffers", BuffersPaths(**apart, staged_root="/st"))
    assert buffers == [*rw[:3], ("--ro", Path("/storage_root")), ("--rw", Path("/st"))]
    assert mounts("autodev", AutodevPaths(work_root="/w", records_root="/rec")) == [("--rw", Path("/rec"))]
    # what lies in the work root comes with it, and the host-local root is never bound whole
    assert mounts("mia_data", DataPaths(work_root="/w", state_dir="/s", storage_root="/c")) == [("--rw", Path("/c"))]


def test_a_read_only_root_inside_the_work_root_is_still_bound_read_only():
    paths = BuffersPaths(work_root="/w", state_dir="/s", storage_root="/w/crops", staged_root="/st")
    assert mounts("mia_buffers", paths) == [("--ro", Path("/w/crops")), ("--rw", Path("/st"))]
