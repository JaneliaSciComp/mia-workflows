import json
import re
import socket
import subprocess
import sys
from dataclasses import replace

import pytest
import yaml

from mia_buffers.hosts import RAW_GITHUB, HostCheck, upgrade_rows
from mia_core.hosts import VENDOR_HOSTS, generate_policy
from mia_data.config import NetworkCfg
from tests.test_buffers_config import make_cfg
from tests.test_core_hosts import SHORTHAND_IPS


@pytest.fixture(autouse=True)
def _home(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path))


def check(tmp_path, base_hosts: list[str] | None = None) -> HostCheck:
    base = tmp_path / "base" / "broker.toml"
    base.parent.mkdir()
    allowed = ["zenodo.org", "*.s3.amazonaws.com", *(base_hosts or [])]
    base.write_text(f"[broker]\nallowed_hosts = {json.dumps(allowed)}\n")
    policy_dir = tmp_path / ".mia" / "policy"
    generate_policy(base, policy_dir)
    return HostCheck(
        base_policy=base,
        policy_dir=policy_dir,
        network=NetworkCfg(package_hosts=["pypi.org"]),
        storage_root=tmp_path / "storage",
        rounds_dir=tmp_path / "rounds",
        own_hosts=("buffer-api.internal.example", "temporal.internal.example"),
    )


def record(url: str) -> dict:
    return {"data": {"download_url": url}}


def test_a_records_needs_are_its_url_hosts_and_the_package_hosts(tmp_path):
    needed = check(tmp_path).for_records({"rec-a": record("https://data.example.org/f.zip")})
    assert set(needed) == {"data.example.org", "pypi.org"}
    assert needed["pypi.org"] == ["rec-a"]


def test_an_s3_url_needs_its_bucket_host(tmp_path):
    hosts = check(tmp_path)
    needed = hosts.for_records({"rec-a": record("s3://bucket/key")})
    assert "bucket.s3.amazonaws.com" in needed
    assert "bucket.s3.amazonaws.com" not in hosts.missing(needed, [])


def test_missing_groups_the_records_by_host(tmp_path):
    hosts = check(tmp_path)
    records = {"rec-b": record("https://h.example.org/b"), "rec-a": record("https://h.example.org/a")}
    assert hosts.missing(hosts.for_records(records), [])["h.example.org"] == ["rec-a", "rec-b"]
    assert hosts.missing(hosts.for_records(records), [row("h.example.org", "rec-a")])["h.example.org"] == ["rec-b"]
    assert "h.example.org" not in hosts.missing(hosts.for_records(records), [row("h.example.org")])


def test_a_records_github_urls_need_their_github_hosts_like_any_other_host(tmp_path):
    """Incident 2026-11-17: records with a file on GitHub failed every round with a ValueError. A GitHub host is
    needed and approved like any other host a record names."""
    hosts = check(tmp_path)
    records = {
        "rec-a": record("https://github.com/o/r/archive.zip"),
        "rec-b": record("https://raw.githubusercontent.com/o/r/main/a.tif"),
        "rec-c": record("https://raw.githubusercontent.com/o/s/main/c.tif"),
    }
    needed = hosts.for_records(records)
    assert needed[RAW_GITHUB] == ["rec-b", "rec-c"] and needed["github.com"] == ["rec-a"]
    hosts.check([RAW_GITHUB, "github.com"], needed)
    assert hosts.missing(needed, [row(RAW_GITHUB, "rec-b")])[RAW_GITHUB] == ["rec-c"]
    assert hosts.missing(needed, [row(RAW_GITHUB), row("*.github.com")]) == {}  # rows for all, one a pattern


def test_a_bindings_needs_skip_manual_bindings_unreadable_bindings_and_folders_outside_the_root(tmp_path):
    hosts = check(tmp_path)

    def write(folder: str, urls: list[str]) -> None:
        (hosts.storage_root / folder).mkdir(parents=True, exist_ok=True)
        (hosts.storage_root / folder / "binding.yaml").write_text(yaml.safe_dump({"raw": [{"urls": urls}]}))

    write("rec-a", ["https://data.example.org/a.tif"])
    write("rec-m", ["https://m.example.org/a.tif", "manual://drop/a"])
    write("../outside", ["https://out.example.org/a.tif"])
    (hosts.storage_root / "rec-b").mkdir()
    (hosts.storage_root / "rec-b" / "binding.yaml").write_text(": : not yaml [")
    folders = {name: name for name in ("rec-a", "rec-m", "rec-b", "rec-c", "../outside")}
    assert hosts.for_bindings(folders) == {
        "data.example.org": ["rec-a"],
        "pypi.org": ["rec-a"],
    }


NEVER_APPROVED = ["https://buffer-api.internal.example:8443/a", "http://10.1.2.3/a", "https://127.0.0.1/a"]


def test_an_ip_literal_and_the_deployments_own_hosts_are_left_out_and_the_records_other_hosts_kept(tmp_path):
    hosts = check(tmp_path)
    urls = [*NEVER_APPROVED, "http://temporal.internal.example:7233/a", "https://data.example.org/a"]
    expected = {"data.example.org": ["rec-a"], "pypi.org": ["rec-a"]}
    assert hosts.for_records({"rec-a": {"data": {"download_url": urls}}}) == expected
    (hosts.storage_root / "rec-a").mkdir(parents=True)
    (hosts.storage_root / "rec-a" / "binding.yaml").write_text(yaml.safe_dump({"raw": [{"urls": urls}]}))
    assert hosts.for_bindings({"rec-a": "rec-a"}) == expected


@pytest.mark.parametrize(
    "host", ["buffer-api.internal.example", "temporal.internal.example", "10.1.2.3", "::1", *SHORTHAND_IPS]
)
def test_check_refuses_an_ip_literal_and_the_deployments_own_hosts_though_needed(tmp_path, host):
    with pytest.raises(ValueError, match=re.escape(host)):
        check(tmp_path).check([host], {host: ["rec-a"]})


def test_a_pattern_that_covers_an_own_host_or_an_ip_is_never_approved(tmp_path):
    hosts = check(tmp_path)
    for pattern in ("*.internal.example", "*.buffer-api.internal.example"):
        assert hosts.never_approved(pattern), pattern
    assert hosts.never_approved("*.10.0.0.1") == "is an IP address"
    for name in ("*.data.internal.example", "*.dl.example.org", "github.com", RAW_GITHUB, "*.githubusercontent.com"):
        assert hosts.never_approved(name) is None, name


def test_a_parent_domain_of_an_own_host_is_never_approved(tmp_path):
    """csub lets a job that is given a name reach every name under it: a parent of buffer-api's host would open
    its action routes, which take no token, to that job."""
    hosts = check(tmp_path)
    for name in ("internal.example", "example"):
        assert hosts.never_approved(name) == "covers this deployment's own host", name
    assert hosts.never_approved("data.internal.example") is None  # beside the own host, not above it
    assert hosts.never_approved("nal.example") is None  # a suffix that is no label of it


def test_a_records_pattern_is_needed_and_the_names_it_covers_are_not(tmp_path):
    hosts = check(tmp_path)
    refused = {"rec-a": ["uc1.dl.example.org", "*.dl.example.org", "cdn.example.org"], "rec-b": ["uc2.dl.example.org"]}
    assert hosts.group(refused) == {
        "*.dl.example.org": ["rec-a"],
        "cdn.example.org": ["rec-a"],
        "uc2.dl.example.org": ["rec-b"],  # another dataset's name stays: the pattern is not its to use
    }
    hosts.check(["*.dl.example.org"], hosts.group(refused))
    with pytest.raises(ValueError, match="not a host this run needs"):
        hosts.check(["*.example.org"], hosts.group(refused))


def test_from_config_names_the_deployments_own_hosts(tmp_path, monkeypatch):
    monkeypatch.setattr(socket, "getfqdn", lambda: "Node7.Cluster.Example.")
    cfg = make_cfg(
        tmp_path,
        service={"url": "https://Buffer-API.internal.example:8443", "public_url": "https://buffers.example/"},
        temporal={"address": "temporal.internal.example:7233", "ui_url": "https://temporal-ui.internal.example/"},
    )
    assert HostCheck.from_config(cfg).own_hosts == (
        "buffer-api.internal.example",
        "buffers.example",
        "node7.cluster.example",  # the machine's full name
        "temporal-ui.internal.example",
        "temporal.internal.example",
    )
    assert HostCheck.from_config(make_cfg(tmp_path)).own_hosts == ("127.0.0.1", "localhost", "node7.cluster.example")


def test_the_deployments_own_host_written_with_a_trailing_dot_is_still_never_approved(tmp_path):
    hosts = HostCheck.from_config(make_cfg(tmp_path, service={"url": "https://Host.Example.:8443"}))
    assert "host.example" in hosts.own_hosts
    with pytest.raises(ValueError, match="own host"):
        hosts.check(["host.example"], {"host.example": ["rec-a"]})
    assert "host.example" not in hosts.for_records({"rec-a": record("https://host.example/a")})


def test_the_pool_is_the_plans_in_pool_rows(tmp_path):
    hosts = check(tmp_path)
    rows = [
        {"id": "in", "admitted": True, "fit": {"ok": True}},
        {"id": "unfit", "admitted": True, "fit": {"ok": False}},
        {"id": "out", "admitted": False, "fit": {"ok": True}},
        {"id": "unread", "admitted": True, "fit": None},
    ]
    (hosts.rounds_dir / "i1-e2").mkdir(parents=True)
    (hosts.rounds_dir / "i1-e2" / "plan.json").write_text(json.dumps({"rows": rows}))
    assert hosts.pool("i1-e2") == ["in"]


@pytest.mark.parametrize("plan", [None, "[]", '{"nope": 1}', '{"rows": [1]}', "not json"])
def test_a_plan_that_cannot_be_read_raises_value_error(tmp_path, plan):
    hosts = check(tmp_path)
    (hosts.rounds_dir / "i1-e2").mkdir(parents=True)
    if plan is not None:
        (hosts.rounds_dir / "i1-e2" / "plan.json").write_text(plan)
    with pytest.raises(ValueError, match="i1-e2"):
        hosts.pool("i1-e2")
    with pytest.raises(ValueError):
        hosts.pool("../x")


def test_importing_hosts_does_not_import_the_activities():
    code = "import sys, mia_buffers.hosts; assert 'mia_buffers.activities' not in sys.modules"
    subprocess.run([sys.executable, "-c", code], check=True)


@pytest.mark.parametrize(
    "host",
    ["Data.4TU.nl", "data.4tu.nl.", "*.4tu.nl", "data.4tu.nl:443", "other.example.org"],
)
def test_check_refuses_a_host_that_is_not_exact_or_not_needed(tmp_path, host):
    with pytest.raises(ValueError, match=host.replace("*", r"\*")):
        check(tmp_path).check([host], {"data.4tu.nl": ["rec-a"]})


def test_check_accepts_a_needed_host(tmp_path):
    check(tmp_path).check(["data.4tu.nl"], {"data.4tu.nl": ["rec-a"]})


def row(host, record="", state="approved"):
    return {"host": host, "record": record, "state": state, "at": "t", "by": "page", "kind": "dataset",
            "number": 1, "round": ""}  # fmt: skip


def test_a_host_is_approved_for_a_dataset_by_the_base_a_system_row_or_its_own_row(tmp_path):
    c = check(tmp_path)
    base = c.base_patterns()
    rows = [row("sys.org"), row("*.fam.example"), row("own.org", "rec-a"), row("*.dl.example", "rec-a"),
            row("gone.org", "rec-a", "withdrawn")]  # fmt: skip

    def as_(host, record="rec-a"):
        return c.approved_as(host, record, rows, base)

    assert [as_("zenodo.org"), as_("pypi.org"), as_("sys.org"), as_("x.fam.example")] == [
        "base", "base", "system", "system"]  # fmt: skip
    assert [as_("own.org"), as_("x.dl.example"), as_("*.dl.example")] == ["dataset", "dataset", "dataset"]
    assert [as_("own.org", "rec-b"), as_("x.dl.example", "rec-b"), as_("gone.org"), as_("other.org")] == [None] * 4


def test_a_pattern_asked_about_is_approved_by_its_own_row_or_the_base_alone(tmp_path):
    c = check(tmp_path)
    rows = [row("a.dl.example", "rec-a"), row("*.sys.example")]
    assert c.approved_as("*.dl.example", "rec-a", rows, c.base_patterns()) is None
    assert c.approved_as("*.sys.example", "rec-a", rows, c.base_patterns()) == "system"


def test_a_github_host_is_approved_as_any_other_host_is(tmp_path):
    c = check(tmp_path, base_hosts=["github.com"])
    rows = [row(RAW_GITHUB), row("objects.githubusercontent.com", "rec-a")]
    base = c.base_patterns()
    assert c.approved_as("github.com", "rec-b", rows, base) == "base"
    assert c.approved_as(RAW_GITHUB, "rec-b", rows, base) == "system"
    assert c.approved_as("objects.githubusercontent.com", "rec-a", rows, base) == "dataset"
    assert c.approved_as("objects.githubusercontent.com", "rec-b", rows, base) is None


def test_automatic_approval_approves_a_github_host_for_the_dataset_within_its_limits(tmp_path):
    """2026-12-20: fourteen datasets waited for a person to approve `raw.githubusercontent.com`, and sixteen were
    refused `github.com`, which nobody could approve."""
    c = check(tmp_path)
    base = c.base_patterns()
    named = [RAW_GITHUB, "github.com"]
    assert c.auto_hosts("rec-a", named, [], [], base) == ["github.com", RAW_GITHUB]
    assert c.auto_hosts("rec-a", named, [], [row(RAW_GITHUB, "rec-a", "withdrawn")], base) == ["github.com"]
    assert c.auto_hosts("rec-a", named, [], [row("github.com", "", "withdrawn")], base) == [RAW_GITHUB]
    # a redirect led to these: the record names none of them, so five are approved and the sixth waits
    refused = [f"host-{index}.githubusercontent.com" for index in range(6)]
    assert c.auto_hosts("rec-a", [], refused, [], base) == refused[:5]


def test_a_name_under_an_approved_pattern_is_usable_as_the_pattern(tmp_path):
    c = check(tmp_path)
    rows = [row("*.dl.example", "rec-a"), row("own.org", "rec-a")]
    assert c.usable("rec-a", ["abc.dl.example", "own.org", "no.org"], rows, c.base_patterns()) == [
        "*.dl.example", "own.org"]  # fmt: skip


def test_needs_says_why_and_how_each_host_stands(tmp_path):
    c = check(tmp_path)
    got = c.needs("rec-a", ["zenodo.org", "own.org"], ["own.org", "wait.org"], [row("own.org", "rec-a")],
                  c.base_patterns())  # fmt: skip
    assert [(n["host"], n["why"], n["state"]) for n in got] == [
        ("own.org", ["record", "refused"], "dataset"), ("wait.org", ["refused"], "waiting"),
        ("zenodo.org", ["record"], "base")]  # fmt: skip
    assert got[0]["approval"]["by"] == "page" and got[1]["approval"] is None


def test_needs_leaves_out_the_package_hosts_which_every_dataset_reaches(tmp_path):
    """A package host is on no dataset's Hosts card: the base scope approves it for every dataset."""
    c = check(tmp_path)
    named = list(c.for_records({"rec-a": record("https://data.example.org/f.zip")}))
    assert "pypi.org" in named
    assert [entry["host"] for entry in c.needs("rec-a", named, ["pypi.org"], [], c.base_patterns())] == [
        "data.example.org"]  # fmt: skip
    assert c.usable("rec-a", ["pypi.org"], [], c.base_patterns()) == ["pypi.org"]


def test_a_narrower_pattern_is_not_approved_by_a_broader_row(tmp_path):
    c = check(tmp_path)
    rows = [row("*.dl.example", "rec-a"), row("*.sys.example")]
    assert c.approved_as("*.x.dl.example", "rec-a", rows, c.base_patterns()) is None
    assert c.approved_as("*.x.sys.example", "rec-a", rows, c.base_patterns()) is None


def test_usable_gives_the_pattern_unless_the_datasets_own_exact_row_approves_the_name(tmp_path):
    c = check(tmp_path)
    base = c.base_patterns()
    pattern = row("*.dl.example", "rec-a")
    assert c.usable("rec-a", ["x.dl.example"], [pattern, row("x.dl.example", "rec-b")], base) == ["*.dl.example"]
    assert c.usable("rec-a", ["x.dl.example"], [pattern, row("x.dl.example", "rec-a", "withdrawn")], base) == [
        "*.dl.example"]  # fmt: skip
    assert c.usable("rec-a", ["x.dl.example"], [pattern, row("x.dl.example", "rec-a")], base) == ["x.dl.example"]
    assert c.usable("rec-a", ["x.fam.example"], [row("*.fam.example")], base) == ["*.fam.example"]


@pytest.mark.parametrize("record", ["rec-a", ""], ids=["for-the-dataset", "for-all"])
def test_a_pattern_row_approves_its_own_domain(tmp_path, record):
    """The policy holds an approved pattern's bare domain beside it, and a job given the pattern is given the domain
    for csub: a dataset that needs the domain has it once the pattern is approved for it, as the row's scope says."""
    c = check(tmp_path)
    base = c.base_patterns()
    rows = [row("*.d.example", record)]
    scope = "dataset" if record else "system"
    assert c.approved_as("d.example", "rec-a", rows, base) == scope
    assert c.usable("rec-a", ["d.example", "x.d.example"], rows, base) == ["*.d.example", "d.example"]
    got = {entry["host"]: entry for entry in c.needs("rec-a", ["d.example"], ["*.d.example"], rows, base)}
    assert (got["d.example"]["state"], got["d.example"]["approval"]["host"]) == (scope, "*.d.example")
    # another dataset has the domain only through a row for all
    assert c.approved_as("d.example", "rec-b", rows, base) == (None if record else "system")
    assert c.usable("rec-b", ["d.example"], rows, base) == ([] if record else ["d.example"])
    assert c.approved_as("e.d.example", "rec-a", [row("*.x.d.example", record)], base) is None  # no parent of it


def test_automatic_approval_leaves_the_domain_of_a_withdrawn_pattern_to_a_person(tmp_path):
    c = check(tmp_path)
    rows = [row("*.d.example", "rec-a", "withdrawn")]
    assert c.auto_hosts("rec-a", ["d.example"], [], rows, c.base_patterns()) == []
    assert c.auto_hosts("rec-a", ["d.example"], [], [], c.base_patterns()) == ["d.example"]
    got = c.needs("rec-a", ["d.example"], [], rows, c.base_patterns())
    assert (got[0]["state"], got[0]["approval"]["host"]) == ("waiting", "*.d.example")


def test_needs_gives_the_system_row_when_the_dataset_has_none_and_an_approved_row_before_a_withdrawn_one(tmp_path):
    c = check(tmp_path)
    base = c.base_patterns()
    got = c.needs("rec-a", ["sys.org"], [], [row("sys.org", "", "approved")], base)
    assert (got[0]["state"], got[0]["approval"]["record"]) == ("system", "")
    rows = [row("x.dl.example", "rec-a", "withdrawn"), row("*.dl.example", "rec-a")]
    got = c.needs("rec-a", ["x.dl.example"], [], rows, base)
    assert (got[0]["state"], got[0]["approval"]["host"]) == ("dataset", "*.dl.example")


def test_needs_gives_the_row_that_makes_each_state(tmp_path):
    """The system's row for a host approved for all even when the dataset has its own, the dataset's row for one
    approved for it, no row for the base policy, and the dataset's newest withdrawn row for one that waits."""
    c = check(tmp_path)
    rows = [row("sys.org"), row("sys.org", "rec-a"), row("own.org", "", "withdrawn"), row("own.org", "rec-a"),
            row("zenodo.org", "rec-a"), {**row("x.dl.example", "rec-a", "withdrawn"), "at": "2026-12-02"},
            {**row("*.dl.example", "rec-a", "withdrawn"), "at": "2026-12-01"}]  # fmt: skip
    got = c.needs("rec-a", ["sys.org", "own.org", "zenodo.org", "x.dl.example"], [], rows, c.base_patterns())
    approvals = {entry["host"]: (entry["state"], entry["approval"]) for entry in got}
    assert approvals["sys.org"] == ("system", rows[0])
    assert approvals["own.org"] == ("dataset", rows[3])
    assert approvals["zenodo.org"] == ("base", None)
    assert approvals["x.dl.example"] == ("waiting", rows[5])


def test_the_upgrade_gives_each_approval_to_the_datasets_it_was_made_for():
    lines = [
        {"host": "a.org", "at": "t1", "by": "kr", "kind": "dataset", "number": 1},
        {"host": "b.org", "at": "t2", "by": "kr", "kind": "prep", "number": 7},
        {"host": "c.org", "at": "t3", "by": "kr", "kind": "dataset", "number": 1},
        {"host": RAW_GITHUB, "at": "t4", "by": "kr", "kind": "dataset", "number": 1},
    ]
    needed = {"a.org": ["rec-a", "rec-new"], "b.org": ["rec-a", "rec-b", "rec-c"], "c.org": ["rec-new"],
              RAW_GITHUB: ["rec-a", "rec-b"]}  # fmt: skip

    def members(kind, number):
        return {("dataset", 1): ["rec-a"], ("prep", 7): ["rec-b", "rec-x"]}[kind, number]

    rows = upgrade_rows(lines, {"rec-a": [RAW_GITHUB]}, needed, members, started={"rec-a", "rec-b"})
    assert sorted((r["host"], r["record"]) for r in rows) == [
        ("a.org", "rec-a"), ("b.org", "rec-a"), ("b.org", "rec-b"), (RAW_GITHUB, "rec-a")]  # fmt: skip
    assert all(r["record"] and r["state"] == "approved" for r in rows)
    assert next(r for r in rows if r["host"] == "b.org" and r["record"] == "rec-b")["number"] == 7
    raw = next(r for r in rows if r["host"] == RAW_GITHUB)
    assert (raw["by"], raw["at"], raw["kind"]) == ("kr", "t4", "dataset")


def test_the_upgrade_keeps_the_first_line_and_a_raw_github_entry_with_no_line_is_the_pages():
    lines = [
        {"host": "a.org", "at": "t1", "by": "first", "kind": "dataset", "number": 1},
        {"host": "a.org", "at": "t5", "by": "second", "kind": "dataset", "number": 1},
    ]
    rows = upgrade_rows(lines, {"rec-a": [RAW_GITHUB]}, {"a.org": ["rec-a"]}, lambda kind, number: ["rec-a"], set())
    assert [(r["host"], r["by"], r["at"]) for r in rows] == [("a.org", "first", "t1"), (RAW_GITHUB, "page", "t5")]


def test_the_upgrade_gives_a_dataset_no_name_its_jobs_were_not_given():
    """A dataset whose needs fold into a pattern gets an old line's name under that pattern only when its own record
    or refusals hold the name: its jobs were given that name, and no other."""
    lines = [{"host": "y.dl.example.org", "at": "t1", "by": "kr", "kind": "dataset", "number": 1}]
    needed = {"*.dl.example.org": ["rec-c", "rec-d"]}
    named = {"rec-c": ["z.dl.example.org", "*.dl.example.org"], "rec-d": ["y.dl.example.org", "*.dl.example.org"]}
    rows = upgrade_rows(lines, {}, needed, lambda kind, number: ["rec-a"], {"rec-c", "rec-d"}, named=named)
    assert [(row["host"], row["record"]) for row in rows] == [("y.dl.example.org", "rec-d")]


def gated(plain: HostCheck) -> HostCheck:
    """The check of an installation whose agents go through a gateway at gateway.example.org."""
    return replace(plain, gateway="gateway.example.org")


def test_the_gateways_host_and_the_vendors_are_never_approved(tmp_path):
    plain = check(tmp_path)
    hosts = gated(plain)
    assert hosts.never_approved("gateway.example.org") == "is the model gateway's host"
    assert hosts.never_approved("*.example.org") == "covers the model gateway's host"
    assert hosts.never_approved("example.org") == "covers the model gateway's host"
    assert hosts.never_approved("api.openai.com") == "is a model vendor's host"
    assert hosts.never_approved("*.anthropic.com") == "covers a model vendor's host"
    assert hosts.never_approved("data.example.org") is None  # beside the gateway, not above it
    for host in ("gateway.example.org", "api.openai.com", "example.org"):
        assert plain.never_approved(host) is None  # an installation with no gateway


def test_no_row_makes_the_gateways_host_usable_for_a_dataset(tmp_path):
    plain = check(tmp_path)
    hosts = gated(plain)
    base = hosts.base_patterns()
    for rows in ([row("gateway.example.org", "")], [row("*.example.org", "")], [row("gateway.example.org", "rec")]):
        assert hosts.usable("rec", ["gateway.example.org"], rows, base) == []
    # a name that would be given as a pattern over the gateway's host is not given either
    assert hosts.usable("rec", ["data.example.org"], [row("*.example.org", "")], base) == []
    assert hosts.usable("rec", ["data.example.org"], [row("data.example.org", "")], base) == ["data.example.org"]
    assert plain.usable("rec", ["gateway.example.org"], [row("gateway.example.org", "")], base) == [
        "gateway.example.org"
    ]


def test_the_gateways_host_is_missing_for_nobody(tmp_path):
    hosts = gated(check(tmp_path))
    assert hosts.missing({"gateway.example.org": ["rec"], "data.example.org": ["rec"]}, []) == {
        "data.example.org": ["rec"]
    }


def test_from_config_closes_the_model_hosts_only_with_a_gateway(tmp_path):
    gateway = {"url": "https://gateway.example.org", "key_file": "/keys/mia/key", "claude_code": "/programs/cc/claude"}
    closed = HostCheck.from_config(make_cfg(tmp_path, gateway=gateway)).closed_hosts
    assert closed == ("gateway.example.org", *VENDOR_HOSTS)
    assert HostCheck.from_config(make_cfg(tmp_path)).closed_hosts == ()
