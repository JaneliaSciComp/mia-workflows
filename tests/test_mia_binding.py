import copy
from pathlib import Path

import pytest
import yaml

from mia_data.binding import check_binding, granted_hosts, hosts, missing_hosts, network_hosts, record_urls
from mia_data.models import Pins
from tests.mia_helpers import make_cfg

REC = yaml.safe_load((Path(__file__).parent / "fixtures/mia/records/bbbc034-hipsc-nuclei-3d.yaml").read_text())
SHA = "37e18f6e" + "0" * 32
ZIP = "https://data.broadinstitute.org/bbbc/BBBC034/"
B = {
    "record": "bbbc034-hipsc-nuclei-3d",
    "record_commit": SHA,
    "snippets_commit": "4c1d",
    "raw": [
        {"snippet": "tiff-zip-member", "urls": [ZIP + "BBBC034_v1_dataset.zip::AICS_12_134_C=2.tif"], "params": {}}
    ],
    "labels": [
        {
            "snippet": "tiff-zip-member",
            "urls": [ZIP + "BBBC034_v1_DatasetGroundTruth.zip::ground_truth_segmented.tif"],
            "params": {},
            "pairs_with": 0,
            "label_key": "manual_gt-nucleus-instance",
            "segmentation_type": "instance",
        }
    ],
    "reasons": ["axes zyx"],
}
NAMES = {"tiff-zip-member"}


def check(b, rec=REC):
    return check_binding(b, rec, NAMES, pins=Pins("bbbc034-hipsc-nuclei-3d", SHA, "4c1d", "h", "e"))


def test_example_binding_passes():
    assert check(copy.deepcopy(B)) == []


@pytest.mark.parametrize(
    "url",
    [
        "https://evil.example.org/x.zip",
        "http://data.broadinstitute.org/x.zip",
        "ftp://data.broadinstitute.org/x.zip",
        "HTTPS://data.broadinstitute.org/x",
    ],
)
def test_bad_urls_rejected(url):
    b = copy.deepcopy(B)
    b["raw"][0]["urls"] = [url]
    assert len(check(b)) == 1


def test_host_compare_is_case_insensitive():
    b = copy.deepcopy(B)
    b["raw"][0]["urls"] = ["https://Data.BroadInstitute.org/bbbc/x.zip"]
    assert check(b) == []


def test_unknown_snippet_record_and_label_fields_rejected():
    b = copy.deepcopy(B)
    b["raw"][0]["snippet"] = "nope"
    b["record"], b["record_commit"] = "other", "f" * 40
    b["labels"][0].update(label_key="../raw", pairs_with=1)  # a path, not a file name
    errs = check(b)
    assert len(errs) == 4 and not any("record_commit" in error for error in errs), errs  # the commit is not checked
    assert check({"record": "x", "raw": []}) and check("not a mapping")


def test_catalog_label_names_accepted():
    for key in ("unknown-cell-labels", "manual_gt-nucleus-instance", "Manual-gt"):
        b = copy.deepcopy(B)
        b["labels"][0]["label_key"] = key
        assert check(b) == [], key


def test_s3_url_rewritten_and_accepted():
    rec = {"data": {"download_url": "s3://janelia-cosem/jrc_hela-2/"}}
    b = copy.deepcopy(B)
    b["raw"][0]["urls"] = ["s3://janelia-cosem/jrc_hela-2/jrc_hela-2.zarr/em/s0"]
    b["labels"] = []
    assert check(b, rec) == []
    assert b["raw"][0]["urls"] == ["https://janelia-cosem.s3.amazonaws.com/jrc_hela-2/jrc_hela-2.zarr/em/s0"]


def test_record_urls_include_sample_and_patterns():
    assert record_urls(REC)[0] == ZIP + "BBBC034_v1_dataset.zip"
    assert len(record_urls(REC)) == 1 + 2 + 2


def test_hosts_are_the_url_hosts_and_the_package_hosts(tmp_path):
    cfg = make_cfg(tmp_path, network={"package_hosts": ["pypi.org"]})
    urls = B["raw"][0]["urls"] + ["s3://bucket/key", "https://DATA.broadinstitute.org/y"]
    assert hosts(urls, cfg) == ["bucket.s3.amazonaws.com", "data.broadinstitute.org", "pypi.org"]
    github = ["https://raw.githubusercontent.com/o/r/x", "https://github.com/o/r", "https://h.example.org/x"]
    assert hosts(github, cfg) == ["h.example.org", "pypi.org"]  # a job's hosts never hold a GitHub one
    assert "raw.githubusercontent.com" in network_hosts(github, cfg.network, raw_github=True)  # approvable
    assert "github.com" not in network_hosts(github, cfg.network, raw_github=True)
    noted = {"hosts": ["cdn.example.org", "raw.githubusercontent.com"], "approved": []}
    allowed = ["*.example.org", "raw.githubusercontent.com"]
    assert granted_hosts(noted, allowed) == ["cdn.example.org"]  # the policy allowing raw GitHub is not enough
    approved = {"hosts": [], "approved": ["raw.githubusercontent.com", "github.com"]}
    assert granted_hosts(approved, allowed) == ["raw.githubusercontent.com"]  # approved for this dataset
    assert granted_hosts(approved, ["*.example.org"]) == []


def test_a_noted_pattern_is_granted_once_the_policy_allows_it_and_its_domain():
    """Incident 2026-12-08: Dropbox names a server per download, so a dataset approved by name was refused the
    next name every round."""
    pattern, name = "*.dl.dropboxusercontent.com", "uc1.dl.dropboxusercontent.com"
    noted = {"hosts": [name, pattern, "*.github.com"], "approved": []}
    assert granted_hosts(noted, [pattern, "dl.dropboxusercontent.com", "*.github.com", "github.com"]) == [name, pattern]
    assert granted_hosts(noted, [pattern]) == [name]  # the pattern without its domain: csub would refuse the job
    assert granted_hosts(noted, []) == []


def test_missing_hosts():
    pats = ["*.huggingface.co", "pypi.org"]
    assert missing_hosts(["cdn-lfs.huggingface.co", "pypi.org", "evil.org"], pats) == ["evil.org"]
