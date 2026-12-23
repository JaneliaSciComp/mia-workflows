import pytest
from pydantic import ValidationError

from autodev.config import PROJECT_DIR
from mia_ops import manifest as manifest_module
from mia_ops.manifest import Manifest, load_manifest

SERVICES = {"autodev": {"app": "autodev"}, "mia-data": {"app": "mia-data"}}
PATH = PROJECT_DIR / "mia.yaml"  # where a manifest built here says it was read from; no test reads it


def test_example_manifest_loads():
    m = load_manifest(PROJECT_DIR / "mia.yaml.example")
    assert list(m.services) == ["autodev", "snippets", "mia-data", "mia-buffers"] and m.temporal.managed is True
    assert m.services["snippets"].app == "autodev"
    assert m.path == PROJECT_DIR / "mia.yaml.example"


def test_service_blocks_carry_their_sections():
    m = Manifest(path=PATH, services={"aa": {"app": "autodev", "github": {"repo": "o/r"}}})
    assert m.services["aa"].model_extra == {"github": {"repo": "o/r"}}


def test_omitted_temporal_section_means_external():
    assert Manifest(path=PATH, services=SERVICES).temporal.managed is False


def test_paths_resolve_against_the_repo():
    m = Manifest(path=PATH, services=SERVICES)
    assert m.sandbox_dir == (PROJECT_DIR / "../agentic-sandbox/scripts").resolve()
    assert m.temporal.state_dir.is_absolute() and "~" not in str(m.temporal.state_dir)


@pytest.mark.parametrize(
    "services, message",
    [
        ({}, "at least one"),
        ({"temporal": {"app": "autodev"}}, "implicit"),
        ({"Bad.Name": {"app": "autodev"}}, "Bad.Name"),
        ({"aa": {"app": "nope"}}, "nope"),
    ],
)
def test_rejects(services, message):
    with pytest.raises(ValidationError, match=message):
        Manifest(path=PATH, services=services)


def test_load_manifest_missing_file_exits(tmp_path):
    with pytest.raises(SystemExit, match="not found"):
        load_manifest(tmp_path / "mia.yaml")


def test_load_manifest_invalid_file_exits(tmp_path):
    (tmp_path / "mia.yaml").write_text("services: {}\n")
    with pytest.raises(SystemExit, match="at least one"):
        load_manifest(tmp_path / "mia.yaml")


def test_load_manifest_reads_mia_config_env(tmp_path, monkeypatch):
    p = tmp_path / "m.yaml"
    p.write_text("services:\n  autodev: {app: autodev}\n")
    monkeypatch.setenv("MIA_CONFIG", str(p))
    assert load_manifest().path == p


def test_load_manifest_resolves_a_relative_path(tmp_path, monkeypatch):
    (tmp_path / "m.yaml").write_text("services:\n  autodev: {app: autodev}\n")
    monkeypatch.chdir(tmp_path)
    m = load_manifest("m.yaml")
    assert m.path.is_absolute() and m.path == (tmp_path / "m.yaml").resolve()


def test_manifest_carries_the_csub_paths(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path))
    path = tmp_path / "mia.yaml"
    path.write_text("paths: {state_root: /x/state}\ncsub: {base_policy: ~/b.toml}\nservices: {aa: {app: autodev}}\n")
    manifest = load_manifest(path)
    assert manifest.csub.base_policy == tmp_path / "b.toml"
    assert str(manifest.csub.policy_dir) == "/x/state/csub"


def write_host_manifest(tmp_path, host: str):
    path = tmp_path / "mia.yaml"
    path.write_text(f"host: {host}\nservices:\n  autodev: {{app: autodev}}\n")
    return path


@pytest.mark.parametrize("hostname", ["prod1", "prod1.example.org"])
def test_host_matches_this_host_by_its_first_label(tmp_path, monkeypatch, hostname):
    monkeypatch.setattr(manifest_module.socket, "gethostname", lambda: hostname)
    assert load_manifest(write_host_manifest(tmp_path, "prod1")).host == "prod1"


def test_host_of_another_host_is_refused(tmp_path, monkeypatch):
    monkeypatch.setattr(manifest_module.socket, "gethostname", lambda: "dev1.example.org")
    with pytest.raises(SystemExit, match="is for host prod1; this is dev1"):
        load_manifest(write_host_manifest(tmp_path, "prod1"))
