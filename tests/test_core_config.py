import copy
from pathlib import Path

import pytest
import yaml

from mia_core.config import MANIFEST_ONLY, csub_config, load_service_config, service_config

SHARED = {
    "sandbox_dir": "../agentic-sandbox/scripts",
    "temporal": {"managed": True, "state_dir": "~/.local/state/temporal", "address": "h:7233", "poll_minutes": 3},
    "github": {"auth": "token", "catalog_repo": "o/c", "snippets_repo": "o/s"},
    "paths": {"state_root": "~/.local/state/mia", "work_root": "/w", "storage_root": "/s"},
    "limits": {"job_bytes": 5e9},
    "services": {
        "mia-data": {"app": "mia-data", "github": {"data_repo": "o/d"}, "agent": {"model": "sonnet"}},
        "snippets": {"app": "autodev", "github": {"repo": "o/snips"}},
    },
}


def test_merge_overlays_a_service_section_one_level_deep():
    cfg = service_config(SHARED, "mia-data")
    assert cfg["github"] == {"auth": "token", "catalog_repo": "o/c", "snippets_repo": "o/s", "data_repo": "o/d"}
    assert cfg["agent"] == {"model": "sonnet"} and cfg["limits"] == {"job_bytes": 5e9}
    assert cfg["deployment"] == "mia-data"
    assert not MANIFEST_ONLY & cfg.keys() and "managed" not in cfg["temporal"] and "state_dir" not in cfg["temporal"]
    assert cfg["temporal"]["address"] == "h:7233"


def test_state_dir_comes_from_state_root_and_the_service_name():
    cfg = service_config(SHARED, "snippets")
    assert cfg["paths"]["state_dir"] == "~/.local/state/mia/snippets" and "state_root" not in cfg["paths"]
    explicit = {**SHARED, "paths": {**SHARED["paths"], "state_dir": "/x"}}
    assert service_config(explicit, "snippets")["paths"]["state_dir"] == "/x"


def test_a_service_does_not_see_another_services_sections():
    assert "agent" not in service_config(SHARED, "snippets")


def test_a_buffers_service_learns_where_the_datasets_pipeline_runs():
    manifest = copy.deepcopy(SHARED)
    manifest["services"]["mia-data"]["temporal"] = {"namespace": "data-ns"}
    manifest["services"]["buffers"] = {"app": "mia-buffers", "github": {"buffers_repo": "o/b"}}
    cfg = service_config(manifest, "buffers")
    assert cfg["datasets_pipeline"] == {"namespace": "data-ns", "task_queue": "mia-data"}  # the queue is the name
    assert "datasets_pipeline" not in service_config(manifest, "mia-data")
    # every service's queue (its name) and namespace, for /health: a block's own, else the shared section's, else
    # its application's (the shared section here names none, and the buffers worker then works in `mia-buffers`)
    assert cfg["workers"] == {"mia-data": "data-ns", "snippets": "default", "buffers": "mia-buffers"}
    manifest["temporal"]["namespace"] = "shared-ns"
    assert service_config(manifest, "buffers")["workers"]["buffers"] == "shared-ns"
    del manifest["temporal"]["namespace"]
    del manifest["services"]["mia-data"]["temporal"]  # the datasets pipeline under a shared section with no namespace
    assert service_config(manifest, "buffers")["datasets_pipeline"]["namespace"] == "mia-data"
    bare = {"services": {"buffers": {"app": "mia-buffers"}, "dev": {"app": "autodev"}}}  # no temporal section at all
    assert service_config(bare, "buffers")["workers"] == {"buffers": "mia-buffers", "dev": "default"}
    del manifest["services"]["mia-data"]
    assert "datasets_pipeline" not in service_config(manifest, "buffers")  # no such service: the model's default


def test_service_block_keys_are_sections():
    bad = {**SHARED, "services": {"x": {"app": "autodev", "deployment": "y"}}}
    with pytest.raises(ValueError, match=r"services\.x\.deployment"):
        service_config(bad, "x")


def test_host_is_manifest_only():
    manifest = {**SHARED, "host": "prod1", "services": {"x": {"app": "autodev"}}}
    assert "host" not in service_config(manifest, "x")


@pytest.mark.parametrize("services, message", [({}, "no service 'x'"), ({"x": {"github": {}}}, "needs app")])
def test_missing_service_or_app(services, message):
    with pytest.raises(ValueError, match=message):
        service_config({**SHARED, "services": services}, "x")


@pytest.mark.parametrize(
    "override, message",
    [
        ({"github": "foo"}, "github: the shared section must be a mapping"),
        ({"paths": {**SHARED["paths"], "state_root": None}}, "paths.state_root must be a path string"),
    ],
)
def test_malformed_shared_sections_raise_value_error(override, message):
    with pytest.raises(ValueError, match=message):
        service_config({**SHARED, **override}, "mia-data")


def test_the_input_is_not_mutated():
    before = copy.deepcopy(SHARED)
    service_config(SHARED, "mia-data")
    assert SHARED == before


def test_load_service_config_reads_mia_config_env(tmp_path, monkeypatch):
    (tmp_path / "mia.yaml").write_text(yaml.safe_dump(SHARED))
    monkeypatch.setenv("MIA_CONFIG", str(tmp_path / "mia.yaml"))
    assert load_service_config("mia-data")["deployment"] == "mia-data"
    with pytest.raises(SystemExit, match="no service 'nope'"):
        load_service_config("nope")
    with pytest.raises(SystemExit, match="not found"):
        load_service_config("mia-data", tmp_path / "missing.yaml")
    monkeypatch.setenv("MIA_SERVICE", "snippets")
    assert load_service_config()["deployment"] == "snippets"
    monkeypatch.delenv("MIA_SERVICE")
    with pytest.raises(SystemExit, match="no service is named"):
        load_service_config()


@pytest.mark.parametrize(
    "service, module, attr, expected",
    [
        ("autodev", "autodev.config", "github.repo", "JaneliaSciComp/mia-workflows"),
        ("snippets", "autodev.config", "github.repo", "JaneliaSciComp/mia-snippets"),
        ("mia-data", "mia_data.config", "github.data_repo", "JaneliaSciComp/mia-workflow-data"),
        ("mia-buffers", "mia_buffers.config", "github.buffers_repo", "JaneliaSciComp/mia-buffers"),
    ],
)
def test_example_mia_yaml_loads_every_service(service, module, attr, expected, monkeypatch):
    import importlib

    from mia_core.config import PROJECT_DIR

    for name in ("TEMPORAL_ADDRESS", "MIA_SERVICE"):
        monkeypatch.delenv(name, raising=False)
    cfg = importlib.import_module(module).load_config(PROJECT_DIR / "mia.yaml.example", service=service)
    section, field = attr.split(".")
    assert getattr(getattr(cfg, section), field) == expected
    assert cfg.deployment == service and cfg.paths.state_dir.name == service
    labels = {"autodev": "autodev:go", "snippets": "snippets:go", "mia-data": "data:go", "mia-buffers": "buffer:go"}
    assert cfg.label("go") == labels[service]


def test_service_token_file_is_absolute(tmp_path):
    from tests.mia_helpers import make_cfg

    cfg = make_cfg(tmp_path, service={"url": "http://svc.example.org:8765", "token_file": "~/x"})
    assert cfg.service.token_file.is_absolute()
    # every application reads the token through the shared model: `~` is expanded for all of them (autodev too)
    from mia_core.config import ServiceCfg

    shared = ServiceCfg(url="http://svc.example.org:8765", token_file="~/.config/mia/service-token")
    assert shared.token_file == Path.home() / ".config/mia/service-token"


def test_links_to_the_page_start_with_the_public_url_when_one_is_set():
    from mia_core.config import ServiceCfg

    assert ServiceCfg(url="http://svc.example.org:8765/").page_url == "http://svc.example.org:8765"
    behind_proxy = ServiceCfg(url="http://svc.example.org:8765", public_url="https://svc.example.org/")
    assert (behind_proxy.url, behind_proxy.page_url) == ("http://svc.example.org:8765", "https://svc.example.org")


def test_service_url_needs_an_explicit_port():
    from pydantic import ValidationError

    from mia_core.config import ServiceCfg

    assert ServiceCfg(url="http://svc.example.org:8765").url == "http://svc.example.org:8765"
    with pytest.raises(ValidationError, match="service.url needs an explicit port"):
        ServiceCfg(url="http://svc.example.org")


def test_autonomy_defaults_and_caps():
    from mia_core.config import AutonomyCfg

    cfg = AutonomyCfg()
    assert (cfg.pause, cfg.quarantine_days) == (False, 30)
    assert cfg.caps() == {
        "max_usd": 100,
        "max_fetch_bytes": 500e9,
        "max_jobs": 200,
        "max_concurrent_jobs": 20,
        "max_days": 14,
    }


def test_pause_is_a_text_edit_that_keeps_comments(tmp_path):
    from mia_core.autonomy import paused, set_pause

    manifest = tmp_path / "mia.yaml"
    manifest.write_text("temporal:\n  address: localhost:7233   # keep me\nservices: {}\n")
    assert paused(manifest) is False
    set_pause(manifest, True)
    assert paused(manifest) is True and "# keep me" in manifest.read_text()
    assert manifest.read_text().endswith("autonomy:\n  pause: true\n")
    set_pause(manifest, False)
    assert paused(manifest) is False and manifest.read_text().count("autonomy:") == 1
    manifest.write_text(
        "autonomy:                 # the switches\n  quarantine_days: 30\n  pause: false  # mia pause flips this\n"
        "services: {}\n"
    )
    set_pause(manifest, True)
    text = manifest.read_text()
    assert paused(manifest) is True and "# the switches" in text and "# mia pause flips this" in text
    assert "quarantine_days: 30" in text and text.count("pause:") == 1
    assert paused(tmp_path / "missing.yaml") is False


def test_set_pause_edits_the_file_a_release_links_to_and_keeps_its_inode(tmp_path):
    """A release's mia.yaml is a link to the installation's copy, and a worker's sandbox binds that copy as one
    file: a pause written by rename would replace the link and never reach the worker."""
    from mia_core.autonomy import paused, set_pause

    shared = tmp_path / "mia.yaml"
    shared.write_text("autonomy:\n  pause: false   # lifted\nhost: here\n")
    link = tmp_path / "release" / "mia.yaml"
    link.parent.mkdir()
    link.symlink_to("../mia.yaml")
    inode = shared.stat().st_ino
    with shared.open() as held:  # what a process that opened the file before the edit reads afterwards
        set_pause(link, True)
        assert "pause: true   # lifted" in held.read()
    assert link.is_symlink() and paused(shared) and shared.stat().st_ino == inode
    set_pause(link, False)  # the shorter text leaves nothing of the longer one behind
    assert shared.read_text() == "autonomy:\n  pause: false   # lifted\nhost: here\n"


def test_set_pause_survives_blank_lines_comments_and_a_nested_pause(tmp_path):
    from mia_core.autonomy import paused, set_pause

    manifest = tmp_path / "mia.yaml"
    manifest.write_text("autonomy:\n  quarantine_days: 30\n\n  pause: false\nservices: {}\n")
    set_pause(manifest, True)
    assert paused(manifest) is True and manifest.read_text().count("pause:") == 1
    manifest.write_text("autonomy:\n  root:\n    max_usd: 100\n# operator switch\n  pause: false\nservices: {}\n")
    set_pause(manifest, True)
    assert (
        paused(manifest) is True
        and manifest.read_text().count("pause:") == 1
        and "# operator switch" in manifest.read_text()
    )
    manifest.write_text("autonomy:\n  root:\n    pause: false\nservices: {}\n")  # a nested key is not the switch
    set_pause(manifest, True)
    text = manifest.read_text()
    assert paused(manifest) is True and "    pause: false" in text and "  pause: true" in text


def test_judge_cfg_defaults_and_enabled_gates():
    from mia_core.config import JudgeCfg

    cfg = JudgeCfg()
    assert cfg.model == "opus" and cfg.max_budget_usd == 2.0 and cfg.min_confidence == 0.6
    assert cfg.crops.mode == "off" and cfg.review.mode == "off" and cfg.crops.max_reworks == 1
    assert cfg.enabled_gates() == frozenset()
    assert JudgeCfg(crops={"mode": "shadow"}).on_gates() == frozenset({"crops"})
    assert JudgeCfg(crops={"mode": "shadow"}).enabled_gates() == frozenset()  # shadow authorizes nothing
    assert JudgeCfg(crops={"mode": "active"}).enabled_gates() == frozenset({"crops"})
    with pytest.raises(ValueError, match="judge.review.mode"):  # nothing grants on the review judge: it would lie
        JudgeCfg(review={"mode": "active"})


def test_gate_mode_takes_yamls_bare_off():
    from mia_core.config import GateCfg

    assert GateCfg(mode=False).mode == "off"  # `mode: off` in YAML is False


def test_csub_policy_dir_defaults_beside_the_state_root(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path))
    with_root = csub_config({"paths": {"state_root": "/x/state"}})
    assert with_root.policy_dir == Path("/x/state/csub")
    assert with_root.base_policy == tmp_path / ".config/csub/broker.toml"
    assert csub_config({}).policy_dir == tmp_path / ".local/state/csub"
    explicit = csub_config({"paths": {"state_root": "/x/state"}, "csub": {"policy_dir": "~/p", "base_policy": "~/b"}})
    assert explicit.policy_dir == tmp_path / "p" and explicit.base_policy == tmp_path / "b"


def test_csub_defaults_to_a_local_broker(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path))
    cfg = csub_config({})
    assert cfg.broker == "local" and cfg.ssh_host is None and cfg.run_dir is None
    assert cfg.ssh_key == tmp_path / ".ssh/csub_ed25519"


def test_csub_relay_carries_the_ssh_settings_and_the_run_dir(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path))
    cfg = csub_config(
        {
            "csub": {
                "broker": "relay",
                "ssh_host": "submit.example.org",
                "ssh_user": "svc",
                "ssh_key": "~/.ssh/other",
                "run_dir": "/opt/mia/run",
            }
        }
    )
    assert cfg.broker == "relay" and cfg.ssh_host == "submit.example.org" and cfg.ssh_user == "svc"
    assert cfg.ssh_key == tmp_path / ".ssh/other" and cfg.run_dir == Path("/opt/mia/run")


def test_csub_relay_needs_a_submit_host():
    with pytest.raises(ValueError, match="csub.ssh_host: required when csub.broker is relay"):
        csub_config({"csub": {"broker": "relay"}})


def test_every_service_receives_the_csub_block():
    manifest = {**SHARED, "csub": {"policy_dir": "/h/p"}}
    assert service_config(manifest, "mia-data")["csub"] == service_config(manifest, "snippets")["csub"]
    assert service_config(manifest, "snippets")["csub"]["policy_dir"] == "/h/p"


def test_a_buffers_service_learns_where_the_snippets_service_keeps_its_job_records():
    # the service that runs autodev on the snippets repo, when it works under a root of its own
    manifest = copy.deepcopy(SHARED)
    manifest["services"]["buffers"] = {"app": "mia-buffers"}
    manifest["services"]["dev"] = {"app": "autodev", "github": {"repo": "o/code"}, "paths": {"work_root": "/dev"}}
    assert "snippets_paths" not in service_config(manifest, "buffers")  # no service on the snippets repo
    manifest["services"]["snippets"] = {"app": "autodev", "github": {"repo": "o/s"}}
    assert "snippets_paths" not in service_config(manifest, "buffers")  # it works under the shared root
    manifest["services"]["snippets"]["paths"] = {"work_root": "/snips"}
    assert service_config(manifest, "buffers")["snippets_paths"]["work_root"] == "/snips"
    assert "snippets_paths" not in service_config(manifest, "mia-data")


def test_max_suspect_in_a_config_is_refused_with_a_sentence():
    import pytest
    from pydantic import ValidationError

    from mia_core.config import GateCfg

    with pytest.raises(ValidationError, match="max_suspect is gone"):
        GateCfg.model_validate({"mode": "active", "max_suspect": 3})
    assert GateCfg.model_validate({"mode": "active", "max_reworks": 3}).max_reworks == 3


GATEWAY = {"url": "https://gateway.example.org", "key_file": "~/k/key", "claude_code": "/opt/cc/claude"}


def test_gateway_block():
    from mia_core.config import GatewayCfg

    cfg = GatewayCfg(**GATEWAY)
    assert cfg.host == "gateway.example.org"
    assert cfg.key_file.is_absolute() and "~" not in str(cfg.key_file)
    assert GatewayCfg(**{**GATEWAY, "url": "https://Gateway.Example.org:8443/"}).host == "gateway.example.org"


@pytest.mark.parametrize(
    "bad",
    [
        {"url": "http://gateway.example.org"},  # not https
        {"url": "https://gateway.example.org/v1"},  # a path: the routes are appended by their users
        {"url": "https://10.0.0.5"},  # an IP address
        {"claude_code": "/opt/cc/claude-2.1"},  # the file is named `claude`: its directory joins PATH
    ],
)
def test_gateway_block_refused(bad):
    from mia_core.config import GatewayCfg

    with pytest.raises(ValueError):
        GatewayCfg(**{**GATEWAY, **bad})


def test_a_service_cannot_set_a_gateway_of_its_own():
    """`mia up` checks the installation's gateway: its key file, its program, the models it lists. A worker
    with another one would run on what nobody checked."""
    manifest = {"gateway": GATEWAY, "services": {"mia-data": {"app": "mia-data", "gateway": {"url": "https://x.org"}}}}
    with pytest.raises(ValueError, match=r"services\.mia-data\.gateway"):
        service_config(manifest, "mia-data")
    del manifest["services"]["mia-data"]["gateway"]
    assert service_config(manifest, "mia-data")["gateway"] == GATEWAY


def test_booked():
    from mia_core.config import AutonomyCfg

    autonomy = AutonomyCfg(price_factor=0.5)
    assert autonomy.booked(None) is None and autonomy.booked(2.0) == 1.0


def test_only_the_config_multiplies_by_the_price_factor():
    from mia_core.config import PROJECT_DIR

    for module in ("mia_data/activities.py", "mia_buffers/sweep.py", "autodev/activities.py"):
        assert ".price_factor" not in (PROJECT_DIR / module).read_text(), module


def test_named_judges_and_who_judges_the_crops():
    from mia_core.config import JudgeCfg

    cfg = JudgeCfg(judges={"astra": {"model": "vendor/gpt"}}, crops={"mode": "shadow", "by": "astra"})
    assert cfg.judges["astra"].model == "vendor/gpt" and cfg.crops.by == "astra"
    assert JudgeCfg().judges == {} and JudgeCfg().crops.by is None
    with pytest.raises(ValueError, match="judge.crops.by 'astra' is not one of judge.judges"):
        JudgeCfg(crops={"by": "astra"})
    with pytest.raises(ValueError, match="judge.review.by"):  # the review judge reads a checkout: a Claude Code job
        JudgeCfg(judges={"astra": {"model": "vendor/gpt"}}, review={"by": "astra"})
    with pytest.raises(ValueError):  # an entry sets the model and nothing else
        JudgeCfg(judges={"astra": {"model": "vendor/gpt", "max_budget_usd": 9}})
    for name in ("current", "Astra", "a b", ""):  # `current` names the judge of the block itself
        with pytest.raises(ValueError, match="judge.judges"):
            JudgeCfg(judges={name: {"model": "vendor/gpt"}})
