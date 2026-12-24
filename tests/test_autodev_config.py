from pathlib import Path

import pytest
import yaml
from autodev_helpers import make_cfg

from autodev.config import PROJECT_DIR, load_config

EXAMPLE = PROJECT_DIR / "mia.yaml.example"


def test_example_loads_and_derives_names():
    cfg = load_config(EXAMPLE, service="autodev")
    assert cfg.github.auth == "token"
    assert cfg.label("go") == "autodev:go"
    assert cfg.branch(12) == "autodev/issue-12"
    assert cfg.workflow_id(12) == "autodev/JaneliaSciComp/mia-workflows/issue-12"
    assert cfg.marker("handled review-3") == "<!-- autodev: handled review-3 -->"
    assert cfg.marker_prefix == "<!-- autodev:"
    assert cfg.git_url == "https://github.com/JaneliaSciComp/mia-workflows.git"
    assert cfg.repo_slug == "JaneliaSciComp__mia-workflows"


def test_app_auth_requires_key_settings(tmp_path):
    p = tmp_path / "mia.yaml"
    shared = {"github": {"repo": "o/r", "auth": "app"}, "paths": {"work_root": str(tmp_path)}}
    p.write_text(yaml.safe_dump({**shared, "services": {"autodev": {"app": "autodev"}}}))
    with pytest.raises(SystemExit, match="app_id"):
        load_config(p, service="autodev")


def test_deployment_name_is_restricted(tmp_path):
    with pytest.raises(ValueError, match="deployment"):
        make_cfg(tmp_path, deployment="Auto Dev")


@pytest.mark.parametrize(
    "agent",
    [
        {"extra_mounts": ["tools:ro"]},
        {"extra_mounts": ["~/tools:ro"]},
        {"extra_mounts": ["/tools"]},
        {"extra_mounts": ["/tools:rw"]},
        {"extra_mounts": ["{state}:ro"]},
        {"extra_mounts": ["{state}/sub:ro"]},
        {"extra_mounts": ["{tmp}:ro"]},
        {"extra_mounts": ["{tmp}/tok:ro"]},
    ],
)
def test_agent_constraints_rejected(tmp_path, agent):
    sub = {"state": str(tmp_path / "state"), "tmp": str(tmp_path)}
    agent = {k: [v.format(**sub) for v in vs] for k, vs in agent.items()}
    with pytest.raises(ValueError):
        make_cfg(tmp_path, github={"token_file": str(tmp_path / "tok")}, agent=agent)


@pytest.mark.parametrize("evidence", ["evidence", "{state}", "{state}/sub", "{tmp}"])
def test_an_evidence_dir_is_absolute_and_apart_from_what_the_agent_must_not_see(tmp_path, evidence):
    evidence = evidence.format(state=str(tmp_path / "state"), tmp=str(tmp_path))
    with pytest.raises(ValueError, match="evidence_root"):
        make_cfg(tmp_path, github={"token_file": str(tmp_path / "tok")}, agent={"evidence_dir": evidence})
    paths = {"state_dir": str(tmp_path / "state"), "work_root": str(tmp_path / "work"), "evidence_root": evidence}
    with pytest.raises(ValueError, match="evidence_root"):
        make_cfg(tmp_path, github={"token_file": str(tmp_path / "tok")}, paths=paths)


def test_agent_evidence_dir_is_the_old_name_of_evidence_root(tmp_path):
    paths = {"state_dir": str(tmp_path / "state"), "work_root": str(tmp_path / "work")}
    assert make_cfg(tmp_path).paths.evidence_root == (tmp_path / "work/_evidence").resolve()
    assert make_cfg(tmp_path, agent={"evidence_dir": "/work/_evidence"}).paths.evidence_root == Path("/work/_evidence")
    same = make_cfg(tmp_path, agent={"evidence_dir": "/e"}, paths={**paths, "evidence_root": "/e"})
    assert same.paths.evidence(4) == Path("/e/issue-4")
    with pytest.raises(ValueError, match="evidence_dir"):
        make_cfg(tmp_path, agent={"evidence_dir": "/e"}, paths={**paths, "evidence_root": "/f"})


def test_agent_constraints_allow_safe_values(tmp_path):
    assert make_cfg(tmp_path, agent={"evidence_dir": "/work/_evidence"}).agent.evidence_dir == Path("/work/_evidence")
    make_cfg(tmp_path, agent={"allow_hosts": ["pypi.org", "notgithub.com"], "extra_mounts": ["/tools:ro"]})


def test_paths_are_canonical(tmp_path):
    """csub rejects non-canonical mounts, and the round dir is a mount: resolve symlinks once, in config."""
    for name in ("work", "state", "tools"):
        (tmp_path / f"real-{name}").mkdir()
        (tmp_path / f"link-{name}").symlink_to(tmp_path / f"real-{name}")
    cfg = make_cfg(
        tmp_path,
        agent={"extra_mounts": [f"{tmp_path}/link-tools/../link-tools:ro"]},
        paths={"state_dir": str(tmp_path / "link-state"), "work_root": str(tmp_path / "link-work")},
    )
    assert cfg.paths.work_root == (tmp_path / "real-work").resolve()
    assert cfg.paths.state_dir == (tmp_path / "real-state").resolve()
    assert cfg.agent.extra_mounts == [f"{(tmp_path / 'real-tools').resolve()}:ro"]


def test_env_override_into_an_empty_section(tmp_path, monkeypatch):
    p = tmp_path / "mia.yaml"
    p.write_text(
        f"github: {{repo: o/r}}\npaths: {{work_root: {tmp_path}}}\ntemporal:\nservices: {{autodev: {{app: autodev}}}}\n"
    )
    monkeypatch.setenv("TEMPORAL_ADDRESS", "example:7233")
    assert load_config(p, service="autodev").temporal.address == "example:7233"


def test_trusted_bots_take_the_app_slug_and_add_the_bot_suffix(tmp_path):
    assert make_cfg(tmp_path, github={"trusted_bots": ["x[bot]", "y"]}).github.trusted_bots == ["x[bot]", "y[bot]"]
    with pytest.raises(ValueError, match="trusted_bots"):
        make_cfg(tmp_path, github={"trusted_bots": ["bad slug!"]})


def test_max_budget_must_be_positive(tmp_path):
    with pytest.raises(ValueError, match="max_budget_usd"):
        make_cfg(tmp_path, agent={"max_budget_usd": 0})


MIA_YAML = """
temporal: {address: h:7233}
github: {auth: token}
paths: {state_root: ~/mia-state, work_root: /w}
services:
  snippets: {app: autodev, github: {repo: o/snips}, agent: {model: sonnet}}
  mia-data: {app: mia-data, github: {data_repo: o/d}}
"""


def test_load_config_from_a_mia_yaml_service(tmp_path, monkeypatch):
    (tmp_path / "mia.yaml").write_text(MIA_YAML)
    monkeypatch.setenv("MIA_SERVICE", "snippets")
    monkeypatch.setenv("MIA_CONFIG", str(tmp_path / "mia.yaml"))
    monkeypatch.setenv("TEMPORAL_ADDRESS", "env:1")
    cfg = load_config()
    assert cfg.deployment == "snippets" and cfg.github.repo == "o/snips" and cfg.temporal.address == "env:1"
    assert cfg.paths.state_dir == (Path("~/mia-state").expanduser() / "snippets").resolve()


def test_state_dir_from_state_root_is_expanded(tmp_path, monkeypatch):
    (tmp_path / "mia.yaml").write_text(MIA_YAML.replace("~/mia-state", "rel/state"))
    monkeypatch.chdir(tmp_path)
    cfg = load_config(tmp_path / "mia.yaml", service="snippets")
    assert cfg.paths.state_dir.is_absolute() and cfg.paths.state_dir.name == "snippets"


def test_judge_section_loads(tmp_path):
    cfg = make_cfg(tmp_path, judge={"review": {"mode": "shadow"}})
    assert cfg.judge.review.mode == "shadow" and cfg.judge.model == "opus"
    assert make_cfg(tmp_path, judge={"review": {"mode": "shadow"}, "model": "sonnet"}).judge.model == "sonnet"


GATEWAY = {"url": "https://gateway.example.org", "key_file": "/k/key", "claude_code": "/c/claude"}


def test_a_gateway_makes_the_agents_budget_required(tmp_path):
    with pytest.raises(ValueError, match="agent.max_budget_usd"):
        make_cfg(tmp_path, gateway=GATEWAY)
    assert make_cfg(tmp_path, gateway=GATEWAY, agent={"max_budget_usd": 5}).gateway.host == "gateway.example.org"
    assert make_cfg(tmp_path).gateway is None


def test_no_key_is_taken_from_the_workers_environment():
    from autodev.config import AgentCfg

    assert "api_key_env" not in AgentCfg.model_fields
