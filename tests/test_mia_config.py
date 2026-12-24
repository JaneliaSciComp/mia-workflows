import pytest
from mia_helpers import make_cfg
from pydantic import ValidationError

from mia_core.config import PROJECT_DIR
from mia_data.config import load_config


def test_defaults(tmp_path):
    c = make_cfg(tmp_path)
    assert c.crops.size == 256


@pytest.mark.parametrize(
    "override",
    [
        {"paths": {"state_dir": "{tmp}/work/s"}},
        {"limits": {"max_pr_revisions": 0}},
    ],
)
def test_rejected(tmp_path, override):
    override = {
        k: {a: (b.replace("{tmp}", str(tmp_path)) if isinstance(b, str) else b) for a, b in v.items()}
        for k, v in override.items()
    }
    with pytest.raises(ValidationError):
        make_cfg(tmp_path, **override)


@pytest.mark.parametrize("key, value", [("allow_hosts", ["x.example.org"]), ("extra_mounts", ["/data:ro"])])
def test_rejects_autodev_only_agent_settings(tmp_path, key, value):
    with pytest.raises(ValidationError, match=f"agent.{key} is not used by mia-data"):
        make_cfg(tmp_path, agent={key: value})


def test_via_proxy_env_override(monkeypatch):
    monkeypatch.setenv("MIA_DATA_TEMPORAL_VIA_PROXY", "1")
    assert load_config(PROJECT_DIR / "mia.yaml.example", service="mia-data").temporal.via_https_proxy is True


def test_roots_take_a_path_or_a_path_with_browse_url(tmp_path):
    c = make_cfg(
        tmp_path,
        paths={
            "work_root": {"path": str(tmp_path / "w"), "url": "https://fg.example/browse/w/"},
            "storage_root": str(tmp_path / "crops"),
        },
    )
    assert c.paths.work_root == (tmp_path / "w").resolve() and c.paths.storage_root == (tmp_path / "crops").resolve()
    assert c.paths.link(c.paths.work_root / "issue-5" / "round x") == "https://fg.example/browse/w/issue-5/round%20x"
    assert c.paths.link(c.paths.work_root) == "https://fg.example/browse/w"
    assert c.paths.link(c.paths.storage_root / "ds") is None  # no url for that root
    assert c.paths.link(tmp_path / "elsewhere") is None
    assert not hasattr(c, "storage")


def test_load_config_by_service_name(tmp_path, monkeypatch):
    (tmp_path / "harness").mkdir()
    (tmp_path / "mia.yaml").write_text(
        "github: {auth: token, catalog_repo: o/c, snippets_repo: o/s}\n"
        f"paths: {{state_root: {tmp_path}/state, work_root: {tmp_path}/w, storage_root: {tmp_path}/s, local_root: {tmp_path}/local}}\n"
        f"harness: {{dir: {tmp_path}/harness}}\nservice: {{url: http://svc:1, token_file: {tmp_path}/tok}}\n"
        "services:\n  mia-data: {app: mia-data, github: {data_repo: o/d}}\n"
    )
    cfg = load_config(tmp_path / "mia.yaml", service="mia-data")
    assert cfg.github.data_repo == "o/d" and cfg.paths.state_dir == tmp_path / "state/mia-data"
    assert cfg.paths.local_root == tmp_path / "local" and cfg.service.token_file == tmp_path / "tok"


@pytest.mark.parametrize("block, namespace", [("", "mia-data"), (", temporal: {namespace: ns}", "ns")])
def test_namespace_defaults_to_the_app_under_a_shared_temporal_section(tmp_path, monkeypatch, block, namespace):
    (tmp_path / "harness").mkdir()
    (tmp_path / "mia.yaml").write_text(
        "github: {auth: token, catalog_repo: o/c, snippets_repo: o/s}\ntemporal: {address: t:7233}\n"
        f"paths: {{state_root: {tmp_path}/state, work_root: {tmp_path}/w, storage_root: {tmp_path}/s}}\n"
        f"harness: {{dir: {tmp_path}/harness}}\n"
        f"services:\n  mia-data: {{app: mia-data, github: {{data_repo: o/d}}{block}}}\n"
    )
    monkeypatch.delenv("TEMPORAL_ADDRESS", raising=False)
    cfg = load_config(tmp_path / "mia.yaml", service="mia-data")
    assert cfg.temporal.namespace == namespace and cfg.temporal.address == "t:7233"


def test_local_root_and_service_are_optional(tmp_path):
    cfg = make_cfg(tmp_path, paths={"local_root": None})
    assert cfg.paths.local_root is None and cfg.service is None


def test_local_root_is_kept_as_written_through_a_link(tmp_path):
    """A host whose /opt is a link to var/opt: the worker's sandbox has no such link, so a local_root followed
    through it names a directory the sandbox binds elsewhere, and the worker's locks land on a tmpfs of its own."""
    (tmp_path / "var" / "opt").mkdir(parents=True)
    (tmp_path / "opt").symlink_to("var/opt")
    cfg = make_cfg(tmp_path, paths={"local_root": str(tmp_path / "opt" / "x" / ".." / "mia")})
    assert cfg.paths.local_root == tmp_path / "opt" / "mia"


def test_shared_agent_hosts_still_refused_by_mia_data(tmp_path):
    with pytest.raises(ValidationError, match="agent.allow_hosts is not used by mia-data"):
        make_cfg(tmp_path, agent={"allow_hosts": ["pypi.org"]})


def test_evaluate_is_off_by_default(tmp_path):
    assert make_cfg(tmp_path).evaluate.enabled is False


def test_judge_section_loads(tmp_path):
    cfg = make_cfg(tmp_path, judge={"crops": {"mode": "shadow"}})
    assert cfg.judge.crops.mode == "shadow" and cfg.judge.model == "opus"
    # the author's own model is allowed as the judge: a different one is a precaution, not a rule
    assert make_cfg(tmp_path, judge={"crops": {"mode": "shadow"}, "model": "sonnet"}).judge.model == "sonnet"


def test_every_dataset_stage_has_a_rule():
    from mia_data.config import HUMAN_LABELS, PHASES, STAGE_ACTIONS, STAGES

    assert set(STAGE_ACTIONS) == set(STAGES)
    for status, actions in STAGE_ACTIONS.values():
        assert status in PHASES and actions <= {*HUMAN_LABELS, "cancel", "stop"}
    # a verdict, a restart that drops the set under review, or a resume that keeps it
    assert STAGE_ACTIONS["review"] == ("waiting", frozenset({"approve", "reject", "go", "resume", "cancel"}))
    # a resume goes on with a round that stopped or waits for its verdict, and with no other
    resumable = {stage for stage, (_, actions) in STAGE_ACTIONS.items() if "resume" in actions}
    assert resumable == {"failed", "blocked", "cancelled", "review"}
    # a round in progress is cancelled (or, when it cannot answer, stopped) before anything else is asked of its
    # dataset; between a failed round and its re-run a go is taken too: the debugger's own, or a person's who
    # does not wait for it
    # a verdict is taken at review alone; the saved set can be rejected
    assert [stage for stage, (_, actions) in STAGE_ACTIONS.items() if "approve" in actions] == ["review"]
    working = {stage: actions for stage, (status, actions) in STAGE_ACTIONS.items() if status == "working"}
    assert working.pop("debugging") == {"go", "cancel", "stop"}
    assert all(actions == {"cancel", "stop"} for actions in working.values()) and set(working) == {
        "matching",
        "developing",
        "testing",
        "merging",
    }
    assert STAGE_ACTIONS["cancelled"] == ("done", frozenset({"go", "resume", "revoke"}))
    assert STAGE_ACTIONS["done"] == ("done", frozenset({"go", "reject", "revoke"}))
    for stage in ("failed", "blocked"):
        assert STAGE_ACTIONS[stage] == ("stopped", frozenset({"go", "resume", "revoke"}))


def test_a_datasets_row_says_what_holds_of_the_data_and_the_stage_decides_it():
    from mia_data.config import STAGES, dataset_state, round_open, row_state

    # a round is open: working, or waiting at review. Who moves it next is the subject's status, never the row
    for stage in ("matching", "developing", "testing", "review", "merging", "debugging"):
        assert dataset_state(stage, saved=True) == dataset_state(stage, saved=False) == "in-progress"
    for stage in ("failed", "blocked", "cancelled"):  # the round ended, whatever was saved before
        assert dataset_state(stage, saved=True) == "stopped"
    assert dataset_state("done", saved=True) == "prepared" and dataset_state("done", saved=False) == "stopped"
    # a worker on the code of before the rename writes the old word: the stage says which of the two it is
    assert row_state("needs-human", "review") == "in-progress" and row_state("needs-human", "failed") == "stopped"
    assert row_state("needs-human", None) == "stopped" and row_state("prepared", "done") == "prepared"
    # what code asks: is a round open? Review is one (a reject makes its crops again), a stop is not
    assert [stage for stage in STAGES if round_open(stage)] == [
        "matching",
        "developing",
        "testing",
        "review",
        "merging",
        "debugging",
    ]
    assert not round_open(None) and not round_open("no such stage")


def test_host_slots_have_defaults_and_max_is_not_under_start(tmp_path):
    """Spec host-slots §5.7: a host's limit starts at `start` and never passes `max`; the learned limit is shown,
    not enforced, until `adaptive` is on."""
    slots = make_cfg(tmp_path).network.host_slots
    assert (slots.start, slots.max, slots.adaptive) == (3, 12, False)
    with pytest.raises(ValidationError, match=r"max 4.*start 6"):
        make_cfg(tmp_path, network={"host_slots": {"start": 6, "max": 4}})
    assert make_cfg(tmp_path, network={"host_slots": {"start": 6}}).network.host_slots.start == 6


def test_named_judges_need_a_gateway(tmp_path):
    gateway = {"url": "https://gateway.example.org", "key_file": "/k/key", "claude_code": "/c/claude"}
    judges = {"judges": {"astra": {"model": "vendor/gpt"}}}
    with pytest.raises(ValueError, match="judge.judges needs a gateway"):
        make_cfg(tmp_path, judge=judges)
    cfg = make_cfg(tmp_path, gateway=gateway, judge={**judges, "crops": {"mode": "shadow", "by": "astra"}})
    assert cfg.judge.crops.by == "astra" and cfg.gateway.host == "gateway.example.org"
