import json
from pathlib import Path
from types import SimpleNamespace

import pytest
from mia_helpers import make_cfg

from mia_data import cli
from mia_data.cli import main


def _run(monkeypatch, tmp_path, argv, **cfg_over):
    cfg = make_cfg(tmp_path, **cfg_over)
    monkeypatch.setattr(cli, "load_config", lambda _: cfg)
    monkeypatch.setattr(cli, "_setup_logging", lambda *a: None)
    return cfg, main(argv)


def _storage(cfg, withdrawn=None):
    for ds, crops in {"ds1": [("a", "tiff-zip"), ("b", "other")], "ds2": [("c", "tiff-zip")]}.items():
        for cid, snip in crops:
            d = cfg.paths.storage_root / ds / cid
            d.mkdir(parents=True)
            (d / "crop.json").write_text(json.dumps({"crop_id": cid, "snippets": [{"name": snip, "commit": "1"}]}))
        (cfg.paths.storage_root / ds / "manifest.json").write_text(
            json.dumps({"crops": [{"crop_id": c, "snippets": [{"name": n}], "withdrawn": False} for c, n in crops]})
        )


def test_crops_by_snippet(monkeypatch, tmp_path, capsys):
    cfg = make_cfg(tmp_path)
    _storage(cfg)
    monkeypatch.setattr(cli, "load_config", lambda _: cfg)
    monkeypatch.setattr(cli, "_setup_logging", lambda *a: None)
    assert main(["crops-by-snippet", "tiff-zip"]) == 0
    assert capsys.readouterr().out.split("\n")[:-1] == ["ds1 a false", "ds2 c false"]
    assert main(["crops-by-snippet", "nope"]) == 0 and capsys.readouterr().out == ""


def test_reindex_marks_withdrawn(monkeypatch, tmp_path, capsys):
    cfg = make_cfg(tmp_path)
    _storage(cfg)
    (cfg.harness.dir / "WITHDRAWN.yaml").write_text("- name: tiff-zip\n  reason: bad\n")
    monkeypatch.setattr(cli, "load_config", lambda _: cfg)
    monkeypatch.setattr(cli, "_setup_logging", lambda *a: None)
    assert main(["reindex", "ds2"]) == 0
    assert capsys.readouterr().out == "ds2: 1 crop(s)\n"
    assert json.loads((cfg.paths.storage_root / "ds2/manifest.json").read_text())["crops"][0]["withdrawn"] is True
    assert json.loads((cfg.paths.storage_root / "ds1/manifest.json").read_text())["crops"][0]["withdrawn"] is False
    assert main(["reindex"]) == 0
    assert capsys.readouterr().out == "ds1: 2 crop(s)\nds2: 1 crop(s)\n"


class _GH:
    def __init__(self, repo, *a, **k):
        self.repo = repo

    async def request(self, method, path):
        if self.repo == "o/snippets":
            raise RuntimeError("404")
        return SimpleNamespace(json=lambda: {"full_name": self.repo})

    async def aclose(self):
        pass


def _fake_env(monkeypatch, hosts, env_allow=("MIA_HARNESS_*",), roots=("/",), queues=None):
    async def client(cfg):
        return SimpleNamespace(workflow_service=SimpleNamespace(describe_namespace=_aw))

    async def _aw(req):
        return None

    async def login(cfg):
        return "bot"

    probe = SimpleNamespace(
        agents=["claude"],
        allowed_hosts=hosts,
        user="u",
        env_allow=list(env_allow),
        allowed_roots=list(roots),
        queues=queues or {"short": {}, "local": {}},
    )
    monkeypatch.setattr(cli, "_lsf_queues", lambda: {"short", "local", "gpu_a100"})
    monkeypatch.setattr(cli, "GitHub", _GH)
    monkeypatch.setattr(cli, "_client", client)
    monkeypatch.setattr(cli, "bot_login", login)
    monkeypatch.setattr("autodev.jobs.csub_client", lambda s: SimpleNamespace(probe=lambda: probe))
    monkeypatch.setattr("mia_data.jobspec.harness_pin", lambda cfg: ("c" * 40, "d" * 64))


def _harness_bin(cfg, mode=0o755):
    b = cfg.harness.dir / "harness" / ".pixi" / "envs" / "default" / "bin" / "python"
    b.parent.mkdir(parents=True)
    b.write_text("#!/bin/sh\n")
    b.chmod(mode)


def test_csub_problems_with_a_gateway_ask_for_no_claude_mode(tmp_path):
    """`mia-data check` on a gateway installation passes with an empty [agents] table, which `mia up` demands,
    and names the gateway's host when the policy does not hold it."""
    for folder in ("state", "work", "storage", "local"):
        (tmp_path / folder).mkdir(exist_ok=True)
    gateway = {
        "url": "https://gateway.example.org",
        "key_file": str(tmp_path / "key/key"),
        "claude_code": str(tmp_path / "program/claude"),
    }
    cfg = make_cfg(tmp_path, gateway=gateway)
    probe = SimpleNamespace(
        agents=[],
        allowed_hosts=["*"],
        env_allow=["MIA_HARNESS_*"],
        allowed_roots=["/"],
        queues={"short": {}},
    )
    assert cli._csub_problems(cfg, probe, None) == []
    probe.allowed_hosts = [*cfg.network.package_hosts]
    assert cli._csub_problems(cfg, probe, None) == ["gateway host not allowed: gateway.example.org (`mia up` adds it)"]
    assert any('agent "claude"' in problem for problem in cli._csub_problems(make_cfg(tmp_path), probe, None))


def test_check_reports_every_row_and_fails_on_one(monkeypatch, tmp_path, capsys):
    _fake_env(monkeypatch, ["*"])
    for d in ("state", "work", "storage", "local"):
        (tmp_path / d).mkdir()
    cfg = make_cfg(tmp_path)
    _harness_bin(cfg)
    monkeypatch.setattr(cli, "load_config", lambda _: cfg)
    monkeypatch.setattr(cli, "_setup_logging", lambda *a: None)
    assert main(["check"]) == 1
    out = capsys.readouterr().out.split("\n")
    assert [line[:3] for line in out[:-1]] == ["BAD", "ok ", "ok ", "ok ", "ok ", "ok ", "ok "]
    assert "github snippets" in out[0] and "RuntimeError" in out[0]
    assert "github data" not in "".join(out)  # nothing reads the data repo: it only names workflows and roots


def test_check_flags_a_package_host_that_is_not_allowed_and_no_data_host(monkeypatch, tmp_path, capsys):
    """A dataset's hosts are approved in the ledger: the check asks the policy for the package hosts alone."""
    _fake_env(monkeypatch, ["files.pythonhosted.org", "conda.anaconda.org", "repo.prefix.dev"])
    monkeypatch.setattr(_GH, "request", lambda self, m, p: _ok(self))
    for d in ("state", "work", "storage"):
        (tmp_path / d).mkdir()
    cfg = make_cfg(tmp_path)
    monkeypatch.setattr(cli, "load_config", lambda _: cfg)
    monkeypatch.setattr(cli, "_setup_logging", lambda *a: None)
    assert main(["check"]) == 1
    out = capsys.readouterr().out
    assert "package host not allowed: pypi.org" in out and "zenodo" not in out


async def _ok(gh):
    return SimpleNamespace(json=lambda: {"full_name": gh.repo})


def test_check_wants_an_installed_harness_env(monkeypatch, tmp_path, capsys):
    _fake_env(monkeypatch, ["*"])
    cfg = make_cfg(tmp_path)
    _harness_bin(cfg, 0o644)
    monkeypatch.setattr(cli, "load_config", lambda _: cfg)
    monkeypatch.setattr(cli, "_setup_logging", lambda *a: None)
    assert main(["check"]) == 1
    pin = next(line for line in capsys.readouterr().out.split("\n") if "harness pin" in line)
    assert pin.startswith("BAD") and "cd harness && pixi install" in pin


def test_check_flags_csub_env_roots_and_home(monkeypatch, tmp_path, capsys):
    _fake_env(monkeypatch, ["*"], env_allow=["MIA_HARNESS_COMMIT"], roots=[str(tmp_path / "work")])
    monkeypatch.setenv("HOME", str(tmp_path))
    cfg = make_cfg(tmp_path)
    monkeypatch.setattr(cli, "load_config", lambda _: cfg)
    monkeypatch.setattr(cli, "_setup_logging", lambda *a: None)
    assert main(["check"]) == 1
    row = next(line for line in capsys.readouterr().out.split("\n") if "csub broker" in line)
    assert row.startswith("BAD") and "MIA_HARNESS_JOB_BYTES" in row and "MIA_HARNESS_COMMIT," not in row
    assert 'add "MIA_HARNESS_*" to env_allow' in row
    assert f'add "{cfg.harness.dir}", "{cfg.paths.storage_root}" to allowed_roots' in row
    assert f"home directory {tmp_path.resolve()}" in row and str(cfg.harness.dir) in row.split("home directory")[1]


def test_check_names_the_transfers_variable(monkeypatch, tmp_path, capsys):
    from mia_data.jobspec import HARNESS_ENV

    _fake_env(monkeypatch, ["*"], env_allow=HARNESS_ENV)
    cfg = make_cfg(tmp_path)
    monkeypatch.setattr(cli, "load_config", lambda _: cfg)
    monkeypatch.setattr(cli, "_setup_logging", lambda *a: None)
    main(["check"])
    row = next(line for line in capsys.readouterr().out.split("\n") if "csub broker" in line)
    assert row.startswith("BAD") and "env not allowed: MIA_HARNESS_TRANSFERS_DIR (" in row


def test_check_flags_policy_queue_lsf_does_not_have(monkeypatch, tmp_path, capsys):
    _fake_env(
        monkeypatch, ["*"], queues={"short": {}, "long": {}, "gpu": {"gpu": True}}
    )  # gpu tables are not LSF names
    cfg = make_cfg(tmp_path)
    monkeypatch.setattr(cli, "load_config", lambda _: cfg)
    monkeypatch.setattr(cli, "_setup_logging", lambda *a: None)
    assert main(["check"]) == 1
    row = next(line for line in capsys.readouterr().out.split("\n") if "csub broker" in line)
    assert (
        row.startswith("BAD")
        and "not an LSF queue: long" in row
        and "gpu" not in row.split("not an LSF queue:")[1].split("(")[0]
    )


def test_help_lists_app_commands(capsys):
    import pytest

    with pytest.raises(SystemExit) as e:
        main(["--help"])
    assert e.value.code == 0
    out = capsys.readouterr().out
    for cmd in ("check", "worker", "test-pr", "schedule"):
        assert cmd in out
    assert "seed" not in out and "init-labels" not in out  # nothing opens or labels a dataset's issue
    assert "restart" not in out and "attach" not in out


def test_check_adds_local_root_and_token_rows_when_configured(monkeypatch, tmp_path, capsys):
    _fake_env(monkeypatch, ["*"])
    for d in ("state", "work", "storage"):
        (tmp_path / d).mkdir()
    (tmp_path / "tok").write_text("t")
    (tmp_path / "tok").chmod(0o600)
    cfg = make_cfg(
        tmp_path,
        paths={"local_root": str(tmp_path / "local")},
        service={"url": "http://svc:1", "token_file": str(tmp_path / "tok")},
    )
    _harness_bin(cfg)
    monkeypatch.setattr(cli, "load_config", lambda path=None, service=None: cfg)
    monkeypatch.setattr(cli, "_setup_logging", lambda *a: None)
    monkeypatch.setattr(cli, "require_local_dir", lambda p: p.mkdir(parents=True, exist_ok=True))
    main(["check"])
    out = capsys.readouterr().out.rstrip("\n").split("\n")
    assert len(out) == 8 and out[6].startswith("ok   local root") and out[7].startswith("ok   service token")


def _kept_round(cfg, issue: int, round_id: str, sha: str, attempt: int = 1, plane: int = 4) -> bytes:
    """A round's crop and verify workspaces and its record, as a round leaves them; returns its crop.json."""
    import hashlib

    import yaml

    round_ws = cfg.paths.work_root / f"issue-{issue}" / round_id
    crop_ws, verify_ws = round_ws / f"crop-{sha}-{attempt}", round_ws / f"verify-{sha}-{attempt}"
    raw = b"rawpng"
    (crop_ws / "crops" / "c1").mkdir(parents=True)
    (crop_ws / "crops" / "c1" / "raw.png").write_bytes(raw)
    (verify_ws / "preview" / "c1").mkdir(parents=True)
    (verify_ws / "preview" / "c1" / "overlay.png").write_bytes(b"ov")
    (verify_ws / "binding.yaml").write_text(
        yaml.safe_dump({"record": "rec-1", "labels": [{"segmentation_type": "instance"}], "reasons": ["guessed"]})
    )
    said = json.dumps({"crop_id": "c1", "plane": {"z": plane, "c": 0}}).encode()
    (crop_ws / "crops" / "c1" / "crop.json").write_bytes(said)
    digests = {"raw.png": hashlib.sha256(raw).hexdigest(), "crop.json": hashlib.sha256(said).hexdigest()}
    (verify_ws / "verify.json").write_text(json.dumps({"crops": [{"crop_id": "c1", "ok": True, "files": digests}]}))
    (cfg.paths.state_dir / "rounds" / round_id).mkdir(parents=True, exist_ok=True)
    (cfg.paths.state_dir / "rounds" / round_id / "record.yaml").write_text(
        yaml.safe_dump({"imaging": {"modality": ["fluorescence"]}})
    )
    return said


def _verdict(ref: str, verdict: str, by: str, at: float, kind: str = "crop_set", **more) -> dict:
    from mia_core.judge import policy

    return policy.new_assessment(
        gate="crops", subject_kind=kind, subject_ref=ref, verdict=verdict, by=by, at=at, **more
    )


def _collecting(monkeypatch, tmp_path, rows, **more):
    """The collector's configuration, with a registry that answers `rows`, the newest first, and takes every
    reservation (`cfg.booked`: what was reserved and settled)."""
    cfg = make_cfg(tmp_path, service={"url": "http://svc:8765", "token_file": None}, **more)
    monkeypatch.setattr(cli, "load_config", lambda _: cfg)
    monkeypatch.setattr(cli, "_setup_logging", lambda *a: None)
    booked = []
    fake = SimpleNamespace(
        assessments=lambda **kw: sorted(rows, key=lambda row: row["at"], reverse=True),
        reserve=lambda root, key, kind, usd, caps, hosts, record, waiter: (
            booked.append(("reserve", root, key, kind, usd, record)) or {"ok": True}
        ),
        settle=lambda root, key, usd=None, fetched_bytes=0: booked.append(("settle", root, key, usd)) or {},
    )
    monkeypatch.setattr("mia_core.registry.Registry.from_config", classmethod(lambda cls, service: fake))
    object.__setattr__(cfg, "booked", booked)
    object.__setattr__(cfg, "registry", fake)
    return cfg


def test_collect_judge_set(monkeypatch, tmp_path, capsys):
    import yaml

    sha = "a" * 40
    ref = f"i7-e11:i7-e11-{sha[:12]}"
    rows = [
        _verdict(ref, "reject", "human:a", 10.0),
        _verdict(ref, "approve", "human:b", 20.0),
        _verdict(ref, "approve", "judge", 21.0),
        _verdict("i8-e12:i8-e12-bbbbbbbbbbbb", "approve", "human:a", 30.0),
    ]
    cfg = _collecting(monkeypatch, tmp_path, rows)
    said = _kept_round(cfg, 7, "i7-e11", sha)
    assert main(["collect-judge-set", "first"]) == 0
    out = capsys.readouterr().out
    item = cfg.paths.judge_set("first") / f"i7-e11_i7-e11-{sha[:12]}"
    expected = json.loads((item / "expected.json").read_text())
    assert expected["verdict"] == "approve" and expected["by"] == "human:b"  # the newest human verdict
    assert expected["category"] == "fluorescence/instance" and expected["dataset"] == 7
    assert (item / "evidence" / "c1" / "raw.png").read_bytes() == b"rawpng" and (
        item / "evidence" / "c1" / "overlay.png"
    ).exists()
    assert "reasons" not in yaml.safe_load((item / "evidence" / "binding.yaml").read_text())
    assert (item / "evidence" / "c1" / "crop.json").read_bytes() == said
    assert (
        (item / "evidence" / "question.md").read_text().endswith("# The crops in this set\n\n- `c1`: plane z=4 c=0\n")
    )
    assert str(tmp_path) not in (item / "evidence" / "verify.json").read_text()
    assert "skipped i8-e12:i8-e12-bbbbbbbbbbbb" in out
    assert "1 items in" in out and "0 rejected by a person, 1 with a person's verdict, of 1 datasets" in out

    # the set a resumed round made at the same commit: its id ends -a<attempt>, its workspaces with the attempt
    round_ws = cfg.paths.work_root / "issue-7" / "i7-e11"
    (round_ws / f"crop-{sha}-1").rename(round_ws / f"crop-{sha}-2")
    (round_ws / f"verify-{sha}-1").rename(round_ws / f"verify-{sha}-2")
    again = f"i7-e11:i7-e11-{sha[:12]}-a2"
    rows.append(_verdict(again, "reject", "human:a", 40.0))
    assert main(["collect-judge-set", "again"]) == 0
    kept = cfg.paths.judge_set("again") / again.replace(":", "_") / "expected.json"
    assert json.loads(kept.read_text())["by"] == "human:a"
    with pytest.raises(SystemExit):  # a set is a name the layout places, never a path
        main(["collect-judge-set", str(tmp_path / "elsewhere")])


def test_a_set_of_the_newest_judged_sets_says_what_the_live_judge_said_then(monkeypatch, tmp_path, capsys):
    from mia_core.judge.evidence import evidence_digest
    from mia_core.judge.request import presented_digest

    refs = {n: f"i{n}-e1{n}:i{n}-e1{n}-{str(n) * 12}" for n in (5, 6, 7)}
    rows = [_verdict(refs[n], "approve", "judge", 10.0 * n, confidence=0.8, model="vendor/m") for n in (5, 6, 7)]
    rows.append(_verdict(refs[7], "reject", "human:a", 99.0))
    rows.append(_verdict(refs[5], "approve", "human:a", 98.0))
    cfg = _collecting(monkeypatch, tmp_path, rows)
    for n in (5, 6, 7):
        _kept_round(cfg, n, f"i{n}-e1{n}", str(n) * 40, plane=n)
    assert main(["collect-judge-set", "probe", "--judged", "3"]) == 0
    capsys.readouterr()
    digest = evidence_digest(cfg.paths.judge_set("probe") / refs[6].replace(":", "_"))
    rows[1]["evidence_digest"], rows[2]["evidence_digest"] = digest, "0" * 64  # 6: this evidence; 7: another

    assert main(["collect-judge-set", "newest", "--judged", "2"]) == 0
    out = capsys.readouterr().out
    made = cfg.paths.judge_set("newest")
    assert sorted(item.name for item in made.iterdir()) == sorted(refs[n].replace(":", "_") for n in (6, 7))
    six, seven = (json.loads((made / refs[n].replace(":", "_") / "expected.json").read_text()) for n in (6, 7))
    assert six["verdict"] is None and six["by"] is None and seven["verdict"] == "reject"
    assert six["judged_then"] == {"verdict": "approve", "confidence": 0.8, "model": "vendor/m", "at": rows[1]["at"]}
    assert "judged_then" not in seven  # the live judge saw other evidence of that set
    assert six["evidence_digest"] == digest and len(seven["evidence_digest"]) == 64
    assert six["presented_digest"] == presented_digest(made / refs[6].replace(":", "_") / "evidence")
    assert "2 items in" in out and "1 rejected by a person, 1 with a person's verdict, of 2 datasets" in out

    # a verdict a person gave the item is not lost when the set is collected again
    kept = made / refs[6].replace(":", "_") / "expected.json"
    kept.write_text(json.dumps({**six, "verdict": "approve", "by": "human:expect", "at": 123.0}))
    assert main(["collect-judge-set", "newest", "--judged", "2"]) == 0
    again = json.loads(kept.read_text())
    assert (again["verdict"], again["by"], again["at"]) == ("approve", "human:expect", 123.0)
    assert again["judged_then"]["verdict"] == "approve"


FINDING = "the overlay is shifted by a row"


def test_a_persons_verdict_on_a_snippet_pr_head_is_the_verdict_on_its_crop_set(monkeypatch, tmp_path, capsys):
    """The crops of a new snippet are judged on its pull request's head: the person's verdict is recorded on the
    head, the crop judge's on the crop set made from it."""
    ref = "i5-e15:i5-e15-" + "5" * 12
    rows = [_verdict(ref, "approve", "judge", 10.0), _verdict("5" * 40, "reject", "human:a", 20.0, kind="pr_head")]
    cfg = _collecting(monkeypatch, tmp_path, rows)
    _kept_round(cfg, 5, "i5-e15", "5" * 40, plane=5)
    assert main(["collect-judge-set", "heads"]) == 0
    assert "1 items" in capsys.readouterr().out
    expected = json.loads((cfg.paths.judge_set("heads") / ref.replace(":", "_") / "expected.json").read_text())
    assert (expected["verdict"], expected["by"], expected["subject"]) == ("reject", "human:a", ref)
    assert main(["collect-judge-set", "newest", "--judged", "1"]) == 0
    assert "1 rejected by a person" in capsys.readouterr().out


def _judge_set(monkeypatch, tmp_path):
    """A set `first` of two kept rounds, one with a person's reject, and a cluster to run judges on it. Returns
    the configuration, each item's name, the set's directory and the cluster."""
    import subprocess

    from test_autodev_agent import FakeCsub

    refs = {n: f"i{n}-e1{n}:i{n}-e1{n}-{str(n) * 12}" for n in (5, 6)}
    names = {n: ref.replace(":", "_") for n, ref in refs.items()}
    rows = [_verdict(refs[n], "approve", "judge", 10.0 * n) for n in (5, 6)]
    rows.append(_verdict(refs[5], "reject", "human:a", 99.0))
    gateway = {"url": "https://gateway.example.org", "key_file": "/k/key", "claude_code": "/c/claude"}
    cfg = _collecting(monkeypatch, tmp_path, rows, gateway=gateway, judge={"judges": {"astra": {"model": "vendor/a"}}})
    harness = cfg.harness.dir
    (harness / "harness").mkdir()
    (harness / "harness" / "pixi.lock").write_text("lock v1\n")
    (harness / "harness" / "src" / "mia_harness").mkdir(parents=True)
    (harness / "harness" / "src" / "mia_harness" / "cli.py").write_text("def main(): return 0\n")
    for command in (["init", "-q", "-b", "main"], ["add", "-A"], ["commit", "-qm", "harness"]):
        identity = ["-c", "user.name=t", "-c", "user.email=t@example.org"]
        subprocess.run(["git", *identity, *command], cwd=harness, check=True)
    for n in (5, 6):
        _kept_round(cfg, n, f"i{n}-e1{n}", str(n) * 40, plane=n)
    assert main(["collect-judge-set", "first", "--judged", "2"]) == 0

    class Judging(FakeCsub):
        """A cluster whose judge jobs end at once: the program's judge rejects, Claude Code's approves."""

        held: list = []

        def submit(self, spec):
            workspace, named = Path(spec["cwd"]), "judge_request.py" in spec["command"]
            self.held.append(sorted(path.name for path in workspace.iterdir()))
            crop = {"item": "c1", "severity": "bad" if named else "ok", "note": FINDING if named else ""}
            answer = {"verdict": "reject" if named else "approve", "confidence": 0.9, "findings": [crop]}
            said = {"type": "result", "result": json.dumps(answer), "total_cost_usd": 0.5, "modelUsage": {"m-1": {}}}
            if self.states[0] == "DONE":  # a job that failed wrote no answer
                (workspace / "claude.json").write_text(json.dumps(said))
            return super().submit(spec)

    fake = Judging()
    monkeypatch.setattr("autodev.jobs.csub_client", lambda session: fake)
    return cfg, names, cfg.paths.judge_set("first"), fake


def test_a_run_whose_job_failed_is_no_answer_of_the_judge_and_is_made_again(monkeypatch, tmp_path, capsys):
    """A gateway that is down ends a judge's job with an error. That is no abstention of the judge."""
    _cfg, _names, set_dir, fake = _judge_set(monkeypatch, tmp_path)
    fake.states = ["EXIT"]
    capsys.readouterr()
    assert main(["judge-compare", "first", "--judge", "astra"]) == 1
    out = capsys.readouterr().out
    assert out.count("\tastra\tnot run: its job ended EXIT (judge-runs/first/") == 2
    assert not list(set_dir.glob("*/run-astra.json")) and "| astra |" not in (set_dir / "report.md").read_text()
    fake.states = ["DONE"]
    assert main(["judge-compare", "first", "--judge", "astra"]) == 0  # as other jobs than the two that failed
    assert "2 runs due of 2" in capsys.readouterr().out and len(fake.submitted) == 4
    assert len(list(set_dir.glob("*/run-astra.json"))) == 2 and not list(set_dir.glob("*/failed-*.json"))
    assert len({spec["cwd"] for spec in fake.submitted}) == 4


def test_a_judges_answer_is_said_only_of_an_item_a_person_gave_a_verdict(monkeypatch, tmp_path, capsys):
    """Whoever gives the next verdict with `--expect` has read no judge's answer on that item."""
    _cfg, names, _set_dir, _fake = _judge_set(monkeypatch, tmp_path)
    capsys.readouterr()
    assert main(["judge-compare", "first", "--judge", "astra"]) == 0
    lines = capsys.readouterr().out.splitlines()
    assert f"{names[5]}\tastra\treject\t$0.50\t" in "\n".join(lines)
    assert [line.split("\t")[2] for line in lines if line.startswith(f"{names[6]}\t")] == ["kept"]


def test_judge_compare_runs_what_is_due_as_jobs_and_keeps_the_answers(monkeypatch, tmp_path, capsys):
    cfg, names, set_dir, fake = _judge_set(monkeypatch, tmp_path)
    capsys.readouterr()
    assert main(["judge-compare", "first", "--judge", "current", "--judge", "astra"]) == 0
    out = capsys.readouterr().out
    assert len(fake.submitted) == 4 and "4 runs due of 4" in out
    assert sorted(fake.held) == [["evidence"]] * 2 + [["evidence", "judge_request.py"]] * 2
    for spec in fake.submitted:  # a run's job is given its own workspace and nothing of the set
        assert str(cfg.paths.work_root / "judge-runs" / "first") in spec["cwd"]
        assert not any(str(set_dir) in mount["path"] for mount in spec["mounts"])
        assert spec["allow_hosts"] == ["gateway.example.org"] and spec["agent"] is None  # through the gateway
    kept = {judge: json.loads((set_dir / names[5] / f"run-{judge}.json").read_text()) for judge in ("current", "astra")}
    assert (kept["current"]["verdict"], kept["astra"]["verdict"]) == ("approve", "reject")
    assert kept["astra"]["fingerprint"]["model"] == "vendor/a" and kept["astra"]["model"] == "m-1"
    assert kept["astra"]["cost_usd"] == 0.5 and kept["astra"]["job"].startswith("judge-runs/first/")
    reserved = [entry for entry in cfg.booked if entry[0] == "reserve"]
    settled = [entry for entry in cfg.booked if entry[0] == "settle"]
    assert len(reserved) == len(settled) == 4 and {entry[1] for entry in cfg.booked} == {"judge-set:first"}
    assert all(entry[3] == "judge" and entry[4] == cfg.autonomy.booked(cfg.judge.max_budget_usd) for entry in reserved)
    assert all(entry[3] == cfg.autonomy.booked(0.5) for entry in settled)
    report = (set_dir / "report.md").read_text()
    assert report in out and "## Each judge" in report and "| astra | all | 2 of 2 datasets | 1 of 1 |" in report
    assert FINDING in report  # on the item a person gave a verdict, and on no other
    assert report.count(FINDING) == 1 and f"{set_dir / names[6]}/evidence" in report

    assert main(["judge-compare", "first", "--judge", "current", "--judge", "astra"]) == 0  # nothing is due
    assert len(fake.submitted) == 4 and "0 runs due of 4" in capsys.readouterr().out
    assert main(["judge-compare", "first", "--judge", "astra", "--again"]) == 0
    assert len(fake.submitted) == 6
    capsys.readouterr()

    # a person's verdict on the item nobody looked at: its evidence is named, and no judge's answer
    assert main(["judge-compare", "first", "--expect", names[6], "approve"]) == 0
    out = capsys.readouterr().out
    expected = json.loads((set_dir / names[6] / "expected.json").read_text())
    assert expected["verdict"] == "approve" and expected["by"] == "human:judge-compare"
    assert f"{set_dir / names[6]}/evidence" in out and FINDING not in out and "reject" not in out
    assert (set_dir / "report.md").read_text().count(FINDING) == 2  # the report was made again

    assert main(["judge-compare", "first", "--judge", "nobody"]) == 1
    assert "nobody" in capsys.readouterr().err and len(fake.submitted) == 6
    assert main(["judge-compare", "first", "--expect", "no-such-item", "approve"]) == 1
    assert main(["judge-compare", "empty", "--judge", "current"]) == 1
    cfg.registry.reserve = lambda *asked: {"ok": False, "reason": "the root's cap is spent"}
    assert main(["judge-compare", "first", "--judge", "astra", "--again"]) == 1
    assert "not run: the root's cap is spent" in capsys.readouterr().out and len(fake.submitted) == 6


def test_only_the_catalogs_writer_gets_tokens_of_the_catalogs_installation(tmp_path, monkeypatch):
    monkeypatch.setattr(cli, "token_fn", lambda cfg: "shared")
    monkeypatch.setattr(cli, "repo_token_fn", lambda cfg, repo: f"for {repo}")
    cfg = make_cfg(tmp_path)
    assert cli._catalog_writer(cfg) is None
    cfg.github.catalog_fixes = True
    writer = cli._catalog_writer(cfg)
    assert (writer.repo, writer._token_fn) == ("o/catalog", "for o/catalog")
    assert [client._token_fn for client in cli._github_clients(cfg)] == ["shared"] * 3  # reads need no installation
