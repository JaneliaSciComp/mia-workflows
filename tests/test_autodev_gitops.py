import subprocess
from types import SimpleNamespace

import pytest
from autodev_helpers import GIT_ID, agent_commit, make_origin, run_git

from autodev import gitops
from autodev.gitops import GitError, Mirror, ProtectedPathError, RejectedBundleError, SecretInCommitError

URL = "https://github.com/o/r.git"


@pytest.fixture(autouse=True)
def hermetic_git(monkeypatch):
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", "/dev/null")
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")


@pytest.fixture
def setup(tmp_path):
    origin = make_origin(tmp_path)
    m = Mirror(tmp_path / "state" / "mirror.git", str(origin))
    m.sync()
    ws = tmp_path / "work" / "round-1"
    base = m.workspace(ws, "main", "autodev/issue-7", URL)
    return origin, m, ws, base


def test_round_trip_pushes_agent_commits(setup):
    origin, m, ws, base = setup
    assert run_git("rev-parse", "--abbrev-ref", "HEAD", cwd=ws / "repo") == "autodev/issue-7"
    assert run_git("remote", "get-url", "origin", cwd=ws / "repo") == URL
    head = agent_commit(ws / "repo", "feature.txt", "x\n", base)
    got = m.publish(ws / "result.bundle", base, "autodev/issue-7", "refs/autodev/7/k-r1", [".github/"], force=True)
    assert got == head
    assert run_git("rev-parse", "refs/heads/autodev/issue-7", cwd=origin) == head


def test_a_mirror_cloned_from_another_repository_follows_the_configured_one(tmp_path):
    """The dev installation's mirror was a clone of the repository its snippets repo was forked from: a round
    asked it for a commit of the fork and got `not a tree object`."""
    upstream = make_origin(tmp_path / "upstream")
    path = tmp_path / "state" / "mirror.git"
    Mirror(path, str(upstream)).sync()
    fork = tmp_path / "fork.git"
    run_git("clone", "-q", "--bare", str(upstream), str(fork), cwd=tmp_path)
    work = tmp_path / "work"
    run_git("clone", "-q", *GIT_ID, str(fork), str(work), cwd=tmp_path)
    head = agent_commit(work, "only-in-the-fork.txt", "x\n", run_git("rev-parse", "HEAD", cwd=work))
    run_git("push", "-q", "origin", "HEAD:refs/heads/main", cwd=work)
    Mirror(path, str(fork)).sync()
    assert run_git("rev-parse", "refs/heads/main", cwd=path) == head


def test_workspace_commits_as_the_configured_author(tmp_path):
    author = ("bot[bot]", "1+bot[bot]@users.noreply.github.com")
    m = Mirror(tmp_path / "mirror.git", str(make_origin(tmp_path)), author=author)
    m.sync()
    m.workspace(tmp_path / "ws", "main", "autodev/issue-7", URL)
    repo = tmp_path / "ws" / "repo"
    assert (run_git("config", "user.name", cwd=repo), run_git("config", "user.email", cwd=repo)) == author


def test_no_bundle_means_no_commits(setup):
    origin, m, ws, base = setup
    assert m.publish(ws / "result.bundle", base, "autodev/issue-7", "refs/autodev/7/k-r1", [], force=True) is None


def test_protected_path_refused_and_nothing_pushed(setup):
    origin, m, ws, base = setup
    agent_commit(ws / "repo", ".github/workflows/ci.yml", "on: [push, pull_request]\n", base)
    with pytest.raises(ProtectedPathError, match="ci.yml"):
        m.publish(ws / "result.bundle", base, "autodev/issue-7", "refs/autodev/7/k-r1", [".github/"], force=True)
    with pytest.raises(subprocess.CalledProcessError):
        run_git("rev-parse", "--verify", "refs/heads/autodev/issue-7", cwd=origin)


def test_commits_must_descend_from_base(setup):
    origin, m, ws, base = setup
    repo = ws / "repo"
    run_git("checkout", "-q", "--orphan", "evil", cwd=repo)
    (repo / "x.txt").write_text("x")
    run_git("add", "-A", cwd=repo)
    run_git("commit", "-qm", "orphan", cwd=repo)
    run_git("bundle", "create", "-q", str(ws / "result.bundle"), "HEAD", cwd=repo)
    with pytest.raises(GitError, match="descend"):
        m.publish(ws / "result.bundle", base, "autodev/issue-7", "refs/autodev/7/k-r1", [], force=True)


def test_workspace_is_independent_of_mirror(setup):
    _, m, ws, _ = setup
    objects = [p for p in (ws / "repo" / ".git" / "objects").rglob("*") if p.is_file()]
    assert objects and all(p.stat().st_nlink == 1 for p in objects)
    assert not (ws / "repo" / ".git" / "objects" / "info" / "alternates").exists()


PUB = ("autodev/issue-7", "refs/autodev/7/k-r1")


def _publish(m, ws, base, protected=(".github/",)):
    return m.publish(ws / "result.bundle", base, PUB[0], PUB[1], list(protected), force=True)


def _assert_refused(origin, m, ws, base, exc=ProtectedPathError):
    with pytest.raises(exc):
        _publish(m, ws, base)
    with pytest.raises(subprocess.CalledProcessError):
        run_git("rev-parse", "--verify", "refs/heads/autodev/issue-7", cwd=origin)
    with pytest.raises(subprocess.CalledProcessError):
        run_git("rev-parse", "--verify", PUB[1], cwd=m.path)


def test_rename_out_of_protected_dir_refused(setup):
    origin, m, ws, base = setup
    repo = ws / "repo"
    run_git("mv", ".github/workflows/ci.yml", "ci.yml", cwd=repo)
    run_git("commit", "-qm", "mv", cwd=repo)
    run_git("bundle", "create", "-q", str(ws / "result.bundle"), f"{base}..HEAD", cwd=repo)
    _assert_refused(origin, m, ws, base)


@pytest.mark.parametrize("name", ['a"b.yml', "a\tb.yml", "caf\u00e9.yml"])
def test_odd_protected_names_refused(setup, name):
    origin, m, ws, base = setup
    agent_commit(ws / "repo", f".github/workflows/{name}", "x\n", base)
    _assert_refused(origin, m, ws, base)


def test_symlink_bundle_refused(setup, tmp_path):
    origin, m, ws, base = setup
    agent_commit(ws / "repo", "f.txt", "y", base)
    real = tmp_path / "real.bundle"
    (ws / "result.bundle").rename(real)
    (ws / "result.bundle").symlink_to(real)
    _assert_refused(origin, m, ws, base, GitError)


def test_gitfile_bundle_refused(setup):
    origin, m, ws, base = setup
    (ws / "result.bundle").write_text(f"gitdir: {ws / 'repo' / '.git'}\n")
    _assert_refused(origin, m, ws, base, GitError)


def test_corrupt_bundle_with_valid_header_is_rejected(setup):
    """Not a transient git failure: retrying cannot fix the agent's bundle."""
    origin, m, ws, base = setup
    (ws / "result.bundle").write_bytes(b"# v2 git bundle\n" + b"\x00garbage" * 100)
    _assert_refused(origin, m, ws, base, RejectedBundleError)


def test_every_worker_git_call_disables_hooks(setup, monkeypatch):
    """The workspace's .git/hooks belong to the agent: no git command of ours may run them."""
    origin, m, ws, base = setup
    calls = []

    def spy(argv, *a, **kw):
        calls.append(argv)
        return subprocess.run(argv, *a, **kw)

    monkeypatch.setattr(gitops, "subprocess", SimpleNamespace(run=spy))  # gitops' calls only, not the test's
    m.sync()
    base = m.workspace(ws, "main", "autodev/issue-7", URL)
    agent_commit(ws / "repo", "f.txt", "x", base)
    _publish(m, ws, base)
    assert len(calls) > 10 and all(c[:3] == ["git", "-c", "core.hooksPath=/dev/null"] for c in calls)


def test_token_never_on_disk_or_in_errors(tmp_path):
    origin = make_origin(tmp_path)
    m = Mirror(tmp_path / "state" / "mirror.git", str(origin), tokens=lambda: "sekrit-token")
    m.sync()
    assert "sekrit-token" not in (m.path / "config").read_text()
    bad = Mirror(tmp_path / "state2" / "mirror.git", str(tmp_path / "nope.git"), tokens=lambda: "sekrit-token")
    with pytest.raises(GitError) as e:
        bad.sync()
    assert "sekrit-token" not in str(e.value)


KEY = "sk-TESTKEY0000000000000000"


def test_a_commit_that_adds_a_key_is_refused_and_nothing_is_pushed(setup):
    origin, m, ws, base = setup
    agent_commit(ws / "repo", "snippets/reader.py", f'TOKEN = "{KEY}"\n', base)
    with pytest.raises(SecretInCommitError, match="snippets/reader.py") as refused:
        _publish(m, ws, base)
    assert KEY not in str(refused.value)
    _assert_refused(origin, m, ws, base, SecretInCommitError)


def test_a_key_added_and_removed_again_is_still_in_what_would_be_pushed(setup):
    origin, m, ws, base = setup
    agent_commit(ws / "repo", "notes.txt", f"{KEY}\n", base)
    agent_commit(ws / "repo", "notes.txt", "nothing\n", base)
    _assert_refused(origin, m, ws, base, SecretInCommitError)


def test_a_key_after_an_escaped_line_break_in_a_json_file_is_refused(setup):
    origin, m, ws, base = setup
    agent_commit(ws / "repo", "notes.json", f'{{"note": "it holds:\\n{KEY}"}}\n', base)
    _assert_refused(origin, m, ws, base, SecretInCommitError)


def test_a_key_in_a_file_git_takes_for_binary_is_refused(setup):
    origin, m, ws, base = setup
    agent_commit(ws / "repo", "model.bin", f"\x00\x01\x02{KEY}\x00\x03", base)
    with pytest.raises(SecretInCommitError, match="model.bin"):
        _publish(m, ws, base)


def test_a_key_in_a_commit_message_is_refused(setup):
    origin, m, ws, base = setup
    repo = ws / "repo"
    (repo / "x.txt").write_text("x")
    run_git("add", "-A", cwd=repo)
    run_git("commit", "-qm", f"fix\n\nran with {KEY}", cwd=repo)
    run_git("bundle", "create", "-q", str(ws / "result.bundle"), f"{base}..HEAD", cwd=repo)
    with pytest.raises(SecretInCommitError, match="a commit message"):
        _publish(m, ws, base)


def test_a_line_that_poses_as_a_diff_header_is_read_as_a_line(setup):
    origin, m, ws, base = setup
    agent_commit(ws / "repo", "notes.txt", f"++ b/{KEY}\n", base)
    with pytest.raises(SecretInCommitError) as refused:
        _publish(m, ws, base)
    assert KEY not in str(refused.value)


def test_a_commit_that_removes_a_key_is_published(tmp_path):
    origin, src = make_origin(tmp_path), tmp_path / "src"
    (src / "old.txt").write_text(f"{KEY}\n")
    run_git("add", "-A", cwd=src)
    run_git(*GIT_ID, "commit", "-qm", "an old file", cwd=src)
    run_git("push", "-q", str(origin), "main", cwd=src)
    m = Mirror(tmp_path / "state" / "mirror.git", str(origin))
    m.sync()
    ws = tmp_path / "work" / "round-1"
    base = m.workspace(ws, "main", "autodev/issue-7", URL)
    head = agent_commit(ws / "repo", "old.txt", "cleaned\n", base)
    assert _publish(m, ws, base) == head


def test_a_commit_whose_text_is_not_utf8_is_read_and_published(setup):
    origin, m, ws, base = setup
    repo = ws / "repo"
    (repo / "latin.txt").write_bytes(b"caf\xe9 \xff\xfe\n")
    run_git("add", "-A", cwd=repo)
    run_git("commit", "-qm", "latin", cwd=repo)
    run_git("bundle", "create", "-q", str(ws / "result.bundle"), f"{base}..HEAD", cwd=repo)
    assert _publish(m, ws, base) == run_git("rev-parse", "HEAD", cwd=repo)
