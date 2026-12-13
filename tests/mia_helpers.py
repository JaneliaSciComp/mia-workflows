"""Shared helpers for mia_data tests."""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

import httpx

from autodev.github import GitHubError
from mia_core.registry import Registry
from mia_data.config import Config


def make_cfg(tmp_path: Path, **overrides) -> Config:
    harness = tmp_path / "harness"
    harness.mkdir(exist_ok=True)
    (tmp_path / "local" / "locks").mkdir(parents=True, exist_ok=True)  # `mia up` makes it before a worker starts
    data = {
        "github": {"data_repo": "o/data", "snippets_repo": "o/snippets", "catalog_repo": "o/catalog"},
        "paths": {
            "state_dir": str(tmp_path / "state"),
            "work_root": str(tmp_path / "work"),
            "storage_root": str(tmp_path / "storage"),
            "local_root": str(tmp_path / "local"),
        },
        "harness": {"dir": str(harness)},
    }
    for k, v in overrides.items():
        data[k] = {**data[k], **v} if isinstance(v, dict) and isinstance(data.get(k), dict) else v
    return Config(**data)


class FakeGH:
    """The GitHub calls the activities make, in memory."""

    def __init__(self, repo, files=None, issues=None, refs=None, prs=None):
        self.repo, self.files, self.issues, self.refs = repo, files or {}, issues or {}, refs or {}
        self.prs = prs or {}  # PR number -> heads, one per get_pr call (the last one repeats)
        self.comments, self.created, self.gets, self.puts, self.removed, self.posted = {}, [], [], [], [], []
        # what a test of writes looks at: branches made, (branch, path, message) per commit, pull requests by number
        self.branches, self.commits, self.pulls, self.failing = [], [], {}, None

    def fail_next(self, call):
        """Make the next call of the write named `call` fail as GitHub would."""
        self.failing = call

    def _may_fail(self, call):
        if self.failing == call:
            self.failing = None
            raise GitHubError(f"{call} failed", 502)

    async def branch_from(self, branch, base):
        if branch in self.branches:
            return False
        self.branches.append(branch)
        self.files.update({(path, branch): content for (path, ref), content in list(self.files.items()) if ref == base})
        return True

    async def put_file(self, path, content, branch, message):
        self._may_fail("put_file")
        if self.files.get((path, branch)) == content:
            return False
        self.files[(path, branch)] = content
        self.commits.append((branch, path, message))
        return True

    async def create_pr(self, title, body, head, base):
        self._may_fail("create_pr")
        number = 12 + len(self.pulls)
        url = f"https://github.com/{self.repo}/pull/{number}"
        fields = {"title": title, "body": body, "head": head, "state": "open", "merged_at": None, "html_url": url}
        self.pulls[number] = {"number": number, **fields}
        return self.pulls[number]

    def tokens(self):
        return "tok"

    async def get_file(self, path, ref):
        self.gets.append((path, ref))
        return self.files.get((path, ref))

    async def request(self, method, path, params=None):
        tree = [{"type": "blob", "path": p} for p, _ in self.files]
        return SimpleNamespace(json=lambda: {"tree": tree})

    async def get_ref_sha(self, branch):
        return self.refs[branch]

    async def get_issue(self, n):
        return self.issues[n]

    async def list_issues(self, **params):
        return list(self.issues.values())

    async def add_labels(self, n, labels):
        self.issues[n]["labels"] += [{"name": x} for x in labels]

    async def edit_comment(self, cid, body):
        next(c for cs in self.comments.values() for c in cs if c["id"] == cid)["body"] = body

    async def create_issue(self, title, body, labels):
        n = 100 + len(self.issues)
        self.created.append((title, body, labels))
        self.issues[n] = {"number": n, "body": body, "labels": [{"name": x} for x in labels], "user": {"login": "bot"}}
        return self.issues[n]

    async def update_issue(self, n, **fields):
        self.issues[n].update(fields)
        return self.issues[n]

    async def issue_comments(self, n):
        return self.comments.get(n, [])

    async def permission(self, login):
        return getattr(self, "permissions", {}).get(login, "none")

    async def comment(self, n, body, login="bot"):
        cs = self.comments.setdefault(n, [])
        cs.append(
            c := {
                "id": 1000 * n + len(cs),
                "body": body,
                "user": {"login": login},
                "html_url": f"https://github.com/{self.repo}/issues/{n}#c{len(cs)}",
            }
        )
        return c

    async def find_pr(self, branch, state="open"):
        found = [pull for pull in self.pulls.values() if pull["head"] == branch and pull["state"] == state]
        return found[-1] if found else getattr(self, "open_prs", {}).get(branch) if state == "open" else None

    async def get_pr(self, n):
        heads = self.prs[n]
        return {"number": n, "head": {"sha": heads.pop(0) if len(heads) > 1 else heads[0]}}

    async def set_status(self, sha, context, state, description, target_url):
        self.posted.append((sha, context, state, description, target_url))

    async def remove_label(self, n, name):
        self.removed.append((n, name))
        self.issues[n]["labels"] = [x for x in self.issues[n]["labels"] if x["name"] != name]

    async def ensure_branch(self, branch):
        pass

    async def upsert_file(self, path, content, branch, message):
        if path in self.files:
            return False
        self.files[path] = content
        self.puts.append(path)
        return True


def registry_for(service) -> Registry:
    """A registry client whose requests go straight to `service.handle` (a `BufferService` in this process)."""

    def handler(request):
        status, payload, _ = service.handle(
            request.method, request.url.raw_path.decode().split("?")[0], dict(request.url.params), request.content
        )
        return httpx.Response(status, json=payload)

    return Registry("http://svc", None, transport=httpx.MockTransport(handler))
