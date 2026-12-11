"""mia's own csub policy: the operator's base policy plus the hosts approved from the page.

`approved-hosts.jsonl` (append only, written by buffer-api) lists the approvals; `broker.toml` is generated from
the base policy and that list, and published by a rename that is safe against other generations in this process
or another. Every generation checks where the policy directory is before it writes anything.
"""

from __future__ import annotations

import fnmatch
import ipaddress
import json
import os
import re
import sqlite3
import tempfile
import threading
import tomllib
from collections.abc import Callable, Sequence
from datetime import UTC, datetime
from pathlib import Path

POLICY_NAME = "broker.toml"
APPROVALS_NAME = "approved-hosts.jsonl"
IMPORTED_KEY = "hosts_imported"  # the ledger `kv` row that says the approvals file was taken into the ledger
# an exact lowercase name with a dot, bounded as csub bounds a job's hosts (csub/protocol.py HOSTNAME_RE)
HOST_RE = re.compile(r"(?=.{1,253}$)[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?(\.[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?)+")

_approval_lock = threading.Lock()


class PolicyError(RuntimeError):
    """The policy cannot be generated or the approvals cannot be read; the message names the file or key."""


def is_ip_literal(host: str) -> bool:
    """Whether the host is an IPv4 or IPv6 address rather than a name: a canonical address, or a name whose last
    label is a number (decimal, or `0x` and hex digits), which resolvers read as IPv4 (`127.1`, `0x7f.1`)."""
    try:
        ipaddress.ip_address(host)
        return True
    except ValueError:
        pass
    return bool(re.fullmatch(r"[0-9]+|0x[0-9a-f]*", host.lower().rstrip(".").rsplit(".", 1)[-1]))


def pattern_domain(host: str) -> str | None:
    """The domain of a pattern `*.<domain>` (the domain an exact host name), or None for anything else. A pattern
    stands for every host under its domain: a host that names a server per download is approved as one."""
    domain = host.removeprefix("*.")
    return domain if host.startswith("*.") and HOST_RE.fullmatch(domain) else None


def is_host_or_pattern(host: str) -> bool:
    """Whether this is an exact host name or a pattern `*.<domain>`: what an approval can be about."""
    return bool(HOST_RE.fullmatch(host)) or pattern_domain(host) is not None


def covered(host: str, pattern: str) -> bool:
    """Whether the host, or a narrower pattern, is under the pattern's domain; the domain itself is not, a
    pattern does not cover itself, and nothing is under a name."""
    domain = pattern_domain(pattern)
    return domain is not None and host != pattern and host.endswith(f".{domain}")


def csub_hosts(hosts: Sequence[str]) -> list[str]:
    """The hosts as a csub job names them, each once: a pattern as its domain. csub takes exact names on a job,
    and its sandbox proxy lets a job that names a domain reach every host under it."""
    return list(dict.fromkeys(pattern_domain(host) or host for host in hosts))


def _matched(host: str, patterns: list[str]) -> bool:
    return any(host == pattern or fnmatch.fnmatchcase(host, pattern) for pattern in patterns)


def missing_hosts(hosts: list[str], patterns: list[str]) -> list[str]:
    """Hosts no `csub probe` allowed_hosts pattern matches (csub/broker/resolve.py: check_hosts). A pattern
    `*.<domain>` is missing unless its domain is matched too, which is what its jobs name to csub."""
    return [
        host
        for host in hosts
        if not (_matched(host, patterns) and ((domain := pattern_domain(host)) is None or _matched(domain, patterns)))
    ]


def approval_lines(policy_dir: Path) -> list[dict]:
    """Every line of the approvals file as its dict, each checked to name a host or a pattern; empty when there is
    no file."""
    path = policy_dir / APPROVALS_NAME
    if not path.exists():
        return []
    lines: list[dict] = []
    for number, line in enumerate(path.read_text().splitlines(), 1):
        if not line.strip():
            continue
        try:
            record = json.loads(line)
            host = record["host"]
            if not (isinstance(host, str) and is_host_or_pattern(host)):
                raise ValueError(f"not a hostname or a pattern: {host!r}")
        except (ValueError, KeyError, TypeError) as error:
            raise PolicyError(f"{path} line {number}: {error}") from error
        lines.append(record)
    return lines


def approved_hosts(policy_dir: Path) -> list[str]:
    """The approved hosts in approval order, each once; empty when there is no approvals file."""
    return list(dict.fromkeys(record["host"] for record in approval_lines(policy_dir)))


def ledger_hosts(ledger_file: Path) -> list[str] | None:
    """The sorted hosts the ledger file holds as approved, read without writing; None when the file is missing,
    has no approvals table, or the upgrade that takes the approvals file into the ledger has not run."""
    if not ledger_file.exists():
        return None
    try:
        database = sqlite3.connect(ledger_file.resolve().as_uri() + "?mode=ro", uri=True)
        try:
            tables = {name for (name,) in database.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
            if not {"kv", "host_approvals"} <= tables:
                return None
            if database.execute("SELECT 1 FROM kv WHERE key = ?", (IMPORTED_KEY,)).fetchone() is None:
                return None
            rows = database.execute("SELECT DISTINCT host FROM host_approvals WHERE state = 'approved' ORDER BY host")
            return [host for (host,) in rows]
        finally:
            database.close()
    except sqlite3.Error as error:
        raise PolicyError(f"cannot read the approvals in the ledger {ledger_file}: {error}") from error


def placement_problem(base_policy: Path, policy_dir: Path, writable: Sequence[Path] = ()) -> str | None:
    """What is wrong with where `policy_dir` is (the base itself, under home, or a worker-writable mount), or None."""
    base = base_policy.resolve()
    directory = policy_dir.resolve()
    candidate = directory / POLICY_NAME
    if base in (candidate, candidate.resolve()) or candidate == base_policy.parent.resolve() / base_policy.name:
        return f"{policy_dir} would hold the base policy {base_policy} itself; choose another directory"
    if not directory.is_relative_to(Path.home().resolve()):
        return f"{policy_dir} is not under the home directory, where a job cannot mount it"
    for mount in writable:
        resolved = mount.resolve()
        if directory.is_relative_to(resolved) or resolved.is_relative_to(directory):
            return f"{policy_dir} overlaps {mount}, which a worker sandbox binds read-write"
    return None


def _check_placement(base_policy: Path, policy_dir: Path, writable: Sequence[Path]) -> None:
    if problem := placement_problem(base_policy, policy_dir, writable):
        raise PolicyError(problem)


def _read_base(base_policy: Path) -> dict:
    try:
        return tomllib.loads(base_policy.read_text())
    except (OSError, tomllib.TOMLDecodeError) as error:
        raise PolicyError(f"base policy {base_policy}: {error}") from error


def base_hosts(base_policy: Path) -> list[str]:
    """The base policy's `broker.allowed_hosts`; PolicyError when the file cannot be read."""
    return list(_read_base(base_policy).get("broker", {}).get("allowed_hosts", []))


def approve_hosts(
    base_policy: Path,
    policy_dir: Path,
    hosts: list[str],
    *,
    by: str,
    kind: str,
    number: int,
    writable: Sequence[Path] = (),
) -> list[str]:
    """Append an approval line for each host or pattern not yet approved, regenerate the policy, return those
    added. The
    policy for the known and the new hosts is rendered first, and an append whose generation then fails is cut
    back off, so a failed approval records nothing."""
    if bad := [host for host in hosts if not is_host_or_pattern(host) or is_ip_literal(pattern_domain(host) or host)]:
        raise PolicyError(
            f"not an approvable hostname or pattern (lowercase, no port, not an IP, `*.` only in front): "
            f"{', '.join(bad)}"
        )
    with _approval_lock:
        _check_placement(base_policy, policy_dir, writable)
        path = policy_dir / APPROVALS_NAME
        try:
            policy_dir.mkdir(parents=True, exist_ok=True)
            known = approved_hosts(policy_dir)
            added = list(dict.fromkeys(host for host in hosts if host not in known))
            _render(base_policy, known + added)
            before = path.read_bytes() if path.exists() else None
        except OSError as error:
            raise PolicyError(f"cannot read the approvals in {policy_dir}: {error.strerror or error}") from error
        now = datetime.now(UTC).isoformat()
        lines = [json.dumps({"host": host, "at": now, "by": by, "kind": kind, "number": number}) for host in added]
        try:
            if lines:
                with path.open("a") as approvals:  # a hand edit may have left the last line without its newline
                    approvals.write(
                        ("\n" if before and not before.endswith(b"\n") else "") + "".join(f"{line}\n" for line in lines)
                    )
            generate_policy(base_policy, policy_dir, writable)
        except BaseException as error:
            # ponytail: a generation that published and then failed on its re-read leaves the host in broker.toml
            # until the next generation; regenerate after the take-back if that ever matters
            if lines:
                _take_back(path, None if before is None else len(before))
            if isinstance(error, OSError):
                raise PolicyError(f"cannot record the approvals in {policy_dir}: {error.strerror or error}") from error
            raise
        return added


def _take_back(path: Path, size: int | None) -> None:
    """Cut the approvals file back to `size` bytes, or remove it when it did not exist (None); best effort."""
    try:
        if size is None:
            path.unlink(missing_ok=True)
        else:
            os.truncate(path, size)
    except OSError:
        pass


def _scalar(value: object, key: str) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int | float):
        return repr(value)
    if isinstance(value, str):
        return json.dumps(value)
    if isinstance(value, list) and all(isinstance(item, str) for item in value):
        return "[" + ", ".join(json.dumps(item) for item in value) + "]"
    raise PolicyError(f"cannot write {key}: {type(value).__name__} value")


def _key(name: str) -> str:
    return name if re.fullmatch(r"[A-Za-z0-9_-]+", name) else json.dumps(name)


def _table_lines(dotted: str, table: dict, depth: int) -> list[str]:
    """The lines of one table: its header, its scalar keys, then each sub-table's lines."""
    scalars = {name: value for name, value in table.items() if not isinstance(value, dict)}
    tables = {name: value for name, value in table.items() if isinstance(value, dict)}
    lines = [f"[{dotted}]"] if dotted and (scalars or not tables) else []
    lines += [f"{_key(name)} = {_scalar(value, f'{dotted}.{name}'.lstrip('.'))}" for name, value in scalars.items()]
    for name, value in tables.items():
        child = f"{dotted}.{_key(name)}".lstrip(".")
        if depth >= 2:
            raise PolicyError(f"cannot write {child}: tables nest more than two deep")
        lines += ["", *_table_lines(child, value, depth + 1)]
    return lines


def dump_toml(data: dict) -> str:
    """TOML text for tables one or two deep holding strings, numbers, booleans and lists of strings."""
    # ponytail: only the shapes a csub policy has; upgrade to tomli-w if a policy needs more.
    return "\n".join(_table_lines("", data, 0)).lstrip("\n") + "\n"


def _publish(text: str, policy_dir: Path) -> None:
    """Write the policy to a temp file of its own in `policy_dir` and rename it over broker.toml."""
    descriptor, temp_name = tempfile.mkstemp(dir=policy_dir, prefix=".broker-", suffix=".tmp")
    try:
        with os.fdopen(descriptor, "w") as temp_file:
            temp_file.write(text)
        os.replace(temp_name, policy_dir / POLICY_NAME)
    except BaseException:
        Path(temp_name).unlink(missing_ok=True)
        raise


def _render(base_policy: Path, approved: list[str]) -> str:
    """The policy text: the base with each approved host it lacks added to allowed_hosts, checked to read back.
    An approved pattern adds itself and its domain, each unless the base already matches it."""
    merged = _read_base(base_policy)
    if not isinstance(merged.get("broker", {}), dict):
        raise PolicyError(f"base policy {base_policy}: broker is not a table")
    allowed = merged.get("broker", {}).get("allowed_hosts", [])
    if not (isinstance(allowed, list) and all(isinstance(host, str) for host in allowed)):
        raise PolicyError(f"base policy {base_policy}: broker.allowed_hosts is not a list of strings")
    wanted = [entry for host in approved for entry in (host, pattern_domain(host)) if entry]
    if added := [entry for entry in dict.fromkeys(wanted) if not _matched(entry, allowed)]:
        merged.setdefault("broker", {})["allowed_hosts"] = allowed + added
    text = f"# Generated by mia from {base_policy}; edits are overwritten.\n" + dump_toml(merged)
    try:
        if tomllib.loads(text) == merged:
            return text
    except tomllib.TOMLDecodeError:
        pass
    raise PolicyError(f"generated policy for {base_policy} does not read back as written")


def generate_policy(
    base_policy: Path,
    policy_dir: Path,
    writable: Sequence[Path] = (),
    approved: Callable[[], list[str]] | None = None,
) -> Path:
    """Write `<policy_dir>/broker.toml`: the base with each approved host it lacks added to allowed_hosts. The
    hosts come from `approved`, or from the approvals file when it is None; they are read again after the write
    and the policy is written again if they changed."""
    hosts_now = approved or (lambda: approved_hosts(policy_dir))
    _check_placement(base_policy, policy_dir, writable)
    try:
        policy_dir.mkdir(parents=True, exist_ok=True)
        while True:
            hosts = hosts_now()
            _publish(_render(base_policy, hosts), policy_dir)
            if hosts_now() == hosts:
                return policy_dir / POLICY_NAME
    except OSError as error:
        raise PolicyError(f"cannot write the policy in {policy_dir}: {error.strerror or error}") from error


def allowed_patterns(policy_dir: Path) -> list[str]:
    """`broker.allowed_hosts` of the generated policy."""
    return list(tomllib.loads((policy_dir / POLICY_NAME).read_text()).get("broker", {}).get("allowed_hosts", []))
