"""Which hosts a dataset round, a preparation request or a buffer's pool needs, and how each is approved for each
dataset: what buffer-api uses to answer an approval."""

from __future__ import annotations

import json
import socket
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlsplit

import yaml

from mia_core.hosts import (
    VENDOR_HOSTS,
    base_hosts,
    closed_hosts,
    covered,
    is_host_or_pattern,
    is_ip_literal,
    missing_hosts,
    pattern_domain,
)
from mia_core.untrusted import read_untrusted
from mia_data.binding import network_hosts, record_urls
from mia_data.config import NetworkCfg

from .config import Config
from .status import _in_pool

BINDING_LIMIT = 1_000_000  # a binding is a few KB
RAW_GITHUB = "raw.githubusercontent.com"  # the one host the approvals file held for single datasets (`upgrade_rows`)
PLAN_LIMIT = 100_000_000  # a plan for a large catalog is several MB
AUTO_LIMIT = 5  # per dataset: the refused hosts its record does not name that are approved automatically
Needed = dict[str, list[str]]  # host -> the sorted ids of the records that need it


def asked_for(pattern: str, names: Iterable[str]) -> bool:
    """Whether a dataset may ask for the pattern `*.<domain>`: one of the names its jobs were refused is one label
    in front of the domain. No agent gets a family that none of its dataset's jobs ran into."""
    domain = pattern_domain(pattern)
    return domain is not None and any(not name.startswith("*") and name.partition(".")[2] == domain for name in names)


@dataclass(frozen=True)
class HostCheck:
    """What buffer-api needs to say which hosts a run lacks, and to approve them."""

    base_policy: Path
    policy_dir: Path
    network: NetworkCfg
    storage_root: Path
    rounds_dir: Path  # <state_dir>/rounds, where a buffer round writes plan.json
    writable: tuple[Path, ...] = ()  # this service's worker-writable roots, for placement_problem
    own_hosts: tuple[str, ...] = ()  # the hosts of the service's and Temporal's URLs and the machine's full name
    gateway: str | None = None  # the model gateway's host, when agent jobs go through one

    @property
    def closed_hosts(self) -> tuple[str, ...]:
        """With a gateway, its host and the model vendors': the worker gives the first to agent jobs, and no
        approval gives either to a dataset."""
        return closed_hosts(self.gateway)

    @classmethod
    def from_config(cls, cfg: Config) -> HostCheck:
        paths = cfg.paths
        service, temporal = cfg.service, cfg.temporal
        urls = [service.url, service.public_url, f"//{temporal.address}", temporal.ui_url, f"//{socket.getfqdn()}"]
        return cls(
            base_policy=cfg.csub.base_policy,
            policy_dir=cfg.csub.policy_dir,
            network=cfg.network,
            storage_root=paths.storage_root,
            rounds_dir=paths.state("rounds"),
            writable=tuple(paths.directories().values()),
            own_hosts=tuple(sorted({host.rstrip(".") for url in urls if url and (host := urlsplit(url).hostname)})),
            gateway=cfg.gateway.host if cfg.gateway else None,
        )

    def never_approved(self, host: str) -> str | None:
        """Why a host is never approved (an IP address, this deployment's own host or a domain it is under, a
        model host or a domain it is under), or None. A pattern `*.<domain>` is judged by its domain, which is
        what its jobs name to csub: never an IP address, an own host or a domain an own host is under."""
        name = pattern_domain(host) or host
        if is_ip_literal(name):
            return "is an IP address"
        bare = name.lower().rstrip(".")
        if bare in self.own_hosts:
            return "is this deployment's own host"
        # csub lets a job given a name reach every name under it, so a parent domain opens the own host too
        if any(own.endswith(f".{bare}") for own in self.own_hosts):
            return "covers this deployment's own host"
        return self._closed(bare)

    def _closed(self, host: str) -> str | None:
        """Why a host is closed to every dataset (it is the model gateway's host or a vendor's, or a pattern or a
        domain over one), or None."""
        bare = pattern_domain(host) or host
        for closed in self.closed_hosts:
            whose = "a model vendor's host" if closed in VENDOR_HOSTS else "the model gateway's host"
            if bare == closed:
                return f"is {whose}"
            if closed.endswith(f".{bare}"):
                return f"covers {whose}"
        return None

    def group(self, hosts_by_record: dict[str, list[str]]) -> Needed:
        """Host -> the sorted ids of the records that need it, leaving out every host that cannot be approved and,
        for a record that needs a pattern, the names the pattern covers: the pattern is what a person approves."""
        needed: dict[str, list[str]] = {}
        for record, hosts in hosts_by_record.items():
            wanted = [host for host in hosts if is_host_or_pattern(host) and self.never_approved(host) is None]
            for host in wanted:
                if not any(covered(host, pattern) for pattern in wanted):
                    needed.setdefault(host, []).append(record)
        return {host: sorted(records) for host, records in sorted(needed.items())}

    def for_records(self, records: dict[str, dict], refused: dict[str, list[str]] | None = None) -> Needed:
        """Hosts each catalog record's URLs need (record id -> catalog record) and those its jobs were refused
        (`refused`: record id -> hosts), without the hosts that are never approved; a record whose hosts cannot
        be computed (a malformed URL) contributes nothing."""
        return self.group(self.named_by(records, refused))

    def named_by(self, records: dict[str, dict], refused: dict[str, list[str]] | None = None) -> dict[str, list[str]]:
        """Record id -> the hosts its catalog record's URLs name and those its jobs were refused, as they are, before
        `group` leaves any out; a record whose hosts cannot be computed (a malformed URL) has no entry."""
        hosts_by_record = {}
        for record_id, record in records.items():
            try:
                named = network_hosts(record_urls(record), self.network)
                hosts_by_record[record_id] = [*named, *(refused or {}).get(record_id, [])]
            except (ValueError, AttributeError, TypeError):
                continue
        return hosts_by_record

    def for_bindings(self, folders: dict[str, str]) -> Needed:
        """Hosts each published binding's URLs need (record id -> its folder under storage_root), without the hosts
        that are never approved. A binding that cannot be read, or names a manual:// URL (the worker sends it to the
        manual drop), contributes nothing."""
        hosts_by_record = {}
        for record_id, folder in folders.items():
            text = read_untrusted(self.storage_root, f"{folder}/binding.yaml", BINDING_LIMIT)
            if text is None:
                continue
            try:
                binding = yaml.safe_load(text)
                urls = [
                    str(url)
                    for array in (binding.get("raw") or []) + (binding.get("labels") or [])
                    for url in (array.get("urls") or [])
                ]
                if not any(url.startswith("manual://") for url in urls):
                    hosts_by_record[record_id] = network_hosts(urls, self.network)
            except (ValueError, yaml.YAMLError, AttributeError, TypeError):
                continue
        return self.group(hosts_by_record)

    def plan_rows(self, round_id: str) -> dict[str, dict]:
        """The in_pool rows of the round's plan.json by record id, in the plan's order; ValueError when it cannot
        be read as a plan."""
        text = read_untrusted(self.rounds_dir, f"{round_id}/plan.json", PLAN_LIMIT)
        try:
            if text is None:
                raise ValueError("no plan")
            return {row["id"]: row for row in json.loads(text)["rows"] if _in_pool(row)}
        except (ValueError, KeyError, TypeError, AttributeError) as error:
            raise ValueError(f"round {round_id!r} has no readable plan") from error

    def pool(self, round_id: str) -> list[str]:
        """Ids of the in_pool rows of the round's plan.json; ValueError when it cannot be read as a plan."""
        return list(self.plan_rows(round_id))

    def missing(self, needed: Needed, rows: list[dict]) -> Needed:
        """Of the needed hosts, each with the records it is not approved for (`approved_as`, over the approval
        `rows`); a host approved for all of its records is left out. PolicyError when the base policy cannot be
        read."""
        base = self.base_patterns()
        lacking = {
            host: [record for record in records if self.approved_as(host, record, rows, base) is None]
            for host, records in needed.items()
            if self._closed(host) is None  # nobody can approve it, so nobody waits for it
        }
        return {host: records for host, records in lacking.items() if records}

    def base_patterns(self) -> list[str]:
        """The hosts every dataset may reach: the base policy's allowed hosts and the package hosts."""
        return [*base_hosts(self.base_policy), *self.network.package_hosts]

    @classmethod
    def approved_as(cls, host: str, record: str, rows: list[dict], base: list[str]) -> str | None:
        """How the host is approved for the dataset: `base`, `system` (a row for all datasets), `dataset` (a row of
        its own), or None. A row approves the host it names, and for a pattern every name under it and its domain."""
        if not missing_hosts([host], base):
            return "base"
        for scope, owner in (("system", ""), ("dataset", record)):
            if any(cls._row_approves(row, host, owner) for row in rows):
                return scope
        return None

    @classmethod
    def approving_row(cls, host: str, record: str, rows: list[dict], base: list[str]) -> dict | None:
        """The row that makes the host's standing for the dataset (`approved_as`) what it is: the system's row for
        `system`, the dataset's own for `dataset` (its row for the exact name before a pattern's), none for `base`;
        for a host it waits for, the dataset's newest withdrawn row, if it has one."""
        scope = cls.approved_as(host, record, rows, base)
        if scope == "base":
            return None
        if scope is None:
            withdrawn = [
                row for row in rows if row["record"] == record and row["state"] == "withdrawn" and cls._names(row, host)
            ]
            return max(withdrawn, key=lambda row: row["at"], default=None)
        approving = [row for row in rows if cls._row_approves(row, host, record if scope == "dataset" else "")]
        return next((row for row in approving if row["host"] == host), approving[0])

    @staticmethod
    def _names(row: dict, host: str) -> bool:
        """Whether the row names the host, a pattern it is under, or a pattern whose bare domain it is: the policy
        holds that domain beside the pattern, and a job given the pattern names it to csub. A pattern asked about is
        named by itself alone."""
        if row["host"] == host:
            return True
        return pattern_domain(host) is None and (covered(host, row["host"]) or pattern_domain(row["host"]) == host)

    @classmethod
    def _row_approves(cls, row: dict, host: str, owner: str) -> bool:
        return row["state"] == "approved" and row["record"] == owner and cls._names(row, host)

    def usable(self, record: str, hosts: Iterable[str], rows: list[dict], base: list[str]) -> list[str]:
        """Of the hosts, those approved for the dataset, sorted and each once; a name under a row's pattern is
        given as that pattern, and the pattern's bare domain as itself. A model host is given to no dataset,
        whatever rows there are, and neither is a pattern over one."""
        found = set()
        for host in hosts:
            if (scope := self.approved_as(host, record, rows, base)) is None:
                continue
            owner = record if scope == "dataset" else ""
            approving = [row["host"] for row in rows if self._row_approves(row, host, owner)]
            # a name under a pattern is given as the pattern; the pattern's own domain is given as itself
            found.add(host if scope == "base" or host in approving or f"*.{host}" in approving else approving[0])
        return sorted(host for host in found if self._closed(host) is None)

    def needs(
        self, record: str, record_hosts: list[str], refused: list[str], rows: list[dict], base: list[str]
    ) -> list[dict]:
        """One entry per host the dataset needs or was refused: why, how it is approved (`base`, `system`,
        `dataset` or `waiting`), and the row that makes it so (`approving_row`). The package hosts are left out:
        every dataset reaches them through the base scope."""
        packages = {host.lower() for host in self.network.package_hosts}
        named = [host for host in [*record_hosts, *refused] if host not in packages]
        return [
            {
                "host": host,
                "why": [why for why, names in (("record", record_hosts), ("refused", refused)) if host in names],
                "state": self.approved_as(host, record, rows, base) or "waiting",
                "approval": self.approving_row(host, record, rows, base),
            }
            for host in self.group({record: named})
        ]

    def auto_hosts(
        self, record: str, record_hosts: list[str], refused: list[str], rows: list[dict], base: list[str]
    ) -> list[str]:
        """Of the hosts the dataset waits for (`needs`), those automatic approval approves for it: exact names,
        none a person withdrew for the dataset or for all (`withdrawn_over`), and of the
        hosts its record does not name only as many as keep within AUTO_LIMIT the dataset's rows for such hosts that
        are approved by `auto` or withdrawn (a withdrawn row keeps its place, whoever approved it). `needs` holds no
        host that is never approved, and no name under a pattern the dataset needs: the pattern stands for it and
        waits for a person."""
        waiting = [
            entry for entry in self.needs(record, record_hosts, refused, rows, base) if entry["state"] == "waiting"
        ]
        counted = {
            row["host"]
            for row in rows
            if row["record"] == record
            and row["host"] not in record_hosts
            and (row["state"] == "withdrawn" or (row["state"] == "approved" and row["by"] == "auto"))
        }
        room = AUTO_LIMIT - len(counted)
        chosen = []
        for entry in waiting:
            host = entry["host"]
            if pattern_domain(host) is not None or self.withdrawn_over(host, record, rows):
                continue
            if entry["why"] == ["refused"]:
                if room <= 0:
                    continue
                room -= 1
            chosen.append(host)
        return chosen

    @classmethod
    def withdrawn_over(cls, host: str, record: str, rows: list[dict]) -> bool:
        """Whether a withdrawn row of the dataset or of all stands in the way of approving the host automatically: it
        names the host or a pattern the host is under, or a name under the host, which csub would open with it."""
        return any(
            row["state"] == "withdrawn"
            and row["record"] in (record, "")
            and (cls._names(row, host) or row["host"].endswith(f".{host}"))
            for row in rows
        )

    def check(self, hosts: list[str], needed: Needed) -> None:
        """Raise ValueError naming the first host that is neither an exact hostname nor a pattern `*.<domain>`, is
        never approved, or is not needed."""
        for host in hosts:
            if not is_host_or_pattern(host):
                raise ValueError(f"{host!r} is not an approvable hostname or pattern (lowercase, no port)")
            if reason := self.never_approved(host):
                raise ValueError(f"{host!r} {reason} and is never approved")
            if host not in needed:
                raise ValueError(f"{host!r} is not a host this run needs")


def upgrade_rows(
    lines: list[dict],
    raw_github: dict[str, list[str]],
    needed: Needed,
    members: Callable[[str, int], list[str]],
    started: set[str],
    *,
    named: dict[str, list[str]] | None = None,
) -> list[dict]:
    """The approval rows the approvals file and the `dataset_hosts` entry (`raw_github`) become, each for one
    dataset and never for all. A line goes to each dataset that needs its host, a name under its pattern, its
    pattern's bare domain, or a pattern its name is under (`needed`), and that the line was approved on
    (`members(kind, number)`: the records of that dataset, request or buffer) or that was run before (`started`).
    The row is for the narrower of the two, the name the dataset's jobs were given under the old file; a line's name
    under a pattern the dataset needs goes to it only when its own hosts (`named`: record id -> its record's hosts
    and refused hosts, before `group` folds them) hold that name. The first line for a host and dataset wins.
    `raw.githubusercontent.com` goes only to the datasets `raw_github` names, with the date and person of a line
    approved on that dataset, else the page and the newest line's date. A row's `at` and `by` are strings."""
    rows: dict[tuple[str, str], dict] = {}

    def add(host: str, record: str, line: dict) -> None:
        fields = {"at": str(line.get("at") or ""), "by": str(line.get("by") or ""), "kind": line.get("kind")}
        fields["number"] = line["number"] if isinstance(line.get("number"), int) else None
        rows.setdefault((host, record), {"host": host, "record": record, "state": "approved", **fields, "round": ""})

    def approved_on(line: dict) -> list[str]:
        kind, number = line.get("kind"), line.get("number")
        return members(kind, number) if isinstance(kind, str) and isinstance(number, int) else []

    for line in lines:
        line_host = line["host"]
        if line_host == RAW_GITHUB:
            continue
        own = set(approved_on(line))
        for host, records in needed.items():
            if host == RAW_GITHUB:
                continue
            folded = False
            if host == line_host or covered(host, line_host) or host == pattern_domain(line_host):
                granted = host  # the line's host, a name under the line's pattern, or that pattern's domain
            elif covered(line_host, host):
                granted, folded = line_host, True  # the line's name, which the dataset's needs fold into a pattern
            else:
                continue
            for record in records:
                if folded and line_host not in (named or {}).get(record, []):
                    continue  # the dataset's jobs were never given this name
                if record and (record in own or record in started):
                    add(granted, record, line)
    newest = max((str(line.get("at") or "") for line in lines), default="")
    raw_lines = [line for line in lines if line["host"] == RAW_GITHUB]
    for record, hosts in raw_github.items():
        if not record:
            continue
        source = next((line for line in raw_lines if record in approved_on(line)), {"at": newest, "by": "page"})
        number = source.get("number") if source.get("kind") == "dataset" else None
        fields = {"at": source.get("at"), "by": source.get("by"), "kind": "dataset", "number": number}
        for host in hosts:
            add(host, record, fields)
    return sorted(rows.values(), key=lambda row: (row["host"], row["record"]))
