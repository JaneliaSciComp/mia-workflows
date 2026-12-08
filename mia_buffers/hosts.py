"""Which hosts a dataset round, a preparation request or a buffer's pool needs that the csub policy lacks, and
approving them: what buffer-api uses to answer an approval."""

from __future__ import annotations

import json
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlsplit

import yaml

from autodev.config import RAW_GITHUB, is_github_host
from mia_core.hosts import (
    allowed_patterns,
    approve_hosts,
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
PLAN_LIMIT = 100_000_000  # a plan for a large catalog is several MB
Needed = dict[str, list[str]]  # host -> the sorted ids of the records that need it


def asked_for(pattern: str, names: Iterable[str]) -> bool:
    """Whether a dataset may ask for the pattern `*.<domain>`: one of the names its jobs were refused is one label
    in front of the domain. No agent gets a family that none of its dataset's jobs ran into."""
    domain = pattern_domain(pattern)
    return domain is not None and any(
        not name.startswith("*") and name.partition(".")[2] == domain for name in names
    )


@dataclass(frozen=True)
class HostCheck:
    """What buffer-api needs to say which hosts a run lacks, and to approve them."""

    base_policy: Path
    policy_dir: Path
    network: NetworkCfg
    storage_root: Path
    rounds_dir: Path  # <state_dir>/rounds, where a buffer round writes plan.json
    writable: tuple[Path, ...] = ()  # this service's worker-writable roots, for placement_problem
    own_hosts: tuple[str, ...] = ()  # the hosts of the service's and Temporal's URLs: never approved

    @classmethod
    def from_config(cls, cfg: Config) -> HostCheck:
        paths = cfg.paths
        roots = (paths.state_dir, paths.work_root, paths.storage_root, paths.raw_root, paths.staged_root)
        service, temporal = cfg.service, cfg.temporal
        urls = [service.url, service.public_url, f"//{temporal.address}", temporal.ui_url]
        return cls(
            base_policy=cfg.csub.base_policy,
            policy_dir=cfg.csub.policy_dir,
            network=cfg.network,
            storage_root=paths.storage_root,
            rounds_dir=paths.state_dir / "rounds",
            writable=(*roots, *([paths.local_root] if paths.local_root else [])),
            own_hosts=tuple(sorted({host.rstrip(".") for url in urls if url and (host := urlsplit(url).hostname)})),
        )

    def never_approved(self, host: str) -> str | None:
        """Why a host is never approved (a GitHub host other than `raw.githubusercontent.com`, an IP address, this
        deployment's own host), or None. A pattern `*.<domain>` is judged by its domain, which is what its jobs
        name to csub: never a GitHub one, an IP address, an own host or a domain an own host is under."""
        domain = pattern_domain(host)
        name = domain or host
        if is_github_host(name) and (domain is not None or host != RAW_GITHUB):
            return "is a GitHub host"
        if is_ip_literal(name):
            return "is an IP address"
        if name.lower().rstrip(".") in self.own_hosts:
            return "is this deployment's own host"
        if any(covered(own, host) for own in self.own_hosts):
            return "covers this deployment's own host"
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
        hosts_by_record = {}
        for record_id, record in records.items():
            try:
                named = network_hosts(record_urls(record), self.network, raw_github=True)
                hosts_by_record[record_id] = [*named, *(refused or {}).get(record_id, [])]
            except (ValueError, AttributeError, TypeError):
                continue
        return self.group(hosts_by_record)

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
                    hosts_by_record[record_id] = network_hosts(urls, self.network, raw_github=True)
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

    def missing(self, needed: Needed, approved: dict[str, list[str]] | None = None) -> Needed:
        """The needed hosts the csub policy does not allow. `raw.githubusercontent.com` is approved for one dataset
        at a time (`approved`: record id -> the hosts approved for it alone): it is missing for every record that
        needs it and has no approval of its own, whatever the policy allows."""
        absent = set(missing_hosts(list(needed), allowed_patterns(self.policy_dir)))
        lacking = {host: records for host, records in needed.items() if host in absent and host != RAW_GITHUB}
        unapproved = [
            record for record in needed.get(RAW_GITHUB, []) if RAW_GITHUB not in (approved or {}).get(record, [])
        ]
        return dict(sorted({**lacking, **({RAW_GITHUB: unapproved} if unapproved else {})}.items()))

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

    def approve(self, hosts: list[str], *, by: str, kind: str, number: int) -> list[str]:
        """Add the hosts to the approvals and regenerate the policy; return the hosts it added."""
        return approve_hosts(
            self.base_policy, self.policy_dir, hosts, by=by, kind=kind, number=number, writable=self.writable
        )
