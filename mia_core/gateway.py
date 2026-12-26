"""Asking the model gateway which models it lists: how `mia up` and the repair agent learn that the gateway
answers, that it takes the installation's key, and which model names it knows."""

from __future__ import annotations

import json
import urllib.error
import urllib.request
from typing import Any

from .config import GatewayCfg
from .hosts import missing_hosts

ANSWER_BYTES = 4_000_000  # more than any model list; an answer is read no further


class GatewayRefused(RuntimeError):
    """The gateway does not take the installation's key (it answered 401 or 403), or there is no key to send."""


class GatewayDown(RuntimeError):
    """The gateway gave no model list: no answer, a timeout, an error of its own, or an answer that is none."""


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    """Follow no redirect: the key is sent to the gateway's address and to no address the answer names."""

    def redirect_request(self, *args: object, **kwargs: object) -> None:
        return None


def models(gateway: GatewayCfg, timeout: float = 20.0) -> list[str]:
    """The names of the models the gateway lists for the installation's key. The key is read from its file on
    each call, so a key that was replaced is the one that is sent. No error's text holds the key or any part of
    the gateway's answer, which may repeat it."""
    try:
        key = gateway.key_file.read_text().strip()
    except (OSError, ValueError) as error:
        raise GatewayRefused(f"the gateway's key cannot be read ({type(error).__name__})") from None
    if not key or len(key.split()) != 1:
        raise GatewayRefused("the gateway's key file does not hold one key")
    request = urllib.request.Request(f"{gateway.url}/v1/models", headers={"Authorization": f"Bearer {key}"})
    try:
        with urllib.request.build_opener(_NoRedirect).open(request, timeout=timeout) as answer:
            listed = json.loads(answer.read(ANSWER_BYTES))
        return [str(model["id"]) for model in listed["data"]]
    except urllib.error.HTTPError as error:
        if error.code in (401, 403):
            raise GatewayRefused(f"{gateway.host} answered {error.code}") from None
        raise GatewayDown(f"{gateway.host} answered {error.code}") from None
    except (OSError, ValueError, KeyError, TypeError) as error:  # no connection, a timeout, no JSON, no list
        raise GatewayDown(f"{gateway.host} gave no model list ({type(error).__name__})") from None


def route_problems(gateway: GatewayCfg | None, probe: Any) -> list[str]:
    """What in the policy the broker reads (`csub probe`) stops an agent job from reaching a model. With no
    gateway the job runs in the Claude mode, which the policy must permit. With one it is given the gateway's
    host and the directories of the key and of Claude Code's program, and the policy permits no agent mode."""
    if gateway is None:
        if "claude" in probe.agents:
            return []
        return [
            'agent "claude" not permitted (base policy: add [agents] claude = ["api.anthropic.com", '
            '"claude.ai", "platform.claude.com"])'
        ]
    problems = []
    if agents := sorted(probe.agents):
        problems.append(
            f"agent mode permitted: {', '.join(agents)} (with a gateway the policy's [agents] table is empty)"
        )
    if missing_hosts([gateway.host], list(probe.allowed_hosts)):
        problems.append(f"gateway host not allowed: {gateway.host} (`mia up` adds it)")
    for setting, folder in (
        ("gateway.key_file", gateway.key_file.parent),
        ("gateway.claude_code", gateway.claude_code.parent),
    ):
        if not any(folder.is_relative_to(root) for root in probe.allowed_roots):
            problems.append(f"{setting}: {folder} is not under allowed_roots")
    return problems
