"""The question to the model gateway: the models it lists, a key it refuses, and no answer."""

from __future__ import annotations

import json
import socket
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

from mia_core.config import GatewayCfg
from mia_core.gateway import GatewayDown, GatewayRefused, models

KEY = "sk-TESTKEY0000000000000000"
LISTED = ["vendor/claude-opus-5-5", "vendor/gpt-6.3-astra"]


class Answers(BaseHTTPRequestHandler):
    """A gateway: its model list for the key, 401 for any other, or whatever `server.answer` says."""

    def do_GET(self) -> None:
        sent = self.headers.get("Authorization") or ""
        self.server.seen.append((self.path, sent))
        status, headers, body = self.server.answer or (
            (200, {}, json.dumps({"object": "list", "data": [{"id": name} for name in LISTED]}))
            if self.path == "/v1/models" and sent == f"Bearer {KEY}"
            else (401, {}, json.dumps({"error": {"message": f"Invalid key. Received: {sent}"}}))  # as LiteLLM echoes
        )
        self.send_response(status)
        for name, value in headers.items():
            self.send_header(name, value)
        self.end_headers()
        self.wfile.write(body.encode())

    def log_message(self, *args) -> None:
        pass


@pytest.fixture
def key_file(tmp_path) -> Path:
    path = tmp_path / "key"
    path.write_text(KEY + "\n")
    return path


@pytest.fixture
def server(monkeypatch):
    for name in ("http_proxy", "https_proxy", "all_proxy"):
        monkeypatch.delenv(name, raising=False)
        monkeypatch.delenv(name.upper(), raising=False)
    served = ThreadingHTTPServer(("127.0.0.1", 0), Answers)
    served.seen, served.answer = [], None
    threading.Thread(target=served.serve_forever, daemon=True).start()
    yield served
    served.shutdown()
    served.server_close()


def gateway_at(port: int, key_file: Path) -> GatewayCfg:
    """A gateway on the loopback, which the config's own rules (https, a host name) would refuse."""
    return GatewayCfg.model_construct(
        url=f"http://127.0.0.1:{port}", key_file=key_file, claude_code=Path("/programs/cc/claude")
    )


@pytest.fixture
def gateway(server, key_file) -> GatewayCfg:
    return gateway_at(server.server_address[1], key_file)


def test_models_reads_the_key_each_time(gateway, key_file):
    assert models(gateway) == LISTED
    key_file.write_text("wrong\n")
    with pytest.raises(GatewayRefused) as refused:
        models(gateway)
    assert "wrong" not in str(refused.value)  # though the gateway's answer repeats the key it was sent
    key_file.write_text(f"  {KEY}\n")  # replaced, with spaces: read again, stripped
    assert models(gateway) == LISTED


@pytest.mark.parametrize("content", [None, "", "\n"])
def test_a_key_that_cannot_be_read_is_refused_without_a_request(gateway, key_file, server, content):
    key_file.unlink() if content is None else key_file.write_text(content)
    with pytest.raises(GatewayRefused, match="key"):
        models(gateway)
    assert server.seen == []


def test_a_key_of_two_lines_is_sent_nowhere_and_named_nowhere(gateway, key_file, server):
    key_file.write_text(f"{KEY}\nX-Other: 1\n")
    with pytest.raises((GatewayRefused, GatewayDown)) as failed:
        models(gateway)
    assert KEY not in str(failed.value) and server.seen == []


@pytest.mark.parametrize(
    "answer",
    [
        (500, {}, "no"),
        (200, {}, "<html>a login page</html>"),
        (200, {}, json.dumps({"models": []})),
        (200, {}, json.dumps({"data": [{"name": "no id"}]})),
        (404, {}, "{}"),
    ],
)
def test_an_answer_that_is_no_model_list_is_down(gateway, server, answer):
    server.answer = answer
    with pytest.raises(GatewayDown) as down:
        models(gateway)
    assert KEY not in str(down.value)


def test_the_key_does_not_follow_a_redirect(gateway, server):
    server.answer = (302, {"Location": f"http://127.0.0.1:{server.server_address[1]}/elsewhere"}, "")
    with pytest.raises(GatewayDown):
        models(gateway)
    assert [path for path, _sent in server.seen] == ["/v1/models"]


def test_no_answer_is_down(key_file, monkeypatch):
    monkeypatch.setenv("NO_PROXY", "127.0.0.1")
    with socket.socket() as taken:  # a port nothing listens on
        taken.bind(("127.0.0.1", 0))
        closed = taken.getsockname()[1]
    with pytest.raises(GatewayDown):
        models(gateway_at(closed, key_file), timeout=2)
