import base64
import json

import httpx
import pytest
import respx
from autodev_helpers import API, make_cfg
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding, rsa

from autodev.auth import AppTokens, app_jwt, bot_login, noreply_email, repo_token_fn, token_fn


def _unb64(s: str) -> bytes:
    return base64.urlsafe_b64decode(s + "=" * (-len(s) % 4))


@pytest.fixture(scope="module")
def key():
    return rsa.generate_private_key(public_exponent=65537, key_size=2048)


def _pem(key) -> bytes:
    return key.private_bytes(
        serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()
    )


def test_app_jwt_is_signed_and_backdated(key):
    tok = app_jwt(42, _pem(key), now=1000)
    h, p, s = tok.split(".")
    key.public_key().verify(_unb64(s), f"{h}.{p}".encode(), padding.PKCS1v15(), hashes.SHA256())
    assert json.loads(_unb64(h)) == {"alg": "RS256", "typ": "JWT"}
    assert json.loads(_unb64(p)) == {"iat": 940, "exp": 1540, "iss": "42"}


@respx.mock
def test_app_tokens_are_cached_until_near_expiry(key, tmp_path):
    kp = tmp_path / "app.pem"
    kp.write_bytes(_pem(key))
    route = respx.post(f"{API}/app/installations/7/access_tokens").mock(
        side_effect=[
            httpx.Response(201, json={"token": "t1", "expires_at": "2026-10-10T12:00:00Z"}),
            httpx.Response(201, json={"token": "t2", "expires_at": "2026-10-10T13:00:00Z"}),
        ]
    )
    now = [1791633600.0 - 3600]  # 2026-10-10T11:00:00Z
    tokens = AppTokens(42, 7, kp, clock=lambda: now[0])
    assert tokens() == "t1" and tokens() == "t1" and route.call_count == 1
    now[0] = 1791633600.0 - 200  # within 5 minutes of expiry
    assert tokens() == "t2" and route.call_count == 2
    assert route.calls[0].request.headers["authorization"].startswith("Bearer ey")


def test_token_mode_reads_env_then_file(tmp_path, monkeypatch):
    monkeypatch.setenv("GITHUB_TOKEN", "pat")
    assert token_fn(make_cfg(tmp_path))() == "pat"
    monkeypatch.delenv("GITHUB_TOKEN")
    with pytest.raises(RuntimeError, match="GITHUB_TOKEN"):
        token_fn(make_cfg(tmp_path))()
    (tmp_path / "tok").write_text("from-file\n")
    assert token_fn(make_cfg(tmp_path, github={"token_file": str(tmp_path / "tok")}))() == "from-file"


@respx.mock
async def test_bot_login_token_mode(tmp_path, monkeypatch):
    monkeypatch.setenv("GITHUB_TOKEN", "pat")
    respx.get(f"{API}/user").mock(return_value=httpx.Response(200, json={"login": "me"}))
    assert await bot_login(make_cfg(tmp_path)) == "me"


@respx.mock
async def test_bot_login_app_mode(tmp_path, key):
    kp = tmp_path / "app.pem"
    kp.write_bytes(_pem(key))
    respx.get(f"{API}/app").mock(return_value=httpx.Response(200, json={"slug": "autodev-bot"}))
    cfg = make_cfg(tmp_path, github={"auth": "app", "app_id": 42, "installation_id": 7, "private_key_path": str(kp)})
    assert await bot_login(cfg) == "autodev-bot[bot]"


@respx.mock
async def test_noreply_email_uses_the_bot_user_id(tmp_path):
    route = respx.get(f"{API}/users/autodev-bot%5Bbot%5D").mock(return_value=httpx.Response(200, json={"id": 123}))
    email = await noreply_email(make_cfg(tmp_path), "autodev-bot[bot]", "tok")
    assert email == "123+autodev-bot[bot]@users.noreply.github.com"
    # with the token: an anonymous request is refused once the host's shared address has used its 60 an hour
    assert route.calls.last.request.headers["Authorization"] == "Bearer tok"


def _app_cfg(tmp_path, key):
    key_path = tmp_path / "app.pem"
    key_path.write_bytes(_pem(key))
    github = {"auth": "app", "app_id": 42, "installation_id": 7, "private_key_path": str(key_path)}
    return make_cfg(tmp_path, github=github)


@respx.mock
def test_tokens_for_another_organisations_repository_come_from_its_installation(tmp_path, key):
    """An App has one installation per organisation: the catalog's is not the one the config names."""
    found = respx.get(f"{API}/repos/other-org/catalog/installation").mock(
        return_value=httpx.Response(200, json={"id": 77})
    )
    minted = respx.post(f"{API}/app/installations/77/access_tokens").mock(
        return_value=httpx.Response(201, json={"token": "token-77", "expires_at": "2999-01-01T00:00:00Z"})
    )
    tokens = repo_token_fn(_app_cfg(tmp_path, key), "other-org/catalog")
    assert found.call_count == 0  # nothing is asked until a token is wanted
    assert tokens() == "token-77" and tokens() == "token-77"
    assert found.call_count == 1 and minted.call_count == 1  # looked up once
    assert found.calls[0].request.headers["authorization"].startswith("Bearer ey")


@respx.mock
def test_an_app_that_is_not_installed_on_the_repository_says_so(tmp_path, key):
    respx.get(f"{API}/repos/other-org/catalog/installation").mock(return_value=httpx.Response(404, json={}))
    with pytest.raises(RuntimeError, match="not installed on other-org/catalog"):
        repo_token_fn(_app_cfg(tmp_path, key), "other-org/catalog")()


def test_a_personal_token_is_the_same_for_every_repository(tmp_path, monkeypatch):
    monkeypatch.setenv("GITHUB_TOKEN", "pat")
    assert repo_token_fn(make_cfg(tmp_path), "other-org/catalog")() == "pat"
