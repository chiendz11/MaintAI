"""Unit tests for MaintAI Full BFF: PKCE, cookies, CSRF, rotation, proxy & SSE."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import secrets
import time
from urllib.parse import parse_qs, urlparse

import httpx
import jwt
import pytest
from cryptography.hazmat.primitives.asymmetric import rsa
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, StreamingResponse
from ui_bff.app import create_app
from ui_bff.config import BffSettings
from ui_bff.oidc import OidcClient
from ui_bff.store import MemorySessionStore


class FakeIdpAndUpstream:
    """In-memory OIDC IdP (PKCE + Refresh Token Rotation) and API/SSE upstream."""

    def __init__(self, *, clock):
        self.clock = clock
        self.key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        public_jwk = json.loads(jwt.algorithms.RSAAlgorithm.to_jwk(self.key.public_key()))
        public_jwk.update({"kid": "bff-test-key", "alg": "RS256", "use": "sig"})
        self.jwks = {"keys": [public_jwk]}
        self.issuer = "https://idp.test/realms/maintai"
        self.client_id = "maintai-business-ui"
        self.client_secret = "super-secret-client-value"
        self.codes: dict[str, dict] = {}
        self.active_refresh_tokens: dict[str, int] = {}
        self.used_refresh_tokens: set[str] = set()
        self.refresh_calls = 0
        self.access_ttl = 300
        self.generation = 0
        self.seen_requests: list[dict] = []

    def _mint_jwt(self, *, aud: str, exp: int, nonce: str | None = None, gen: int = 1) -> str:
        payload = {
            "iss": self.issuer,
            "sub": "tech-1",
            "aud": aud,
            "exp": exp,
            "iat": int(self.clock()),
            "name": "Nguyen Van A",
            "roles": ["TECHNICIAN"],
            "gen": gen,
        }
        if nonce is not None:
            payload["nonce"] = nonce
        return jwt.encode(
            payload,
            self.key,
            algorithm="RS256",
            headers={"kid": "bff-test-key"},
        )

    def issue_code(self, *, code_challenge: str, nonce: str, redirect_uri: str) -> str:
        code = secrets.token_urlsafe(16)
        self.codes[code] = {
            "code_challenge": code_challenge,
            "nonce": nonce,
            "redirect_uri": redirect_uri,
        }
        return code

    def build_idp_app(self) -> FastAPI:
        app = FastAPI()

        @app.get("/realms/maintai/protocol/openid-connect/certs")
        async def jwks():
            return self.jwks

        @app.post("/realms/maintai/protocol/openid-connect/token")
        async def token(request: Request):
            form = parse_qs((await request.body()).decode("utf-8"))
            grant_type = (form.get("grant_type") or [""])[0]
            client_id = (form.get("client_id") or [""])[0]
            client_secret = (form.get("client_secret") or [""])[0]
            if client_id != self.client_id or client_secret != self.client_secret:
                return JSONResponse(status_code=401, content={"error": "invalid_client"})

            now = int(self.clock())
            if grant_type == "authorization_code":
                code = (form.get("code") or [""])[0]
                verifier = (form.get("code_verifier") or [""])[0]
                redirect_uri = (form.get("redirect_uri") or [""])[0]
                tx = self.codes.pop(code, None)
                if not tx or tx["redirect_uri"] != redirect_uri:
                    return JSONResponse(status_code=400, content={"error": "invalid_grant"})
                challenge = (
                    base64.urlsafe_b64encode(hashlib.sha256(verifier.encode("ascii")).digest())
                    .decode("ascii")
                    .rstrip("=")
                )
                if challenge != tx["code_challenge"]:
                    return JSONResponse(status_code=400, content={"error": "invalid_grant"})
                self.generation += 1
                rt = f"rt-gen-{self.generation}"
                self.active_refresh_tokens[rt] = self.generation
                return {
                    "access_token": self._mint_jwt(
                        aud="maintai-business-local",
                        exp=now + self.access_ttl,
                        gen=self.generation,
                    ),
                    "id_token": self._mint_jwt(
                        aud=self.client_id,
                        exp=now + self.access_ttl,
                        nonce=tx["nonce"],
                        gen=self.generation,
                    ),
                    "refresh_token": rt,
                    "expires_in": self.access_ttl,
                    "token_type": "Bearer",
                }

            if grant_type == "refresh_token":
                self.refresh_calls += 1
                await asyncio.sleep(0.05)
                rt = (form.get("refresh_token") or [""])[0]
                if rt in self.used_refresh_tokens:
                    # Simulate Refresh Token Rotation reuse detection revoking family.
                    self.active_refresh_tokens.clear()
                    return JSONResponse(status_code=400, content={"error": "invalid_grant"})
                gen = self.active_refresh_tokens.pop(rt, None)
                if gen is None:
                    return JSONResponse(status_code=400, content={"error": "invalid_grant"})
                self.used_refresh_tokens.add(rt)
                self.generation += 1
                next_rt = f"rt-gen-{self.generation}"
                self.active_refresh_tokens[next_rt] = self.generation
                return {
                    "access_token": self._mint_jwt(
                        aud="maintai-business-local",
                        exp=now + self.access_ttl,
                        gen=self.generation,
                    ),
                    "id_token": self._mint_jwt(
                        aud=self.client_id,
                        exp=now + self.access_ttl,
                        nonce="ignored-on-refresh",
                        gen=self.generation,
                    ),
                    "refresh_token": next_rt,
                    "expires_in": self.access_ttl,
                    "token_type": "Bearer",
                }

            return JSONResponse(status_code=400, content={"error": "unsupported_grant_type"})

        return app

    def build_upstream_app(self) -> FastAPI:
        app = FastAPI()

        @app.get("/api/v1/machines")
        async def machines(request: Request):
            assert "cookie" not in request.headers
            auth = request.headers.get("authorization", "")
            assert auth.startswith("Bearer ")
            claims = jwt.decode(
                auth.split(" ", 1)[1],
                self.key.public_key(),
                algorithms=["RS256"],
                audience="maintai-business-local",
                issuer=self.issuer,
                options={"verify_exp": False, "verify_iat": False},
            )
            if claims["exp"] <= self.clock():
                return JSONResponse(status_code=401, content={"error": {"code": "UNAUTHORIZED"}})
            self.seen_requests.append({"path": "/api/v1/machines", "gen": claims["gen"]})
            return {"items": [{"machine_id": "M-001"}], "gen": claims["gen"]}

        @app.post("/api/v1/alerts/{alert_id}/ack")
        async def ack_alert(alert_id: str, request: Request):
            assert "cookie" not in request.headers
            assert request.headers.get("authorization", "").startswith("Bearer ")
            body = await request.json()
            return {"alert_id": alert_id, "status": "ACK", "body": body}

        @app.get("/api/v1/events/stream")
        async def stream(request: Request):
            assert "cookie" not in request.headers
            assert request.headers.get("authorization", "").startswith("Bearer ")

            async def events():
                yield b'data: {"type":"telemetry.received","machine_id":"M-001"}\n\n'
                await asyncio.sleep(0.01)
                yield b'data: {"type":"prediction.completed","machine_id":"M-001"}\n\n'

            return StreamingResponse(events(), media_type="text/event-stream")

        return app


def _make_harness():
    now_ref = [time.time()]
    clock = lambda: now_ref[0]  # noqa: E731
    harness = FakeIdpAndUpstream(clock=clock)
    settings = BffSettings.from_env(
        {
            "BFF_PUBLIC_ORIGIN": "https://app.maintai.test",
            "BFF_UPSTREAM_URL": "https://business-api.internal",
            "BFF_UPSTREAM_PREFIX": "/api/v1",
            "BFF_OIDC_ISSUER": harness.issuer,
            "BFF_OIDC_AUTHORIZATION_ENDPOINT": f"{harness.issuer}/protocol/openid-connect/auth",
            "BFF_OIDC_TOKEN_ENDPOINT": f"{harness.issuer}/protocol/openid-connect/token",
            "BFF_OIDC_JWKS_URL": f"{harness.issuer}/protocol/openid-connect/certs",
            "BFF_OIDC_END_SESSION_ENDPOINT": f"{harness.issuer}/protocol/openid-connect/logout",
            "BFF_OIDC_CLIENT_ID": harness.client_id,
            "BFF_OIDC_CLIENT_SECRET": harness.client_secret,
            "BFF_ALLOW_MEMORY_STORE": "true",
            "BFF_REFRESH_SKEW_SECONDS": "60",
            "BFF_SESSION_IDLE_SECONDS": "3600",
        }
    )
    store = MemorySessionStore(clock=clock)
    idp_http = httpx.AsyncClient(transport=httpx.ASGITransport(app=harness.build_idp_app()))
    upstream_http = httpx.AsyncClient(
        transport=httpx.ASGITransport(app=harness.build_upstream_app())
    )
    oidc = OidcClient(settings, http_client=idp_http, clock=clock)
    app = create_app(
        settings,
        store=store,
        oidc_client=oidc,
        upstream_client=upstream_http,
        clock=clock,
    )
    return app, harness, now_ref, idp_http, upstream_http


async def _login_client(client: httpx.AsyncClient, harness: FakeIdpAndUpstream) -> dict:
    login = await client.get("/auth/login?return_to=/alerts/A-1", follow_redirects=False)
    assert login.status_code == 302
    auth_qs = parse_qs(urlparse(login.headers["location"]).query)
    code = harness.issue_code(
        code_challenge=auth_qs["code_challenge"][0],
        nonce=auth_qs["nonce"][0],
        redirect_uri=auth_qs["redirect_uri"][0],
    )
    cb = await client.get(
        "/auth/callback",
        params={"code": code, "state": auth_qs["state"][0]},
        follow_redirects=False,
    )
    assert cb.status_code == 302
    assert cb.headers["location"] == "/alerts/A-1"
    set_cookie = cb.headers.get("set-cookie", "")
    assert "HttpOnly" in set_cookie
    assert "SameSite=lax" in set_cookie or "SameSite=Lax" in set_cookie
    assert "Secure" in set_cookie

    sess = await client.get("/auth/session")
    assert sess.status_code == 200
    body = sess.json()
    assert body["authenticated"] is True
    assert body["name"] == "Nguyen Van A"
    assert body["role"] == "TECHNICIAN"
    assert body["canManage"] is True
    assert isinstance(body["csrfToken"], str) and len(body["csrfToken"]) >= 16
    assert "access_token" not in json.dumps(body)
    assert "refresh_token" not in json.dumps(body)
    assert "id_token" not in json.dumps(body)
    return {"callback": cb, "session": body, "state": auth_qs["state"][0], "code": code}


def test_full_bff_login_reload_csrf_rotation_sse_and_logout():
    async def run():
        app, harness, now_ref, idp_http, upstream_http = _make_harness()
        try:
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app),
                base_url="https://app.maintai.test",
            ) as client:
                # 1. Anonymous requests fail closed cleanly.
                anon = await client.get("/auth/session")
                assert anon.status_code == 200 and anon.json() == {"authenticated": False}
                denied = await client.get("/api/v1/machines")
                assert denied.status_code == 401

                # 2. Authorization Code + PKCE login sets HttpOnly cookie and never exposes tokens.
                login_info = await _login_client(client, harness)
                csrf = login_info["session"]["csrfToken"]

                # Replay callback state must fail.
                replay = await client.get(
                    "/auth/callback",
                    params={"code": login_info["code"], "state": login_info["state"]},
                    follow_redirects=False,
                )
                assert replay.status_code == 400

                # Simulate browser F5 reload calling /auth/session again.
                reloaded = await client.get("/auth/session")
                assert reloaded.status_code == 200 and reloaded.json()["authenticated"] is True

                # 3. GET proxy injects Bearer token & strips browser Cookie.
                machines = await client.get("/api/v1/machines")
                assert machines.status_code == 200
                assert machines.json()["gen"] == 1

                # 4. Unsafe method requires CSRF header + trusted Origin.
                no_csrf = await client.post("/api/v1/alerts/A-1/ack", json={"note": "hi"})
                assert no_csrf.status_code == 403
                bad_origin = await client.post(
                    "/api/v1/alerts/A-1/ack",
                    json={"note": "hi"},
                    headers={"X-MaintAI-CSRF": csrf, "Origin": "https://evil.example"},
                )
                assert bad_origin.status_code == 403
                ok_post = await client.post(
                    "/api/v1/alerts/A-1/ack",
                    json={"note": "hi"},
                    headers={"X-MaintAI-CSRF": csrf, "Origin": "https://app.maintai.test"},
                )
                assert ok_post.status_code == 200
                assert ok_post.json()["body"] == {"note": "hi"}

                # 5. Concurrent server-side refresh with Refresh Token Rotation:
                # Advance past access_token expiry + skew; fire 5 concurrent GETs.
                now_ref[0] += 350.0
                results = await asyncio.gather(*(client.get("/api/v1/machines") for _ in range(5)))
                assert all(r.status_code == 200 for r in results)
                assert all(r.json()["gen"] == 2 for r in results)
                assert harness.refresh_calls == 1

                # 6. SSE streaming keeps text/event-stream and X-Accel-Buffering: no.
                async with client.stream(
                    "GET",
                    "/api/v1/events/stream?machine_id=M-001",
                    headers={"Accept": "text/event-stream"},
                ) as sse_resp:
                    assert sse_resp.status_code == 200
                    assert sse_resp.headers["x-accel-buffering"] == "no"
                    chunks = [chunk async for chunk in sse_resp.aiter_text()]
                    text = "".join(chunks)
                    assert "telemetry.received" in text
                    assert "prediction.completed" in text

                # 7. Logout enforces CSRF, deletes session, clears cookie, returns IdP logout URL.
                bad_logout = await client.post("/auth/logout")
                assert bad_logout.status_code == 403
                good_logout = await client.post(
                    "/auth/logout",
                    headers={"X-MaintAI-CSRF": csrf, "Origin": "https://app.maintai.test"},
                )
                assert good_logout.status_code == 200
                logout_url = good_logout.json()["logoutUrl"]
                assert logout_url.startswith(harness.issuer)
                assert "post_logout_redirect_uri=" in logout_url

                after_logout = await client.get("/auth/session")
                assert after_logout.json() == {"authenticated": False}
                after_api = await client.get("/api/v1/machines")
                assert after_api.status_code == 401
        finally:
            await idp_http.aclose()
            await upstream_http.aclose()

    asyncio.run(run())


def test_revoked_refresh_token_clears_session_and_returns_401():
    async def run():
        app, harness, now_ref, idp_http, upstream_http = _make_harness()
        try:
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app),
                base_url="https://app.maintai.test",
            ) as client:
                await _login_client(client, harness)
                # Revoke all refresh tokens on the IdP and advance clock past skew.
                harness.active_refresh_tokens.clear()
                now_ref[0] += 260.0
                resp = await client.get("/api/v1/machines")
                assert resp.status_code == 401
                assert "Max-Age=0" in resp.headers.get("set-cookie", "")
                assert (await client.get("/auth/session")).json() == {"authenticated": False}
        finally:
            await idp_http.aclose()
            await upstream_http.aclose()

    asyncio.run(run())


def test_config_rejects_missing_redis_without_memory_override():
    with pytest.raises(ValueError, match="BFF_REDIS_URL"):
        BffSettings.from_env(
            {
                "BFF_PUBLIC_ORIGIN": "https://app.maintai.test",
                "BFF_UPSTREAM_URL": "https://business-api.internal",
                "BFF_OIDC_ISSUER": "https://idp.test/realms/maintai",
                "BFF_OIDC_AUTHORIZATION_ENDPOINT": "https://idp.test/auth",
                "BFF_OIDC_TOKEN_ENDPOINT": "https://idp.test/token",
                "BFF_OIDC_JWKS_URL": "https://idp.test/jwks",
                "BFF_OIDC_CLIENT_ID": "maintai-business-ui",
                "BFF_OIDC_CLIENT_SECRET": "secret",
            }
        )
