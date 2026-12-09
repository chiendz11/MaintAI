"""FastAPI HTTP server for MaintAI Full BFF authentication and API/SSE proxying."""

from __future__ import annotations

import asyncio
import hmac
import secrets
import time
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse, RedirectResponse, StreamingResponse
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest

from .config import BffSettings
from .oidc import OidcClient, OidcError, generate_pkce_pair
from .store import (
    BffSession,
    LoginTransaction,
    MemorySessionStore,
    RedisSessionStore,
    SessionStore,
    hash_token,
)

_SAFE_METHODS = frozenset({"GET", "HEAD", "OPTIONS"})
_UNSAFE_METHODS = frozenset({"POST", "PUT", "PATCH", "DELETE"})
_FORWARD_REQUEST_HEADERS = (
    "accept",
    "content-type",
    "idempotency-key",
    "last-event-id",
    "x-request-id",
)
_HOP_BY_HOP_HEADERS = frozenset(
    {
        "connection",
        "keep-alive",
        "proxy-authenticate",
        "proxy-authorization",
        "te",
        "trailers",
        "transfer-encoding",
        "upgrade",
        "content-length",
    }
)
_PROXY_REQUESTS = Counter(
    "maintai_ui_bff_proxy_requests_total",
    "Total API/SSE requests proxied by the UI BFF.",
    ["method", "status"],
)
_TOKEN_REFRESHES = Counter(
    "maintai_ui_bff_token_refreshes_total",
    "Server-side OIDC refresh token operations.",
    ["outcome"],
)


def _error(status: int, code: str, *, retryable: bool = False) -> JSONResponse:
    return JSONResponse(
        status_code=status,
        content={"error": {"code": code, "retryable": retryable}},
        headers={"Cache-Control": "no-store"},
    )


def _safe_return_to(value: str | None, default: str) -> str:
    if not value:
        return default
    if (
        len(value) > 512
        or not value.startswith("/")
        or value.startswith("//")
        or any(ch in value for ch in ("\\", "\r", "\n"))
    ):
        return default
    return value


def _clear_cookie(response: Response, settings: BffSettings) -> None:
    response.delete_cookie(
        key=settings.cookie_name,
        path="/",
        httponly=True,
        secure=settings.cookie_secure,
        samesite="lax",
    )


def _set_session_cookie(response: Response, settings: BffSettings, sid: str) -> None:
    response.set_cookie(
        key=settings.cookie_name,
        value=sid,
        max_age=settings.session_idle_seconds,
        path="/",
        httponly=True,
        secure=settings.cookie_secure,
        samesite="lax",
    )


def _validate_csrf(request: Request, session: BffSession, settings: BffSettings) -> bool:
    origin = request.headers.get("origin")
    if origin:
        if origin.rstrip("/") not in settings.trusted_origins:
            return False
    else:
        fetch_site = request.headers.get("sec-fetch-site")
        if fetch_site and fetch_site not in {"same-origin", "none"}:
            return False
    csrf = request.headers.get("x-maintai-csrf", "")
    return bool(csrf) and hmac.compare_digest(csrf, session.csrf_token)


def create_app(
    settings: BffSettings,
    *,
    store: SessionStore | None = None,
    oidc_client: OidcClient | None = None,
    upstream_client: httpx.AsyncClient | None = None,
    clock: Callable[[], float] = time.time,
) -> FastAPI:
    """Create the MaintAI Full BFF ASGI application."""
    if store is None:
        if settings.allow_memory_store and not settings.redis_url:
            session_store: SessionStore = MemorySessionStore()
        else:
            session_store = RedisSessionStore(
                settings.redis_url,
                password=settings.redis_password,
                namespace=settings.redis_namespace,
            )
    else:
        session_store = store

    owns_store = store is None
    oidc = oidc_client or OidcClient(settings, clock=clock)
    owns_oidc = oidc_client is None
    upstream = upstream_client or httpx.AsyncClient(
        trust_env=False,
        follow_redirects=False,
        verify=settings.ca_file or True,
    )
    owns_upstream = upstream_client is None

    async def ensure_fresh_session(sid_hash: str, *, force: bool = False) -> BffSession | None:
        session = await session_store.get_session(sid_hash)
        if session is None:
            return None
        now = clock()
        if now >= session.max_expires_at:
            await session_store.delete_session(sid_hash)
            return None
        if not force and now < session.expires_at - settings.refresh_skew_seconds:
            return session
        if not session.refresh_token:
            if now >= session.expires_at:
                await session_store.delete_session(sid_hash)
                return None
            return session

        old_access = session.access_token
        lock_token = await session_store.acquire_refresh_lock(sid_hash, ttl_seconds=15)
        if lock_token is None:
            deadline = now + 5.0
            while clock() < deadline:
                await asyncio.sleep(0.05)
                updated = await session_store.get_session(sid_hash)
                if updated is None:
                    return None
                if updated.access_token != old_access and (
                    clock() < updated.expires_at - settings.refresh_skew_seconds
                ):
                    return updated
                lock_token = await session_store.acquire_refresh_lock(sid_hash, ttl_seconds=15)
                if lock_token is not None:
                    break
            else:
                raise OidcError("IDP_UNAVAILABLE", "Refresh lock timeout")

        try:
            current = await session_store.get_session(sid_hash)
            if current is None:
                return None
            now = clock()
            if now >= current.max_expires_at:
                await session_store.delete_session(sid_hash)
                return None
            if not force and now < current.expires_at - settings.refresh_skew_seconds:
                return current
            if force and current.access_token != old_access:
                return current
            if not current.refresh_token:
                if now >= current.expires_at:
                    await session_store.delete_session(sid_hash)
                    return None
                return current

            try:
                token_response = await oidc.refresh_tokens(current.refresh_token)
            except OidcError as exc:
                _TOKEN_REFRESHES.labels(outcome=exc.code.lower()).inc()
                if exc.code == "INVALID_GRANT":
                    await session_store.delete_session(sid_hash)
                    return None
                raise

            _TOKEN_REFRESHES.labels(outcome="ok").inc()
            now = clock()
            expires_at = oidc.compute_expires_at(token_response, now)
            new_id_token = token_response.get("id_token") or current.id_token
            profile_kwargs: dict = {}
            if isinstance(token_response.get("id_token"), str):
                # Access token refreshed cleanly; update profile only if id_token is signed & valid.
                try:
                    import jwt as pyjwt

                    id_claims = pyjwt.decode(
                        token_response["id_token"],
                        options={"verify_signature": False},
                    )
                    profile = oidc.extract_profile(id_claims, token_response["access_token"])
                    profile_kwargs = {
                        "name": profile["name"],
                        "role": profile["role"],
                        "roles": profile["roles"],
                        "subject": profile["subject"] or current.subject,
                        "can_manage": profile["can_manage"],
                    }
                except Exception:
                    profile_kwargs = {}

            updated_session = BffSession(
                sid_hash=current.sid_hash,
                access_token=token_response["access_token"],
                refresh_token=token_response.get("refresh_token") or current.refresh_token,
                id_token=new_id_token,
                expires_at=expires_at,
                max_expires_at=current.max_expires_at,
                csrf_token=current.csrf_token,
                name=profile_kwargs.get("name", current.name),
                role=profile_kwargs.get("role", current.role),
                roles=profile_kwargs.get("roles", current.roles),
                subject=profile_kwargs.get("subject", current.subject),
                can_manage=profile_kwargs.get("can_manage", current.can_manage),
            )
            ttl = min(
                settings.session_idle_seconds,
                max(1, int(updated_session.max_expires_at - now)),
            )
            await session_store.save_session(updated_session, ttl_seconds=ttl)
            return updated_session
        finally:
            await session_store.release_refresh_lock(sid_hash, lock_token)

    @asynccontextmanager
    async def lifespan(_: FastAPI):
        try:
            yield
        finally:
            if owns_upstream:
                await upstream.aclose()
            if owns_oidc:
                await oidc.close()
            if owns_store:
                await session_store.close()

    app = FastAPI(title="MaintAI UI BFF", openapi_url=None, docs_url=None, lifespan=lifespan)

    @app.get("/health/live")
    async def health_live() -> JSONResponse:
        return JSONResponse({"status": "ok"})

    @app.get("/health/ready")
    async def health_ready() -> JSONResponse:
        if not await session_store.ping():
            return JSONResponse(status_code=503, content={"status": "not_ready"})
        return JSONResponse({"status": "ready"})

    @app.get("/metrics")
    async def metrics() -> Response:
        return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)

    @app.get("/auth/session")
    async def auth_session(request: Request) -> JSONResponse:
        raw_sid = request.cookies.get(settings.cookie_name)
        if not raw_sid:
            return JSONResponse({"authenticated": False}, headers={"Cache-Control": "no-store"})
        sid_hash = hash_token(raw_sid)
        try:
            session = await ensure_fresh_session(sid_hash)
        except OidcError:
            return _error(503, "IDP_UNAVAILABLE", retryable=True)
        if session is None:
            response = JSONResponse({"authenticated": False}, headers={"Cache-Control": "no-store"})
            _clear_cookie(response, settings)
            return response
        return JSONResponse(
            {
                "authenticated": True,
                "name": session.name,
                "role": session.role,
                "roles": list(session.roles),
                "subject": session.subject,
                "canManage": session.can_manage,
                "csrfToken": session.csrf_token,
            },
            headers={"Cache-Control": "no-store"},
        )

    @app.get("/auth/login")
    async def auth_login(request: Request) -> Response:
        return_to = _safe_return_to(request.query_params.get("return_to"), settings.post_login_path)
        state = secrets.token_urlsafe(32)
        nonce = secrets.token_urlsafe(32)
        verifier, challenge = generate_pkce_pair()
        tx = LoginTransaction(
            code_verifier=verifier,
            nonce=nonce,
            return_to=return_to,
            created_at=clock(),
        )
        await session_store.save_transaction(hash_token(state), tx, ttl_seconds=300)
        redirect_uri = f"{settings.public_origin}/auth/callback"
        url = oidc.build_authorization_url(
            state=state,
            nonce=nonce,
            code_challenge=challenge,
            redirect_uri=redirect_uri,
        )
        return RedirectResponse(url=url, status_code=302, headers={"Cache-Control": "no-store"})

    @app.get("/auth/callback")
    async def auth_callback(request: Request) -> Response:
        if request.query_params.get("error"):
            return _error(400, "OIDC_ERROR")
        state = request.query_params.get("state", "")
        code = request.query_params.get("code", "")
        if not state or not code:
            return _error(400, "INVALID_CALLBACK")
        tx = await session_store.consume_transaction(hash_token(state))
        if tx is None:
            return _error(400, "INVALID_STATE")

        redirect_uri = f"{settings.public_origin}/auth/callback"
        try:
            tokens = await oidc.exchange_code(
                code=code, code_verifier=tx.code_verifier, redirect_uri=redirect_uri
            )
            id_token = tokens.get("id_token")
            if not isinstance(id_token, str):
                return _error(401, "INVALID_ID_TOKEN")
            id_claims = await oidc.verify_id_token(id_token, tx.nonce)
        except OidcError as exc:
            if exc.code == "IDP_UNAVAILABLE":
                return _error(503, exc.code, retryable=True)
            return _error(401, exc.code)

        now = clock()
        expires_at = oidc.compute_expires_at(tokens, now)
        profile = oidc.extract_profile(id_claims, tokens["access_token"])
        raw_sid = secrets.token_urlsafe(32)
        sid_hash = hash_token(raw_sid)
        session = BffSession(
            sid_hash=sid_hash,
            access_token=tokens["access_token"],
            refresh_token=tokens.get("refresh_token"),
            id_token=id_token,
            expires_at=expires_at,
            max_expires_at=now + settings.session_max_age_seconds,
            csrf_token=secrets.token_urlsafe(32),
            name=profile["name"],
            role=profile["role"],
            roles=profile["roles"],
            subject=profile["subject"],
            can_manage=profile["can_manage"],
        )
        await session_store.save_session(session, ttl_seconds=settings.session_idle_seconds)
        response = RedirectResponse(
            url=tx.return_to, status_code=302, headers={"Cache-Control": "no-store"}
        )
        _set_session_cookie(response, settings, raw_sid)
        return response

    @app.post("/auth/logout")
    async def auth_logout(request: Request) -> Response:
        raw_sid = request.cookies.get(settings.cookie_name)
        id_token: str | None = None
        if raw_sid:
            sid_hash = hash_token(raw_sid)
            session = await session_store.get_session(sid_hash)
            if session is not None:
                if not _validate_csrf(request, session, settings):
                    return _error(403, "CSRF_FAILED")
                id_token = session.id_token
                await session_store.delete_session(sid_hash)
        response = JSONResponse(
            {"logoutUrl": oidc.build_logout_url(id_token)},
            headers={"Cache-Control": "no-store"},
        )
        _clear_cookie(response, settings)
        return response

    @app.api_route(
        "/api/{rest:path}",
        methods=["GET", "POST", "PUT", "PATCH", "DELETE", "HEAD"],
    )
    async def proxy_api(request: Request) -> Response:
        raw_path = request.url.path
        if (
            raw_path != settings.upstream_prefix
            and not raw_path.startswith(settings.upstream_prefix + "/")
        ) or ".." in raw_path.split("/"):
            return _error(404, "NOT_FOUND")

        raw_sid = request.cookies.get(settings.cookie_name)
        if not raw_sid:
            return _error(401, "SESSION_EXPIRED")
        sid_hash = hash_token(raw_sid)

        session = await session_store.get_session(sid_hash)
        if session is None:
            response = _error(401, "SESSION_EXPIRED")
            _clear_cookie(response, settings)
            return response

        if request.method in _UNSAFE_METHODS and not _validate_csrf(request, session, settings):
            return _error(403, "CSRF_FAILED")

        try:
            session = await ensure_fresh_session(sid_hash)
        except OidcError:
            return _error(503, "IDP_UNAVAILABLE", retryable=True)
        if session is None:
            response = _error(401, "SESSION_EXPIRED")
            _clear_cookie(response, settings)
            return response

        body = b"" if request.method in _SAFE_METHODS else await request.body()
        query = request.url.query
        target_url = f"{settings.upstream_url}{raw_path}" + (f"?{query}" if query else "")
        is_sse = "text/event-stream" in request.headers.get(
            "accept", ""
        ).lower() or raw_path.endswith("/events/stream")
        timeout = (
            httpx.Timeout(connect=10.0, read=None, write=30.0, pool=10.0)
            if is_sse
            else httpx.Timeout(30.0)
        )

        async def _send(token: str) -> httpx.Response:
            fwd_headers = {"Authorization": f"Bearer {token}", "Accept-Encoding": "identity"}
            for name in _FORWARD_REQUEST_HEADERS:
                val = request.headers.get(name)
                if val is not None:
                    fwd_headers[name] = val
            req = upstream.build_request(
                request.method,
                target_url,
                headers=fwd_headers,
                content=body if body else None,
                timeout=timeout,
            )
            return await upstream.send(req, stream=True)

        try:
            upstream_resp = await _send(session.access_token)
        except httpx.HTTPError:
            _PROXY_REQUESTS.labels(method=request.method, status="502").inc()
            return _error(502, "DEPENDENCY_UNAVAILABLE", retryable=True)

        if upstream_resp.status_code == 401 and session.refresh_token:
            await upstream_resp.aclose()
            try:
                refreshed = await ensure_fresh_session(sid_hash, force=True)
            except OidcError:
                return _error(503, "IDP_UNAVAILABLE", retryable=True)
            if refreshed is None:
                _PROXY_REQUESTS.labels(method=request.method, status="401").inc()
                response = _error(401, "SESSION_EXPIRED")
                _clear_cookie(response, settings)
                return response
            try:
                upstream_resp = await _send(refreshed.access_token)
            except httpx.HTTPError:
                _PROXY_REQUESTS.labels(method=request.method, status="502").inc()
                return _error(502, "DEPENDENCY_UNAVAILABLE", retryable=True)

        _PROXY_REQUESTS.labels(method=request.method, status=str(upstream_resp.status_code)).inc()
        resp_headers = {
            k: v
            for k, v in upstream_resp.headers.items()
            if k.lower() not in _HOP_BY_HOP_HEADERS and k.lower() != "set-cookie"
        }
        content_type = upstream_resp.headers.get("content-type", "")
        if "text/event-stream" in content_type.lower() or is_sse:
            resp_headers["Cache-Control"] = "no-cache"
            resp_headers["X-Accel-Buffering"] = "no"

        async def _stream() -> AsyncIterator[bytes]:
            try:
                async for chunk in upstream_resp.aiter_raw():
                    yield chunk
            finally:
                await upstream_resp.aclose()

        response = StreamingResponse(
            _stream(),
            status_code=upstream_resp.status_code,
            headers=resp_headers,
            media_type=content_type or None,
        )
        if upstream_resp.status_code == 401:
            _clear_cookie(response, settings)
        return response

    return app
