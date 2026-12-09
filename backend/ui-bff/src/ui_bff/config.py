"""Configuration loader and strict validation for MaintAI UI BFF."""

from __future__ import annotations

import ipaddress
import os
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import urlparse

from backend.shared.service_auth import loopback


def _validate_url(
    value: str,
    name: str,
    *,
    allow_http_internal: bool = False,
) -> str:
    cleaned = value.strip().rstrip("/")
    parsed = urlparse(cleaned)
    if (
        not cleaned
        or not parsed.hostname
        or parsed.username
        or parsed.password
        or parsed.query
        or parsed.fragment
        or parsed.scheme not in {"http", "https"}
    ):
        raise ValueError(f"{name} must be a valid HTTP(S) URL without credentials/query")
    if parsed.scheme == "http":
        if not allow_http_internal or not loopback(parsed.hostname):
            raise ValueError(f"{name} requires HTTPS outside loopback/internal endpoints")
    return cleaned


def _validate_prefix(value: str, name: str) -> str:
    cleaned = value.strip()
    if (
        not cleaned.startswith("/")
        or cleaned.startswith("//")
        or any(ch in cleaned for ch in ("?", "#", "\\", "\r", "\n"))
    ):
        raise ValueError(f"{name} must be a relative path starting with '/'")
    return "/" if cleaned == "/" else cleaned.rstrip("/")


def _parse_int(env: Mapping[str, str], name: str, default: int, *, low: int, high: int) -> int:
    raw = env.get(name, str(default)).strip()
    try:
        value = int(raw)
    except ValueError as exc:
        raise ValueError(f"{name} must be an integer") from exc
    if not low <= value <= high:
        raise ValueError(f"{name} must be between {low} and {high}")
    return value


def _is_loopback_literal(hostname: str | None) -> bool:
    return hostname in {"localhost", "127.0.0.1", "::1"}


@dataclass(frozen=True)
class BffSettings:
    host: str
    port: int
    public_origin: str
    upstream_url: str
    upstream_prefix: str
    oidc_issuer: str
    oidc_authorization_endpoint: str
    oidc_token_endpoint: str
    oidc_jwks_url: str
    oidc_client_id: str
    oidc_client_secret: str = field(repr=False)
    oidc_end_session_endpoint: str = ""
    oidc_logout_mode: str = "oidc"
    oidc_scope: str = "openid profile"
    oidc_audience: str = ""
    roles_claim: str = "roles"
    manage_roles: frozenset[str] = frozenset({"TECHNICIAN", "ADMIN"})
    post_login_path: str = "/machines"
    post_logout_path: str = "/machines"
    cookie_name: str = "maintai_business_session"
    cookie_secure: bool = True
    session_idle_seconds: int = 3600
    session_max_age_seconds: int = 43200
    refresh_skew_seconds: int = 60
    redis_url: str = ""
    redis_password: str = field(default="", repr=False)
    redis_namespace: str = "business"
    allow_memory_store: bool = False
    ca_file: str = ""
    trusted_origins: frozenset[str] = frozenset()

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> BffSettings:
        values = os.environ if env is None else env
        required = (
            "BFF_PUBLIC_ORIGIN",
            "BFF_UPSTREAM_URL",
            "BFF_OIDC_ISSUER",
            "BFF_OIDC_AUTHORIZATION_ENDPOINT",
            "BFF_OIDC_TOKEN_ENDPOINT",
            "BFF_OIDC_JWKS_URL",
            "BFF_OIDC_CLIENT_ID",
        )
        for key in required:
            if not values.get(key, "").strip():
                raise ValueError(f"Missing required BFF setting: {key}")

        host = values.get("BFF_HOST", "0.0.0.0").strip()
        ipaddress.ip_address(host)
        port = _parse_int(values, "BFF_PORT", 8085, low=1, high=65535)

        public_origin = _validate_url(
            values["BFF_PUBLIC_ORIGIN"], "BFF_PUBLIC_ORIGIN", allow_http_internal=True
        )
        public_parsed = urlparse(public_origin)
        if public_parsed.scheme == "http" and not _is_loopback_literal(public_parsed.hostname):
            raise ValueError("BFF_PUBLIC_ORIGIN may use HTTP only for loopback tests")

        upstream_url = _validate_url(
            values["BFF_UPSTREAM_URL"], "BFF_UPSTREAM_URL", allow_http_internal=True
        )
        upstream_prefix = _validate_prefix(
            values.get("BFF_UPSTREAM_PREFIX", "/api"), "BFF_UPSTREAM_PREFIX"
        )

        oidc_issuer = _validate_url(
            values["BFF_OIDC_ISSUER"], "BFF_OIDC_ISSUER", allow_http_internal=True
        )
        oidc_auth_ep = _validate_url(
            values["BFF_OIDC_AUTHORIZATION_ENDPOINT"],
            "BFF_OIDC_AUTHORIZATION_ENDPOINT",
            allow_http_internal=True,
        )
        oidc_token_ep = _validate_url(
            values["BFF_OIDC_TOKEN_ENDPOINT"],
            "BFF_OIDC_TOKEN_ENDPOINT",
            allow_http_internal=True,
        )
        oidc_jwks_url = _validate_url(
            values["BFF_OIDC_JWKS_URL"],
            "BFF_OIDC_JWKS_URL",
            allow_http_internal=True,
        )
        raw_end_session = values.get("BFF_OIDC_END_SESSION_ENDPOINT", "").strip()
        oidc_end_session = (
            _validate_url(
                raw_end_session,
                "BFF_OIDC_END_SESSION_ENDPOINT",
                allow_http_internal=True,
            )
            if raw_end_session
            else ""
        )

        logout_mode = values.get("BFF_OIDC_LOGOUT_MODE", "oidc").strip().lower()
        if logout_mode not in {"oidc", "cognito"}:
            raise ValueError("BFF_OIDC_LOGOUT_MODE must be 'oidc' or 'cognito'")

        secret_file = values.get("BFF_OIDC_CLIENT_SECRET_FILE", "").strip()
        if secret_file:
            path = Path(secret_file)
            if not path.is_file():
                raise ValueError(f"BFF_OIDC_CLIENT_SECRET_FILE does not exist: {secret_file}")
            client_secret = path.read_text(encoding="utf-8").strip()
        else:
            client_secret = values.get("BFF_OIDC_CLIENT_SECRET", "").strip()
        if not client_secret:
            raise ValueError("BFF requires BFF_OIDC_CLIENT_SECRET_FILE or BFF_OIDC_CLIENT_SECRET")

        scope = values.get("BFF_OIDC_SCOPE", "openid profile").strip()
        if "openid" not in scope.split():
            raise ValueError("BFF_OIDC_SCOPE must include openid")

        manage_roles = frozenset(
            role.strip()
            for role in values.get("BFF_MANAGE_ROLES", "TECHNICIAN,ADMIN").split(",")
            if role.strip()
        )
        post_login = _validate_prefix(
            values.get("BFF_POST_LOGIN_PATH", "/machines"), "BFF_POST_LOGIN_PATH"
        )
        post_logout = _validate_prefix(
            values.get("BFF_POST_LOGOUT_PATH", "/machines"), "BFF_POST_LOGOUT_PATH"
        )
        cookie_name = values.get("BFF_COOKIE_NAME", "maintai_business_session").strip()
        if not cookie_name or any(ch in cookie_name for ch in (" ", ";", "=", ",")):
            raise ValueError("Invalid BFF_COOKIE_NAME")

        cookie_secure_raw = values.get("BFF_COOKIE_SECURE", "").strip().lower()
        if cookie_secure_raw == "false":
            if public_parsed.scheme != "http" or not _is_loopback_literal(public_parsed.hostname):
                raise ValueError("BFF_COOKIE_SECURE=false is only allowed on loopback HTTP")
            cookie_secure = False
        else:
            cookie_secure = True

        idle_seconds = _parse_int(values, "BFF_SESSION_IDLE_SECONDS", 3600, low=60, high=86400)
        max_age_seconds = _parse_int(
            values, "BFF_SESSION_MAX_AGE_SECONDS", 43200, low=idle_seconds, high=604800
        )
        refresh_skew = _parse_int(values, "BFF_REFRESH_SKEW_SECONDS", 60, low=0, high=600)

        allow_memory = values.get("BFF_ALLOW_MEMORY_STORE", "false").strip().lower() == "true"
        redis_url = values.get("BFF_REDIS_URL", "").strip()
        if not redis_url and not allow_memory:
            raise ValueError("BFF_REDIS_URL is required unless BFF_ALLOW_MEMORY_STORE=true")
        if redis_url:
            parsed_redis = urlparse(redis_url)
            if parsed_redis.scheme not in {"redis", "rediss"} or not parsed_redis.hostname:
                raise ValueError("BFF_REDIS_URL must be a valid redis:// or rediss:// URL")

        redis_password = (
            values.get("BFF_REDIS_PASSWORD", "").strip()
            or values.get("BUSINESS_REDIS_PASSWORD", "").strip()
        )
        redis_namespace = values.get("BFF_REDIS_NAMESPACE", cookie_name).strip() or "business"

        trusted_raw = values.get("BFF_TRUSTED_ORIGINS", "").strip()
        trusted_set = {public_origin}
        if trusted_raw:
            for item in trusted_raw.split(","):
                item = item.strip()
                if item:
                    trusted_set.add(
                        _validate_url(item, "BFF_TRUSTED_ORIGINS", allow_http_internal=True)
                    )

        return cls(
            host=host,
            port=port,
            public_origin=public_origin,
            upstream_url=upstream_url,
            upstream_prefix=upstream_prefix,
            oidc_issuer=oidc_issuer,
            oidc_authorization_endpoint=oidc_auth_ep,
            oidc_token_endpoint=oidc_token_ep,
            oidc_jwks_url=oidc_jwks_url,
            oidc_client_id=values["BFF_OIDC_CLIENT_ID"].strip(),
            oidc_client_secret=client_secret,
            oidc_end_session_endpoint=oidc_end_session,
            oidc_logout_mode=logout_mode,
            oidc_scope=scope,
            oidc_audience=values.get("BFF_OIDC_AUDIENCE", "").strip(),
            roles_claim=values.get("BFF_ROLES_CLAIM", "roles").strip() or "roles",
            manage_roles=manage_roles,
            post_login_path=post_login,
            post_logout_path=post_logout,
            cookie_name=cookie_name,
            cookie_secure=cookie_secure,
            session_idle_seconds=idle_seconds,
            session_max_age_seconds=max_age_seconds,
            refresh_skew_seconds=refresh_skew,
            redis_url=redis_url,
            redis_password=redis_password,
            redis_namespace=redis_namespace,
            allow_memory_store=allow_memory,
            ca_file=values.get("BFF_CA_FILE", "").strip(),
            trusted_origins=frozenset(trusted_set),
        )
