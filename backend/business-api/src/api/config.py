"""Explicit Business DB/OIDC settings; local tests still require signed tokens."""

import ipaddress
import os
from dataclasses import dataclass, field
from urllib.parse import urlparse

from backend.shared.copilot.config import M7Settings
from backend.shared.projections.config import generations_enabled
from backend.shared.redis_bus import RedisSettings
from backend.shared.service_auth import INTERNAL_HOSTS, ServiceOAuthConfig, loopback  # noqa: F401
from business_sse.hub import SSESettings

from .history_config import HistorySettings


@dataclass(frozen=True)
class Settings:
    database_url: str = field(repr=False)
    issuer: str
    audience: str
    jwks_url: str
    roles_claim: str
    machines_claim: str
    host: str
    port: int
    processing_read_url: str | None = None
    processing_token_file: str | None = field(default=None, repr=False)
    sse: SSESettings = field(default_factory=SSESettings)
    history: HistorySettings | None = None
    m7: M7Settings | None = None
    projection_generations: bool = False
    processing_oauth: ServiceOAuthConfig | None = None
    redis: RedisSettings | None = None
    oidc_provider: str = "oidc"
    m2m_client_id: str | None = None
    m2m_required_scope: str | None = None
    default_machines: frozenset[str] = frozenset()

    @classmethod
    def from_env(cls, env=None):
        env = os.environ if env is None else env
        required = (
            "BUSINESS_DATABASE_URL",
            "BUSINESS_OIDC_ISSUER",
            "BUSINESS_OIDC_AUDIENCE",
            "BUSINESS_OIDC_JWKS_URL",
            "BUSINESS_ROLES_CLAIM",
            "BUSINESS_MACHINES_CLAIM",
        )
        if any(not env.get(key, "").strip() for key in required):
            raise ValueError("Business requires explicit DB, OIDC and claim mapping")
        db, issuer, audience, jwks, roles, machines = (env[key] for key in required)
        database = urlparse(db)
        if database.scheme not in {"postgres", "postgresql"} or not database.hostname:
            raise ValueError("Business owner PostgreSQL URL is required")
        local = env.get("BUSINESS_PROFILE", "shared") == "local-test"
        if env.get("BUSINESS_PROFILE", "shared") not in {"shared", "local-test"}:
            raise ValueError("Unsupported Business profile")
        host, port = env.get("BUSINESS_HOST", "0.0.0.0"), int(env.get("BUSINESS_PORT", "8003"))
        ipaddress.ip_address(host)
        if not 1 <= port <= 65535:
            raise ValueError("Invalid Business port")
        if local and (not loopback(database.hostname) or not (loopback(host) or host == "0.0.0.0")):
            raise ValueError("Local test Business binds to loopback with a local DB")
        for value in (issuer, jwks):
            url = urlparse(value)
            if (
                not url.hostname
                or url.username
                or url.password
                or url.query
                or url.fragment
                or url.scheme not in {"http", "https"}
            ):
                raise ValueError("Invalid explicit OIDC URL")
            if local and not loopback(url.hostname):
                raise ValueError("Local test issuer/JWKS must use loopback")
            if not local and url.scheme != "https":
                raise ValueError("Shared OIDC requires HTTPS")
        processing_url = env.get("BUSINESS_PROCESSING_READ_URL", "").strip()
        processing_token = env.get("BUSINESS_PROCESSING_TOKEN_FILE", "").strip()
        processing_oauth = ServiceOAuthConfig.from_env(env, local=local)
        has_credential = bool(processing_token) or processing_oauth is not None
        if bool(processing_url) != has_credential:
            raise ValueError("Processing status requires both service origin and credentials")
        if processing_url:
            url = urlparse(processing_url)
            if (
                not url.hostname
                or url.username
                or url.password
                or url.query
                or url.fragment
                or url.scheme not in {"http", "https"}
            ):
                raise ValueError("Invalid Processing service origin")
            if local and not loopback(url.hostname):
                raise ValueError("Local test Processing origin must use loopback")
            if not local and url.scheme != "https":
                raise ValueError("Shared Processing service origin requires HTTPS")
        oidc_provider = env.get("BUSINESS_OIDC_PROVIDER", "oidc").strip()
        if oidc_provider not in {"oidc", "cognito"}:
            raise ValueError("Unsupported Business OIDC provider")
        m2m_client_id = env.get("BUSINESS_M2M_CLIENT_ID", "").strip() or None
        m2m_required_scope = env.get("BUSINESS_M2M_REQUIRED_SCOPE", "").strip() or None
        if bool(m2m_client_id) != bool(m2m_required_scope):
            raise ValueError("M2M verification requires both client_id and required_scope")
        raw_default_machines = env.get("BUSINESS_OIDC_DEFAULT_MACHINES")
        if raw_default_machines is None:
            default_machines = frozenset()
        else:
            items = [item.strip() for item in raw_default_machines.split(",")]
            if not items or any(not item or item == "*" or "\x00" in item for item in items):
                raise ValueError("Invalid explicit BUSINESS_OIDC_DEFAULT_MACHINES")
            default_machines = frozenset(items)
        if m2m_client_id is not None and not default_machines:
            raise ValueError("M2M verification requires explicit default_machines")
        return cls(
            db,
            issuer,
            audience,
            jwks,
            roles,
            machines,
            host,
            port,
            processing_url or None,
            processing_token or None,
            SSESettings.from_env(env),
            HistorySettings.from_env(env, processing_url=processing_url, local=local),
            M7Settings.from_env(env, local=local),
            generations_enabled(env),
            processing_oauth,
            RedisSettings.from_env(env, local=local),
            oidc_provider,
            m2m_client_id,
            m2m_required_scope,
            default_machines,
        )
