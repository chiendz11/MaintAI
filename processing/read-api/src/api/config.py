"""Explicit read-only Processing DB/OIDC settings; signed tokens are required."""

import ipaddress
import os
from dataclasses import dataclass, field
from urllib.parse import urlparse

from .history_config import HistorySettings

INTERNAL_HOSTS = {
    "localhost",
    "127.0.0.1",
    "::1",
    "kafka",
    "postgres",
    "keycloak",
    "business-api",
    "business-consumer",
    "processing-worker",
    "processing-read-api",
    "processing-outbox-relay",
    "ml-service",
    "ml-service-shadow",
    "mlflow",
    "sensor",
    "simulator-ui",
    "storage-consumer",
    "minio",
    "rag-service",
}


def loopback(host):
    if not host:
        return False
    if (
        host in INTERNAL_HOSTS
        or host.endswith(".svc.cluster.local")
        or host.endswith(".local")
        or host.endswith(".localhost")
        or host.endswith(".internal")
    ):
        return True
    try:
        return host == "localhost" or ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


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
    history: HistorySettings | None = None
    oidc_provider: str = "oidc"
    m2m_client_id: str | None = None
    m2m_required_scope: str | None = None
    default_machines: frozenset[str] = frozenset()

    @classmethod
    def from_env(cls, env=None):
        env = os.environ if env is None else env
        required = (
            "PROCESSING_READ_DATABASE_URL",
            "PROCESSING_READ_OIDC_ISSUER",
            "PROCESSING_READ_OIDC_AUDIENCE",
            "PROCESSING_READ_OIDC_JWKS_URL",
            "PROCESSING_READ_ROLES_CLAIM",
            "PROCESSING_READ_MACHINES_CLAIM",
        )
        if any(not env.get(key, "").strip() for key in required):
            raise ValueError("Processing Read API requires explicit DB, OIDC and claim mapping")
        db, issuer, audience, jwks, roles, machines = (env[key] for key in required)
        database = urlparse(db)
        if database.scheme not in {"postgres", "postgresql"} or not database.hostname:
            raise ValueError("Processing Read API owner PostgreSQL URL is required")
        local = env.get("PROCESSING_READ_PROFILE", "shared") == "local-test"
        if env.get("PROCESSING_READ_PROFILE", "shared") not in {"shared", "local-test"}:
            raise ValueError("Unsupported Processing Read API profile")
        host, port = (
            env.get("PROCESSING_READ_HOST", "0.0.0.0"),
            int(env.get("PROCESSING_READ_PORT", "8004")),
        )
        ipaddress.ip_address(host)
        if not 1 <= port <= 65535:
            raise ValueError("Invalid Processing Read API port")
        if local and (not loopback(database.hostname) or not (loopback(host) or host == "0.0.0.0")):
            raise ValueError("Local test Processing Read API binds to loopback with a local DB")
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
        oidc_provider = env.get("PROCESSING_READ_OIDC_PROVIDER", "oidc").strip()
        if oidc_provider not in {"oidc", "cognito"}:
            raise ValueError("Unsupported Processing Read API OIDC provider")
        m2m_client_id = env.get("PROCESSING_READ_M2M_CLIENT_ID", "").strip() or None
        m2m_required_scope = env.get("PROCESSING_READ_M2M_REQUIRED_SCOPE", "").strip() or None
        if bool(m2m_client_id) != bool(m2m_required_scope):
            raise ValueError("M2M verification requires both client_id and required_scope")
        raw_default_machines = env.get("PROCESSING_READ_DEFAULT_MACHINES")
        if raw_default_machines is None:
            default_machines = frozenset()
        else:
            items = [item.strip() for item in raw_default_machines.split(",")]
            if not items or any(not item or item == "*" or "\x00" in item for item in items):
                raise ValueError("Invalid explicit PROCESSING_READ_DEFAULT_MACHINES")
            default_machines = frozenset(items)
        if m2m_client_id is not None and not default_machines:
            raise ValueError("M2M verification requires explicit default_machines")
        if oidc_provider == "cognito" and (m2m_client_id is None or not default_machines):
            raise ValueError(
                "Cognito verification requires explicit M2M client_id, "
                "required_scope and default_machines"
            )
        return cls(
            db,
            issuer,
            audience,
            jwks,
            roles,
            machines,
            host,
            port,
            HistorySettings.from_env(env, db, local=local),
            oidc_provider,
            m2m_client_id,
            m2m_required_scope,
            default_machines,
        )
