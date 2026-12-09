"""Explicit local-fixture runtime until the serving-bound identity handoff freezes.

HTTP clients and domain callbacks support reviewed provider contracts. This entry
point deliberately cannot turn an example identity file into shared deployment.
"""

import ipaddress
import os
from dataclasses import dataclass, field, fields
from pathlib import Path
from urllib.parse import urlparse

from maintai_messaging.config import KafkaSettings, KeyedSettings
from maintai_messaging.contracts import strict_json
from maintai_messaging.outcomes import ModelIdentity
from processing.shared.data_quality.machine_registry import OAuthClientCredentials
from processing.shared.data_quality.validator import FeatureValidator
from processing.shared.risk_engine.policy import RiskPolicy

from .observability import probe_host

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
    "ml-service-mirror",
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
class WorkerSettings:
    profile: str
    kafka: KafkaSettings
    database_url: str = field(repr=False)
    business_url: str
    ml_url: str
    schema_directory: Path
    validator: FeatureValidator
    policy: RiskPolicy
    identity_fixture: ModelIdentity
    health_port: int
    health_host: str = "127.0.0.1"
    registry_token: str | None = field(default=None, repr=False)
    registry_oauth: OAuthClientCredentials | None = field(default=None, repr=False)
    ml_oauth: OAuthClientCredentials | None = field(default=None, repr=False)
    ml_oauth_ca_file: str | None = None
    execution_mode: str = "serial"
    keyed_limits: KeyedSettings = field(default_factory=KeyedSettings)

    @staticmethod
    def _read_registry_oauth(env, *, local: bool = True) -> OAuthClientCredentials | None:
        token_url = env.get("BUSINESS_OAUTH_TOKEN_URL", "").strip()
        client_id = env.get("BUSINESS_OAUTH_CLIENT_ID", "").strip()
        secret_file = env.get("BUSINESS_OAUTH_SECRET_FILE", "").strip()
        scope = env.get("BUSINESS_OAUTH_SCOPE", "").strip() or None
        present = [bool(value) for value in (token_url, client_id, secret_file)]
        if not any(present):
            if scope is not None:
                raise ValueError("Incomplete BUSINESS_OAUTH_* configuration for registry auth")
            return None
        if not all(present):
            raise ValueError("Incomplete BUSINESS_OAUTH_* configuration for registry auth")
        if env.get("BUSINESS_BEARER_TOKEN"):
            raise ValueError("Specify either BUSINESS_BEARER_TOKEN or BUSINESS_OAUTH_*, not both")
        parsed = urlparse(token_url)
        if (
            parsed.scheme not in {"http", "https"}
            or not parsed.hostname
            or (local and not loopback(parsed.hostname))
            or (not local and parsed.scheme != "https" and not loopback(parsed.hostname))
            or parsed.username
            or parsed.password
            or parsed.query
            or parsed.fragment
        ):
            raise ValueError("Fixture Business OAuth token URL must be a loopback HTTP(S) URL")
        try:
            client_secret = Path(secret_file).read_text(encoding="utf-8").strip()
        except OSError as exc:
            raise ValueError("Business OAuth client secret file could not be read") from exc
        if not client_secret:
            raise ValueError("Business OAuth client secret file is empty")
        return OAuthClientCredentials(
            token_url=token_url,
            client_id=client_id,
            client_secret=client_secret,
            scope=scope,
        )

    @staticmethod
    def _read_ml_oauth(env) -> OAuthClientCredentials | None:
        prefix = "PROCESSING_ML_OAUTH_"
        keys = ("TOKEN_URL", "CLIENT_ID", "SECRET_FILE", "SCOPE")
        token_url, client_id, secret_file, scope = (
            env.get(prefix + key, "").strip() for key in keys
        )
        if not any((token_url, client_id, secret_file, scope, env.get(prefix + "CA_FILE"))):
            return None
        if not all((token_url, client_id, secret_file, scope)):
            raise ValueError("Incomplete PROCESSING_ML_OAUTH_* configuration")
        url = urlparse(token_url)
        if url.scheme != "https" and not (url.scheme == "http" and loopback(url.hostname)):
            raise ValueError("ML OAuth requires HTTPS or a local fixture token endpoint")
        try:
            client_secret = Path(secret_file).read_text(encoding="utf-8").strip()
        except (OSError, UnicodeError) as exc:
            raise ValueError("ML OAuth client secret file could not be read") from exc
        return OAuthClientCredentials(token_url, client_id, client_secret, scope)

    @classmethod
    def from_env(cls, env=None):
        env = os.environ if env is None else env
        mode = env.get("PROCESSING_EXECUTION_MODE", "serial")
        if mode not in {"serial", "keyed"}:
            raise ValueError("Unsupported Processing execution mode")
        profile = env.get("PROCESSING_PROFILE", "")
        if profile not in {"local-fixture", "shared"}:
            raise ValueError(
                "Shared worker requires explicit 'local-fixture' or 'shared' profile"
            )
        local = profile == "local-fixture"
        kafka = KafkaSettings.from_env(env)
        dsn = env.get("PROCESSING_DATABASE_URL", "")
        business, ml = env.get("BUSINESS_BASE_URL", ""), env.get("ML_BASE_URL", "")
        db = urlparse(dsn)
        if local:
            if not kafka.local_mode or not kafka.group_prefix or not kafka.producer_git_sha:
                raise ValueError(
                    "Fixture worker requires local Kafka, a group prefix and producer Git identity"
                )
            if any(
                not loopback(server.rsplit(":", 1)[0].strip("[]"))
                for server in kafka.bootstrap_servers.split(",")
            ):
                raise ValueError("Fixture worker requires a loopback broker")
            if db.scheme not in {"postgres", "postgresql"} or not loopback(db.hostname):
                raise ValueError("Fixture worker requires an isolated loopback PostgreSQL URL")
        else:
            if (
                kafka.local_mode
                or kafka.security_protocol != "SASL_SSL"
                or not kafka.producer_git_sha
            ):
                raise ValueError(
                    "Shared worker requires SASL_SSL Kafka (non-local) and producer Git identity"
                )
            if db.scheme not in {"postgres", "postgresql"} or not db.hostname:
                raise ValueError("Shared worker requires a valid PostgreSQL URL")
        for url in (business, ml):
            parsed = urlparse(url)
            valid_scheme = (
                parsed.scheme in {"http", "https"} and loopback(parsed.hostname)
                if local
                else parsed.scheme == "https"
                or (parsed.scheme == "http" and loopback(parsed.hostname))
            )
            if (
                not valid_scheme
                or not parsed.hostname
                or parsed.username
                or parsed.query
                or parsed.fragment
                or parsed.path not in {"", "/"}
            ):
                raise ValueError("Invalid Business/ML provider origin URL")
        registry_oauth = cls._read_registry_oauth(env, local=local)
        try:
            schemas = Path(env["PROCESSING_SCHEMA_DIRECTORY"]).resolve()
            for name in ("features", "common", "business", "prediction"):
                if not (schemas / f"{name}.schema.json").is_file():
                    raise ValueError("HTTP contract schemas are missing")
            validator = FeatureValidator.from_file(
                schemas / "features.schema.json",
                version=env.get("PROCESSING_VALIDATOR_VERSION", "sensor-validator-1.0.0"),
            )
            policy = RiskPolicy.from_file(Path(env["PROCESSING_RISK_POLICY_FILE"]))
            fixture = strict_json(Path(env["PROCESSING_MODEL_IDENTITY_FIXTURE"]).read_bytes())
            identity = ModelIdentity(
                **{item.name: fixture[item.name] for item in fields(ModelIdentity)}
            )
            port = int(env.get("PROCESSING_HEALTH_PORT", "8081"))
            if not 1 <= port <= 65535:
                raise ValueError("Invalid health port")
        except (OSError, KeyError, TypeError, ValueError) as exc:
            raise ValueError(
                "Invalid Processing schemas, policy, fixture identity or probe config"
            ) from exc
        return cls(
            profile,
            kafka,
            dsn,
            business,
            ml,
            schemas,
            validator,
            policy,
            identity,
            port,
            health_host=probe_host(env),
            registry_token=env.get("BUSINESS_BEARER_TOKEN"),
            registry_oauth=registry_oauth,
            ml_oauth=cls._read_ml_oauth(env),
            ml_oauth_ca_file=env.get("PROCESSING_ML_OAUTH_CA_FILE") or None,
            execution_mode=mode,
            keyed_limits=KeyedSettings.from_env(env),
        )
