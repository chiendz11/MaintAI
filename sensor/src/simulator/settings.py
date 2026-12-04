"""Validated configuration for the single durable Sensor controller."""

import ipaddress
import math
import os
from pathlib import Path
from typing import Literal
from urllib.parse import urlsplit

from pydantic import Field, model_validator

from simulator.config import SimulatorConfig

INTERNAL_HOSTS = {
    "localhost",
    "127.0.0.1",
    "::1",
    "kafka",
    "mosquitto",
    "emqx",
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


def loopback(host: str | None) -> bool:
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
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host or "").is_loopback
    except ValueError:
        return False


def safe_url(value: str, *, local: bool = False) -> bool:
    url = urlsplit(value)
    return bool(
        url.hostname
        and not url.username
        and not url.password
        and not url.fragment
        and not url.query
        and (url.scheme == "https" or ((local or loopback(url.hostname)) and url.scheme == "http"))
    )


class RuntimeSettings(SimulatorConfig):
    state_path: Path = Path("sensor/output/state.sqlite3")
    host: str = "127.0.0.1"
    port: int = Field(default=8005, ge=1, le=65535)
    auth_mode: Literal["jwt", "local"] = "jwt"
    jwt_issuer: str = ""
    jwt_audience: str = "simulator-control"
    jwks_url: str = ""
    roles_claim: str = "roles"
    machines_claim: str = "machine_ids"
    control_scope: str = "simulator:control"
    cors_origins: list[str] = Field(default_factory=list)
    ingestion_auth: Literal["token_file", "oauth", "none"] = "token_file"
    ingestion_token_file: Path | None = None
    oauth_token_url: str = ""
    oauth_client_id: str = ""
    oauth_secret_file: Path | None = None
    oauth_scope: str = "sensor:write"
    transport_mode: Literal["http", "mqtt"] = "http"
    mqtt_host: str = "mosquitto"
    mqtt_port: int = Field(default=1883, ge=1, le=65535)
    mqtt_topic_prefix: str = "maintai/v1/site/local/machines"
    mqtt_qos: Literal[1] = 1
    mqtt_publish_status: bool = True
    mqtt_tls_enabled: bool = False
    mqtt_ca_certs: Path | None = None
    mqtt_certfile: Path | None = None
    mqtt_keyfile: Path | None = None
    mqtt_username: str = ""
    mqtt_password: str = Field(default="", repr=False)
    mqtt_password_file: Path | None = None
    spool_max_records: int = Field(default=100_000, ge=1)
    spool_max_bytes: int = Field(default=134_217_728, ge=1024)
    spool_max_records_per_machine: int | None = Field(default=None, ge=1)
    quarantine_max_records: int = Field(default=10_000, ge=1)
    spool_ttl_seconds: float = Field(default=86400, gt=0)
    retry_max_seconds: float = Field(default=60, ge=1, le=300)
    send_workers: int = Field(default=16, ge=1, le=64)
    initial_state: Literal["RUNNING", "PAUSED"] = "RUNNING"
    max_control_body_bytes: int = Field(default=4096, ge=256, le=65536)
    receipt_max_count: int = Field(default=100000, ge=1)

    @model_validator(mode="after")
    def secure_runtime(self):
        local = self.auth_mode == "local"
        if local and not loopback(self.host):
            raise ValueError("Local anonymous control must bind to loopback")
        if not local and (not safe_url(self.jwt_issuer) or not safe_url(self.jwks_url)):
            raise ValueError("Shared runtime requires HTTPS issuer and JWKS URL")
        if not safe_url(str(self.backend_base_url), local=local):
            raise ValueError("Ingestion requires HTTPS (HTTP loopback only in local mode)")
        if (
            self.transport_mode == "http"
            and self.ingestion_auth == "none"
            and not (local and loopback(self.backend_base_url.host))
        ):
            raise ValueError("Anonymous ingestion is limited to explicit local mode and loopback")
        if (
            self.transport_mode == "http"
            and self.ingestion_auth == "token_file"
            and (self.ingestion_token_file is None)
        ):
            raise ValueError("Ingestion token file is required")
        if (
            self.transport_mode == "http"
            and self.ingestion_auth == "oauth"
            and not (
                safe_url(self.oauth_token_url, local=local)
                and self.oauth_client_id
                and self.oauth_secret_file
            )
        ):
            raise ValueError("OAuth needs approved token URL, client ID and secret file")
        if self.transport_mode == "mqtt":
            if not self.mqtt_host.strip():
                raise ValueError("MQTT host is required when SIM_TRANSPORT_MODE=mqtt")
            if not self.mqtt_topic_prefix.strip() or any(
                ch in self.mqtt_topic_prefix for ch in ("+", "#")
            ):
                raise ValueError("MQTT topic prefix must be explicit without wildcards")
            if (self.mqtt_certfile is None) != (self.mqtt_keyfile is None):
                raise ValueError("Both MQTT client cert and key files are required")
            if (
                self.mqtt_certfile is not None or self.mqtt_ca_certs is not None
            ) and not self.mqtt_tls_enabled:
                raise ValueError("MQTT certificates require SIM_MQTT_TLS_ENABLED=true")
            if (
                self.mqtt_password or self.mqtt_password_file is not None
            ) and not self.mqtt_username.strip():
                raise ValueError("MQTT password requires SIM_MQTT_USERNAME")
            if not local and not loopback(self.mqtt_host):
                has_user_auth = bool(
                    self.mqtt_username.strip()
                    and (self.mqtt_password or self.mqtt_password_file is not None)
                )
                has_mtls = self.mqtt_certfile is not None and self.mqtt_keyfile is not None
                if not self.mqtt_tls_enabled or not (has_user_auth or has_mtls):
                    raise ValueError(
                        "Shared external MQTT requires SIM_MQTT_TLS_ENABLED=true and auth or mTLS"
                    )
        if self.spool_max_records_per_machine is None:
            self.spool_max_records_per_machine = math.ceil(
                self.spool_max_records / max(1, self.machine_count) * 1.5
            )
        if self.interval_ms <= 0:
            raise ValueError("Durable runtime requires a positive per-machine interval")
        for origin in self.cors_origins:
            parsed = urlsplit(origin)
            if not safe_url(origin, local=local) or parsed.path not in ("", "/") or origin == "*":
                raise ValueError("CORS must contain explicit approved origins")
        return self

    @classmethod
    def from_env(cls, overrides: dict | None = None):
        import json

        values = SimulatorConfig.from_env().model_dump()
        values["loop_dataset"] = os.environ.get("SIM_LOOP_DATASET", "true")
        for name in cls.model_fields.keys() - SimulatorConfig.model_fields.keys():
            env = os.environ.get(f"SIM_{name.upper()}")
            if env is not None:
                values[name] = json.loads(env) if name == "cors_origins" else env
        values.update({k: v for k, v in (overrides or {}).items() if v is not None})
        return cls.model_validate(values)
