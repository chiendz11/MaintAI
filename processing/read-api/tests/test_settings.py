"""Explicit owner DB and OIDC configuration; no Kafka dependency."""

import pytest


def environment():
    return {
        "PROCESSING_READ_DATABASE_URL": "postgresql://reader@127.0.0.1/test",
        "PROCESSING_READ_OIDC_ISSUER": "http://127.0.0.1:18080/issuer",
        "PROCESSING_READ_OIDC_AUDIENCE": "processing-internal",
        "PROCESSING_READ_OIDC_JWKS_URL": "http://127.0.0.1:18080/keys",
        "PROCESSING_READ_ROLES_CLAIM": "roles",
        "PROCESSING_READ_MACHINES_CLAIM": "machines",
        "PROCESSING_READ_PROFILE": "local-test",
        "PROCESSING_READ_HOST": "127.0.0.1",
    }


def test_read_api_config_does_not_require_worker_ml_or_kafka_configuration():
    from processing_read_api.config import Settings

    settings = Settings.from_env(environment())
    assert settings.audience == "processing-internal"
    assert settings.host == "127.0.0.1"
    assert "reader@" not in repr(settings)


@pytest.mark.parametrize(
    "changes",
    [
        {"PROCESSING_READ_DATABASE_URL": ""},
        {"PROCESSING_READ_OIDC_AUDIENCE": ""},
        {"PROCESSING_READ_PROFILE": "shared"},
        {"PROCESSING_READ_HOST": "8.8.8.8"},
        {"PROCESSING_READ_DATABASE_URL": "postgresql://reader@remote.invalid/test"},
    ],
)
def test_read_api_config_fails_closed_for_missing_or_unsafe_settings(changes):
    from processing_read_api.config import Settings

    with pytest.raises(ValueError):
        Settings.from_env({**environment(), **changes})


def test_read_api_accepts_rfc6761_localhost_subdomain_issuer():
    from processing_read_api.config import Settings

    settings = Settings.from_env(
        {
            **environment(),
            "PROCESSING_READ_OIDC_ISSUER": "https://auth.maintai.localhost/realms/maintai",
        }
    )
    assert settings.issuer == "https://auth.maintai.localhost/realms/maintai"


def test_read_api_cognito_m2m_requires_explicit_client_scope_and_machines():
    from processing_read_api.config import Settings

    settings = Settings.from_env(
        {
            **environment(),
            "PROCESSING_READ_OIDC_PROVIDER": "cognito",
            "PROCESSING_READ_M2M_CLIENT_ID": "m2m-processing",
            "PROCESSING_READ_M2M_REQUIRED_SCOPE": "https://api.test/processing:read",
            "PROCESSING_READ_DEFAULT_MACHINES": "M-001,M-002",
        }
    )
    assert settings.oidc_provider == "cognito"
    assert settings.m2m_client_id == "m2m-processing"
    assert settings.m2m_required_scope == "https://api.test/processing:read"
    assert settings.default_machines == frozenset({"M-001", "M-002"})

    for bad in (
        {"PROCESSING_READ_OIDC_PROVIDER": "cognito"},
        {
            "PROCESSING_READ_OIDC_PROVIDER": "cognito",
            "PROCESSING_READ_M2M_CLIENT_ID": "m2m-processing",
            "PROCESSING_READ_M2M_REQUIRED_SCOPE": "https://api.test/processing:read",
            "PROCESSING_READ_DEFAULT_MACHINES": "*",
        },
    ):
        with pytest.raises(ValueError):
            Settings.from_env({**environment(), **bad})
