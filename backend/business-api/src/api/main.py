"""Business REST/SSE runtime, owner-local projections and Processing HTTP facade."""

import argparse
import logging
import sys

import httpx
import uvicorn
from backend.shared.alerts.repository import AlertRepository
from backend.shared.persistence.pool import ConnectionPool
from backend.shared.persistence.projections import ProjectionRepository
from backend.shared.persistence.registry import RegistryRepository
from backend.shared.redis_bus import BusinessRedisBus
from backend.shared.service_auth import ServiceOAuthTokenProvider
from business_processing_client import ProcessingStatusClient
from business_sse.hub import NotificationHub

from .app import create_app
from .auth import IdentityVerifier, jwks_fetcher
from .config import Settings
from .history_config import build as build_history


def main(argv=None):
    parser = argparse.ArgumentParser(description="Business REST/SSE snapshots and event status API")
    parser.parse_args(argv)
    pool = None
    redis_bus = None
    try:
        settings = Settings.from_env()
        redis_bus = BusinessRedisBus(settings.redis) if settings.redis is not None else None
        pool = ConnectionPool(
            settings.database_url,
            size=12,
            connect_timeout=2,
            options=(
                "-c statement_timeout=3000 -c lock_timeout=2000 "
                "-c idle_in_transaction_session_timeout=30000"
            ),
        )
        repository = RegistryRepository(pool)
        verifier = IdentityVerifier(
            issuer=settings.issuer,
            audience=settings.audience,
            roles_claim=settings.roles_claim,
            machines_claim=settings.machines_claim,
            fetch_jwks=jwks_fetcher(settings.jwks_url),
            provider=settings.oidc_provider,
            m2m_client_id=settings.m2m_client_id,
            m2m_required_scope=settings.m2m_required_scope,
            default_machines=settings.default_machines,
        )
        token_provider = (
            ServiceOAuthTokenProvider(settings.processing_oauth)
            if settings.processing_oauth
            else None
        )
        status_client = None
        if settings.processing_read_url:
            status_client = ProcessingStatusClient(
                httpx.AsyncClient(trust_env=False, follow_redirects=False),
                base_url=settings.processing_read_url,
                token_file=settings.processing_token_file,
                token_provider=token_provider,
            )
        logging.basicConfig(level=logging.INFO, format="%(message)s")
        alerts = AlertRepository(
            repository.connection_factory,
            channel=settings.sse.alert_channel,
            redis_bus=redis_bus,
        )
        projections = ProjectionRepository(
            repository.connection_factory,
            alert_reader=alerts.active,
            generations=settings.projection_generations,
        )
        from backend.shared.copilot.repository import BriefRepository
        from backend.shared.monitoring.runtime import catalog

        briefs = (
            BriefRepository(repository.connection_factory, redis_bus=redis_bus)
            if settings.m7
            else None
        )
        if settings.m7:
            with repository.connection_factory() as connection:
                connection.execute("SELECT job_id FROM brief_jobs LIMIT 0")
                connection.execute("SELECT singleton FROM drift_catalog_state LIMIT 0")
        monitoring = (
            catalog(settings.m7, repository.connection_factory, redis_bus=redis_bus)
            if settings.m7
            else None
        )
        uvicorn.run(
            create_app(
                repository,
                verifier,
                status_client=status_client,
                projections=projections,
                alerts=alerts,
                briefs=briefs,
                monitoring=monitoring,
                history=build_history(
                    settings, repository.connection_factory, token_provider=token_provider
                )
                if settings.history
                else None,
                notifications=NotificationHub(
                    projections,
                    dsn=settings.database_url,
                    settings=settings.sse,
                    alert_repository=alerts,
                    m7_factory=repository.connection_factory
                    if settings.m7 or settings.projection_generations
                    else None,
                    redis_settings=settings.redis,
                    redis_bus=redis_bus,
                ),
            ),
            host=settings.host,
            port=settings.port,
            access_log=False,
            log_config=None,
            timeout_graceful_shutdown=10,
        )
        return 0
    except Exception as exc:
        print(f"Business registry failed: {type(exc).__name__}", file=sys.stderr)
        return 1
    finally:
        if redis_bus is not None:
            redis_bus.close()
        if pool is not None:
            pool.close()
