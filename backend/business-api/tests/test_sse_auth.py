"""SSE authorizes before streaming and retains a verified expiry deadline."""

import asyncio
import time

import httpx
import pytest
from api.app import create_app
from business_sse.hub import NotificationHub, SSESettings

from .test_registry_api import RegistryFixture
from .test_registry_auth import token, verifier


def test_identity_exposes_verified_expiry_for_long_lived_stream(signing_key):
    expiry = int(time.time()) + 90
    identity = verifier(signing_key).verify(token(signing_key, exp=expiry))
    assert identity.expires_at == expiry


@pytest.mark.parametrize("expiry", [True, 10**500])
def test_unusable_token_expiry_is_unauthorized_instead_of_server_error(signing_key, expiry):
    from api.auth import RegistryFailure

    with pytest.raises(RegistryFailure) as caught:
        verifier(signing_key).verify(token(signing_key, exp=expiry))
    assert caught.value.status == 401


def test_readiness_explains_missing_listener(signing_key):
    async def run():
        hub = NotificationHub(RegistryFixture(), dsn="unused")
        app = create_app(RegistryFixture(), verifier(signing_key), notifications=hub)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            result = await client.get("/health/ready")
            assert result.status_code == 503
            assert result.json()["checks"]["notifications"] is False

    asyncio.run(run())


@pytest.mark.parametrize(
    "claims,machine,want",
    [
        ({"exp": 1}, "M-001", 401),
        ({"roles": ["SENSOR_SERVICE"]}, "M-001", 403),
        ({}, "M-002", 403),
        ({}, "M-001", 503),
    ],
)
def test_sse_denies_before_handshake_when_auth_scope_or_listener_unavailable(
    signing_key, claims, machine, want
):
    async def run():
        hub = NotificationHub(RegistryFixture(), dsn="unused")
        app = create_app(RegistryFixture(), verifier(signing_key), notifications=hub)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            result = await client.get(
                "/api/v1/events/stream",
                params={"machine_id": machine},
                headers={"Authorization": token(signing_key, **claims)},
            )
            assert result.status_code == want
            assert result.json()["error"]["code"] in {
                "UNAUTHORIZED",
                "FORBIDDEN",
                "DEPENDENCY_UNAVAILABLE",
            }
            assert not hub.subscriptions

    asyncio.run(run())


def test_stream_cancels_at_expiry_and_releases_admission_budget():
    async def run():
        hub = NotificationHub(RegistryFixture(), dsn="unused", settings=SSESettings())
        hub.ready = True
        subscription = hub.subscribe(frozenset({"M-001"}), expires_at=time.time() + 0.02)
        assert await hub.next_frame(subscription) is None
        assert subscription.closed
        assert not hub.subscriptions

    asyncio.run(run())


def test_saturated_sse_admission_is_retryable(signing_key):
    async def run():
        hub = NotificationHub(
            RegistryFixture(), dsn="unused", settings=SSESettings(max_connections=1)
        )
        hub.ready = True
        occupied = hub.subscribe({"M-001"}, expires_at=time.time() + 60)
        app = create_app(RegistryFixture(), verifier(signing_key), notifications=hub)
        try:
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                result = await client.get(
                    "/api/v1/events/stream?machine_id=M-001",
                    headers={"Authorization": token(signing_key)},
                )
                assert result.status_code == 429
                assert result.json()["error"]["retryable"] is True
        finally:
            hub.unsubscribe(occupied)

    asyncio.run(run())


def test_sse_scope_routing_and_machine_id_required(signing_key):
    async def run():
        hub = NotificationHub(RegistryFixture(), dsn="unused", settings=SSESettings())
        hub.ready = True
        recorded = []
        original_subscribe = hub.subscribe

        def spy_subscribe(machines, *, expires_at, scope="machine"):
            sub = original_subscribe(machines, expires_at=expires_at, scope=scope)
            recorded.append((scope, sub))
            hub.unsubscribe(sub)
            return sub

        hub.subscribe = spy_subscribe
        app = create_app(RegistryFixture(), verifier(signing_key), notifications=hub)
        try:
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                missing_id = await client.get(
                    "/api/v1/events/stream",
                    params={"scope": "machine"},
                    headers={"Authorization": token(signing_key)},
                )
                assert missing_id.status_code == 400
                assert missing_id.json()["error"]["code"] == "MACHINE_ID_REQUIRED"

                bad_scope = await client.get(
                    "/api/v1/events/stream",
                    params={"scope": "invalid"},
                    headers={"Authorization": token(signing_key)},
                )
                assert bad_scope.status_code == 422

                default_alerts = await client.get(
                    "/api/v1/events/stream",
                    headers={"Authorization": token(signing_key)},
                )
                assert default_alerts.status_code == 200
                scope0, sub0 = recorded[-1]
                assert scope0 == "alerts"
                assert sub0.machines == {}
                assert "M-001" in sub0.alert_machines.values()

                explicit_alerts = await client.get(
                    "/api/v1/events/stream",
                    params={"scope": "alerts"},
                    headers={"Authorization": token(signing_key)},
                )
                assert explicit_alerts.status_code == 200
                scope1, sub1 = recorded[-1]
                assert scope1 == "alerts"
                assert sub1.machines == {}
                assert "M-001" in sub1.alert_machines.values()

                machine_stream = await client.get(
                    "/api/v1/events/stream",
                    params={"machine_id": "M-001"},
                    headers={"Authorization": token(signing_key)},
                )
                assert machine_stream.status_code == 200
                scope2, sub2 = recorded[-1]
                assert scope2 == "machine"
                assert list(sub2.machines.values()) == ["M-001"]
                assert list(sub2.alert_machines.values()) == ["M-001"]
        finally:
            await hub.stop()

    asyncio.run(run())
