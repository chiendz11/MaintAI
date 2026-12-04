"""Bounded subscriptions isolate slow clients and preserve scoped delivery."""

import asyncio
import json
import time

import pytest
from backend.shared.notifications import machine_key
from business_sse.hub import NotificationHub, SSESettings


class Repository:
    def __init__(self):
        self.calls = []

    def live(self, machine):
        self.calls.append(machine)
        return {
            "machine_id": machine,
            "telemetry": {
                "event_id": "e-1",
                "stream_epoch": "z",
                "sequence_number": 2**80 + 1,
                "server_accepted_at": "2026-10-28T00:00:00Z",
                "received_at": "2026-10-28T00:00:00Z",
                "features_raw": {"raw": "\x00value"},
                "validation_status": "UNVERIFIED",
            },
            "latest_valid_prediction": None,
            "latest_processing": None,
            "as_of": "2026-10-28T00:00:00Z",
        }


def test_hub_reads_once_and_fans_out_only_to_authorized_subscribers():
    async def run():
        repository = Repository()
        hub = NotificationHub(repository, dsn="unused", settings=SSESettings(coalesce_seconds=0))
        hub.ready = True
        first = hub.subscribe(frozenset({"M-001"}), expires_at=time.time() + 60)
        second = hub.subscribe(frozenset({"M-001"}), expires_at=time.time() + 60)
        forbidden = hub.subscribe(frozenset({"M-002"}), expires_at=time.time() + 60)
        hub.invalidate(machine_key("M-001"))
        await hub.flush()
        assert repository.calls == ["M-001"]
        frame = await hub.next_frame(first, timeout=0.1)
        assert frame == await hub.next_frame(second, timeout=0.1)
        assert b"1208925819614629174706177" in frame
        value = json.loads(frame.split(b"data: ", 1)[1])
        assert value["type"] == "telemetry.received"
        assert value["data"]["sequence_number"] == 2**80 + 1
        assert await hub.next_frame(forbidden, timeout=0.01) == b": heartbeat\n\n"
        hub.invalidate(machine_key("M-001"))
        await hub.flush()
        assert await hub.next_frame(first, timeout=0.01) == b": heartbeat\n\n"
        await hub.stop()
        assert hub.pending_bytes == 0

    asyncio.run(run())


def test_slow_subscriber_is_closed_without_dropping_fast_subscriber():
    async def run():
        repository = Repository()
        hub = NotificationHub(
            repository,
            dsn="unused",
            settings=SSESettings(coalesce_seconds=0, connection_bytes=1200, total_bytes=5000),
        )
        hub.ready = True
        slow = hub.subscribe(frozenset({"M-001"}), expires_at=time.time() + 60)
        fast = hub.subscribe(frozenset({"M-001"}), expires_at=time.time() + 60)
        original = repository.live
        sequence = 0

        def changed(machine):
            nonlocal sequence
            sequence += 1
            value = original(machine)
            value["telemetry"]["sequence_number"] = sequence
            value["telemetry"]["event_id"] = f"e-{sequence}"
            return value

        repository.live = changed
        for _ in range(6):
            hub.invalidate(machine_key("M-001"))
            await hub.flush()
            assert await hub.next_frame(fast, timeout=0.1)
        assert slow.closed
        assert not fast.closed
        await hub.stop()
        assert hub.pending_bytes == 0

    asyncio.run(run())


def test_expired_identity_and_admission_limit_fail_closed():
    from api.auth import RegistryFailure

    hub = NotificationHub(Repository(), dsn="unused", settings=SSESettings(max_connections=1))
    with pytest.raises(RegistryFailure) as failure:
        hub.subscribe(frozenset({"M-001"}), expires_at=time.time() + 60)
    assert failure.value.status == 503
    hub.ready = True
    with pytest.raises(RegistryFailure) as failure:
        hub.subscribe(frozenset({"M-001"}), expires_at=time.time() - 1)
    assert failure.value.status == 401
    first = hub.subscribe(frozenset({"M-001"}), expires_at=time.time() + 60)
    with pytest.raises(RegistryFailure) as failure:
        hub.subscribe(frozenset({"M-002"}), expires_at=time.time() + 60)
    assert failure.value.status == 429
    hub.unsubscribe(first)
    assert hub.pending_bytes == 0


def test_snapshot_for_another_machine_never_crosses_subscription_scope():
    async def run():
        repository = Repository()
        original = repository.live

        def wrong(machine):
            value = original(machine)
            value["machine_id"] = "M-002"
            return value

        repository.live = wrong
        hub = NotificationHub(repository, dsn="unused", settings=SSESettings(coalesce_seconds=0))
        hub.ready = True
        subscription = hub.subscribe(frozenset({"M-001"}), expires_at=time.time() + 60)
        hub.invalidate(machine_key("M-001"))
        await hub.flush()
        assert subscription.closed
        assert await hub.next_frame(subscription) is None
        await hub.stop()

    asyncio.run(run())


class BatchRepository(Repository):
    def __init__(self):
        super().__init__()
        self.batch_calls = []

    def live_many(self, machines):
        self.batch_calls.append(list(machines))
        return {machine: self.live(machine) for machine in machines}


def test_sse_settings_defaults_env_override_and_batch_flush_for_50_machine_fleet():
    default_settings = SSESettings.from_env({})
    assert default_settings.coalesce_seconds == 0.05
    overridden = SSESettings.from_env({"BUSINESS_SSE_COALESCE_SECONDS": "0.15"})
    assert overridden.coalesce_seconds == 0.15

    async def run():
        repository = BatchRepository()
        hub = NotificationHub(repository, dsn="unused", settings=SSESettings(coalesce_seconds=0))
        hub.ready = True
        machines = [f"M-{index:03d}" for index in range(1, 51)]
        fleet = hub.subscribe(frozenset(machines), expires_at=time.time() + 60)
        assert fleet.queue.maxsize == 512
        for machine in machines:
            hub.invalidate(machine_key(machine))
        await hub.flush()
        assert len(repository.batch_calls) == 1
        assert set(repository.batch_calls[0]) == set(machines)
        assert not fleet.closed
        assert fleet.queue.qsize() == 50
        received = set()
        for _ in range(50):
            frame = await hub.next_frame(fleet, timeout=0.1)
            payload = json.loads(frame.split(b"data: ", 1)[1])
            received.add(payload["machine_id"])
        assert received == set(machines)
        await hub.stop()
        assert hub.pending_bytes == 0

    asyncio.run(run())


def test_alerts_scope_ignores_projection_dirty_and_delivers_alerts_and_m7():
    from types import SimpleNamespace

    async def run():
        repository = Repository()
        m7_event = {
            "schema_version": "1.0.0",
            "type": "brief.ready",
            "machine_id": "M-00001",
            "occurred_at": "2026-11-03T00:00:00Z",
            "data": {"job_id": "job-1", "alert_id": "a-1", "updated_at": "2026-11-03T00:00:00Z"},
        }

        class M7Reader:
            def __enter__(self):
                return self

            def __exit__(self, *args):
                pass

            def execute(self, *args):
                return self

            def fetchone(self):
                return {"event": json.dumps(m7_event).encode()}

        alerts_repo = SimpleNamespace(
            notification=lambda identifier, machine: {
                "schema_version": "1.0.0",
                "type": "alert.created",
                "machine_id": machine,
                "occurred_at": "2026-11-03T00:00:00Z",
                "data": {
                    "alert_id": identifier,
                    "machine_id": machine,
                    "severity": "CRITICAL",
                    "status": "OPEN",
                    "updated_at": "2026-11-03T00:00:00Z",
                },
            }
        )
        hub = NotificationHub(
            repository,
            dsn="unused",
            settings=SSESettings(coalesce_seconds=0.5),
            alert_repository=alerts_repo,
            m7_factory=M7Reader,
        )
        hub.ready = True
        machines = [f"M-{index:05d}" for index in range(1, 5001)]
        alert_sub = hub.subscribe(frozenset(machines), expires_at=time.time() + 60, scope="alerts")
        assert alert_sub.machines == {}
        assert len(alert_sub.alert_machines) == 5000

        for machine in machines:
            hub.invalidate(machine_key(machine))
        await hub.flush()
        assert not hub.dirty
        assert not alert_sub.closed
        assert repository.calls == []

        for mid, nid in (("M-00001", "a" * 32), ("M-00002", "b" * 32)):
            hub.invalidate_alert(
                json.dumps(
                    {
                        "version": 1,
                        "machine_key": machine_key(mid),
                        "notification_id": nid,
                    }
                )
            )
        await hub.flush_alerts()

        hub.invalidate_m7(
            json.dumps(
                {
                    "version": 1,
                    "machine_key": machine_key("M-00001"),
                    "notification_id": "c" * 32,
                }
            )
        )
        await hub.flush_m7()
        m7_event["type"] = "drift.updated"
        m7_event["machine_id"] = None
        m7_event["data"] = {"report_id": "rep-1", "updated_at": "2026-11-03T00:00:00Z"}
        hub.invalidate_m7(
            json.dumps({"version": 1, "machine_key": "0" * 64, "notification_id": "d" * 32})
        )
        await hub.flush_m7()

        received_types = []
        for _ in range(4):
            frame = await hub.next_frame(alert_sub, timeout=0.1)
            payload = json.loads(frame.split(b"data: ", 1)[1])
            received_types.append(payload["type"])
        assert received_types == ["alert.created", "alert.created", "brief.ready", "drift.updated"]
        await hub.stop()

    asyncio.run(run())


def test_leading_and_trailing_throttle_and_last_flushed_cleanup(monkeypatch):
    clock = [100.0]
    monkeypatch.setattr("business_sse.hub.time.monotonic", lambda: clock[0])

    async def run():
        repository = Repository()
        seq = 0
        original = repository.live

        def next_live(machine):
            nonlocal seq
            seq += 1
            snap = original(machine)
            snap["telemetry"]["sequence_number"] = seq
            snap["telemetry"]["event_id"] = f"e-{seq}"
            return snap

        repository.live = next_live
        hub = NotificationHub(repository, dsn="unused", settings=SSESettings(coalesce_seconds=0.5))
        hub.ready = True
        sub = hub.subscribe(frozenset({"M-001"}), expires_at=time.time() + 60, scope="machine")
        key = machine_key("M-001")

        # 1. Leading edge at idle: flushes immediately (0 ms wait)
        hub.invalidate(key)
        assert hub.dirty[key] == pytest.approx(100.0)
        await hub.flush()
        assert len(repository.calls) == 1
        assert hub.last_flushed[key] == pytest.approx(100.0)
        assert b'"sequence_number":1' in await hub.next_frame(sub, timeout=0.1)

        # 2. Dense 10 Hz burst within coalesce_seconds: waits until last_flushed + 0.5s
        clock[0] = 100.1
        hub.invalidate(key)
        assert hub.dirty[key] == pytest.approx(100.5)
        clock[0] = 100.2
        hub.invalidate(key)
        await hub.flush()
        assert len(repository.calls) == 1  # Not yet due

        clock[0] = 100.5
        await hub.flush()
        assert len(repository.calls) == 2
        assert hub.last_flushed[key] == pytest.approx(100.5)
        assert b'"sequence_number":2' in await hub.next_frame(sub, timeout=0.1)

        # 3. Sparse 1 Hz tick (> coalesce_seconds): immediate leading flush again
        clock[0] = 101.5
        hub.invalidate(key)
        assert hub.dirty[key] == pytest.approx(101.5)
        await hub.flush()
        assert len(repository.calls) == 3

        # 4. Unsubscribe cleans last_flushed & dirty for keys with no active subscribers
        clock[0] = 101.6
        hub.invalidate(key)
        assert key in hub.dirty and key in hub.last_flushed
        hub.unsubscribe(sub)
        assert key not in hub.dirty
        assert key not in hub.last_flushed

        # 5. disconnect_all clears last_flushed as well
        sub2 = hub.subscribe(frozenset({"M-001"}), expires_at=time.time() + 60, scope="machine")
        clock[0] = 102.0
        hub.invalidate(key)
        await hub.flush()
        assert key in hub.last_flushed
        hub.disconnect_all("OTHER")
        assert sub2.closed
        assert hub.last_flushed == {}

    asyncio.run(run())
