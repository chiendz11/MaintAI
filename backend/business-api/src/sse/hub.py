"""One PostgreSQL listener per API process; bounded and scoped fan-out."""

import asyncio
import hashlib
import json
import logging
import os
import time
from collections import deque
from dataclasses import dataclass, field
from uuid import uuid4

import psycopg
import redis.asyncio as aioredis
from api.auth import RegistryFailure
from backend.shared.alerts.notifications import ALERT_CHANNEL
from backend.shared.alerts.notifications import parse as parse_alert_hint
from backend.shared.notifications import DEFAULT_CHANNEL, Notifier, machine_key, parse_hint
from maintai_messaging.contracts import canonical_json
from psycopg import sql
from redis.exceptions import RedisError


@dataclass(frozen=True)
class SSESettings:
    channel: str = DEFAULT_CHANNEL
    max_connections: int = 128
    connection_bytes: int = 2 * 1024 * 1024
    total_bytes: int = 8 * 1024 * 1024
    coalesce_seconds: float = 0.05
    heartbeat_seconds: float = 15
    alert_channel: str = ALERT_CHANNEL

    @classmethod
    def from_env(cls, env=None):
        env = os.environ if env is None else env
        return cls(
            channel=env.get("BUSINESS_NOTIFY_CHANNEL", DEFAULT_CHANNEL),
            max_connections=int(env.get("BUSINESS_SSE_MAX_CONNECTIONS", "128")),
            connection_bytes=int(env.get("BUSINESS_SSE_CONNECTION_BYTES", str(2 * 1024 * 1024))),
            total_bytes=int(env.get("BUSINESS_SSE_TOTAL_BYTES", str(8 * 1024 * 1024))),
            coalesce_seconds=float(env.get("BUSINESS_SSE_COALESCE_SECONDS", "0.05")),
            alert_channel=env.get("BUSINESS_ALERT_NOTIFY_CHANNEL", ALERT_CHANNEL),
        )

    def __post_init__(self):
        Notifier(self.channel)
        Notifier(self.alert_channel)
        if self.channel == self.alert_channel:
            raise ValueError("Alert and projection notification channels must differ")
        for value in (self.max_connections, self.connection_bytes, self.total_bytes):
            if type(value) is not int or value <= 0:
                raise ValueError("SSE budgets must be positive integers")
        if not 0 <= self.coalesce_seconds <= 60 or not 0 < self.heartbeat_seconds <= 60:
            raise ValueError("Invalid SSE timing")


@dataclass(eq=False)
class Subscription:
    machines: dict
    expires_at: float
    alert_machines: dict = field(default_factory=dict)
    queue: asyncio.Queue = field(default_factory=lambda: asyncio.Queue(maxsize=512))
    hashes: dict = field(default_factory=dict)
    pending: int = 0
    closed: bool = False
    connected: bool = False

    def __post_init__(self):
        if not self.alert_machines and self.machines:
            self.alert_machines = dict(self.machines)


def snapshot_events(snapshot):
    for name, key, timestamp in (
        ("telemetry.received", "telemetry", "server_accepted_at"),
        ("prediction.completed", "latest_valid_prediction", "completed_at"),
        ("processing.status_changed", "latest_processing", "updated_at"),
    ):
        value = snapshot[key]
        if value is not None:
            yield {
                "schema_version": "1.0.0",
                "type": name,
                "machine_id": snapshot["machine_id"],
                "data": value,
                "occurred_at": value[timestamp],
            }


class NotificationHub:
    def __init__(
        self,
        repository,
        *,
        dsn,
        settings=None,
        metrics=None,
        alert_repository=None,
        m7_factory=None,
        redis_settings=None,
        redis_bus=None,
        redis_async_factory=None,
    ):
        self.repository, self.dsn = repository, dsn
        self.settings, self.metrics = settings or SSESettings(), metrics
        self.ready = False
        self.subscriptions, self.dirty, self.last_flushed, self.tasks = set(), {}, {}, []
        self.pending_bytes = 0
        self.stopping = asyncio.Event()
        self.connection = None
        self.alert_repository = alert_repository
        self.alert_hints = deque()
        self.m7_factory = m7_factory
        self.m7_hints = deque()
        self.redis_settings = redis_settings
        self.redis_bus = redis_bus
        self.redis_async_factory = redis_async_factory

    @property
    def uses_redis(self):
        return self.redis_settings is not None or self.redis_async_factory is not None

    def _metric(self, name, *args):
        if self.metrics is not None:
            try:
                getattr(self.metrics, name)(*args)
            except Exception:
                logging.getLogger("maintai.business.sse").warning("SSE metric update failed")

    def subscribe(self, machines, *, expires_at, scope="machine"):
        if scope not in {"machine", "alerts"}:
            raise ValueError("Invalid SSE subscription scope")
        if not self.ready:
            raise RegistryFailure(503, "DEPENDENCY_UNAVAILABLE")
        if expires_at is None or expires_at <= time.time():
            raise RegistryFailure(401, "UNAUTHORIZED")
        if len(self.subscriptions) >= self.settings.max_connections:
            raise RegistryFailure(429, "RATE_LIMITED")
        scoped = {machine_key(machine): machine for machine in machines}
        value = Subscription(
            {} if scope == "alerts" else scoped,
            expires_at,
            alert_machines=scoped,
        )
        self.subscriptions.add(value)
        return value

    def connected(self, subscription):
        if not subscription.closed and not subscription.connected:
            subscription.connected = True
            self._metric("sse_connection", 1)

    def unsubscribe(self, subscription):
        if subscription.closed:
            return
        subscription.closed = True
        self.subscriptions.discard(subscription)
        for key in subscription.machines:
            if not any(key in active.machines for active in self.subscriptions):
                self.last_flushed.pop(key, None)
                self.dirty.pop(key, None)
        self.pending_bytes -= subscription.pending
        subscription.pending = 0
        while not subscription.queue.empty():
            subscription.queue.get_nowait()
        subscription.queue.put_nowait(None)
        if subscription.connected:
            self._metric("sse_connection", -1)

    def disconnect_all(self, reason):
        for subscription in tuple(self.subscriptions):
            self.unsubscribe(subscription)
        self.dirty.clear()
        self.last_flushed.clear()
        self.alert_hints.clear()
        self.m7_hints.clear()
        self._metric("sse_resync", reason)

    def invalidate(self, key):
        if any(key in subscription.machines for subscription in self.subscriptions):
            if len(self.dirty) >= 4096 and key not in self.dirty:
                self.disconnect_all("GAP")
                return
            now = time.monotonic()
            last = self.last_flushed.get(key)
            deadline = now if last is None else max(now, last + self.settings.coalesce_seconds)
            self.dirty.setdefault(key, deadline)

    async def flush(self):
        now = time.monotonic()
        due = [key for key, deadline in self.dirty.items() if deadline <= now]
        due_entries = []
        for key in due:
            self.dirty.pop(key, None)
            targets = [s for s in self.subscriptions if key in s.machines and not s.closed]
            if not targets:
                self.last_flushed.pop(key, None)
                continue
            self.last_flushed[key] = time.monotonic()
            due_entries.append((key, targets, targets[0].machines[key]))
        if not due_entries:
            return
        snapshots_by_machine = None
        machines = [machine for _, _, machine in due_entries]
        if self.redis_bus is not None:
            try:
                redis_snapshots = await asyncio.wait_for(
                    asyncio.to_thread(self.redis_bus.read_live_many, machines), 5
                )
                if not isinstance(redis_snapshots, dict):
                    raise ValueError("Invalid Redis live snapshot batch")
                snapshots_by_machine = dict(redis_snapshots)
            except (RedisError, OSError, ValueError, TimeoutError):
                logging.getLogger("maintai.business.sse").warning(
                    "Redis live snapshot read failed; falling back to Postgres"
                )
                snapshots_by_machine = {}
            missed = [m for m in machines if snapshots_by_machine.get(m) is None]
            if missed:
                try:
                    if len(missed) > 1 and hasattr(self.repository, "live_many"):
                        fallback = await asyncio.wait_for(
                            asyncio.to_thread(self.repository.live_many, missed), 5
                        )
                        if not isinstance(fallback, dict):
                            raise ValueError("Invalid batch live snapshot result")
                        snapshots_by_machine.update(fallback)
                    else:
                        for missed_machine in missed:
                            snapshots_by_machine[missed_machine] = await asyncio.wait_for(
                                asyncio.to_thread(self.repository.live, missed_machine), 5
                            )
                except (psycopg.Error, ValueError, TimeoutError):
                    self.disconnect_all("OTHER")
                    return
        elif len(due_entries) > 1 and hasattr(self.repository, "live_many"):
            try:
                snapshots_by_machine = await asyncio.wait_for(
                    asyncio.to_thread(self.repository.live_many, machines),
                    5,
                )
                if not isinstance(snapshots_by_machine, dict):
                    raise ValueError("Invalid batch live snapshot result")
            except (psycopg.Error, ValueError, TimeoutError):
                self.disconnect_all("OTHER")
                return
        for key, targets, machine in due_entries:
            try:
                if snapshots_by_machine is not None:
                    snapshot = snapshots_by_machine.get(machine)
                else:
                    snapshot = await asyncio.wait_for(
                        asyncio.to_thread(self.repository.live, machine), 5
                    )
                if snapshot is None or snapshot["machine_id"] != machine:
                    raise ValueError("Subscribed machine is unavailable or mismatched")
                events = []
                for value in snapshot_events(snapshot):
                    body, kind = canonical_json(value), value["type"]
                    frame = (
                        b"event: "
                        + kind.encode()
                        + b"\nid: "
                        + uuid4().hex.encode()
                        + b"\ndata: "
                        + body
                        + b"\n\n"
                    )
                    events.append((kind, hashlib.sha256(body).digest(), frame))
            except (psycopg.Error, ValueError, TimeoutError):
                self.disconnect_all("OTHER")
                return
            for subscription in targets:
                if subscription.closed or subscription.machines.get(key) != machine:
                    continue
                if subscription.expires_at <= time.time():
                    self.unsubscribe(subscription)
                    continue
                for kind, digest, frame in events:
                    cache_key = (machine, kind)
                    if subscription.hashes.get(cache_key) == digest:
                        continue
                    if (
                        subscription.pending + len(frame) > self.settings.connection_bytes
                        or self.pending_bytes + len(frame) > self.settings.total_bytes
                        or subscription.queue.full()
                    ):
                        self.unsubscribe(subscription)
                        self._metric("sse_resync", "GAP")
                        break
                    subscription.hashes[cache_key] = digest
                    subscription.queue.put_nowait(frame)
                    subscription.pending += len(frame)
                    self.pending_bytes += len(frame)

    async def next_frame(self, subscription, *, timeout=None):
        remaining = subscription.expires_at - time.time()
        if subscription.closed or remaining <= 0:
            self.unsubscribe(subscription)
            return None
        try:
            frame = await asyncio.wait_for(
                subscription.queue.get(), min(timeout or self.settings.heartbeat_seconds, remaining)
            )
        except TimeoutError:
            if subscription.expires_at <= time.time():
                self.unsubscribe(subscription)
                return None
            return b": heartbeat\n\n"
        if frame is not None:
            subscription.pending -= len(frame)
            self.pending_bytes -= len(frame)
        if subscription.expires_at <= time.time():
            self.unsubscribe(subscription)
            return None
        return frame

    def invalidate_alert(self, payload):
        key, identifier = parse_alert_hint(payload)
        if not any(key in s.alert_machines for s in self.subscriptions):
            return
        if len(self.alert_hints) >= 128:
            self.disconnect_all("GAP")
            return
        self.alert_hints.append((key, identifier))

    async def flush_alerts(self):
        # Individual Alert changes retain transaction snapshots; never coalesce them.
        for _ in range(32):
            if not self.alert_hints:
                break
            key, identifier = self.alert_hints.popleft()
            targets = [s for s in self.subscriptions if key in s.alert_machines and not s.closed]
            if not targets:
                continue
            machine = targets[0].alert_machines[key]
            try:
                value = await asyncio.wait_for(
                    asyncio.to_thread(self.alert_repository.notification, identifier, machine), 3
                )
                if value is None or value["machine_id"] != machine:
                    raise ValueError("Alert notification evidence missing")
                frame = (
                    b"event: "
                    + value["type"].encode()
                    + b"\nid: "
                    + identifier.encode()
                    + b"\ndata: "
                    + canonical_json(value)
                    + b"\n\n"
                )
            except (psycopg.Error, ValueError, TimeoutError):
                self.disconnect_all("OTHER")
                return
            for subscription in targets:
                if subscription.closed:
                    continue
                if (
                    subscription.expires_at <= time.time()
                    or subscription.queue.full()
                    or subscription.pending + len(frame) > self.settings.connection_bytes
                    or self.pending_bytes + len(frame) > self.settings.total_bytes
                ):
                    self.unsubscribe(subscription)
                    self._metric("sse_resync", "GAP")
                    continue
                subscription.queue.put_nowait(frame)
                subscription.pending += len(frame)
                self.pending_bytes += len(frame)

    def invalidate_m7(self, payload):
        key, identifier = parse_alert_hint(payload)
        if len(self.m7_hints) >= 128:
            self.disconnect_all("GAP")
            return
        self.m7_hints.append((key, identifier))

    async def flush_m7(self):
        from backend.shared.copilot.schemas import valid

        for _ in range(32):
            if not self.m7_hints or self.m7_factory is None:
                break
            key, identifier = self.m7_hints.popleft()
            targets = [
                s
                for s in self.subscriptions
                if not s.closed and (key == "0" * 64 or key in s.alert_machines)
            ]
            if not targets:
                continue

            def load(identifier=identifier):
                with self.m7_factory() as connection:
                    return connection.execute(
                        "SELECT event FROM business_m7_notifications WHERE notification_id=%s",
                        (identifier,),
                    ).fetchone()

            try:
                row = await asyncio.wait_for(asyncio.to_thread(load), 3)
                value = json.loads(bytes(row["event"])) if row else None
                if value is None or not valid("runtime", value, "SSEEvent"):
                    raise ValueError("Invalid M7 notification")
                actual = machine_key(value["machine_id"]) if value["machine_id"] else "0" * 64
                if actual != key:
                    raise ValueError("M7 notification scope differs")
                frame = (
                    b"event: "
                    + value["type"].encode()
                    + b"\nid: "
                    + identifier.encode()
                    + b"\ndata: "
                    + canonical_json(value)
                    + b"\n\n"
                )
            except (psycopg.Error, ValueError, TimeoutError):
                self.disconnect_all("OTHER")
                return
            for subscription in targets:
                if (
                    subscription.expires_at <= time.time()
                    or subscription.queue.full()
                    or subscription.pending + len(frame) > self.settings.connection_bytes
                    or self.pending_bytes + len(frame) > self.settings.total_bytes
                ):
                    self.unsubscribe(subscription)
                    self._metric("sse_resync", "GAP")
                    continue
                subscription.queue.put_nowait(frame)
                subscription.pending += len(frame)
                self.pending_bytes += len(frame)

    async def _listen_redis(self):
        delay = 1
        channels = [self.settings.channel]
        if self.alert_repository is not None:
            channels.append(self.settings.alert_channel)
        if self.m7_factory is not None:
            channels.append("maintai_business_m7_v1")
        while not self.stopping.is_set():
            client = None
            pubsub = None
            try:
                client = (
                    self.redis_async_factory()
                    if self.redis_async_factory is not None
                    else aioredis.from_url(
                        self.redis_settings.url, **self.redis_settings.client_kwargs()
                    )
                )
                await client.ping()
                pubsub = client.pubsub(ignore_subscribe_messages=True)
                await pubsub.subscribe(*channels)
                self.connection = client
                self.ready, delay = True, 1
                while not self.stopping.is_set():
                    message = await pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
                    if message is None:
                        continue
                    raw_channel = message.get("channel")
                    raw_data = message.get("data")
                    channel = (
                        bytes(raw_channel).decode("utf-8")
                        if isinstance(raw_channel, (bytes, bytearray))
                        else str(raw_channel)
                    )
                    payload = (
                        bytes(raw_data).decode("utf-8")
                        if isinstance(raw_data, (bytes, bytearray))
                        else str(raw_data)
                    )
                    try:
                        if channel == "maintai_business_m7_v1":
                            self.invalidate_m7(payload)
                        elif channel == self.settings.alert_channel:
                            self.invalidate_alert(payload)
                        else:
                            self.invalidate(parse_hint(payload))
                    except (ValueError, RecursionError):
                        continue
            except (RedisError, OSError, ValueError):
                self.ready = False
                self.disconnect_all("NOTIFY_LOST")
                try:
                    await asyncio.wait_for(self.stopping.wait(), delay)
                except TimeoutError:
                    pass
                delay = min(delay * 2, 30)
            finally:
                self.connection = None
                self.ready = False
                for resource in (pubsub, client):
                    if resource is None:
                        continue
                    try:
                        closer = getattr(resource, "aclose", None) or getattr(
                            resource, "close", None
                        )
                        if closer is not None:
                            result = closer()
                            if asyncio.iscoroutine(result):
                                await result
                    except Exception:
                        pass

    async def _listen(self):
        if self.uses_redis:
            await self._listen_redis()
            return
        delay = 1
        while not self.stopping.is_set():
            try:
                async with await psycopg.AsyncConnection.connect(
                    self.dsn, autocommit=True, connect_timeout=3
                ) as connection:
                    self.connection = connection
                    await connection.execute(
                        sql.SQL("LISTEN {}").format(sql.Identifier(self.settings.channel))
                    )
                    if self.alert_repository is not None:
                        await connection.execute(
                            sql.SQL("LISTEN {}").format(sql.Identifier(self.settings.alert_channel))
                        )
                    if self.m7_factory is not None:
                        await connection.execute("LISTEN maintai_business_m7_v1")
                    self.ready, delay = True, 1
                    while not self.stopping.is_set():
                        async for notification in connection.notifies(timeout=1):
                            try:
                                if notification.channel == "maintai_business_m7_v1":
                                    self.invalidate_m7(notification.payload)
                                elif notification.channel == self.settings.alert_channel:
                                    self.invalidate_alert(notification.payload)
                                else:
                                    self.invalidate(parse_hint(notification.payload))
                            except (ValueError, RecursionError):
                                continue
            except (psycopg.Error, OSError):
                self.ready = False
                self.disconnect_all("NOTIFY_LOST")
                try:
                    await asyncio.wait_for(self.stopping.wait(), delay)
                except TimeoutError:
                    pass
                delay = min(delay * 2, 30)
            finally:
                self.connection = None
                self.ready = False

    async def _pump(self):
        interval = min(
            0.05,
            max(
                0.01,
                self.settings.coalesce_seconds / 2 if self.settings.coalesce_seconds > 0 else 0.01,
            ),
        )
        while not self.stopping.is_set():
            await self.flush()
            await self.flush_alerts()
            await self.flush_m7()
            try:
                await asyncio.wait_for(self.stopping.wait(), interval)
            except TimeoutError:
                pass

    async def start(self):
        self.tasks = [asyncio.create_task(self._listen()), asyncio.create_task(self._pump())]

    async def stop(self):
        self.stopping.set()
        self.ready = False
        self.disconnect_all("OTHER")
        for task in self.tasks:
            task.cancel()
        if self.tasks:
            await asyncio.gather(*self.tasks, return_exceptions=True)
