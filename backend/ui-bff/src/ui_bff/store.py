"""Redis-backed and in-memory session stores for MaintAI UI BFF."""

from __future__ import annotations

import asyncio
import hashlib
import json
import secrets
import time
from dataclasses import asdict, dataclass
from typing import Protocol

import redis.asyncio as aioredis
from redis.exceptions import RedisError

_RELEASE_LOCK_LUA = """
if redis.call('get', KEYS[1]) == ARGV[1] then
    return redis.call('del', KEYS[1])
end
return 0
"""


def hash_token(raw: str) -> str:
    """Return a non-reversible SHA-256 hex digest of a session or state token."""
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


@dataclass
class LoginTransaction:
    code_verifier: str
    nonce: str
    return_to: str
    created_at: float


@dataclass
class BffSession:
    sid_hash: str
    access_token: str
    refresh_token: str | None
    id_token: str | None
    expires_at: float
    max_expires_at: float
    csrf_token: str
    name: str
    role: str
    roles: tuple[str, ...]
    subject: str
    can_manage: bool

    def to_json(self) -> str:
        payload = asdict(self)
        payload["roles"] = list(self.roles)
        return json.dumps(payload)

    @classmethod
    def from_json(cls, raw: str) -> BffSession:
        data = json.loads(raw)
        data["roles"] = tuple(data.get("roles") or ())
        return cls(**data)


class SessionStore(Protocol):
    async def save_transaction(
        self, state_hash: str, tx: LoginTransaction, ttl_seconds: int = 300
    ) -> None: ...

    async def consume_transaction(self, state_hash: str) -> LoginTransaction | None: ...

    async def get_session(self, sid_hash: str) -> BffSession | None: ...

    async def save_session(self, session: BffSession, ttl_seconds: int) -> None: ...

    async def delete_session(self, sid_hash: str) -> None: ...

    async def acquire_refresh_lock(self, sid_hash: str, ttl_seconds: int = 15) -> str | None: ...

    async def release_refresh_lock(self, sid_hash: str, lock_token: str) -> None: ...

    async def ping(self) -> bool: ...

    async def close(self) -> None: ...


class RedisSessionStore:
    """Shared Valkey/Redis store supporting multi-replica BFF pods with refresh locking."""

    def __init__(self, url: str, *, password: str = "", namespace: str = "business"):
        self._namespace = namespace
        self._client = aioredis.Redis.from_url(
            url,
            password=password or None,
            decode_responses=True,
            socket_connect_timeout=2.0,
            socket_timeout=2.0,
        )

    def _tx_key(self, state_hash: str) -> str:
        return f"bff:{self._namespace}:tx:{state_hash}"

    def _sess_key(self, sid_hash: str) -> str:
        return f"bff:{self._namespace}:sess:{sid_hash}"

    def _lock_key(self, sid_hash: str) -> str:
        return f"bff:{self._namespace}:lock:{sid_hash}"

    async def save_transaction(
        self, state_hash: str, tx: LoginTransaction, ttl_seconds: int = 300
    ) -> None:
        await self._client.set(self._tx_key(state_hash), json.dumps(asdict(tx)), ex=ttl_seconds)

    async def consume_transaction(self, state_hash: str) -> LoginTransaction | None:
        key = self._tx_key(state_hash)
        if hasattr(self._client, "getdel"):
            raw = await self._client.getdel(key)
        else:
            async with self._client.pipeline(transaction=True) as pipe:
                pipe.get(key)
                pipe.delete(key)
                raw = (await pipe.execute())[0]
        if not raw:
            return None
        return LoginTransaction(**json.loads(raw))

    async def get_session(self, sid_hash: str) -> BffSession | None:
        raw = await self._client.get(self._sess_key(sid_hash))
        if not raw:
            return None
        return BffSession.from_json(raw)

    async def save_session(self, session: BffSession, ttl_seconds: int) -> None:
        await self._client.set(
            self._sess_key(session.sid_hash),
            session.to_json(),
            ex=max(1, int(ttl_seconds)),
        )

    async def delete_session(self, sid_hash: str) -> None:
        await self._client.delete(self._sess_key(sid_hash), self._lock_key(sid_hash))

    async def acquire_refresh_lock(self, sid_hash: str, ttl_seconds: int = 15) -> str | None:
        token = secrets.token_hex(16)
        acquired = await self._client.set(
            self._lock_key(sid_hash), token, nx=True, ex=max(1, int(ttl_seconds))
        )
        return token if acquired else None

    async def release_refresh_lock(self, sid_hash: str, lock_token: str) -> None:
        await self._client.eval(_RELEASE_LOCK_LUA, 1, self._lock_key(sid_hash), lock_token)

    async def ping(self) -> bool:
        try:
            return bool(await self._client.ping())
        except RedisError:
            return False

    async def close(self) -> None:
        await self._client.aclose()


class MemorySessionStore:
    """In-memory session store strictly for unit tests and local isolated harnesses."""

    def __init__(self, *, clock=time.monotonic):
        self._clock = clock
        self._lock = asyncio.Lock()
        self._transactions: dict[str, tuple[float, LoginTransaction]] = {}
        self._sessions: dict[str, tuple[float, BffSession]] = {}
        self._refresh_locks: dict[str, tuple[float, str]] = {}

    async def save_transaction(
        self, state_hash: str, tx: LoginTransaction, ttl_seconds: int = 300
    ) -> None:
        async with self._lock:
            self._transactions[state_hash] = (self._clock() + ttl_seconds, tx)

    async def consume_transaction(self, state_hash: str) -> LoginTransaction | None:
        async with self._lock:
            entry = self._transactions.pop(state_hash, None)
            if not entry:
                return None
            expires, tx = entry
            return tx if self._clock() < expires else None

    async def get_session(self, sid_hash: str) -> BffSession | None:
        async with self._lock:
            entry = self._sessions.get(sid_hash)
            if not entry:
                return None
            expires, session = entry
            if self._clock() >= expires:
                self._sessions.pop(sid_hash, None)
                return None
            return BffSession.from_json(session.to_json())

    async def save_session(self, session: BffSession, ttl_seconds: int) -> None:
        async with self._lock:
            self._sessions[session.sid_hash] = (
                self._clock() + max(1, ttl_seconds),
                BffSession.from_json(session.to_json()),
            )

    async def delete_session(self, sid_hash: str) -> None:
        async with self._lock:
            self._sessions.pop(sid_hash, None)
            self._refresh_locks.pop(sid_hash, None)

    async def acquire_refresh_lock(self, sid_hash: str, ttl_seconds: int = 15) -> str | None:
        async with self._lock:
            now = self._clock()
            existing = self._refresh_locks.get(sid_hash)
            if existing and now < existing[0]:
                return None
            token = secrets.token_hex(16)
            self._refresh_locks[sid_hash] = (now + ttl_seconds, token)
            return token

    async def release_refresh_lock(self, sid_hash: str, lock_token: str) -> None:
        async with self._lock:
            existing = self._refresh_locks.get(sid_hash)
            if existing and existing[1] == lock_token:
                self._refresh_locks.pop(sid_hash, None)

    async def ping(self) -> bool:
        return True

    async def close(self) -> None:
        return None
