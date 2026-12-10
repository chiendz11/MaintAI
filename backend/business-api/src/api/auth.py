"""OIDC verification for existing Business read roles and explicit machine scopes."""

import asyncio
import json
import math
import threading
import time
from dataclasses import dataclass

import httpx
import jwt


class RegistryFailure(Exception):
    def __init__(self, status, code):
        self.status, self.code = status, code
        super().__init__(code)


@dataclass(frozen=True)
class Identity:
    subject: str
    machines: frozenset[str]
    expires_at: float | None = None
    roles: frozenset[str] = frozenset()

    def authorize(self, machine_id):
        if machine_id not in self.machines:
            raise RegistryFailure(403, "FORBIDDEN")


def jwks_fetcher(url):
    """Bound the entire fetch and raw body; reject compressed key documents."""

    async def fetch_async():
        async with asyncio.timeout(2):
            async with httpx.AsyncClient(trust_env=False, follow_redirects=False) as client:
                async with client.stream(
                    "GET", url, timeout=2, headers={"Accept-Encoding": "identity"}
                ) as response:
                    response.raise_for_status()
                    if response.headers.get("Content-Encoding", "identity").lower() != "identity":
                        raise ValueError("Unsupported JWKS encoding")
                    raw = bytearray()
                    async for part in response.aiter_raw(chunk_size=16384):
                        if len(raw) + len(part) > 131072:
                            raise ValueError("JWKS exceeds bound")
                        raw.extend(part)
                    return json.loads(raw)

    return lambda: asyncio.run(fetch_async())


def _parse_machines_list(values) -> frozenset[str]:
    if isinstance(values, (str, bytes)):
        raise ValueError("Machines must be a collection of machine identifiers")
    parsed = []
    for item in values:
        if not isinstance(item, str) or not item or item == "*" or "\x00" in item:
            raise ValueError("Invalid machine identifier")
        parsed.append(item)
    return frozenset(parsed)


class IdentityVerifier:
    def __init__(
        self,
        *,
        issuer,
        audience,
        roles_claim,
        machines_claim,
        fetch_jwks,
        cache_seconds=300,
        clock=time.monotonic,
        provider="oidc",
        m2m_client_id=None,
        m2m_required_scope=None,
        default_machines=(),
    ):
        if not all(
            isinstance(v, str) and v.strip()
            for v in (issuer, audience, roles_claim, machines_claim)
        ):
            raise ValueError("Explicit issuer, audience and claim mapping are required")
        if provider not in {"oidc", "cognito"}:
            raise ValueError("Unsupported OIDC provider")
        if m2m_client_id is not None and (
            not isinstance(m2m_client_id, str) or not m2m_client_id.strip()
        ):
            raise ValueError("M2M client_id must be a non-empty string")
        if m2m_required_scope is not None and (
            not isinstance(m2m_required_scope, str) or not m2m_required_scope.strip()
        ):
            raise ValueError("M2M required scope must be a non-empty string")
        if bool(m2m_client_id) != bool(m2m_required_scope):
            raise ValueError("M2M verification requires both client_id and required_scope")
        parsed_default_machines = _parse_machines_list(default_machines)
        if m2m_client_id is not None and not parsed_default_machines:
            raise ValueError("M2M verification requires explicit default_machines")
        if type(cache_seconds) is not int or not 1 <= cache_seconds <= 3600:
            raise ValueError("JWKS cache must have a bounded lifetime")
        self.issuer, self.audience = issuer, audience
        self.roles_claim, self.machines_claim = roles_claim, machines_claim
        self.fetch_jwks, self.cache_seconds, self.clock = fetch_jwks, cache_seconds, clock
        self.provider = provider
        self.m2m_client_id = m2m_client_id
        self.m2m_required_scope = m2m_required_scope
        self.default_machines = parsed_default_machines
        self._keys, self._fetched_at, self._last_attempt = [], float("-inf"), float("-inf")
        self._lock = threading.Lock()

    def _load(self, *, force=False):
        if not self._lock.acquire(timeout=2):
            raise RegistryFailure(503, "DEPENDENCY_UNAVAILABLE")
        try:
            now = self.clock()
            fresh = bool(self._keys) and now - self._fetched_at < self.cache_seconds
            if fresh and (not force or now - self._last_attempt < 5):
                return self._keys
            if now - self._last_attempt < 1:
                if fresh:
                    return self._keys
                raise RegistryFailure(503, "DEPENDENCY_UNAVAILABLE")
            self._last_attempt = now
            try:
                value = self.fetch_jwks()
                if not isinstance(value, dict) or not isinstance(value.get("keys"), list):
                    raise ValueError("Invalid key document")
                if not 1 <= len(value["keys"]) <= 128:
                    raise ValueError("Invalid key count")
                keys = [
                    key
                    for key in jwt.PyJWKSet.from_dict(value).keys
                    if key.algorithm_name == "RS256" and key.public_key_use in (None, "sig")
                ]
                if not keys:
                    raise ValueError("No usable signing keys")
            except Exception:
                raise RegistryFailure(503, "DEPENDENCY_UNAVAILABLE") from None
            self._keys, self._fetched_at = keys, self.clock()
            return keys
        finally:
            self._lock.release()

    def check(self):
        try:
            return bool(self._load())
        except RegistryFailure:
            return False

    def verify(self, authorization, *, allowed_roles=None):
        if not authorization or len(authorization) > 16384:
            raise RegistryFailure(401, "UNAUTHORIZED")
        parts = authorization.split()
        if len(parts) != 2 or parts[0].lower() != "bearer":
            raise RegistryFailure(401, "UNAUTHORIZED")
        try:
            header = jwt.get_unverified_header(parts[1])
            if header.get("alg") != "RS256" or not isinstance(header.get("kid"), str):
                raise RegistryFailure(401, "UNAUTHORIZED")
            keys = self._load()
            matches = [key for key in keys if key.key_id == header["kid"]]
            if not matches:
                matches = [key for key in self._load(force=True) if key.key_id == header["kid"]]
            if len(matches) != 1:
                raise RegistryFailure(401, "UNAUTHORIZED")
            decode_kwargs = {
                "algorithms": ["RS256"],
                "issuer": self.issuer,
            }
            if self.provider == "cognito":
                decode_kwargs["options"] = {"require": ["exp", "iss", "sub"], "verify_aud": False}
            else:
                decode_kwargs["audience"] = self.audience
                decode_kwargs["options"] = {"require": ["exp", "iss", "aud", "sub"]}
            claims = jwt.decode(parts[1], matches[0].key, **decode_kwargs)
            subject = claims["sub"]
            expiry = claims["exp"]
            if type(expiry) not in (int, float) or not math.isfinite(expiry):
                raise RegistryFailure(401, "UNAUTHORIZED")
            if not isinstance(subject, str) or not 1 <= len(subject) <= 256:
                raise RegistryFailure(401, "UNAUTHORIZED")
            if self.provider == "cognito":
                if claims.get("token_use") != "access":
                    raise RegistryFailure(401, "UNAUTHORIZED")
                client_id = claims.get("client_id")
                if not isinstance(client_id, str) or not client_id.strip():
                    raise RegistryFailure(401, "UNAUTHORIZED")
        except (jwt.PyJWTError, ValueError, TypeError, KeyError, OverflowError):
            raise RegistryFailure(401, "UNAUTHORIZED") from None

        expected_roles = (
            {"VIEWER", "TECHNICIAN", "ADMIN"} if allowed_roles is None else allowed_roles
        )
        if self.provider == "cognito":
            if self.m2m_client_id is not None and client_id == self.m2m_client_id:
                scope = claims.get("scope", "")
                if not isinstance(scope, str) or self.m2m_required_scope not in scope.split():
                    raise RegistryFailure(403, "FORBIDDEN")
                if allowed_roles is not None:
                    raise RegistryFailure(403, "FORBIDDEN")
                return Identity(
                    subject,
                    self.default_machines,
                    float(expiry),
                    frozenset({"REGISTRY_READER"}),
                )
            if client_id == self.audience:
                roles = claims.get(self.roles_claim)
                if (
                    not isinstance(roles, list)
                    or not all(isinstance(r, str) for r in roles)
                    or not set(roles).intersection(expected_roles)
                ):
                    raise RegistryFailure(403, "FORBIDDEN")
                machines = claims.get(self.machines_claim)
                if machines is None:
                    if not self.default_machines:
                        raise RegistryFailure(403, "FORBIDDEN")
                    resolved_machines = self.default_machines
                else:
                    if not isinstance(machines, list) or not machines:
                        raise RegistryFailure(403, "FORBIDDEN")
                    try:
                        resolved_machines = _parse_machines_list(machines)
                    except ValueError:
                        raise RegistryFailure(403, "FORBIDDEN") from None
                return Identity(subject, resolved_machines, float(expiry), frozenset(roles))
            raise RegistryFailure(401, "UNAUTHORIZED")

        roles, machines = claims.get(self.roles_claim), claims.get(self.machines_claim)
        if (
            not isinstance(roles, list)
            or not all(isinstance(r, str) for r in roles)
            or not set(roles).intersection(expected_roles)
            or not isinstance(machines, list)
            or not machines
            or not all(isinstance(m, str) and m and m != "*" and "\x00" not in m for m in machines)
        ):
            raise RegistryFailure(403, "FORBIDDEN")
        return Identity(subject, frozenset(machines), float(expiry), frozenset(roles))
