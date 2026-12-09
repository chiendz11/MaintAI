"""OIDC authorization code + PKCE, ID token verification, and token refresh client."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import hmac
import math
import secrets
import time
from urllib.parse import urlencode

import httpx
import jwt

from .config import BffSettings


class OidcError(Exception):
    """Typed OIDC protocol or upstream IdP failure."""

    def __init__(self, code: str, message: str = ""):
        self.code = code
        super().__init__(message or code)


def generate_pkce_pair() -> tuple[str, str]:
    """Generate a high-entropy PKCE verifier and its RFC 7636 S256 challenge."""
    verifier = secrets.token_urlsafe(48)
    digest = hashlib.sha256(verifier.encode("ascii")).digest()
    challenge = base64.urlsafe_b64encode(digest).decode("ascii").rstrip("=")
    return verifier, challenge


def _unverified_jwt_claims(token: str) -> dict:
    try:
        return jwt.decode(
            token,
            options={
                "verify_signature": False,
                "verify_exp": False,
                "verify_aud": False,
                "verify_iss": False,
            },
        )
    except Exception:
        return {}


class OidcClient:
    """Confidential OIDC client with JWKS caching and token refresh support."""

    def __init__(
        self,
        settings: BffSettings,
        *,
        http_client: httpx.AsyncClient | None = None,
        clock=time.time,
        jwks_cache_seconds: int = 300,
    ):
        self.settings = settings
        self._owns_client = http_client is None
        self._http = http_client or httpx.AsyncClient(
            trust_env=False,
            follow_redirects=False,
            verify=settings.ca_file or True,
            timeout=10.0,
        )
        self._clock = clock
        self._jwks_cache_seconds = jwks_cache_seconds
        self._jwks_keys: list = []
        self._jwks_fetched_at = float("-inf")
        self._jwks_lock = asyncio.Lock()

    async def close(self) -> None:
        if self._owns_client:
            await self._http.aclose()

    def build_authorization_url(
        self,
        *,
        state: str,
        nonce: str,
        code_challenge: str,
        redirect_uri: str,
    ) -> str:
        params: dict[str, str] = {
            "client_id": self.settings.oidc_client_id,
            "redirect_uri": redirect_uri,
            "response_type": "code",
            "scope": self.settings.oidc_scope,
            "state": state,
            "nonce": nonce,
            "code_challenge": code_challenge,
            "code_challenge_method": "S256",
        }
        if self.settings.oidc_audience:
            params["audience"] = self.settings.oidc_audience
        return f"{self.settings.oidc_authorization_endpoint}?{urlencode(params)}"

    def build_logout_url(self, id_token: str | None) -> str:
        post_logout = f"{self.settings.public_origin}{self.settings.post_logout_path}"
        if not self.settings.oidc_end_session_endpoint:
            return self.settings.post_logout_path
        if self.settings.oidc_logout_mode == "cognito":
            params = {
                "client_id": self.settings.oidc_client_id,
                "logout_uri": post_logout,
            }
        else:
            params = {
                "client_id": self.settings.oidc_client_id,
                "post_logout_redirect_uri": post_logout,
            }
            if id_token:
                params["id_token_hint"] = id_token
        return f"{self.settings.oidc_end_session_endpoint}?{urlencode(params)}"

    async def _post_token(self, data: dict[str, str]) -> dict:
        try:
            response = await self._http.post(
                self.settings.oidc_token_endpoint,
                data={
                    **data,
                    "client_id": self.settings.oidc_client_id,
                    "client_secret": self.settings.oidc_client_secret,
                },
                headers={"Accept": "application/json", "Accept-Encoding": "identity"},
            )
        except httpx.HTTPError as exc:
            raise OidcError("IDP_UNAVAILABLE", str(type(exc).__name__)) from exc

        if response.status_code in (400, 401):
            payload = {}
            try:
                payload = response.json()
            except ValueError:
                pass
            if isinstance(payload, dict) and payload.get("error") == "invalid_grant":
                raise OidcError("INVALID_GRANT")
            raise OidcError("TOKEN_EXCHANGE_FAILED")
        if response.status_code >= 500:
            raise OidcError("IDP_UNAVAILABLE")
        if response.status_code != 200:
            raise OidcError("TOKEN_EXCHANGE_FAILED")

        try:
            parsed = response.json()
        except ValueError as exc:
            raise OidcError("IDP_UNAVAILABLE") from exc
        if not isinstance(parsed, dict) or not isinstance(parsed.get("access_token"), str):
            raise OidcError("TOKEN_EXCHANGE_FAILED")
        return parsed

    async def exchange_code(self, *, code: str, code_verifier: str, redirect_uri: str) -> dict:
        return await self._post_token(
            {
                "grant_type": "authorization_code",
                "code": code,
                "code_verifier": code_verifier,
                "redirect_uri": redirect_uri,
            }
        )

    async def refresh_tokens(self, refresh_token: str) -> dict:
        return await self._post_token(
            {
                "grant_type": "refresh_token",
                "refresh_token": refresh_token,
            }
        )

    async def _load_jwks(self, *, force: bool = False) -> list:
        async with self._jwks_lock:
            now = self._clock()
            if (
                not force
                and self._jwks_keys
                and now - self._jwks_fetched_at < self._jwks_cache_seconds
            ):
                return self._jwks_keys
            try:
                response = await self._http.get(
                    self.settings.oidc_jwks_url,
                    headers={"Accept": "application/json", "Accept-Encoding": "identity"},
                    timeout=5.0,
                )
                response.raise_for_status()
                doc = response.json()
                if not isinstance(doc, dict) or not isinstance(doc.get("keys"), list):
                    raise ValueError("Invalid JWKS payload")
                keys = [
                    key
                    for key in jwt.PyJWKSet.from_dict(doc).keys
                    if key.algorithm_name == "RS256" and key.public_key_use in (None, "sig")
                ]
                if not keys:
                    raise ValueError("No RS256 JWKS keys")
            except Exception as exc:
                raise OidcError("IDP_UNAVAILABLE", str(type(exc).__name__)) from exc
            self._jwks_keys = keys
            self._jwks_fetched_at = self._clock()
            return keys

    async def verify_id_token(self, id_token: str, expected_nonce: str) -> dict:
        try:
            header = jwt.get_unverified_header(id_token)
        except jwt.PyJWTError as exc:
            raise OidcError("INVALID_ID_TOKEN") from exc
        if header.get("alg") != "RS256":
            raise OidcError("INVALID_ID_TOKEN")

        keys = await self._load_jwks(force=False)
        kid = header.get("kid")
        if kid and not any(key.key_id == kid for key in keys):
            keys = await self._load_jwks(force=True)
        candidates = [key for key in keys if not kid or key.key_id == kid]
        if not candidates:
            raise OidcError("INVALID_ID_TOKEN")

        claims: dict | None = None
        for key in candidates:
            try:
                claims = jwt.decode(
                    id_token,
                    key.key,
                    algorithms=["RS256"],
                    issuer=self.settings.oidc_issuer,
                    audience=self.settings.oidc_client_id,
                    leeway=5,
                    options={
                        "require": ["iss", "sub", "aud", "exp"],
                        "verify_signature": True,
                        "verify_exp": True,
                        "verify_iss": True,
                        "verify_aud": True,
                    },
                )
                break
            except jwt.ExpiredSignatureError as exc:
                raise OidcError("INVALID_ID_TOKEN") from exc
            except jwt.PyJWTError:
                continue

        if claims is None:
            raise OidcError("INVALID_ID_TOKEN")
        nonce = claims.get("nonce")
        if not isinstance(nonce, str) or not hmac.compare_digest(nonce, expected_nonce):
            raise OidcError("INVALID_ID_TOKEN")
        return claims

    def compute_expires_at(self, token_response: dict, now: float) -> float:
        claims = _unverified_jwt_claims(token_response["access_token"])
        exp = claims.get("exp")
        if isinstance(exp, (int, float)) and not isinstance(exp, bool) and math.isfinite(exp):
            return float(exp)
        expires_in = token_response.get("expires_in", 300)
        try:
            delta = float(expires_in)
        except (TypeError, ValueError):
            delta = 300.0
        return now + (delta if math.isfinite(delta) and delta > 0 else 300.0)

    def extract_profile(self, id_claims: dict, access_token: str) -> dict:
        access_claims = _unverified_jwt_claims(access_token)
        roles_raw = id_claims.get(self.settings.roles_claim)
        if not isinstance(roles_raw, list):
            roles_raw = access_claims.get(self.settings.roles_claim)
        roles = tuple(str(r) for r in roles_raw) if isinstance(roles_raw, list) else ()
        subject = str(id_claims.get("sub") or access_claims.get("sub") or "")
        name = str(
            id_claims.get("name")
            or id_claims.get("preferred_username")
            or id_claims.get("email")
            or access_claims.get("preferred_username")
            or "Người dùng"
        )
        role = roles[0] if roles else "Business"
        can_manage = any(r in self.settings.manage_roles for r in roles)
        return {
            "subject": subject,
            "name": name,
            "roles": roles,
            "role": role,
            "can_manage": can_manage,
        }
