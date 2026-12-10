"""Thread-safe HTTP client with OAuth2 token cache, pooling, and lookup cache for Satu Sehat FHIR R4."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
import json
import threading
import time
from typing import Any

import requests
from requests.adapters import HTTPAdapter

from mobilejkn.config import SatuSehatConfig


@dataclass(frozen=True)
class SatuSehatResponse:
    """Normalized HTTP response from Satu Sehat FHIR or OAuth2 APIs."""

    status_code: int
    ok: bool
    resource_id: str = ""
    message: str = ""
    raw: dict[str, Any] = field(default_factory=dict)


def _extract_fhir_error(raw: dict[str, Any], status_code: int, fallback_text: str = "") -> str:
    """Extract readable diagnostics from a FHIR OperationOutcome or generic JSON error."""
    if isinstance(raw, dict):
        issues = raw.get("issue")
        if isinstance(issues, list) and issues:
            first = issues[0]
            if isinstance(first, dict):
                diag = str(first.get("diagnostics") or "").strip()
                details = first.get("details")
                detail_text = (
                    str(details.get("text") or "").strip() if isinstance(details, dict) else ""
                )
                code = str(first.get("code") or "").strip()
                parts = [p for p in (code, detail_text or diag) if p]
                if parts:
                    return f"HTTP {status_code}: " + " - ".join(parts)
        for key in ("error_description", "message", "error", "fault"):
            val = raw.get(key)
            if isinstance(val, str) and val.strip():
                return f"HTTP {status_code}: {val.strip()}"
            if isinstance(val, dict) and val.get("faultstring"):
                return f"HTTP {status_code}: {val['faultstring']}"
    snippet = fallback_text.strip()[:200]
    return f"HTTP {status_code}: {snippet}" if snippet else f"HTTP {status_code}"


def _build_pooled_session(pool_size: int = 16) -> requests.Session:
    session = requests.Session()
    adapter = HTTPAdapter(pool_connections=pool_size, pool_maxsize=pool_size)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session


class SatuSehatClient:
    """Thread-safe Kemenkes Satu Sehat FHIR R4 client."""

    _NIK_SYSTEM = "https://fhir.kemkes.go.id/id/nik"
    _RETRY_STATUSES = frozenset({429, 500, 502, 503, 504})

    def __init__(
        self,
        config: SatuSehatConfig,
        session: requests.Session | None = None,
        *,
        monotonic_fn: Callable[[], float] = time.monotonic,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        self._config = config
        self._session = session if session is not None else _build_pooled_session(
            max(8, int(config.max_workers) * 2)
        )
        self._monotonic = monotonic_fn
        self._sleep = sleep_fn

        self._token_lock = threading.Lock()
        self._access_token: str = ""
        self._token_expires_at: float = 0.0

        self._cache_lock = threading.Lock()
        self._nik_cache: dict[tuple[str, str], str] = {}
        self._nik_cache_max = 4096

    def close(self) -> None:
        """Close the underlying HTTP session if supported."""
        close_fn = getattr(self._session, "close", None)
        if callable(close_fn):
            close_fn()

    def clear_caches(self) -> None:
        """Clear cached OAuth2 token and NIK-to-FHIR ID lookups."""
        with self._token_lock:
            self._access_token = ""
            self._token_expires_at = 0.0
        with self._cache_lock:
            self._nik_cache.clear()

    def get_access_token(self, *, force_refresh: bool = False) -> str:
        """Return a valid Bearer token, refreshing only when missing or near expiry."""
        now = self._monotonic()
        with self._token_lock:
            if not force_refresh and self._access_token and now < self._token_expires_at:
                return self._access_token

            client_id = self._config.client_id.strip()
            client_secret = self._config.client_secret.strip()
            auth_base = self._config.auth_url.strip().rstrip("/")
            if not auth_base or not client_id or not client_secret:
                raise ValueError("URL Auth, Client ID, dan Client Secret Satu Sehat wajib diisi.")

            url = f"{auth_base}/accesstoken?grant_type=client_credentials"
            resp = self._session.post(
                url,
                data={"client_id": client_id, "client_secret": client_secret},
                headers={
                    "Content-Type": "application/x-www-form-urlencoded",
                    "Accept": "application/json",
                },
                timeout=self._config.timeout_seconds,
                verify=self._config.verify_ssl,
            )
            try:
                body = resp.json()
            except ValueError:
                body = {}

            if resp.status_code >= 400 or not isinstance(body, dict) or not body.get("access_token"):
                detail = _extract_fhir_error(
                    body if isinstance(body, dict) else {},
                    resp.status_code,
                    getattr(resp, "text", ""),
                )
                raise RuntimeError(f"Gagal memperoleh token Satu Sehat ({detail})")

            token = str(body["access_token"]).strip()
            try:
                expires_in = int(float(body.get("expires_in", 3600)))
            except (TypeError, ValueError):
                expires_in = 3600

            # Refresh 60 seconds early so concurrent workers never use an expiring token.
            ttl = max(30, expires_in - 60) if expires_in > 90 else max(10, expires_in // 2)
            self._access_token = token
            self._token_expires_at = self._monotonic() + ttl
            return token

    def _invalidate_token(self, failed_token: str) -> None:
        with self._token_lock:
            if self._access_token == failed_token:
                self._access_token = ""
                self._token_expires_at = 0.0

    def request_fhir(
        self,
        method: str,
        path: str,
        payload: dict[str, Any] | None = None,
        *,
        params: dict[str, str] | None = None,
    ) -> SatuSehatResponse:
        """Execute a FHIR R4 HTTP request with automatic token refresh and bounded retry."""
        fhir_base = self._config.fhir_url.strip().rstrip("/")
        if not fhir_base:
            raise ValueError("URL FHIR Satu Sehat belum diisi.")
        url = f"{fhir_base}/{path.lstrip('/')}"
        upper_method = method.upper()
        raw_body = json.dumps(payload, separators=(",", ":")) if payload is not None else None

        last_response: SatuSehatResponse | None = None
        token_retried = False
        attempt = 0
        max_retries = 2

        while True:
            token = self.get_access_token()
            headers = {
                "Accept": "application/json",
                "Authorization": f"Bearer {token}",
            }
            if raw_body is not None:
                headers["Content-Type"] = "application/json"

            resp = self._session.request(
                method=upper_method,
                url=url,
                params=params,
                data=raw_body,
                headers=headers,
                timeout=self._config.timeout_seconds,
                verify=self._config.verify_ssl,
            )

            if resp.status_code == 401 and not token_retried:
                token_retried = True
                self._invalidate_token(token)
                continue

            if resp.status_code in self._RETRY_STATUSES and attempt < max_retries:
                attempt += 1
                retry_after_raw = resp.headers.get("Retry-After", "")
                try:
                    delay = min(5.0, max(0.5, float(retry_after_raw)))
                except (TypeError, ValueError):
                    delay = min(4.0, 0.5 * (2 ** (attempt - 1)))
                self._sleep(delay)
                continue

            text = getattr(resp, "text", "") or ""
            try:
                parsed = resp.json()
            except ValueError:
                parsed = {}
            parsed_dict = parsed if isinstance(parsed, dict) else {}

            ok = 200 <= resp.status_code < 300
            resource_id = str(parsed_dict.get("id") or "").strip() if ok else ""
            message = "OK" if ok else _extract_fhir_error(parsed_dict, resp.status_code, text)
            last_response = SatuSehatResponse(
                status_code=resp.status_code,
                ok=ok,
                resource_id=resource_id,
                message=message,
                raw=parsed_dict,
            )
            return last_response

    def _lookup_fhir_id_by_nik(self, resource_type: str, nik: str) -> str:
        clean_nik = nik.strip()
        if not clean_nik:
            return ""
        cache_key = (resource_type, clean_nik)
        with self._cache_lock:
            cached = self._nik_cache.get(cache_key)
        if cached is not None:
            return cached

        resp = self.request_fhir(
            "GET",
            f"/{resource_type}",
            params={"identifier": f"{self._NIK_SYSTEM}|{clean_nik}"},
        )
        fhir_id = ""
        if resp.ok:
            entries = resp.raw.get("entry")
            if isinstance(entries, list) and entries:
                for entry in entries:
                    if isinstance(entry, dict):
                        res = entry.get("resource")
                        if isinstance(res, dict) and res.get("id"):
                            fhir_id = str(res["id"]).strip()
                            break

        if fhir_id:
            with self._cache_lock:
                # Simple bounded eviction to avoid unbounded growth in long-running containers.
                if len(self._nik_cache) >= self._nik_cache_max:
                    self._nik_cache.clear()
                self._nik_cache[cache_key] = fhir_id
        return fhir_id

    def lookup_patient_id(self, nik: str) -> str:
        """Resolve Patient IHS/FHIR ID from NIK via ``GET /Patient?identifier=...``."""
        return self._lookup_fhir_id_by_nik("Patient", nik)

    def lookup_practitioner_id(self, nik: str) -> str:
        """Resolve Practitioner IHS/FHIR ID from NIK via ``GET /Practitioner?identifier=...``."""
        return self._lookup_fhir_id_by_nik("Practitioner", nik)

    def test_connection(self) -> tuple[bool, str]:
        """Verify OAuth2 token acquisition and optional Organization FHIR access."""
        if not self._config.client_id.strip() or not self._config.client_secret.strip():
            return (False, "Client ID / Client Secret Satu Sehat belum diisi.")
        try:
            self.get_access_token(force_refresh=True)
            org_id = self._config.organization_id.strip()
            if org_id:
                org_resp = self.request_fhir("GET", f"/Organization/{org_id}")
                if not org_resp.ok:
                    return (
                        False,
                        f"Token OAuth2 berhasil, tetapi Organization/{org_id} gagal: {org_resp.message}",
                    )
                org_name = str(org_resp.raw.get("name") or org_id).strip()
                return (True, f"Koneksi Satu Sehat berhasil (Organisasi: {org_name}).")
            return (True, "OAuth2 Token Satu Sehat berhasil diperoleh (Organization ID kosong).")
        except Exception as exc:
            return (False, str(exc))