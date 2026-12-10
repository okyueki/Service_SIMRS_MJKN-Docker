"""HTTP client for BPJS Kesehatan Aplicares (bed availability) web services."""

from __future__ import annotations

import json
from typing import Any

import requests

from mobilejkn.bpjs.auth import decrypt_response, generate_signature, utc_timestamp
from mobilejkn.bpjs.client import BpjsResponse, execute_bpjs_json_request
from mobilejkn.config import AplicaresConfig


def normalize_aplicares_rest_base(base_url: str) -> str:
    """Ensure the Aplicares base URL points to the ``.../rest`` prefix without duplicating it."""
    cleaned = base_url.strip().rstrip("/")
    if not cleaned:
        return "https://new-api.bpjs-kesehatan.go.id/aplicaresws/rest"
    if cleaned.lower().endswith("/rest"):
        return cleaned
    return f"{cleaned}/rest"


def is_aplicares_ok(resp: BpjsResponse) -> bool:
    """Return True when BPJS Aplicares metadata code indicates success (1 or 200)."""
    return resp.code in {"1", "200"}


def build_aplicares_headers(
    cons_id: str,
    secret_key: str,
    user_key: str,
    utc: str | None = None,
) -> dict[str, str]:
    """Build BPJS Aplicares HTTP headers matching KhanzaHMSServiceAplicare."""
    timestamp = utc_timestamp() if utc is None else utc
    headers = {
        "Content-Type": "application/json",
        "Accept": "application/json",
        "X-Cons-ID": cons_id,
        "X-Timestamp": timestamp,
        "X-Signature": generate_signature(cons_id, secret_key, timestamp),
    }
    if user_key.strip():
        headers["user_key"] = user_key.strip()
    return headers


class AplicaresClient:
    """Client for BPJS Kesehatan Aplicares bed availability endpoints."""

    def __init__(self, config: AplicaresConfig, session: requests.Session | None = None) -> None:
        self._config = config
        self._session = session if session is not None else requests.Session()

    def close(self) -> None:
        """Close the underlying HTTP session if supported."""
        close_fn = getattr(self._session, "close", None)
        if callable(close_fn):
            close_fn()

    def _request(
        self,
        method: str,
        endpoint: str,
        payload: dict[str, Any] | None = None,
        *,
        utc: str | None = None,
    ) -> tuple[BpjsResponse, str]:
        rest_base = normalize_aplicares_rest_base(self._config.base_url)
        url = f"{rest_base}/{endpoint.lstrip('/')}"
        req_utc = utc_timestamp() if utc is None else utc
        headers = build_aplicares_headers(
            self._config.cons_id,
            self._config.secret_key,
            self._config.user_key,
            utc=req_utc,
        )
        resp = execute_bpjs_json_request(
            self._session,
            method,
            url,
            headers,
            payload,
            timeout_seconds=self._config.timeout_seconds,
            verify_ssl=self._config.verify_ssl,
        )
        return (resp, req_utc)

    def _decode_list_response(self, resp: BpjsResponse, utc: str) -> list[dict[str, Any]]:
        raw_payload = resp.raw.get("response") if isinstance(resp.raw, dict) else None
        if raw_payload is None:
            return []
        if isinstance(raw_payload, str):
            text = raw_payload.strip()
            if not text:
                return []
            # Support plain JSON string or encrypted AES-256-CBC + LZString payload.
            if text.startswith("{") or text.startswith("["):
                parsed = json.loads(text)
            else:
                decrypted = decrypt_response(
                    text,
                    self._config.cons_id,
                    self._config.secret_key,
                    utc,
                )
                parsed = json.loads(decrypted)
        else:
            parsed = raw_payload

        if isinstance(parsed, dict) and isinstance(parsed.get("list"), list):
            parsed = parsed["list"]
        if not isinstance(parsed, list):
            raise ValueError("Format respons daftar Aplicares BPJS tidak valid")
        return [item for item in parsed if isinstance(item, dict)]

    def test_connection(self) -> tuple[bool, str]:
        """Verify Aplicares credentials & connectivity via GET /ref/kelas."""
        if not self._config.cons_id.strip() or not self._config.secret_key.strip():
            return (False, "Cons ID / Secret Key Aplicares belum diisi.")
        try:
            resp, items = self.get_ref_kelas()
        except Exception as exc:
            return (False, str(exc))

        if not is_aplicares_ok(resp):
            detail = resp.message or "Tanpa pesan"
            return (False, f"BPJS Aplicares menolak request (code={resp.code or '-'}): {detail}")
        return (
            True,
            f"Koneksi Aplicares berhasil ({len(items)} referensi kelas, code={resp.code}).",
        )

    def get_ref_kelas(self) -> tuple[BpjsResponse, list[dict[str, Any]]]:
        """Fetch BPJS Aplicares room class references via GET /ref/kelas."""
        resp, utc = self._request("GET", "/ref/kelas")
        if not is_aplicares_ok(resp):
            return (resp, [])
        return (resp, self._decode_list_response(resp, utc))

    def read_beds(
        self, kode_ppk: str, start: int = 1, limit: int = 100
    ) -> tuple[BpjsResponse, list[dict[str, Any]]]:
        """Fetch registered beds on BPJS Aplicares via GET /bed/read/{kodeppk}/{start}/{limit}."""
        ppk = kode_ppk.strip()
        resp, utc = self._request("GET", f"/bed/read/{ppk}/{max(1, int(start))}/{max(1, int(limit))}")
        if not is_aplicares_ok(resp):
            return (resp, [])
        return (resp, self._decode_list_response(resp, utc))

    def read_all_beds(
        self, kode_ppk: str, page_size: int = 100, max_pages: int = 20
    ) -> tuple[BpjsResponse, list[dict[str, Any]]]:
        """Paginate through GET /bed/read/{kodeppk}/{start}/{limit} using 1-based start index."""
        all_items: list[dict[str, Any]] = []
        start = 1
        last_resp = BpjsResponse(code="", message="", raw={})
        for _ in range(max_pages):
            resp, page_items = self.read_beds(kode_ppk, start=start, limit=page_size)
            last_resp = resp
            if not is_aplicares_ok(resp) or not page_items:
                break
            all_items.extend(page_items)
            if len(page_items) < page_size:
                break
            start += page_size
        return (last_resp, all_items)

    def create_bed(self, kode_ppk: str, payload: dict[str, Any]) -> BpjsResponse:
        """Create a new bed room entry on BPJS via POST /bed/create/{kodeppk}."""
        resp, _utc = self._request("POST", f"/bed/create/{kode_ppk.strip()}", payload)
        return resp

    def update_bed(self, kode_ppk: str, payload: dict[str, Any]) -> BpjsResponse:
        """Update bed availability on BPJS via POST /bed/update/{kodeppk}."""
        resp, _utc = self._request("POST", f"/bed/update/{kode_ppk.strip()}", payload)
        return resp

    def delete_bed(self, kode_ppk: str, kodekelas: str, koderuang: str) -> BpjsResponse:
        """Delete a room entry on BPJS via POST /bed/delete/{kodeppk}."""
        resp, _utc = self._request(
            "POST",
            f"/bed/delete/{kode_ppk.strip()}",
            {"kodekelas": kodekelas.strip(), "koderuang": koderuang.strip()},
        )
        return resp
