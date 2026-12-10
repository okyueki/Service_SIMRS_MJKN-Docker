"""HTTP client for BPJS Mobile JKN Antrean RS web services."""

from __future__ import annotations

import contextlib
from dataclasses import dataclass
import json
from typing import Any
import warnings

import requests
from urllib3.exceptions import InsecureRequestWarning

from mobilejkn.bpjs.auth import build_headers, decrypt_response, utc_timestamp
from mobilejkn.config import BpjsConfig


@dataclass
class BpjsResponse:
    """Parsed metadata and raw JSON payload returned by a BPJS endpoint."""

    code: str
    message: str
    raw: dict[str, Any]


def execute_bpjs_json_request(
    session: requests.Session,
    method: str,
    url: str,
    headers: dict[str, str],
    payload: dict[str, Any] | None = None,
    *,
    timeout_seconds: int = 15,
    verify_ssl: bool = False,
) -> BpjsResponse:
    """Send an HTTP request to a BPJS REST endpoint and parse its metadata envelope."""
    # Suppress urllib3 SSL verification warnings only for requests configured with verify_ssl=False.
    warning_ctx = warnings.catch_warnings() if not verify_ssl else contextlib.nullcontext()
    with warning_ctx:
        if not verify_ssl:
            warnings.simplefilter("ignore", InsecureRequestWarning)
        if method == "GET":
            response = session.get(
                url,
                headers=headers,
                timeout=timeout_seconds,
                verify=verify_ssl,
            )
        else:
            response = session.post(
                url,
                json=payload,
                headers=headers,
                timeout=timeout_seconds,
                verify=verify_ssl,
            )

    response.raise_for_status()
    data = response.json()
    metadata = data.get("metadata") if isinstance(data, dict) else None
    if not isinstance(metadata, dict):
        metadata = {}

    raw_code = metadata.get("code")
    raw_message = metadata.get("message")
    code = "" if raw_code is None else str(raw_code).strip()
    message = "" if raw_message is None else str(raw_message).strip()
    return BpjsResponse(code=code, message=message, raw=data)


class MobileJknClient:
    """Client for posting Antrean RS updates to BPJS Mobile JKN."""

    def __init__(self, config: BpjsConfig, session: requests.Session | None = None) -> None:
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
    ) -> BpjsResponse:
        base_url = self._config.base_url.rstrip("/")
        url = f"{base_url}/{endpoint.lstrip('/')}"
        headers = build_headers(
            self._config.cons_id,
            self._config.secret_key,
            self._config.user_key,
            utc=utc,
        )
        return execute_bpjs_json_request(
            self._session,
            method,
            url,
            headers,
            payload,
            timeout_seconds=self._config.timeout_seconds,
            verify_ssl=self._config.verify_ssl,
        )

    def _decode_response_payload(self, resp: BpjsResponse, utc: str) -> Any:
        raw_payload = resp.raw.get("response") if isinstance(resp.raw, dict) else None
        if isinstance(raw_payload, str) and raw_payload.strip():
            decrypted = decrypt_response(
                raw_payload.strip(),
                self._config.cons_id,
                self._config.secret_key,
                utc,
            )
            return json.loads(decrypted)
        return raw_payload

    def test_connection(self) -> tuple[bool, str]:
        """Verify BPJS Antrean RS connectivity, auth signature, and response decryption."""
        utc = utc_timestamp()
        try:
            resp = self._request("GET", "/ref/poli", utc=utc)
        except Exception as exc:
            return (False, str(exc))

        if resp.code not in {"1", "200"}:
            detail = resp.message or "Tanpa pesan"
            return (False, f"BPJS menolak request (code={resp.code or '-'}): {detail}")

        raw_payload = resp.raw.get("response") if isinstance(resp.raw, dict) else None
        if isinstance(raw_payload, str) and raw_payload.strip():
            try:
                parsed = self._decode_response_payload(resp, utc)
            except Exception as exc:
                return (
                    False,
                    f"Koneksi OK (code={resp.code}), tetapi dekripsi gagal (cek Cons ID / Secret Key): {exc}",
                )
            if isinstance(parsed, list):
                return (
                    True,
                    f"Koneksi & dekripsi BPJS berhasil ({len(parsed)} poli referensi, code={resp.code}).",
                )
            return (True, f"Koneksi & dekripsi BPJS berhasil (code={resp.code}).")

        return (True, f"Koneksi BPJS berhasil (code={resp.code}: {resp.message or 'Ok'}).")

    def batal_antrean(self, kodebooking: str, keterangan: str) -> BpjsResponse:
        """Cancel a Mobile JKN queue booking via /antrean/batal."""
        return self._request(
            "POST",
            "/antrean/batal",
            {"kodebooking": kodebooking, "keterangan": keterangan},
        )

    def add_antrean(self, payload: dict[str, Any]) -> BpjsResponse:
        """Register a new outpatient queue entry via /antrean/add."""
        return self._request("POST", "/antrean/add", payload)

    def add_antrean_farmasi(self, payload: dict[str, Any]) -> BpjsResponse:
        """Register a pharmacy queue entry via /antrean/farmasi/add."""
        return self._request("POST", "/antrean/farmasi/add", payload)

    def update_waktu(self, kodebooking: str, task_id: str, waktu_ms: int) -> BpjsResponse:
        """Report a queue task timestamp in milliseconds via /antrean/updatewaktu."""
        return self._request(
            "POST",
            "/antrean/updatewaktu",
            {
                "kodebooking": kodebooking,
                "taskid": str(task_id),
                "waktu": str(waktu_ms),
            },
        )

    def _fetch_list_endpoint(
        self,
        method: str,
        endpoint: str,
        payload: dict[str, Any] | None = None,
        *,
        label: str,
        allow_empty: bool = True,
        item_validator: Any = None,
    ) -> tuple[BpjsResponse, list[dict[str, Any]]]:
        """Call a BPJS endpoint returning a plain or encrypted JSON list."""
        utc = utc_timestamp()
        resp = self._request(method, endpoint, payload, utc=utc)
        if resp.code not in {"1", "200"}:
            return (resp, [])

        raw_payload = resp.raw.get("response") if isinstance(resp.raw, dict) else None
        if allow_empty and (raw_payload is None or (isinstance(raw_payload, str) and not raw_payload.strip())):
            return (resp, [])

        parsed = self._decode_response_payload(resp, utc)

        if isinstance(parsed, dict) and isinstance(parsed.get("list"), list):
            parsed = parsed["list"]
        if not isinstance(parsed, list) or any(
            not isinstance(item, dict) or (item_validator is not None and not item_validator(item))
            for item in parsed
        ):
            raise ValueError(f"Format respons {label} BPJS tidak valid")
        return (resp, parsed)

    def get_list_task(self, kodebooking: str) -> tuple[BpjsResponse, list[dict[str, Any]]]:
        """Fetch recorded task list from BPJS server via /antrean/getlisttask."""
        return self._fetch_list_endpoint(
            "POST",
            "/antrean/getlisttask",
            {"kodebooking": str(kodebooking).strip()},
            label="getlisttask",
            allow_empty=False,
            item_validator=lambda item: str(item.get("taskid") or "").strip().isdigit(),
        )

    def get_dashboard_tanggal(
        self, tanggal: str, waktu: str = "server"
    ) -> tuple[BpjsResponse, list[dict[str, Any]]]:
        """Fetch daily wait-time dashboard (4.1.12) via /dashboard/waktutunggu/tanggal/..."""
        return self._fetch_list_endpoint(
            "GET",
            f"/dashboard/waktutunggu/tanggal/{tanggal.strip()}/waktu/{waktu.strip()}",
            label="dashboard tanggal",
        )

    def get_dashboard_bulan(
        self, bulan: int | str, tahun: int | str, waktu: str = "server"
    ) -> tuple[BpjsResponse, list[dict[str, Any]]]:
        """Fetch monthly wait-time dashboard (4.1.13) via /dashboard/waktutunggu/bulan/..."""
        bln_str = f"{int(bulan):02d}"
        thn_str = str(int(tahun))
        return self._fetch_list_endpoint(
            "GET",
            f"/dashboard/waktutunggu/bulan/{bln_str}/tahun/{thn_str}/waktu/{waktu.strip()}",
            label="dashboard bulan",
        )

    def get_pendaftaran_tanggal(
        self, tanggal: str
    ) -> tuple[BpjsResponse, list[dict[str, Any]]]:
        """Fetch registered BPJS queues by date (4.1.14) via /antrean/pendaftaran/tanggal/..."""
        return self._fetch_list_endpoint(
            "GET",
            f"/antrean/pendaftaran/tanggal/{tanggal.strip()}",
            label="pendaftaran tanggal",
        )

    def get_pendaftaran_aktif(self) -> tuple[BpjsResponse, list[dict[str, Any]]]:
        """Fetch unserved active BPJS queues (4.1.16) via /antrean/pendaftaran/aktif."""
        return self._fetch_list_endpoint(
            "GET",
            "/antrean/pendaftaran/aktif",
            label="pendaftaran aktif",
        )

    def get_jadwal_dokter(
        self, kodepoli: str, tanggal: str
    ) -> tuple[BpjsResponse, list[dict[str, Any]]]:
        """Fetch HFIS doctor schedules (4.1.3) via /jadwaldokter/kodepoli/.../tanggal/..."""
        return self._fetch_list_endpoint(
            "GET",
            f"/jadwaldokter/kodepoli/{kodepoli.strip()}/tanggal/{tanggal.strip()}",
            label="jadwal dokter",
        )
