"""HTTP client for Orthanc PACS REST API (DICOM Router forwarding)."""

from __future__ import annotations

from contextlib import suppress
from datetime import date
import threading
from typing import Any
from urllib.parse import urlsplit, urlunsplit

import requests
import urllib3

from mobilejkn.config import OrthancConfig


def _build_orthanc_base_url(raw_url: str, port: int) -> str:
    """Normalize Orthanc base URL, appending ``port`` only when not already in netloc."""
    cleaned = raw_url.strip().rstrip("/")
    if not cleaned:
        return ""
    if "://" not in cleaned:
        cleaned = f"http://{cleaned}"
    parsed = urlsplit(cleaned)
    netloc = parsed.netloc
    if netloc and ":" not in netloc.rsplit("]", 1)[-1]:
        netloc = f"{netloc}:{port}"
    return urlunsplit((parsed.scheme, netloc, parsed.path.rstrip("/"), "", ""))


class OrthancClient:
    """Thread-safe Orthanc PACS REST client matching Khanza's ApiOrthanc behavior."""

    def __init__(
        self,
        config: OrthancConfig,
        session: requests.Session | None = None,
    ) -> None:
        self._config = config
        self._injected_session = session
        self._thread_local = threading.local()
        self._owned_sessions: list[requests.Session] = []
        self._sessions_lock = threading.Lock()
        if not config.verify_ssl:
            urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

    def is_enabled(self) -> bool:
        """Return True when Orthanc sync is enabled and URL is configured."""
        return bool(self._config.enabled and self._config.url.strip())

    @property
    def modality(self) -> str:
        """Return the configured target modality name."""
        return (self._config.modality or "DICOMROUTER").strip() or "DICOMROUTER"

    def base_url(self) -> str:
        return _build_orthanc_base_url(self._config.url, self._config.port)

    def _get_session(self) -> requests.Session:
        if self._injected_session is not None:
            return self._injected_session
        sess = getattr(self._thread_local, "session", None)
        if sess is None:
            sess = requests.Session()
            self._thread_local.session = sess
            with self._sessions_lock:
                self._owned_sessions.append(sess)
        return sess

    def _auth(self) -> tuple[str, str] | None:
        user = self._config.username.strip()
        password = self._config.password
        if user or password:
            return (user, password)
        return None

    def close(self) -> None:
        """Close underlying HTTP sessions cleanly."""
        if self._injected_session is not None:
            close_fn = getattr(self._injected_session, "close", None)
            if callable(close_fn):
                with suppress(Exception):
                    close_fn()
            return
        with self._sessions_lock:
            sessions = list(self._owned_sessions)
            self._owned_sessions.clear()
        for sess in sessions:
            with suppress(Exception):
                sess.close()

    def find_studies(self, patient_id: str, tgl1: date, tgl2: date) -> list[dict[str, Any]]:
        """Query Orthanc ``POST /tools/find`` for Study objects matching PatientID and StudyDate."""
        base = self.base_url()
        if not base:
            raise ValueError("URL Orthanc belum diisi.")
        clean_pid = patient_id.strip()
        if not clean_pid:
            return []
        payload = {
            "Level": "Study",
            "Expand": True,
            "Query": {
                "StudyDate": f"{tgl1:%Y%m%d}-{tgl2:%Y%m%d}",
                "PatientID": clean_pid,
            },
        }
        resp = self._get_session().post(
            f"{base}/tools/find",
            json=payload,
            auth=self._auth(),
            timeout=self._config.timeout_seconds,
            verify=self._config.verify_ssl,
        )
        resp.raise_for_status()
        data = resp.json()
        if isinstance(data, list):
            return [item for item in data if isinstance(item, dict)]
        return []

    def send_study_to_modality(self, study_id: str, modality: str | None = None) -> dict[str, Any]:
        """Forward an Orthanc Study ID via ``POST /modalities/{modality}/store``."""
        base = self.base_url()
        if not base:
            raise ValueError("URL Orthanc belum diisi.")
        clean_id = study_id.strip()
        if not clean_id:
            raise ValueError("Study ID Orthanc kosong.")
        target_modality = (modality or self.modality).strip()
        resp = self._get_session().post(
            f"{base}/modalities/{target_modality}/store",
            json=[clean_id],
            auth=self._auth(),
            timeout=self._config.timeout_seconds,
            verify=self._config.verify_ssl,
        )
        resp.raise_for_status()
        try:
            data = resp.json()
            return data if isinstance(data, dict) else {"result": data}
        except ValueError:
            return {}

    def test_connection(self) -> tuple[bool, str]:
        """Verify Orthanc REST API connectivity via ``GET /system`` and check target modality."""
        base = self.base_url()
        if not base:
            return (False, "URL Orthanc belum diisi.")
        try:
            resp = self._get_session().get(
                f"{base}/system",
                auth=self._auth(),
                timeout=self._config.timeout_seconds,
                verify=self._config.verify_ssl,
            )
            resp.raise_for_status()
            data = resp.json()
            name = str(data.get("Name") or "Orthanc").strip() if isinstance(data, dict) else "Orthanc"
        except Exception as exc:
            return (False, str(exc))

        target_modality = self.modality
        try:
            mod_resp = self._get_session().get(
                f"{base}/modalities",
                auth=self._auth(),
                timeout=self._config.timeout_seconds,
                verify=self._config.verify_ssl,
            )
            mod_resp.raise_for_status()
            mods = mod_resp.json()
            if isinstance(mods, list):
                mod_names = {str(m).strip() for m in mods if str(m).strip()}
                if target_modality in mod_names:
                    return (
                        True,
                        f"Koneksi Orthanc berhasil ({name}, modality '{target_modality}' terdaftar).",
                    )
                avail = ", ".join(sorted(mod_names)) or "(kosong)"
                return (
                    False,
                    f"Koneksi Orthanc berhasil ({name}), tetapi modality '{target_modality}' belum terdaftar (tersedia: {avail}).",
                )
        except Exception:
            pass
        return (True, f"Koneksi Orthanc berhasil ({name}).")
