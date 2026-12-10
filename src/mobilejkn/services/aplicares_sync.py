"""Sync engine and cross-check helpers for BPJS Kesehatan Aplicares."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from mobilejkn.bpjs.aplicares_client import AplicaresClient, is_aplicares_ok
from mobilejkn.db.repositories import MobileJknRepository
from mobilejkn.services.sync_engine import SyncEvent


@dataclass
class AplicaresSyncSummary:
    """Outcome counters from one Aplicares bed availability sync cycle."""

    total_rooms: int = 0
    succeeded: int = 0
    failed: int = 0
    errors: list[str] = field(default_factory=list)


def compute_gender_availability(
    tersedia: int,
    *,
    availability_mode: str = "khanza_service",
) -> tuple[int, int, int]:
    """Return ``(tersediapria, tersediawanita, tersediapriawanita)`` for Aplicares payloads."""
    avail = max(0, int(tersedia))
    if availability_mode == "mixed":
        return (0, 0, avail)
    # Default mirrors KhanzaHMSServiceAplicare frmUtama.java where all 3 equal tersedia.
    return (avail, avail, avail)


def build_aplicares_bed_payload(
    *,
    kodekelas: str,
    koderuang: str,
    namaruang: str,
    kapasitas: int,
    tersedia: int,
    tersediapria: int | None = None,
    tersediawanita: int | None = None,
    tersediapriawanita: int | None = None,
    availability_mode: str = "khanza_service",
) -> dict[str, str]:
    """Build the JSON payload expected by BPJS Aplicares /bed/create and /bed/update."""
    default_pria, default_wanita, default_mix = compute_gender_availability(
        tersedia, availability_mode=availability_mode
    )
    pria = default_pria if tersediapria is None else max(0, int(tersediapria))
    wanita = default_wanita if tersediawanita is None else max(0, int(tersediawanita))
    mix = default_mix if tersediapriawanita is None else max(0, int(tersediapriawanita))
    return {
        "kodekelas": kodekelas.strip(),
        "koderuang": koderuang.strip(),
        "namaruang": namaruang.strip(),
        "kapasitas": str(max(0, int(kapasitas))),
        "tersedia": str(max(0, int(tersedia))),
        "tersediapria": str(pria),
        "tersediawanita": str(wanita),
        "tersediapriawanita": str(mix),
    }


def _to_int(value: Any, default: int = 0) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def merge_aplicares_cross_check(
    local_rows: list[dict[str, Any]],
    bpjs_rows: list[dict[str, Any]],
    *,
    availability_mode: str = "khanza_service",
) -> list[dict[str, Any]]:
    """Compare live Khanza bed counts against BPJS Aplicares /bed/read rows."""
    bpjs_by_key: dict[tuple[str, str], dict[str, Any]] = {}
    for brow in bpjs_rows:
        kodekelas = str(brow.get("kodekelas") or "").strip()
        koderuang = str(brow.get("koderuang") or "").strip()
        if kodekelas or koderuang:
            bpjs_by_key[(kodekelas, koderuang)] = brow

    merged: list[dict[str, Any]] = []
    seen_keys: set[tuple[str, str]] = set()

    for lrow in local_rows:
        kodekelas = str(lrow.get("kode_kelas_aplicare") or "").strip()
        koderuang = str(lrow.get("kd_bangsal") or "").strip()
        namaruang = str(lrow.get("nm_bangsal") or "").strip()
        kelas = str(lrow.get("kelas") or "").strip()
        kapasitas_live = _to_int(lrow.get("kapasitas_live"))
        tersedia_live = _to_int(lrow.get("tersedia_live"))
        pria, wanita, mix = compute_gender_availability(
            tersedia_live, availability_mode=availability_mode
        )

        key = (kodekelas, koderuang)
        seen_keys.add(key)
        brow = bpjs_by_key.get(key)

        if brow is None:
            bpjs_kapasitas = None
            bpjs_tersedia = None
            bpjs_namaruang = None
            bpjs_lastupdate = None
            match_status = "Belum di BPJS"
        else:
            bpjs_kapasitas = _to_int(brow.get("kapasitas"))
            bpjs_tersedia = _to_int(brow.get("tersedia"))
            bpjs_namaruang = str(brow.get("namaruang") or "").strip() or None
            bpjs_lastupdate = str(brow.get("lastupdate") or "").strip() or None
            if bpjs_kapasitas == kapasitas_live and bpjs_tersedia == tersedia_live:
                match_status = "Cocok"
            else:
                match_status = "Perlu Sync"

        merged.append(
            {
                "kodekelas": kodekelas,
                "koderuang": koderuang,
                "namaruang": namaruang,
                "kelas": kelas,
                "kapasitas_rs": kapasitas_live,
                "tersedia_rs": tersedia_live,
                "stored_kapasitas": _to_int(lrow.get("stored_kapasitas")),
                "stored_tersedia": _to_int(lrow.get("stored_tersedia")),
                "tersediapria": pria,
                "tersediawanita": wanita,
                "tersediapriawanita": mix,
                "bpjs_kapasitas": bpjs_kapasitas,
                "bpjs_tersedia": bpjs_tersedia,
                "bpjs_namaruang": bpjs_namaruang,
                "bpjs_lastupdate": bpjs_lastupdate,
                "match_status": match_status,
                "in_local": True,
                "in_bpjs": brow is not None,
            }
        )

    for key, brow in bpjs_by_key.items():
        if key in seen_keys:
            continue
        kodekelas, koderuang = key
        merged.append(
            {
                "kodekelas": kodekelas,
                "koderuang": koderuang,
                "namaruang": str(brow.get("namaruang") or "-").strip(),
                "kelas": "-",
                "kapasitas_rs": None,
                "tersedia_rs": None,
                "stored_kapasitas": None,
                "stored_tersedia": None,
                "tersediapria": _to_int(brow.get("tersediapria")),
                "tersediawanita": _to_int(brow.get("tersediawanita")),
                "tersediapriawanita": _to_int(brow.get("tersediapriawanita")),
                "bpjs_kapasitas": _to_int(brow.get("kapasitas")),
                "bpjs_tersedia": _to_int(brow.get("tersedia")),
                "bpjs_namaruang": str(brow.get("namaruang") or "").strip() or None,
                "bpjs_lastupdate": str(brow.get("lastupdate") or "").strip() or None,
                "match_status": "Hanya di BPJS",
                "in_local": False,
                "in_bpjs": True,
            }
        )

    return merged


def resolve_aplicares_ppk(kode_ppk_override: str, repo: MobileJknRepository) -> str:
    """Return configured ``kode_ppk`` override or read ``setting.kode_ppk`` from Khanza."""
    cleaned = kode_ppk_override.strip()
    return cleaned if cleaned else repo.get_kode_ppk()


class AplicaresSyncEngine:
    """Synchronizes local Khanza room capacity & availability with BPJS Aplicares."""

    def __init__(
        self,
        repo: MobileJknRepository,
        client: AplicaresClient,
        *,
        kode_ppk: str = "",
        update_local_table: bool = True,
        availability_mode: str = "khanza_service",
    ) -> None:
        self._repo = repo
        self._client = client
        self._kode_ppk = kode_ppk.strip()
        self._update_local_table = update_local_table
        self._availability_mode = availability_mode

    def resolve_kode_ppk(self) -> str:
        """Return configured ``kode_ppk`` or read ``setting.kode_ppk`` from Khanza."""
        return resolve_aplicares_ppk(self._kode_ppk, self._repo)

    def _emit(
        self,
        on_event: Callable[[SyncEvent], None] | None,
        level: str,
        message: str,
    ) -> None:
        if on_event is not None:
            on_event(
                SyncEvent(
                    level=level,
                    message=message,
                    timestamp=datetime.now(),
                    category="aplicares",
                )
            )

    def run_sync(
        self,
        *,
        on_event: Callable[[SyncEvent], None] | None = None,
    ) -> AplicaresSyncSummary:
        """Read live bed counts for all mapped rooms and push updates to BPJS Aplicares."""
        summary = AplicaresSyncSummary()
        kode_ppk = self.resolve_kode_ppk()
        if not kode_ppk:
            msg = "Kode PPK kosong (isi aplicares.kode_ppk atau tabel setting.kode_ppk)."
            summary.failed += 1
            summary.errors.append(msg)
            self._emit(on_event, "error", msg)
            return summary

        rows = self._repo.get_aplicares_rooms_with_live_counts()
        self._emit(
            on_event,
            "info",
            f"Memulai update Aplicares ({len(rows)} ruang/kelas, kode_ppk={kode_ppk})",
        )

        for row in rows:
            summary.total_rooms += 1
            kodekelas = str(row.get("kode_kelas_aplicare") or "").strip()
            koderuang = str(row.get("kd_bangsal") or "").strip()
            namaruang = str(row.get("nm_bangsal") or "").strip()
            kelas = str(row.get("kelas") or "").strip()
            kapasitas = _to_int(row.get("kapasitas_live"))
            tersedia = _to_int(row.get("tersedia_live"))
            pria, wanita, mix = compute_gender_availability(
                tersedia, availability_mode=self._availability_mode
            )

            payload = build_aplicares_bed_payload(
                kodekelas=kodekelas,
                koderuang=koderuang,
                namaruang=namaruang,
                kapasitas=kapasitas,
                tersedia=tersedia,
                tersediapria=pria,
                tersediawanita=wanita,
                tersediapriawanita=mix,
                availability_mode=self._availability_mode,
            )

            stored_counts = (
                _to_int(row.get("stored_kapasitas")),
                _to_int(row.get("stored_tersedia")),
                _to_int(row.get("stored_tersediapria")),
                _to_int(row.get("stored_tersediawanita")),
                _to_int(row.get("stored_tersediapriawanita")),
            )
            if self._update_local_table and stored_counts != (kapasitas, tersedia, pria, wanita, mix):
                self._repo.update_local_aplicares_availability(
                    kodekelas,
                    koderuang,
                    kelas,
                    kapasitas=kapasitas,
                    tersedia=tersedia,
                    tersediapria=pria,
                    tersediawanita=wanita,
                    tersediapriawanita=mix,
                )

            try:
                resp = self._client.update_bed(kode_ppk, payload)
                if is_aplicares_ok(resp):
                    summary.succeeded += 1
                    self._emit(
                        on_event,
                        "success",
                        f"Aplicares /bed/update {kodekelas} ({namaruang}): "
                        f"kapasitas={kapasitas}, tersedia={tersedia} -> {resp.code} {resp.message}",
                    )
                else:
                    summary.failed += 1
                    err = (
                        f"Aplicares /bed/update gagal {kodekelas}/{koderuang} ({namaruang}): "
                        f"{resp.code} {resp.message}"
                    )
                    summary.errors.append(err)
                    self._emit(on_event, "warning", err)
            except Exception as exc:
                summary.failed += 1
                err = f"Aplicares /bed/update error {kodekelas}/{koderuang}: {exc}"
                summary.errors.append(err)
                self._emit(on_event, "error", err)

        self._emit(
            on_event,
            "info",
            f"Update Aplicares selesai ({summary.succeeded} sukses, {summary.failed} gagal)",
        )
        return summary
