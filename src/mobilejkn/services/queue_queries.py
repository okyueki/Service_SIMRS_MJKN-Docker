"""Pure queue table loading and kroscek enrichment helpers for Web/API inspection."""

from __future__ import annotations

from datetime import date
from typing import Any

from mobilejkn.config import DatabaseConfig
from mobilejkn.db.connection import DatabaseManager
from mobilejkn.db.repositories import MobileJknRepository
from mobilejkn.services.service_detector import classify_queue_kroscek

TASK_IDS: tuple[str, ...] = ("1", "2", "3", "4", "5", "6", "7", "99")


def resolve_sync_note(row: dict[str, Any], sync_notes: dict[str, str]) -> str:
    """Resolve the latest sync diagnostic note for a queue row."""
    no_rawat = str(row.get("no_rawat") or "").strip()
    nobooking = str(row.get("nobooking") or "").strip()
    if no_rawat and no_rawat in sync_notes:
        return sync_notes[no_rawat]
    if nobooking and nobooking in sync_notes:
        return sync_notes[nobooking]
    return "-"


def enrich_rows_with_tasks(
    rows: list[dict[str, Any]],
    task_map: dict[str, set[str]],
    clinical_map: dict[str, dict[str, int]] | None = None,
    sync_notes: dict[str, str] | None = None,
) -> list[dict[str, Any]]:
    """Attach Task 1..7 & 99 statuses, clinical kroscek summary, and sync notes."""
    enriched: list[dict[str, Any]] = []
    c_map = clinical_map or {}
    notes_map = sync_notes or {}
    for row in rows:
        item = dict(row)
        no_rawat = str(item.get("no_rawat") or "")
        sent_ids = task_map.get(no_rawat, set())
        for tid in TASK_IDS:
            item[f"task_{tid}"] = "Sudah" if tid in sent_ids else "-"
        stts_raw = str(item.get("stts") or "").strip()
        item["stts"] = stts_raw or "-"
        jejak_layanan, kroscek_status = classify_queue_kroscek(
            item, sent_ids, c_map.get(no_rawat)
        )
        item["jejak_layanan"] = jejak_layanan
        item["kroscek_status"] = kroscek_status
        item["sync_note"] = resolve_sync_note(item, notes_map)
        enriched.append(item)
    return enriched


def fetch_queue_tables(
    db_config: DatabaseConfig,
    tgl1: date,
    tgl2: date,
    sync_notes: dict[str, str] | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    """Fetch Check-in, Antrean Batal, and Onsite queue tables using a short-lived DB manager."""
    db = DatabaseManager(db_config)
    try:
        repo = MobileJknRepository(db)
        checkin_rows = repo.get_checked_in_bookings(tgl1, tgl2)
        cancel_rows = repo.get_cancellations_overview(tgl1, tgl2)
        onsite_rows = repo.get_onsite_registrations(tgl1, tgl2)

        no_rawat_list = [
            str(row["no_rawat"])
            for row in (*checkin_rows, *onsite_rows)
            if row.get("no_rawat")
        ]
        task_map = repo.get_task_ids_map(no_rawat_list)
        clinical_map = repo.get_clinical_activity_map(no_rawat_list)
        return (
            enrich_rows_with_tasks(checkin_rows, task_map, clinical_map, sync_notes),
            cancel_rows,
            enrich_rows_with_tasks(onsite_rows, task_map, clinical_map, sync_notes),
        )
    finally:
        db.close()
