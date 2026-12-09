"""Sync engine orchestrating Mobile JKN cancellations, check-ins, and onsite queues."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import date, datetime
from threading import Lock
from typing import Any, Protocol

from mobilejkn.bpjs.client import BpjsResponse
from mobilejkn.services.day_mapper import indonesian_day_name
from mobilejkn.services.task_calculator import (
    build_farmasi_payload,
    build_non_jkn_antrean_payload,
    compute_checkin_task1_time,
    compute_checkin_task2_time,
    compute_onsite_base_time,
    compute_onsite_task1_time,
    compute_onsite_task2_time,
    format_mysql_datetime,
    parse_bpjs_task_time,
    parse_mysql_datetime,
    to_epoch_millis,
)

# The manual dialog and scheduled worker use separate engine instances.
_TASK_LOCKS = tuple(Lock() for _ in range(64))
_PREVIOUS_TASK = {"2": "1", "3": "2", "4": "3", "5": "4", "6": "5", "7": "6"}


class SyncRepository(Protocol):
    """Repository protocol required by MobileJknSyncEngine."""

    def get_kode_bpjs(self) -> str: ...
    def get_db_now(self) -> datetime: ...
    def get_pending_cancellations(self, tgl1: date, tgl2: date) -> list[dict[str, Any]]: ...
    def mark_cancellation_sent(self, nomorreferensi: str) -> None: ...
    def get_checked_in_bookings(self, tgl1: date, tgl2: date) -> list[dict[str, Any]]: ...
    def get_onsite_registrations(self, tgl1: date, tgl2: date) -> list[dict[str, Any]]: ...
    def get_doctor_schedule(
        self, hari_kerja: str, kd_dokter: str, kd_poli: str
    ) -> dict[str, Any] | None: ...
    def get_bpjs_mappings(self, kd_dokter: str, kd_poli: str) -> tuple[str, str]: ...
    def get_sent_task_ids(self, no_rawat: str) -> set[str]: ...
    def get_task_ids_map(self, no_rawat_list: list[str]) -> dict[str, set[str]]: ...
    def get_common_task_inputs_map(
        self, *, need_t4: list[str], need_t5: list[str], need_resep: list[str],
    ) -> dict[str, dict[str, Any]]: ...
    def insert_task_id(self, no_rawat: str, task_id: str, waktu_str: str) -> bool: ...
    def get_pemeriksaan_ralan_time(self, no_rawat: str) -> str | None: ...
    def get_mutasi_berkas_diterima(self, no_rawat: str) -> str | None: ...
    def get_mutasi_berkas_kembali(self, no_rawat: str) -> str | None: ...
    def get_reg_periksa_status_now(self, no_rawat: str, status: str) -> str | None: ...
    def get_resep_obat_info(self, no_rawat: str) -> dict[str, Any] | None: ...


class SyncClient(Protocol):
    """BPJS HTTP client protocol required by MobileJknSyncEngine."""

    def batal_antrean(self, kodebooking: str, keterangan: str) -> BpjsResponse: ...
    def add_antrean(self, payload: dict[str, Any]) -> BpjsResponse: ...
    def add_antrean_farmasi(self, payload: dict[str, Any]) -> BpjsResponse: ...
    def update_waktu(self, kodebooking: str, task_id: str, waktu_ms: int) -> BpjsResponse: ...
    def get_list_task(self, kodebooking: str) -> tuple[BpjsResponse, list[dict[str, Any]]]: ...


@dataclass
class SyncEvent:
    """Structured event emitted during a sync cycle for UI logs and diagnostics."""

    level: str
    message: str
    timestamp: datetime
    category: str = "sync"
    no_rawat: str = ""
    kodebooking: str = ""
    task_id: str = ""


@dataclass
class SyncSummary:
    """Aggregate outcome counters and error messages from one sync cycle."""

    total_processed: int = 0
    succeeded: int = 0
    failed: int = 0
    cancelled: int = 0
    errors: list[str] = field(default_factory=list)


class MobileJknSyncEngine:
    """Orchestrates BPJS Mobile JKN queue synchronization across all 3 workflows."""

    def __init__(self, repo: SyncRepository, client: SyncClient) -> None:
        self._repo = repo
        self._client = client
        self._last_notes: dict[str, str] = {}

    def get_last_notes(self) -> dict[str, str]:
        """Return a snapshot of latest per-no_rawat/kodebooking diagnostic notes."""
        return dict(self._last_notes)

    def _set_note(self, note: str, *keys: str) -> None:
        for key in keys:
            cleaned = key.strip()
            if cleaned:
                self._last_notes[cleaned] = note

    def _clear_note(self, *keys: str) -> None:
        for key in keys:
            cleaned = key.strip()
            if cleaned:
                self._last_notes.pop(cleaned, None)

    def run_cycle(
        self,
        tanggal1: date,
        tanggal2: date,
        now: datetime | None = None,
        on_event: Callable[[SyncEvent], None] | None = None,
    ) -> SyncSummary:
        """Execute one full sync cycle (Alur 1 -> Alur 2 -> Alur 3) and return summary."""
        summary = SyncSummary()
        self._last_notes.clear()
        cycle_now = now if now is not None else self._repo.get_db_now()
        hari_kerja = indonesian_day_name(cycle_now)
        kode_bpjs = self._repo.get_kode_bpjs()

        self._emit(on_event, "info", f"Memulai siklus sync ({tanggal1} s/d {tanggal2}, hari={hari_kerja})")
        self._process_cancellations(tanggal1, tanggal2, on_event, summary)
        self._process_checked_in_bookings(tanggal1, tanggal2, on_event, summary)
        self._process_onsite_registrations(
            tanggal1, tanggal2, hari_kerja, kode_bpjs, on_event, summary
        )
        self._emit(on_event, "info", "Proses update selesai")
        return summary

    def _emit(
        self,
        on_event: Callable[[SyncEvent], None] | None,
        level: str,
        message: str,
        category: str = "sync",
        *,
        no_rawat: str = "",
        kodebooking: str = "",
        task_id: str = "",
    ) -> None:
        """Invoke event callback if provided."""
        if on_event is not None:
            on_event(
                SyncEvent(
                    level=level,
                    message=message,
                    timestamp=datetime.now(),
                    category=category,
                    no_rawat=no_rawat,
                    kodebooking=kodebooking,
                    task_id=task_id,
                )
            )

    def _record_error(
        self,
        summary: SyncSummary,
        on_event: Callable[[SyncEvent], None] | None,
        message: str,
        level: str = "error",
        *,
        no_rawat: str = "",
        kodebooking: str = "",
        task_id: str = "",
        short_note: str = "",
    ) -> None:
        """Record a failure in summary, store diagnostic note, and emit a log event."""
        summary.failed += 1
        summary.errors.append(message)
        if short_note or no_rawat or kodebooking:
            self._set_note(short_note or message, no_rawat, kodebooking)
        self._emit(
            on_event,
            level,
            message,
            no_rawat=no_rawat,
            kodebooking=kodebooking,
            task_id=task_id,
        )

    def _execute_task_id(
        self,
        no_rawat: str,
        kodebooking: str,
        task_id: str,
        dt_value: datetime | str | None,
        label: str,
        on_event: Callable[[SyncEvent], None] | None,
        summary: SyncSummary,
        *,
        resep_info: dict[str, Any] | None = None,
    ) -> tuple[bool, str, str]:
        """Recover or send one Task ID and record it only after BPJS confirms it."""
        parsed_dt = parse_mysql_datetime(dt_value)
        if parsed_dt is None:
            return (False, "", "Waktu tidak valid")

        try:
            with _TASK_LOCKS[hash(no_rawat) % len(_TASK_LOCKS)]:
                sent = self._repo.get_sent_task_ids(no_rawat)
                if task_id in sent:
                    return (True, "", "Task sudah tercatat di DB lokal")

                lookup, tasks = self._client.get_list_task(kodebooking)
                # BPJS can return an explicit no-data response before the first task.
                no_tasks = (
                    lookup.code == "201" and lookup.message.strip().casefold() == "data tidak ditemukan"
                )
                if lookup.code not in {"1", "200"} and not no_tasks:
                    raise RuntimeError(f"getlisttask gagal ({lookup.code}): {lookup.message}")

                if not no_tasks:
                    self._reconcile_task_list(no_rawat, tasks, sent)
                if task_id in sent:
                    summary.succeeded += 1
                    self._clear_note(no_rawat, kodebooking)
                    self._emit(
                        on_event, "success", f"Task {task_id} ({kodebooking}) dikonfirmasi oleh getlisttask",
                        no_rawat=no_rawat, kodebooking=kodebooking, task_id=task_id,
                    )
                    return (True, lookup.code, "Task dikonfirmasi oleh BPJS")
                if any(str(item.get("taskid")).strip() == task_id for item in tasks):
                    raise RuntimeError("Task sudah ada di BPJS, tetapi waktunya tidak dapat disimpan")

                previous = _PREVIOUS_TASK.get(task_id)
                # A visit that skips admission can start at Task 3.
                starts_at_poli = task_id == "3" and "1" not in sent
                if previous is not None and previous not in sent and not starts_at_poli:
                    raise RuntimeError(f"Task sebelumnya belum terkonfirmasi: {previous}")

                if task_id == "6" and resep_info is not None:
                    if not self._submit_farmasi_queue(
                        kodebooking, resep_info, on_event, summary, no_rawat=no_rawat,
                    ):
                        msg = summary.errors[-1] if summary.errors else "Add antrean farmasi gagal"
                        return (False, "FARM", msg)

                self._emit(
                    on_event, "info",
                    f"Menjalankan WS taskid {task_id} ({label}) kodebooking={kodebooking}",
                )
                resp = self._client.update_waktu(kodebooking, task_id, to_epoch_millis(parsed_dt))
                if resp.code == "200":
                    self._store_confirmed_task(no_rawat, task_id, parsed_dt)
        except Exception as exc:
            self._record_error(
                summary,
                on_event,
                f"Task {task_id} error for {kodebooking} ({no_rawat}): {exc}",
                no_rawat=no_rawat,
                kodebooking=kodebooking,
                task_id=task_id,
                short_note=f"T{task_id} error: {exc}",
            )
            return (False, "ERR", str(exc))

        if resp.code != "200":
            self._record_error(
                summary,
                on_event,
                f"Task {task_id} failed for {kodebooking} ({no_rawat}): {resp.code} {resp.message}",
                level="warning",
                no_rawat=no_rawat,
                kodebooking=kodebooking,
                task_id=task_id,
                short_note=f"T{task_id} ditolak ({resp.code}): {resp.message}",
            )
            return (False, resp.code, resp.message)

        summary.succeeded += 1
        self._clear_note(no_rawat, kodebooking)
        self._emit(
            on_event,
            "success",
            f"respon WS BPJS taskid {task_id} ({kodebooking}): {resp.code} {resp.message}",
            no_rawat=no_rawat,
            kodebooking=kodebooking,
            task_id=task_id,
        )
        return (True, resp.code, resp.message)

    def _store_confirmed_task(self, no_rawat: str, task_id: str, dt: datetime) -> bool:
        """Persist a confirmed task and distinguish duplicates from failed inserts."""
        if self._repo.insert_task_id(no_rawat, task_id, format_mysql_datetime(dt)):
            return True
        if task_id not in self._repo.get_sent_task_ids(no_rawat):
            raise RuntimeError(f"Task {task_id} dikonfirmasi BPJS tetapi gagal disimpan di database lokal")
        return False

    def reconcile_bpjs_tasks(
        self,
        no_rawat: str,
        kodebooking: str,
    ) -> tuple[BpjsResponse, list[dict[str, Any]], int]:
        """Query /antrean/getlisttask and persist any missing BPJS tasks into local DB."""
        resp, tasks = self._client.get_list_task(kodebooking)
        if resp.code not in {"1", "200"}:
            return (resp, tasks, 0)

        sent = self._repo.get_sent_task_ids(no_rawat)
        return (resp, tasks, self._reconcile_task_list(no_rawat, tasks, sent))

    def _reconcile_task_list(
        self, no_rawat: str, tasks: list[dict[str, Any]], sent: set[str],
    ) -> int:
        inserted = 0
        for item in tasks:
            tid = str(item.get("taskid") or "").strip()
            if not tid or tid in sent:
                continue
            dt = parse_bpjs_task_time(item.get("wakturs")) or parse_bpjs_task_time(item.get("waktu"))
            if dt is None:
                continue
            if self._store_confirmed_task(no_rawat, tid, dt):
                inserted += 1
            sent.add(tid)
        return inserted

    def send_manual_tasks(
        self,
        no_rawat: str,
        kodebooking: str,
        tasks: list[tuple[str, datetime]],
        *,
        add_antrean_payload: dict[str, Any] | None = None,
        resep_info: dict[str, Any] | None = None,
        on_event: Callable[[SyncEvent], None] | None = None,
    ) -> list[dict[str, Any]]:
        """Submit selected Task IDs sequentially for one visit and return per-step results."""
        summary = SyncSummary()
        results: list[dict[str, Any]] = []

        if add_antrean_payload is not None:
            try:
                add_resp = self._client.add_antrean(add_antrean_payload)
            except Exception as exc:
                results.append(
                    {"task_id": "ADD", "ok": False, "code": "ERR", "message": str(exc)}
                )
                return results
            if add_resp.code not in {"200", "208"}:
                results.append(
                    {
                        "task_id": "ADD",
                        "ok": False,
                        "code": add_resp.code,
                        "message": add_resp.message,
                    }
                )
                return results
            results.append(
                {
                    "task_id": "ADD",
                    "ok": True,
                    "code": add_resp.code,
                    "message": add_resp.message,
                }
            )

        for task_id, dt in sorted(tasks, key=lambda item: int(item[0])):
            ok, code, msg = self._execute_task_id(
                no_rawat,
                kodebooking,
                task_id,
                dt,
                f"kirim manual task {task_id}",
                on_event,
                summary,
                resep_info=resep_info,
            )
            results.append({"task_id": task_id, "ok": ok, "code": code, "message": msg})
            if not ok:
                break

        return results

    def _process_cancellations(
        self,
        tanggal1: date,
        tanggal2: date,
        on_event: Callable[[SyncEvent], None] | None,
        summary: SyncSummary,
    ) -> None:
        """Send pending cancellations and retry Task 99 independently."""
        self._emit(on_event, "info", "Menjalankan WS batal antrian Mobile JKN Pasien BPJS")
        for row in self._repo.get_pending_cancellations(tanggal1, tanggal2):
            summary.total_processed += 1
            nobooking = str(row.get("nobooking") or "").strip()
            keterangan = str(row.get("keterangan") or "").strip()
            nomorreferensi = str(row.get("nomorreferensi") or "").strip()
            no_rawat_batal = str(row.get("no_rawat_batal") or "").strip()
            cancellation_sent = str(row.get("statuskirim") or "").strip() == "Sudah"

            try:
                if not cancellation_sent:
                    resp = self._client.batal_antrean(nobooking, keterangan)
                    self._emit(
                        on_event,
                        "success" if resp.code == "200" else "warning",
                        f"respon WS BPJS /antrean/batal ({nobooking}): {resp.code} {resp.message}",
                        no_rawat=no_rawat_batal,
                        kodebooking=nobooking,
                    )
                    if resp.code != "200":
                        self._record_error(
                            summary,
                            on_event,
                            f"Batal antrean failed for {nobooking}: {resp.code} {resp.message}",
                            level="warning",
                            no_rawat=no_rawat_batal,
                            kodebooking=nobooking,
                            short_note=f"Batal gagal ({resp.code}): {resp.message}",
                        )
                        continue

                    self._repo.mark_cancellation_sent(nomorreferensi)
                    summary.cancelled += 1
                    summary.succeeded += 1
                    self._clear_note(no_rawat_batal, nobooking)

                if no_rawat_batal:
                    task_time = parse_mysql_datetime(row.get("tanggalbatal"))
                    if task_time is None:
                        raise ValueError("Waktu pembatalan Task 99 tidak valid")
                    self._execute_task_id(
                        no_rawat_batal,
                        nobooking,
                        "99",
                        task_time,
                        "batal pelayanan poli",
                        on_event,
                        summary,
                    )
            except Exception as exc:
                self._record_error(
                    summary,
                    on_event,
                    f"Alur 1 error for {nobooking}: {exc}",
                    no_rawat=no_rawat_batal,
                    kodebooking=nobooking,
                    short_note=f"Batal error: {exc}",
                )

    def _load_task_ids_map(self, rows: list[dict[str, Any]]) -> dict[str, set[str]]:
        """Batch-fetch sent Task IDs for the given rows."""
        no_rawat_list = [
            str(r.get("no_rawat") or "").strip()
            for r in rows
            if str(r.get("no_rawat") or "").strip()
        ]
        return self._repo.get_task_ids_map(no_rawat_list) if no_rawat_list else {}

    def _send_early_task_step(
        self,
        no_rawat: str,
        kodebooking: str,
        sent: set[str],
        task1_dt: datetime,
        task2_dt: datetime,
        task3_dt: datetime,
        on_event: Callable[[SyncEvent], None] | None,
        summary: SyncSummary,
    ) -> None:
        """Progress sequential Task 1 -> Task 2 -> Task 3 using computed timestamps."""
        if "1" not in sent:
            self._execute_task_id(
                no_rawat, kodebooking, "1", task1_dt, "mulai tunggu admisi", on_event, summary
            )
        elif "2" not in sent:
            self._execute_task_id(
                no_rawat, kodebooking, "2", task2_dt, "akhir tunggu admisi", on_event, summary
            )
        elif "3" not in sent:
            self._execute_task_id(
                no_rawat, kodebooking, "3", task3_dt, "mulai tunggu poli", on_event, summary
            )

    def _load_common_task_inputs(
        self, rows: list[dict[str, Any]], task_ids_map: dict[str, set[str]],
    ) -> dict[str, dict[str, Any]] | None:
        """Batch-fetch Task 4/5/6/7 DB inputs in bulk queries."""
        if not rows:
            return None

        need_t4: list[str] = []
        need_t5: list[str] = []
        need_resep: list[str] = []
        for row in rows:
            nr = str(row.get("no_rawat") or "").strip()
            if not nr:
                continue
            sent = task_ids_map.get(nr, set())
            if "3" in sent and "4" not in sent:
                need_t4.append(nr)
            if "4" in sent and "5" not in sent:
                need_t5.append(nr)
            if ("5" in sent and "6" not in sent) or ("6" in sent and "7" not in sent):
                need_resep.append(nr)

        if not (need_t4 or need_t5 or need_resep):
            return {
                "pemeriksaan_ralan": {},
                "mutasi_diterima": {},
                "mutasi_kembali": {},
                "resep_obat": {},
            }
        return self._repo.get_common_task_inputs_map(
            need_t4=need_t4, need_t5=need_t5, need_resep=need_resep
        )

    def _process_checked_in_bookings(
        self,
        tanggal1: date,
        tanggal2: date,
        on_event: Callable[[SyncEvent], None] | None,
        summary: SyncSummary,
    ) -> None:
        """Alur 2: Progress checked-in Mobile JKN bookings through Task 1..7 and 99."""
        rows = self._repo.get_checked_in_bookings(tanggal1, tanggal2)
        task_ids_map = self._load_task_ids_map(rows)
        common_inputs = self._load_common_task_inputs(rows, task_ids_map)
        for row in rows:
            no_rawat = str(row.get("no_rawat") or "").strip()
            nobooking = str(row.get("nobooking") or "").strip()
            if not no_rawat or not nobooking:
                continue
            summary.total_processed += 1

            try:
                sent = task_ids_map.get(no_rawat, set())
                if "1" not in sent or "2" not in sent or "3" not in sent:
                    validasi = parse_mysql_datetime(row.get("validasi"))
                    if validasi is None:
                        self._set_note("Waktu validasi Check-in kosong/tidak valid", no_rawat, nobooking)
                    else:
                        self._send_early_task_step(
                            no_rawat,
                            nobooking,
                            sent,
                            compute_checkin_task1_time(validasi, no_rawat),
                            compute_checkin_task2_time(validasi, no_rawat),
                            validasi,
                            on_event,
                            summary,
                        )

                self._process_common_tasks(
                    no_rawat,
                    nobooking,
                    sent,
                    on_event,
                    summary,
                    stts=row.get("stts"),
                    common_inputs=common_inputs,
                )
            except Exception as exc:
                self._record_error(
                    summary,
                    on_event,
                    f"Alur 2 error for {no_rawat} ({nobooking}): {exc}",
                    no_rawat=no_rawat,
                    kodebooking=nobooking,
                    short_note=f"Alur 2 error: {exc}",
                )

    @staticmethod
    def _registration_day_name(raw_tgl: Any) -> str | None:
        """Return Indonesian weekday name parsed from a row's tgl_registrasi, or None."""
        if isinstance(raw_tgl, datetime):
            return indonesian_day_name(raw_tgl)
        if isinstance(raw_tgl, date):
            return indonesian_day_name(datetime.combine(raw_tgl, datetime.min.time()))
        text = str(raw_tgl or "").strip()
        if len(text) < 10:
            return None
        try:
            return indonesian_day_name(datetime.strptime(text[:10], "%Y-%m-%d"))
        except ValueError:
            return None

    def _resolve_onsite_schedule(
        self,
        row: dict[str, Any],
        hari_kerja: str,
        kd_dokter: str,
        kd_poli: str,
        schedule_cache: dict[tuple[str, str, str], dict[str, Any] | None],
    ) -> tuple[dict[str, Any] | None, str]:
        """Look up doctor schedule for cycle day first, falling back to registration day."""
        primary_key = (hari_kerja, kd_dokter, kd_poli)
        if primary_key not in schedule_cache:
            schedule_cache[primary_key] = self._repo.get_doctor_schedule(
                hari_kerja, kd_dokter, kd_poli
            )
        jadwal = schedule_cache[primary_key]
        if jadwal is not None:
            return (jadwal, hari_kerja)

        reg_hari = self._registration_day_name(row.get("tgl_registrasi"))
        if reg_hari and reg_hari != hari_kerja:
            fallback_key = (reg_hari, kd_dokter, kd_poli)
            if fallback_key not in schedule_cache:
                schedule_cache[fallback_key] = self._repo.get_doctor_schedule(
                    reg_hari, kd_dokter, kd_poli
                )
            return (schedule_cache[fallback_key], reg_hari)

        return (None, hari_kerja)

    def _process_onsite_registrations(
        self,
        tanggal1: date,
        tanggal2: date,
        hari_kerja: str,
        kode_bpjs: str,
        on_event: Callable[[SyncEvent], None] | None,
        summary: SyncSummary,
    ) -> None:
        """Alur 3: Register Non-JKN queues and progress onsite patients through Task 1..7 and 99."""
        self._emit(on_event, "info", "Menjalankan WS tambah antrian Mobile JKN Pasien Non BPJS/BPJS Onsite")
        rows = self._repo.get_onsite_registrations(tanggal1, tanggal2)
        task_ids_map = self._load_task_ids_map(rows)
        common_inputs = self._load_common_task_inputs(rows, task_ids_map)
        schedule_cache: dict[tuple[str, str, str], dict[str, Any] | None] = {}
        mapping_cache: dict[tuple[str, str], tuple[str, str]] = {}

        for row in rows:
            no_rawat = str(row.get("no_rawat") or "").strip()
            if not no_rawat:
                continue
            summary.total_processed += 1

            try:
                kd_dokter = str(row.get("kd_dokter") or "").strip()
                kd_poli = str(row.get("kd_poli") or "").strip()
                cache_key = (kd_dokter, kd_poli)

                jadwal, resolved_hari = self._resolve_onsite_schedule(
                    row, hari_kerja, kd_dokter, kd_poli, schedule_cache
                )
                if jadwal is None:
                    self._set_note(f"Jadwal {resolved_hari} dokter/poli belum ada", no_rawat)
                    continue

                if cache_key not in mapping_cache:
                    mapping_cache[cache_key] = self._repo.get_bpjs_mappings(kd_dokter, kd_poli)
                kd_dokter_bpjs, kd_poli_bpjs = mapping_cache[cache_key]
                if not kd_dokter_bpjs or not kd_poli_bpjs:
                    self._set_note("Mapping dokter/poli BPJS kosong", no_rawat)
                    continue

                sent = task_ids_map.get(no_rawat, set())
                if "1" not in sent and str(row.get("kd_pj") or "").strip() != kode_bpjs:
                    if not self._submit_non_jkn_antrean(
                        row, kd_poli_bpjs, kd_dokter_bpjs, jadwal, on_event, summary
                    ):
                        continue

                self._process_onsite_early_tasks(row, jadwal, sent, on_event, summary)
                self._process_common_tasks(
                    no_rawat,
                    no_rawat,
                    sent,
                    on_event,
                    summary,
                    stts=row.get("stts"),
                    common_inputs=common_inputs,
                )
            except Exception as exc:
                self._record_error(
                    summary,
                    on_event,
                    f"Alur 3 error for {no_rawat}: {exc}",
                    no_rawat=no_rawat,
                    kodebooking=no_rawat,
                    short_note=f"Alur 3 error: {exc}",
                )

    def _submit_non_jkn_antrean(
        self,
        row: dict[str, Any],
        kd_poli_bpjs: str,
        kd_dokter_bpjs: str,
        jadwal: dict[str, Any],
        on_event: Callable[[SyncEvent], None] | None,
        summary: SyncSummary,
    ) -> bool:
        """Submit /antrean/add for a Non-JKN onsite registration. Returns True on 200 or 208."""
        no_rawat = str(row.get("no_rawat") or "")
        try:
            payload = build_non_jkn_antrean_payload(row, kd_poli_bpjs, kd_dokter_bpjs, jadwal)
            resp = self._client.add_antrean(payload)
            if resp.code == "208":
                self._emit(
                    on_event,
                    "warning",
                    f"respon WS BPJS /antrean/add ({no_rawat}): {resp.code} {resp.message}",
                    no_rawat=no_rawat,
                    kodebooking=no_rawat,
                )
                return True
            if resp.code != "200":
                self._record_error(
                    summary,
                    on_event,
                    f"Add antrean failed for {no_rawat}: {resp.code} {resp.message}",
                    level="warning",
                    no_rawat=no_rawat,
                    kodebooking=no_rawat,
                    short_note=f"/antrean/add ditolak ({resp.code}): {resp.message}",
                )
                return False
            self._clear_note(no_rawat)
            self._emit(
                on_event,
                "success",
                f"respon WS BPJS /antrean/add ({no_rawat}): {resp.code} {resp.message}",
                no_rawat=no_rawat,
                kodebooking=no_rawat,
            )
            return True
        except Exception as exc:
            self._record_error(
                summary,
                on_event,
                f"Add antrean error for {no_rawat}: {exc}",
                no_rawat=no_rawat,
                kodebooking=no_rawat,
                short_note=f"/antrean/add error: {exc}",
            )
            return False

    def _process_onsite_early_tasks(
        self,
        row: dict[str, Any],
        jadwal: dict[str, Any],
        sent: set[str],
        on_event: Callable[[SyncEvent], None] | None,
        summary: SyncSummary,
    ) -> None:
        """Send Task 1, 2, or 3 for onsite registrations using jadwal + jam_reg base time."""
        if "1" in sent and "2" in sent and "3" in sent:
            return

        no_rawat = str(row["no_rawat"])
        try:
            base_dt = compute_onsite_base_time(
                str(row["tgl_registrasi"]),
                str(row["jam_reg"]),
                str(jadwal["jam_mulai"]),
            )
        except (KeyError, ValueError) as exc:
            self._emit(on_event, "warning", f"Invalid onsite base time for {no_rawat}: {exc}")
            return

        self._send_early_task_step(
            no_rawat,
            no_rawat,
            sent,
            compute_onsite_task1_time(base_dt, no_rawat),
            compute_onsite_task2_time(base_dt, no_rawat),
            base_dt,
            on_event,
            summary,
        )

    def _process_common_tasks(
        self,
        no_rawat: str,
        kodebooking: str,
        sent: set[str],
        on_event: Callable[[SyncEvent], None] | None,
        summary: SyncSummary,
        *,
        stts: Any = None,
        common_inputs: dict[str, dict[str, Any]] | None = None,
    ) -> None:
        """Shared progression for Tasks 4, 5, 6 (+ farmasi/add), 7, and Task 99."""
        if "3" in sent and "4" not in sent:
            raw_ralan = (
                common_inputs["pemeriksaan_ralan"].get(no_rawat)
                if common_inputs is not None
                else self._repo.get_pemeriksaan_ralan_time(no_rawat)
            )
            task4_time: datetime | str | None = parse_mysql_datetime(raw_ralan)
            if task4_time is None:
                task4_time = (
                    common_inputs["mutasi_diterima"].get(no_rawat)
                    if common_inputs is not None
                    else self._repo.get_mutasi_berkas_diterima(no_rawat)
                )
            self._execute_task_id(
                no_rawat,
                kodebooking,
                "4",
                task4_time,
                "mulai pelayanan poli",
                on_event,
                summary,
            )

        if "4" in sent and "5" not in sent:
            raw_kembali = (
                common_inputs["mutasi_kembali"].get(no_rawat)
                if common_inputs is not None
                else self._repo.get_mutasi_berkas_kembali(no_rawat)
            )
            task5_time: datetime | str | None = parse_mysql_datetime(raw_kembali)
            if task5_time is None and (stts is None or str(stts).strip() == "Sudah"):
                task5_time = self._repo.get_reg_periksa_status_now(no_rawat, "Sudah")
            self._execute_task_id(
                no_rawat,
                kodebooking,
                "5",
                task5_time,
                "selesai pelayanan poli",
                on_event,
                summary,
            )

        need_task6 = "5" in sent and "6" not in sent
        need_task7 = "6" in sent and "7" not in sent
        if need_task6 or need_task7:
            resep_info = (
                common_inputs["resep_obat"].get(no_rawat)
                if common_inputs is not None
                else self._repo.get_resep_obat_info(no_rawat)
            )
            if resep_info is not None:
                if need_task6:
                    task6_time = parse_mysql_datetime(resep_info.get("tgl_jam_perawatan"))
                    if task6_time is not None:
                        self._execute_task_id(
                            no_rawat,
                            kodebooking,
                            "6",
                            task6_time,
                            "permintaan resep poli",
                            on_event,
                            summary,
                            resep_info=resep_info,
                        )
                if need_task7:
                    self._execute_task_id(
                        no_rawat,
                        kodebooking,
                        "7",
                        resep_info.get("tgl_jam_penyerahan"),
                        "validasi resep poli",
                        on_event,
                        summary,
                    )

        if "99" not in sent and (stts is None or str(stts).strip() == "Batal"):
            batal_time = self._repo.get_reg_periksa_status_now(no_rawat, "Batal")
            self._execute_task_id(
                no_rawat,
                kodebooking,
                "99",
                batal_time,
                "batal pelayanan poli",
                on_event,
                summary,
            )

    def _submit_farmasi_queue(
        self,
        kodebooking: str,
        resep_info: dict[str, Any],
        on_event: Callable[[SyncEvent], None] | None,
        summary: SyncSummary,
        *,
        no_rawat: str = "",
    ) -> bool:
        """Submit /antrean/farmasi/add when prescription number contains queue digits."""
        payload = build_farmasi_payload(
            kodebooking,
            str(resep_info.get("no_resep") or ""),
            bool(resep_info.get("is_racikan", False)),
        )
        if payload is None:
            return True

        try:
            resp = self._client.add_antrean_farmasi(payload)
            if resp.code == "208":
                self._emit(
                    on_event,
                    "warning",
                    f"respon WS BPJS /antrean/farmasi/add ({kodebooking}): {resp.code} {resp.message}",
                    no_rawat=no_rawat,
                    kodebooking=kodebooking,
                )
                return True
            if resp.code != "200":
                self._record_error(
                    summary,
                    on_event,
                    f"Add antrean farmasi failed for {kodebooking}: {resp.code} {resp.message}",
                    level="warning",
                    no_rawat=no_rawat,
                    kodebooking=kodebooking,
                    short_note=f"Farmasi ditolak ({resp.code}): {resp.message}",
                )
                return False
            self._emit(
                on_event,
                "success",
                f"respon WS BPJS /antrean/farmasi/add ({kodebooking}): {resp.code} {resp.message}",
                no_rawat=no_rawat,
                kodebooking=kodebooking,
            )
            return True
        except Exception as exc:
            self._record_error(
                summary,
                on_event,
                f"Add antrean farmasi error for {kodebooking}: {exc}",
                no_rawat=no_rawat,
                kodebooking=kodebooking,
                short_note=f"Farmasi error: {exc}",
            )
            return False
