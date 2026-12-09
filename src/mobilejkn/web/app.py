"""FastAPI application serving the Mobile JKN Web Dashboard and sync API."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterable, Iterator
from contextlib import asynccontextmanager, closing, contextmanager, suppress
from datetime import date, datetime
import logging
from pathlib import Path
from typing import Annotated, Any, Literal

from fastapi import APIRouter, Depends, FastAPI, HTTPException, Query, Request
from fastapi.sse import EventSourceResponse, ServerSentEvent
from pydantic import BaseModel, Field

from mobilejkn.bpjs.client import MobileJknClient
from mobilejkn.config import AppConfig, load_runtime_config, sanitize_config_for_display
from mobilejkn.db.connection import DatabaseManager
from mobilejkn.db.repositories import MobileJknRepository, format_mapping_diagnostics
from mobilejkn.runner import SyncRunner
from mobilejkn.services.day_mapper import indonesian_day_name
from mobilejkn.services.queue_queries import fetch_queue_tables, resolve_sync_note
from mobilejkn.services.service_detector import (
    analyze_service_timeline,
    build_manual_task_plan,
    validate_manual_task_selection,
)
from mobilejkn.services.sync_engine import MobileJknSyncEngine
from mobilejkn.services.task_calculator import _normalize_time_str

_STATIC_DIR = Path(__file__).resolve().parent / "static"


class DateRangeRequest(BaseModel):
    tanggal1: date
    tanggal2: date


class PauseRequest(BaseModel):
    paused: bool


class BpjsCheckRequest(BaseModel):
    no_rawat: str = Field(min_length=1)
    kodebooking: str = Field(min_length=1)
    sync_to_local: bool = False


class ManualTaskItemIn(BaseModel):
    task_id: Literal["1", "2", "3", "4", "5", "6", "7"]
    waktu: datetime


class ManualSendRequest(BaseModel):
    no_rawat: str = Field(min_length=1)
    tasks: list[ManualTaskItemIn] = Field(min_length=1)
    include_add_antrean: bool = True


def get_runner(request: Request) -> SyncRunner:
    """FastAPI dependency returning the active ``SyncRunner``."""
    return request.app.state.runner


RunnerDep = Annotated[SyncRunner, Depends(get_runner)]


@contextmanager
def _db_scope(config: AppConfig) -> Iterator[tuple[DatabaseManager, MobileJknRepository]]:
    db = DatabaseManager(config.database)
    try:
        yield db, MobileJknRepository(db)
    finally:
        db.close()


router = APIRouter()


@router.get("/health")
def health(runner: RunnerDep) -> dict[str, Any]:
    snap = runner.get_snapshot()
    return {
        "healthy": snap["db_connected"] is not False,
        "worker_running": runner.is_running(),
        "status": snap["status"],
        "db_connected": snap["db_connected"],
        "db_message": snap["db_message"],
    }


@router.get("/api/status")
def get_status(runner: RunnerDep) -> dict[str, Any]:
    return runner.get_snapshot()


@router.get("/api/logs")
def get_logs(
    runner: RunnerDep,
    after_seq: Annotated[int, Query(ge=0)] = 0,
) -> dict[str, Any]:
    items = runner.get_logs(after_seq=after_seq)
    return {"logs": items, "total": len(items)}


@router.delete("/api/logs")
def clear_logs(runner: RunnerDep) -> dict[str, bool]:
    runner.clear_logs()
    return {"cleared": True}


@router.get("/api/events", response_class=EventSourceResponse)
async def stream_events(
    request: Request,
    runner: RunnerDep,
) -> AsyncIterable[ServerSentEvent]:
    snap = runner.get_snapshot()
    last_state_seq = int(snap["state_seq"])
    logs = runner.get_logs()
    last_log_seq = logs[-1]["seq"] if logs else int(snap["log_seq"])

    yield ServerSentEvent(
        data={"snapshot": snap, "logs": logs},
        event="snapshot",
        id=str(last_state_seq),
    )

    while not (runner.is_stop_requested() or await request.is_disconnected()):
        if runner.state_seq != last_state_seq:
            snap = runner.get_snapshot()
            last_state_seq = int(snap["state_seq"])
            new_logs = runner.get_logs(after_seq=last_log_seq)
            if new_logs:
                last_log_seq = new_logs[-1]["seq"]
            yield ServerSentEvent(
                data={"snapshot": snap, "logs": new_logs},
                event="update",
                id=str(last_state_seq),
            )
        else:
            await asyncio.sleep(0.25)


@router.post("/api/sync/trigger")
def trigger_sync(runner: RunnerDep) -> dict[str, Any]:
    queued = runner.trigger_manual_sync()
    return {
        "queued": queued,
        "message": (
            "Siklus sinkronisasi manual dijadwalkan."
            if queued
            else "Sinkronisasi masih berjalan, trigger dilewati."
        ),
    }


@router.post("/api/sync/pause")
def set_pause(body: PauseRequest, runner: RunnerDep) -> dict[str, Any]:
    runner.set_paused(body.paused)
    return runner.get_snapshot()


@router.post("/api/sync/date-range")
def set_date_range(body: DateRangeRequest, runner: RunnerDep) -> dict[str, Any]:
    if body.tanggal1 > body.tanggal2:
        raise HTTPException(status_code=400, detail="tanggal1 tidak boleh melebihi tanggal2")
    runner.update_date_range(body.tanggal1, body.tanggal2)
    return runner.get_snapshot()


@router.get("/api/queues")
def get_queues(
    runner: RunnerDep,
    tanggal1: Annotated[date | None, Query()] = None,
    tanggal2: Annotated[date | None, Query()] = None,
) -> dict[str, Any]:
    default_t1, default_t2 = runner.current_date_range()
    t1 = tanggal1 or default_t1
    t2 = tanggal2 or default_t2
    if t1 > t2:
        raise HTTPException(status_code=400, detail="tanggal1 tidak boleh melebihi tanggal2")
    try:
        checkin, cancel, onsite = fetch_queue_tables(
            runner.config.database, t1, t2, runner.get_sync_notes()
        )
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Gagal memuat data DB: {exc}") from exc
    return {
        "tanggal1": t1.isoformat(),
        "tanggal2": t2.isoformat(),
        "checkin": checkin,
        "cancel": cancel,
        "onsite": onsite,
        "counts": {"checkin": len(checkin), "cancel": len(cancel), "onsite": len(onsite)},
    }


@router.get("/api/timeline")
def get_timeline(
    runner: RunnerDep,
    no_rawat: Annotated[str, Query(min_length=1)],
) -> dict[str, Any]:
    cleaned = no_rawat.strip()
    try:
        with _db_scope(runner.config) as (_db, repo):
            raw_data = repo.get_service_timeline_raw(cleaned)
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Gagal deteksi layanan: {exc}") from exc

    report = analyze_service_timeline(cleaned, raw_data)
    notes_map = runner.get_sync_notes()
    nb = raw_data["mobile_jkn"].get("nobooking") if isinstance(raw_data.get("mobile_jkn"), dict) else ""
    sync_note = resolve_sync_note({"no_rawat": cleaned, "nobooking": nb}, notes_map)
    if sync_note == "-":
        sync_note = None

    return {
        "no_rawat": report.no_rawat,
        "detected_services": report.detected_services,
        "sent_tasks": report.sent_tasks,
        "recommended_times": {
            k: (v.isoformat(sep=" ", timespec="seconds") if v is not None else None)
            for k, v in report.recommended_times.items()
        },
        "events": [
            {
                "waktu": ev.timestamp.strftime("%Y-%m-%d %H:%M:%S"),
                "layanan": ev.label,
                "sumber": ev.source_table,
                "detail": ev.detail,
                "task_hint": f"Task {ev.task_hint}" if ev.task_hint else "-",
            }
            for ev in report.events
        ],
        "warnings": report.warnings,
        "unavailable_sources": report.unavailable_sources,
        "sync_note": sync_note,
    }


@router.get("/api/manual/plan")
def get_manual_plan(
    runner: RunnerDep,
    no_rawat: Annotated[str, Query(min_length=1)],
) -> dict[str, Any]:
    cleaned = no_rawat.strip()
    try:
        with _db_scope(runner.config) as (_db, repo):
            context = repo.get_manual_task_context(cleaned)
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Gagal memuat konteks pasien: {exc}") from exc

    plan = build_manual_task_plan(cleaned, context)
    return {
        "no_rawat": plan.no_rawat,
        "kodebooking": plan.kodebooking,
        "is_checkin": plan.is_checkin,
        "nm_pasien": plan.nm_pasien,
        "stts": plan.stts,
        "needs_add_antrean": plan.needs_add_antrean,
        "has_add_antrean_payload": plan.add_antrean_payload is not None,
        "has_resep_info": plan.resep_info is not None,
        "warnings": plan.warnings,
        "steps": [
            {
                "task_id": s.task_id,
                "label": s.label,
                "sent_local": s.sent_local.isoformat(timespec="seconds") if s.sent_local else None,
                "suggested_time": (
                    s.suggested_time.isoformat(timespec="seconds") if s.suggested_time else None
                ),
                "bpjs_time": s.bpjs_time.isoformat(timespec="seconds") if s.bpjs_time else None,
                "selected_default": s.selected_default,
            }
            for s in plan.steps
        ],
    }


@router.post("/api/manual/bpjs-tasks")
def check_or_sync_bpjs_tasks(
    body: BpjsCheckRequest,
    runner: RunnerDep,
) -> dict[str, Any]:
    try:
        with closing(MobileJknClient(runner.config.bpjs)) as client:
            if body.sync_to_local:
                with _db_scope(runner.config) as (_db, repo):
                    resp, tasks, inserted = MobileJknSyncEngine(repo, client).reconcile_bpjs_tasks(
                        body.no_rawat.strip(), body.kodebooking.strip()
                    )
            else:
                resp, tasks = client.get_list_task(body.kodebooking.strip())
                inserted = 0
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Gagal menghubungi BPJS: {exc}") from exc

    return {
        "ok": resp.code in {"1", "200"},
        "code": resp.code,
        "message": resp.message,
        "inserted": inserted,
        "tasks": tasks,
    }


@router.post("/api/manual/send")
def send_manual_tasks(
    body: ManualSendRequest,
    runner: RunnerDep,
) -> dict[str, Any]:
    cleaned = body.no_rawat.strip()
    selected = [(item.task_id.strip(), item.waktu.replace(tzinfo=None)) for item in body.tasks]

    try:
        with _db_scope(runner.config) as (_db, repo), closing(MobileJknClient(runner.config.bpjs)) as client:
            engine = MobileJknSyncEngine(repo, client)
            context = repo.get_manual_task_context(cleaned)
            plan = build_manual_task_plan(cleaned, context)
            sent_local = {s.task_id: s.sent_local for s in plan.steps if s.sent_local is not None}

            errors = validate_manual_task_selection(selected, sent_local)
            if errors:
                # Opportunistically reconcile BPJS tasks into local DB so tasks already on BPJS unblock subsequent sends.
                with suppress(Exception):
                    _resp, _tasks, inserted = engine.reconcile_bpjs_tasks(plan.no_rawat, plan.kodebooking)
                    if inserted > 0:
                        context = repo.get_manual_task_context(cleaned)
                        plan = build_manual_task_plan(cleaned, context)
                        sent_local = {s.task_id: s.sent_local for s in plan.steps if s.sent_local is not None}
                        errors = validate_manual_task_selection(selected, sent_local)
            if errors:
                raise HTTPException(status_code=400, detail=" | ".join(errors))
            if body.include_add_antrean and plan.needs_add_antrean and plan.add_antrean_payload is None:
                raise HTTPException(
                    status_code=400,
                    detail="Pasien Non-JKN belum bisa didaftarkan ke BPJS karena jadwal/mapping BPJS kosong.",
                )

            results = engine.send_manual_tasks(
                plan.no_rawat,
                plan.kodebooking,
                selected,
                add_antrean_payload=plan.add_antrean_payload if body.include_add_antrean else None,
                resep_info=plan.resep_info,
                on_event=runner.record_sync_event,
            )
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Gagal mengirim manual task: {exc}") from exc

    return {"ok": all(bool(item.get("ok")) for item in results), "results": results}


@router.get("/api/config")
def get_public_config(runner: RunnerDep) -> dict[str, Any]:
    return sanitize_config_for_display(runner.config)


@router.get("/api/diagnostics/db")
def diag_db(runner: RunnerDep) -> dict[str, Any]:
    try:
        with _db_scope(runner.config) as (db, _repo):
            ok, msg = db.test_connection()
    except Exception as exc:
        ok, msg = False, str(exc)
    return {"ok": ok, "message": msg, "detail": ""}


@router.get("/api/diagnostics/bpjs")
def diag_bpjs(runner: RunnerDep) -> dict[str, Any]:
    try:
        with closing(MobileJknClient(runner.config.bpjs)) as client:
            ok, msg = client.test_connection()
    except Exception as exc:
        ok, msg = False, str(exc)
    return {"ok": ok, "message": msg, "detail": ""}


@router.get("/api/diagnostics/mapping")
def diag_mapping(runner: RunnerDep) -> dict[str, Any]:
    try:
        with _db_scope(runner.config) as (db, repo):
            ok_conn, conn_msg = db.test_connection()
            if not ok_conn:
                return {"ok": False, "message": f"Koneksi DB gagal: {conn_msg}", "detail": ""}
            ok, short_msg, detail = format_mapping_diagnostics(repo.check_mapping_diagnostics())
            return {"ok": ok, "message": short_msg, "detail": detail}
    except Exception as exc:
        return {"ok": False, "message": str(exc), "detail": ""}


def _norm_jam_range(raw: Any) -> str:
    """Normalize '08:00 - 12:00' or '8:00:00-12:00:00' to '08:00-12:00'."""
    text = str(raw or "").replace(" ", "").strip()
    if "-" not in text:
        return text
    start, end = text.split("-", 1)
    return f"{_normalize_time_str(start)[:5]}-{_normalize_time_str(end)[:5]}"


@router.get("/api/bpjs/dashboard")
def get_bpjs_dashboard(
    runner: RunnerDep,
    mode: Annotated[Literal["tanggal", "bulan"], Query()] = "tanggal",
    waktu: Annotated[Literal["rs", "server"], Query()] = "server",
    tanggal: Annotated[date | None, Query()] = None,
    bulan: Annotated[int | None, Query(ge=1, le=12)] = None,
    tahun: Annotated[int | None, Query(ge=2020, le=2100)] = None,
) -> dict[str, Any]:
    today = date.today()
    try:
        with closing(MobileJknClient(runner.config.bpjs)) as client:
            if mode == "bulan":
                m = bulan or today.month
                y = tahun or today.year
                resp, items = client.get_dashboard_bulan(m, y, waktu=waktu)
            else:
                tgl = tanggal or today
                resp, items = client.get_dashboard_tanggal(tgl.isoformat(), waktu=waktu)
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Gagal mengambil dashboard BPJS: {exc}") from exc

    return {
        "ok": resp.code in {"1", "200"},
        "code": resp.code,
        "message": resp.message,
        "items": items,
    }


@router.get("/api/bpjs/pendaftaran")
def get_bpjs_pendaftaran(
    runner: RunnerDep,
    mode: Annotated[Literal["tanggal", "aktif"], Query()] = "tanggal",
    tanggal: Annotated[date | None, Query()] = None,
    cross_check: Annotated[bool, Query()] = True,
) -> dict[str, Any]:
    tgl = tanggal or date.today()
    try:
        with closing(MobileJknClient(runner.config.bpjs)) as client:
            if mode == "aktif":
                resp, items = client.get_pendaftaran_aktif()
            else:
                resp, items = client.get_pendaftaran_tanggal(tgl.isoformat())
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Gagal mengambil pendaftaran BPJS: {exc}") from exc

    ok = resp.code in {"1", "200"}
    local_warning = ""
    if ok and cross_check and items:
        if mode == "tanggal":
            t1, t2 = tgl, tgl
        else:
            parsed_dates: list[date] = []
            for item in items:
                raw_d = str(item.get("tanggal") or "").strip()[:10]
                if len(raw_d) == 10:
                    try:
                        parsed_dates.append(date.fromisoformat(raw_d))
                    except ValueError:
                        pass
            t1 = min(parsed_dates) if parsed_dates else tgl
            t2 = max(parsed_dates) if parsed_dates else tgl

        try:
            with _db_scope(runner.config) as (_db, repo):
                checkin_rows = repo.get_checked_in_bookings(t1, t2)
                cancel_rows = repo.get_cancellations_overview(t1, t2)
                onsite_rows = repo.get_onsite_registrations(t1, t2)
            # O(n) hash maps avoid nested scans when matching BPJS queues to local Khanza rows.
            checkin_map = {
                str(r.get("nobooking") or "").strip(): r
                for r in checkin_rows
                if r.get("nobooking")
            }
            onsite_map = {
                str(r.get("no_rawat") or "").strip(): r
                for r in onsite_rows
                if r.get("no_rawat")
            }
            cancel_map = {
                str(r.get("nobooking") or "").strip(): r
                for r in cancel_rows
                if r.get("nobooking")
            }
            for item in items:
                kb = str(item.get("kodebooking") or "").strip()
                if kb in checkin_map:
                    row = checkin_map[kb]
                    item["local_status"] = f"Check-in RS ({row.get('stts') or '-'})"
                    item["local_no_rawat"] = str(row.get("no_rawat") or "")
                elif kb in onsite_map:
                    row = onsite_map[kb]
                    item["local_status"] = f"Onsite RS ({row.get('stts') or '-'})"
                    item["local_no_rawat"] = str(row.get("no_rawat") or "")
                elif kb in cancel_map:
                    row = cancel_map[kb]
                    item["local_status"] = f"Batal RS ({row.get('statuskirim') or '-'})"
                    item["local_no_rawat"] = str(row.get("no_rawat_batal") or "")
                else:
                    item["local_status"] = "Belum Ada di Khanza"
                    item["local_no_rawat"] = ""
        except Exception as exc:
            local_warning = f"Kroscek DB lokal dilewati: {exc}"

    return {
        "ok": ok,
        "code": resp.code,
        "message": resp.message,
        "items": items,
        "warning": local_warning,
    }


@router.get("/api/bpjs/jadwal")
def get_bpjs_jadwal(
    runner: RunnerDep,
    kodepoli: Annotated[str, Query(min_length=1)],
    tanggal: Annotated[date | None, Query()] = None,
) -> dict[str, Any]:
    poli_code = kodepoli.strip().upper()
    tgl = tanggal or date.today()
    hari_kerja = indonesian_day_name(datetime.combine(tgl, datetime.min.time()))

    try:
        with closing(MobileJknClient(runner.config.bpjs)) as client:
            resp, items = client.get_jadwal_dokter(poli_code, tgl.isoformat())
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Gagal mengambil jadwal HFIS BPJS: {exc}") from exc

    khanza_items: list[dict[str, Any]] = []
    local_warning = ""
    try:
        with _db_scope(runner.config) as (_db, repo):
            khanza_items = repo.get_khanza_jadwal_by_bpjs_poli(poli_code, hari_kerja)
        by_doc: dict[str, list[str]] = {}
        for krow in khanza_items:
            kd_bpjs = str(krow.get("kd_dokter_bpjs") or "").strip()
            jam = _norm_jam_range(f"{krow.get('jam_mulai') or ''}-{krow.get('jam_selesai') or ''}")
            if kd_bpjs and "-" in jam:
                by_doc.setdefault(kd_bpjs, []).append(jam)
        for item in items:
            kd_bpjs = str(item.get("kodedokter") or "").strip()
            hfis_jam = _norm_jam_range(item.get("jadwal"))
            local_jams = by_doc.get(kd_bpjs)
            if not local_jams:
                item["khanza_match"] = "Belum Ada di Khanza"
            elif hfis_jam in local_jams:
                item["khanza_match"] = "Cocok"
            else:
                item["khanza_match"] = f"Jam Berbeda ({', '.join(local_jams)})"
    except Exception as exc:
        local_warning = f"Pembandingan jadwal Khanza dilewati: {exc}"

    return {
        "ok": resp.code in {"1", "200"},
        "code": resp.code,
        "message": resp.message,
        "hari_kerja": hari_kerja,
        "items": items,
        "khanza_items": [
            {
                **row,
                "jam_mulai": _normalize_time_str(row.get("jam_mulai") or ""),
                "jam_selesai": _normalize_time_str(row.get("jam_selesai") or ""),
            }
            for row in khanza_items
        ],
        "warning": local_warning,
    }


def create_app(
    config: AppConfig | None = None,
    *,
    start_worker: bool = True,
    runner: SyncRunner | None = None,
) -> FastAPI:
    """Create and configure the FastAPI application instance."""
    if not logging.getLogger().handlers:
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        )
    runtime_config = config if config is not None else load_runtime_config()
    sync_runner = runner if runner is not None else SyncRunner(runtime_config)

    @asynccontextmanager
    async def lifespan(fastapi_app: FastAPI):
        fastapi_app.state.runner = sync_runner
        if start_worker:
            sync_runner.start()
        try:
            yield
        finally:
            if start_worker:
                timeout_s = max(
                    3.0,
                    float(
                        runtime_config.database.connect_timeout
                        + runtime_config.bpjs.timeout_seconds
                        + 2
                    ),
                )
                sync_runner.stop(timeout_seconds=timeout_s)
            else:
                sync_runner.close_resources()

    fastapi_app = FastAPI(title="Khanza HMS - Service Mobile JKN", version="0.2.0", lifespan=lifespan)
    fastapi_app.state.runner = sync_runner
    fastapi_app.include_router(router)
    fastapi_app.frontend("/", directory=str(_STATIC_DIR), check_dir=False)
    return fastapi_app


app = create_app()
