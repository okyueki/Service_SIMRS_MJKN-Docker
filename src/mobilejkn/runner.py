"""Headless background sync runner for Docker and FastAPI deployment."""

from __future__ import annotations

from collections import deque
from collections.abc import Callable
from contextlib import suppress
from dataclasses import asdict
from datetime import date, datetime
import logging
from pathlib import Path
import threading
from typing import Any

from mobilejkn.bpjs.aplicares_client import AplicaresClient
from mobilejkn.bpjs.client import MobileJknClient
from mobilejkn.config import AppConfig, SyncConfig
from mobilejkn.db.connection import DatabaseManager
from mobilejkn.db.repositories import MobileJknRepository
from mobilejkn.satusehat.client import SatuSehatClient
from mobilejkn.satusehat.orthanc_client import OrthancClient
from mobilejkn.satusehat.repository import SatuSehatRepository
from mobilejkn.services.aplicares_sync import AplicaresSyncEngine, AplicaresSyncSummary
from mobilejkn.services.satusehat_sync import SatuSehatSyncEngine, SatuSehatSyncSummary
from mobilejkn.services.scheduler import (
    parse_reset_time,
    seconds_until_next_sync,
    should_trigger_daily_reset_catchup,
    should_trigger_sync,
)
from mobilejkn.services.sync_engine import MobileJknSyncEngine, SyncEvent, SyncSummary

logger = logging.getLogger("mobilejkn.runner")


def _serialize_event(seq: int, event: SyncEvent) -> dict[str, Any]:
    return {
        "seq": seq,
        "level": event.level.lower(),
        "message": event.message,
        "timestamp": event.timestamp.isoformat(timespec="seconds"),
        "category": event.category,
        "no_rawat": event.no_rawat,
        "kodebooking": event.kodebooking,
        "task_id": event.task_id,
    }


class SyncRunner:
    """Headless background thread orchestrating scheduled and manual Mobile JKN sync."""

    def __init__(
        self,
        config: AppConfig,
        tanggal1: date | None = None,
        tanggal2: date | None = None,
        *,
        now_provider: Callable[[], datetime] = datetime.now,
    ) -> None:
        self._now_provider = now_provider
        today = self._now_provider().date()
        self._config = config
        self._tanggal1 = tanggal1 or today
        self._tanggal2 = tanggal2 or today

        self._lock = threading.RLock()
        self._wake_event = threading.Event()
        self._thread: threading.Thread | None = None
        self._ss_lock = threading.RLock()
        self._ss_wake_event = threading.Event()
        self._ss_thread: threading.Thread | None = None

        self._is_syncing = False
        self._is_aplicares_syncing = False
        self._is_satusehat_syncing = False
        self._paused = False
        self._stop_requested = False
        self._manual_requested = False
        self._last_scheduled_tick: datetime | None = None
        self._last_aplicares_tick: datetime | None = None
        self._last_ss_fast_tick: datetime | None = None
        self._last_ss_batch_tick: datetime | None = None
        self._ss_manual_request: tuple[bool, date | None, date | None] | None = None
        self._ss_manual_pending = False
        self._ss_countdown_seconds = 0
        self._last_daily_reset_date: date | None = None

        self._status = "Nonaktif"
        self._countdown_seconds = 0
        self._db_connected: bool | None = None
        self._db_message = "Belum dicek"
        self._last_summary: SyncSummary | None = None
        self._last_cycle_at: datetime | None = None
        self._last_aplicares_summary: AplicaresSyncSummary | None = None
        self._last_aplicares_at: datetime | None = None
        self._last_satusehat_summary: SatuSehatSyncSummary | None = None
        self._last_satusehat_at: datetime | None = None
        self._sync_notes: dict[str, str] = {}
        self._logs: deque[dict[str, Any]] = deque(
            maxlen=max(1, int(config.ui.max_log_lines))
        )
        self._ss_logs: deque[dict[str, Any]] = deque(
            maxlen=max(1, int(config.ui.max_log_lines))
        )
        self._log_seq = 0
        self._state_seq = 0

        self._db = DatabaseManager(config.database)
        self._repo = MobileJknRepository(self._db)
        self._client = MobileJknClient(config.bpjs)
        self._engine = MobileJknSyncEngine(self._repo, self._client)
        self._aplicares_client: AplicaresClient | None = AplicaresClient(config.aplicares)
        self._aplicares_engine: AplicaresSyncEngine | None = AplicaresSyncEngine(
            self._repo,
            self._aplicares_client,
            kode_ppk=config.aplicares.kode_ppk,
            update_local_table=config.aplicares.update_local_table,
            availability_mode=config.aplicares.availability_mode,
        )
        # Isolated DB manager + HTTP client so Satu Sehat never blocks MJKN ticks or locks.
        self._ss_db: DatabaseManager | None = DatabaseManager(config.database)
        self._ss_repo: SatuSehatRepository | None = SatuSehatRepository(self._ss_db)
        self._ss_client: SatuSehatClient | None = SatuSehatClient(config.satusehat)
        self._orthanc_client: OrthancClient | None = OrthancClient(config.orthanc)
        state_db_path = config.satusehat.state_db_path.strip() or (
            "/app/data/satusehat_state.db" if Path("/app/data").is_dir() else ""
        )
        self._ss_engine: SatuSehatSyncEngine | None = SatuSehatSyncEngine(
            self._ss_repo,
            self._ss_client,
            organization_id=config.satusehat.organization_id,
            max_workers=config.satusehat.max_workers,
            sync_medication_master=config.satusehat.sync_medication_master,
            require_paid_for_encounter=config.satusehat.require_paid_for_encounter,
            state_db_path=state_db_path or None,
            allergy_mapping_path=config.satusehat.allergy_mapping_path.strip() or None,
            orthanc_client=self._orthanc_client,
        )

    def _has_satusehat_credentials(self) -> bool:
        ss = self._config.satusehat
        return bool(ss.organization_id.strip() and ss.client_id.strip() and ss.client_secret.strip())

    @property
    def config(self) -> AppConfig:
        with self._lock:
            return self._config

    @property
    def state_seq(self) -> int:
        with self._lock:
            return self._state_seq

    def _bump_state_locked(self) -> None:
        self._state_seq += 1

    def record_sync_event(self, event: SyncEvent) -> None:
        """Append a SyncEvent to the in-memory log buffer, stdout logger, and sync notes."""
        lvl = event.level.strip().lower()
        log_fn = {
            "error": logger.error,
            "warning": logger.warning,
            "warn": logger.warning,
        }.get(lvl, logger.info)
        log_fn("[%s] %s", event.category, event.message)

        cat = (event.category or "").strip().lower()
        keys = [k.strip() for k in (event.no_rawat, event.kodebooking) if k and k.strip()]
        with self._lock:
            self._log_seq += 1
            entry = _serialize_event(self._log_seq, event)
            if cat == "satusehat":
                self._ss_logs.append(entry)
            else:
                self._logs.append(entry)

            if keys and cat != "satusehat":
                if lvl == "success":
                    for key in keys:
                        self._sync_notes.pop(key, None)
                elif lvl in {"warning", "warn", "error"}:
                    note = f"[{event.timestamp:%H:%M:%S}] {event.message}"
                    for key in keys:
                        self._sync_notes[key] = note

            self._bump_state_locked()

    def clear_logs(self) -> None:
        """Clear stored in-memory log lines."""
        with self._lock:
            self._logs.clear()
            self._ss_logs.clear()
            self._bump_state_locked()

    def check_db_connection(self) -> tuple[bool, str]:
        """Verify database connectivity using the active DatabaseManager."""
        with self._lock:
            db = self._db
        if db is None:
            result = (False, "DatabaseManager belum diinisialisasi")
        else:
            try:
                result = db.test_connection()
            except Exception as exc:
                result = (False, str(exc))

        with self._lock:
            self._db_connected = result[0]
            self._db_message = result[1]
            self._bump_state_locked()
        return result

    def run_single_cycle(self) -> SyncSummary | None:
        """Execute one sync cycle if not already running; skip duplicate triggers."""
        skip_event: SyncEvent | None = None
        with self._lock:
            if self._is_syncing:
                skip_event = SyncEvent(
                    level="warning",
                    message="Sinkronisasi masih berjalan, trigger dilewati.",
                    timestamp=self._now_provider(),
                    category="worker",
                )
            else:
                self._is_syncing = True
                self._status = "Sedang Sinkron"
                engine = self._engine
                tanggal1 = self._tanggal1
                tanggal2 = self._tanggal2
                db_cfg = self._config.database
                cycle_now = self._now_provider()
                self._bump_state_locked()

        if skip_event is not None:
            self.record_sync_event(skip_event)
            return None

        try:
            if engine is None:
                raise RuntimeError("Sync engine belum siap")
            summary = engine.run_cycle(
                tanggal1,
                tanggal2,
                now=cycle_now,
                on_event=self.record_sync_event,
            )
            notes = engine.get_last_notes()
            with self._lock:
                self._last_summary = summary
                self._last_cycle_at = self._now_provider()
                self._sync_notes = {
                    str(k).strip(): str(v) for k, v in notes.items() if str(k).strip()
                }
                self._db_connected = True
                self._db_message = f"Terhubung ke {db_cfg.host}:{db_cfg.port}/{db_cfg.database}"
                self._bump_state_locked()
            return summary
        except Exception as exc:
            with self._lock:
                self._db_connected = False
                self._db_message = str(exc)
                self._bump_state_locked()
            self.record_sync_event(
                SyncEvent(
                    level="error",
                    message=f"Gagal menjalankan siklus sync: {exc}",
                    timestamp=self._now_provider(),
                    category="worker",
                )
            )
            return None
        finally:
            with self._lock:
                self._is_syncing = False
                self._status = "Dijeda" if self._paused else "Aktif"
                self._bump_state_locked()

    def run_aplicares_cycle(self) -> AplicaresSyncSummary | None:
        """Execute one Aplicares bed availability sync cycle if not already running."""
        with self._lock:
            if self._is_aplicares_syncing:
                skip_event = SyncEvent(
                    level="warning",
                    message="Sinkronisasi Aplicares masih berjalan, trigger dilewati.",
                    timestamp=self._now_provider(),
                    category="aplicares",
                )
            else:
                self._is_aplicares_syncing = True
                engine = self._aplicares_engine
                self._bump_state_locked()
                skip_event = None

        if skip_event is not None:
            self.record_sync_event(skip_event)
            return None

        try:
            if engine is None:
                raise RuntimeError("Aplicares engine belum siap")
            summary = engine.run_sync(on_event=self.record_sync_event)
            with self._lock:
                self._last_aplicares_summary = summary
                self._last_aplicares_at = self._now_provider()
                self._bump_state_locked()
            return summary
        except Exception as exc:
            self.record_sync_event(
                SyncEvent(
                    level="error",
                    message=f"Gagal menjalankan siklus Aplicares: {exc}",
                    timestamp=self._now_provider(),
                    category="aplicares",
                )
            )
            return None
        finally:
            with self._lock:
                self._is_aplicares_syncing = False
                self._bump_state_locked()

    def run_satusehat_cycle(
        self,
        *,
        fast_only: bool = False,
        tanggal1: date | None = None,
        tanggal2: date | None = None,
        no_rawat: str | None = None,
    ) -> SatuSehatSyncSummary | None:
        """Execute one isolated Satu Sehat FHIR sync cycle if not already running."""
        with self._ss_lock:
            with self._lock:
                if self._is_satusehat_syncing:
                    skip_event = SyncEvent(
                        level="warning",
                        message="Sinkronisasi Satu Sehat masih berjalan, trigger dilewati.",
                        timestamp=self._now_provider(),
                        category="satusehat",
                    )
                    engine = None
                else:
                    self._is_satusehat_syncing = True
                    engine = self._ss_engine
                    t1 = tanggal1 or self._tanggal1
                    t2 = tanggal2 or self._tanggal2
                    self._bump_state_locked()
                    skip_event = None

            if skip_event is not None:
                self.record_sync_event(skip_event)
                return None

            try:
                if engine is None:
                    raise RuntimeError("Satu Sehat engine belum siap")
                summary = engine.run_cycle(
                    t1,
                    t2,
                    fast_only=fast_only,
                    no_rawat=no_rawat,
                    on_event=self.record_sync_event,
                )
                with self._lock:
                    self._last_satusehat_summary = summary
                    self._last_satusehat_at = self._now_provider()
                    self._bump_state_locked()
                return summary
            except Exception as exc:
                self.record_sync_event(
                    SyncEvent(
                        level="error",
                        message=f"Gagal menjalankan siklus Satu Sehat: {exc}",
                        timestamp=self._now_provider(),
                        category="satusehat",
                    )
                )
                return None
            finally:
                with self._lock:
                    self._is_satusehat_syncing = False
                    self._ss_manual_pending = False
                    self._bump_state_locked()

    def trigger_manual_satusehat_sync(
        self,
        *,
        fast_only: bool = False,
        tanggal1: date | None = None,
        tanggal2: date | None = None,
    ) -> bool:
        """Queue an asynchronous Satu Sehat sync without blocking the HTTP request thread."""
        with self._lock:
            if (
                self._is_satusehat_syncing
                or self._ss_manual_pending
                or self._ss_manual_request is not None
            ):
                skip_event = SyncEvent(
                    level="warning",
                    message="Sinkronisasi Satu Sehat masih berjalan, trigger dilewati.",
                    timestamp=self._now_provider(),
                    category="satusehat",
                )
            else:
                ss_alive = self._ss_thread is not None and self._ss_thread.is_alive()
                if ss_alive:
                    self._ss_manual_request = (fast_only, tanggal1, tanggal2)
                    self._ss_wake_event.set()
                    return True
                self._ss_manual_pending = True
                skip_event = None

        if skip_event is not None:
            self.record_sync_event(skip_event)
            return False

        t = threading.Thread(
            target=self.run_satusehat_cycle,
            kwargs={"fast_only": fast_only, "tanggal1": tanggal1, "tanggal2": tanggal2},
            name="satusehat-manual-once",
            daemon=True,
        )
        t.start()
        return True

    def trigger_manual_sync(self) -> bool:
        """Request an immediate sync cycle unless already syncing. Returns True if queued."""
        with self._lock:
            if self._is_syncing:
                skip_event = SyncEvent(
                    level="warning",
                    message="Sinkronisasi masih berjalan, trigger dilewati.",
                    timestamp=self._now_provider(),
                    category="worker",
                )
            else:
                self._manual_requested = True
                self._wake_event.set()
                return True
        self.record_sync_event(skip_event)
        return False

    def set_paused(self, paused: bool) -> None:
        """Pause or resume automatic scheduled sync triggers."""
        with self._lock:
            self._paused = bool(paused)
            if not self._is_syncing:
                self._status = "Dijeda" if self._paused else "Aktif"
            self._bump_state_locked()

    def update_date_range(self, tanggal1: date, tanggal2: date) -> None:
        """Update the active sync date range safely."""
        with self._lock:
            self._tanggal1 = tanggal1
            self._tanggal2 = tanggal2
            self._bump_state_locked()

    def current_date_range(self) -> tuple[date, date]:
        with self._lock:
            return (self._tanggal1, self._tanggal2)

    def get_satusehat_traces(
        self,
        *,
        errors_only: bool = False,
        no_rawat: str | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        """Return recent or failed Satu Sehat FHIR Request/Response JSON traces."""
        with self._lock:
            engine = self._ss_engine
        if engine is None:
            return []
        return engine.get_traces(
            errors_only=errors_only, no_rawat=no_rawat, limit=limit
        )

    def get_satusehat_finished_encounters(self) -> set[str]:
        """Return encounter visit keys confirmed finished via PUT."""
        with self._lock:
            engine = self._ss_engine
        if engine is None:
            return set()
        fn = getattr(engine, "get_finished_encounters", None)
        return fn() if callable(fn) else set()

    def get_sync_notes(self) -> dict[str, str]:
        with self._lock:
            return dict(self._sync_notes)

    def start(self) -> None:
        """Start background scheduler threads (MJKN/Aplicares + isolated Satu Sehat if enabled)."""
        with self._lock:
            if self._thread is None or not self._thread.is_alive():
                self._stop_requested = False
                self._wake_event.clear()
                self._thread = threading.Thread(
                    target=self._run_loop,
                    name="mobilejkn-sync-runner",
                    daemon=True,
                )
                self._thread.start()

            if self._config.satusehat.enabled and self._has_satusehat_credentials() and (
                self._ss_thread is None or not self._ss_thread.is_alive()
            ):
                self._stop_requested = False
                self._ss_wake_event.clear()
                self._ss_thread = threading.Thread(
                    target=self._run_satusehat_loop,
                    name="satusehat-sync-runner",
                    daemon=True,
                )
                self._ss_thread.start()

    def stop(self, timeout_seconds: float = 10.0) -> bool:
        """Request graceful stop and wait up to ``timeout_seconds`` for threads to exit."""
        with self._lock:
            self._stop_requested = True
            thread = self._thread
            ss_thread = self._ss_thread
            self._bump_state_locked()
        self._wake_event.set()
        self._ss_wake_event.set()

        alive = False
        for th in (thread, ss_thread):
            if th is not None and th.is_alive():
                th.join(timeout=max(0.0, timeout_seconds))
                if th.is_alive():
                    alive = True

        if not alive:
            self.close_resources()
            with self._lock:
                self._status = "Nonaktif"
                self._thread = None
                self._ss_thread = None
                self._bump_state_locked()
        return not alive

    def is_running(self) -> bool:
        with self._lock:
            return self._thread is not None and self._thread.is_alive()

    def is_stop_requested(self) -> bool:
        with self._lock:
            return self._stop_requested

    def close_resources(self) -> None:
        """Close active DB/HTTP resources held by this runner."""
        with self._lock:
            db = self._db
            client = self._client
            aplicares_client = self._aplicares_client
            ss_db = self._ss_db
            ss_client = self._ss_client
            orthanc_client = self._orthanc_client
            ss_engine = self._ss_engine
            self._db = None
            self._client = None
            self._aplicares_client = None
            self._repo = None
            self._engine = None
            self._aplicares_engine = None
            self._ss_db = None
            self._ss_repo = None
            self._ss_client = None
            self._orthanc_client = None
            self._ss_engine = None
        for obj in (db, client, aplicares_client, ss_db, ss_client, orthanc_client, ss_engine):
            if obj is not None:
                with suppress(Exception):
                    obj.close()

    def get_snapshot(self) -> dict[str, Any]:
        """Return a thread-safe status snapshot for REST and SSE responses."""
        with self._lock:
            summary_dict = asdict(self._last_summary) if self._last_summary is not None else None
            aplicares_dict = (
                asdict(self._last_aplicares_summary)
                if self._last_aplicares_summary is not None
                else None
            )
            satusehat_dict = (
                {
                    k: v
                    for k, v in asdict(self._last_satusehat_summary).items()
                    if k != "traces"
                }
                if self._last_satusehat_summary is not None
                else None
            )
            return {
                "status": self._status,
                "paused": self._paused,
                "is_syncing": self._is_syncing,
                "is_aplicares_syncing": self._is_aplicares_syncing,
                "is_satusehat_syncing": self._is_satusehat_syncing,
                "aplicares_enabled": self._config.aplicares.enabled,
                "satusehat_enabled": self._config.satusehat.enabled,
                "satusehat_active": (
                    self._config.satusehat.enabled and self._has_satusehat_credentials()
                ),
                "satusehat_countdown_seconds": self._ss_countdown_seconds,
                "countdown_seconds": self._countdown_seconds,
                "tanggal1": self._tanggal1.isoformat(),
                "tanggal2": self._tanggal2.isoformat(),
                "db_connected": self._db_connected,
                "db_message": self._db_message,
                "environment": "DEV" if "dev" in self._config.bpjs.base_url.lower() else "PROD",
                "last_cycle_at": (
                    self._last_cycle_at.isoformat(timespec="seconds")
                    if self._last_cycle_at is not None
                    else None
                ),
                "last_summary": summary_dict,
                "last_aplicares_at": (
                    self._last_aplicares_at.isoformat(timespec="seconds")
                    if self._last_aplicares_at is not None
                    else None
                ),
                "last_aplicares_summary": aplicares_dict,
                "last_satusehat_at": (
                    self._last_satusehat_at.isoformat(timespec="seconds")
                    if self._last_satusehat_at is not None
                    else None
                ),
                "last_satusehat_summary": satusehat_dict,
                "state_seq": self._state_seq,
                "log_seq": self._log_seq,
                "log_count": len(self._logs) + len(self._ss_logs),
            }

    def get_logs(self, *, after_seq: int = 0) -> list[dict[str, Any]]:
        """Return buffered log entries with ``seq > after_seq``."""
        with self._lock:
            merged = sorted((*self._logs, *self._ss_logs), key=lambda item: item["seq"])
            if after_seq <= 0:
                return merged
            return [item for item in merged if item["seq"] > after_seq]

    def _wait_next_tick(self, wake_event: threading.Event, now: datetime) -> bool:
        """Sleep until next whole second or wakeup; return True when stop is requested."""
        wait_seconds = max(0.05, 1.0 - (now.microsecond / 1_000_000.0))
        wake_event.wait(timeout=wait_seconds)
        with self._lock:
            wake_event.clear()
            return self._stop_requested

    def _run_loop(self) -> None:
        with self._lock:
            self._stop_requested = False
            paused = self._paused
            start_sync_cfg = self._config.sync
            self._status = "Dijeda" if paused else "Aktif"
            self._bump_state_locked()

        start_now = self._now_provider()
        start_target = parse_reset_time(start_sync_cfg.daily_reset_time)
        if (
            self._last_daily_reset_date is None
            and start_target is not None
            and (start_now.hour, start_now.minute, start_now.second)
            > (start_target.hour, start_target.minute, start_target.second)
        ):
            self._last_daily_reset_date = start_now.date()

        self.check_db_connection()

        try:
            while True:
                with self._lock:
                    if self._stop_requested:
                        break
                    manual = self._manual_requested
                    self._manual_requested = False
                    paused = self._paused
                    sync_cfg = self._config.sync
                    aplicares_cfg = self._config.aplicares

                now = self._now_provider()
                next_sec = seconds_until_next_sync(now, sync_cfg)
                with self._lock:
                    if self._countdown_seconds != next_sec:
                        self._countdown_seconds = next_sec
                        self._bump_state_locked()

                if should_trigger_daily_reset_catchup(
                    now, sync_cfg, self._last_daily_reset_date
                ):
                    today = now.date()
                    self._last_daily_reset_date = today
                    with self._lock:
                        self._tanggal1 = today
                        self._tanggal2 = today
                        self._bump_state_locked()
                    self.record_sync_event(
                        SyncEvent(
                            level="info",
                            message=f"Reset harian tanggal sync ke {today.isoformat()}",
                            timestamp=now,
                            category="worker",
                        )
                    )

                if manual:
                    self.run_single_cycle()
                elif not paused and should_trigger_sync(now, sync_cfg):
                    tick_sec = now.replace(microsecond=0)
                    if self._last_scheduled_tick != tick_sec:
                        self._last_scheduled_tick = tick_sec
                        self.run_single_cycle()

                if aplicares_cfg.enabled and not paused:
                    ap_sync_cfg = SyncConfig(
                        interval_minutes=aplicares_cfg.sync_interval_minutes,
                        trigger_second=sync_cfg.trigger_second,
                        daily_reset_time=sync_cfg.daily_reset_time,
                    )
                    if should_trigger_sync(now, ap_sync_cfg):
                        ap_tick = now.replace(microsecond=0)
                        if self._last_aplicares_tick != ap_tick:
                            self._last_aplicares_tick = ap_tick
                            self.run_aplicares_cycle()

                if self._wait_next_tick(self._wake_event, now):
                    break
        finally:
            self.close_resources()
            with self._lock:
                self._status = "Nonaktif"
                self._bump_state_locked()

    def _run_satusehat_loop(self) -> None:
        startup_pending = bool(
            self._config.satusehat.enabled
            and self._config.satusehat.run_on_startup
            and self._has_satusehat_credentials()
        )
        while True:
            with self._lock:
                if self._stop_requested:
                    break
                paused = self._paused
                sync_cfg = self._config.sync
                ss_cfg = self._config.satusehat
                manual_req = self._ss_manual_request
                self._ss_manual_request = None

            now = self._now_provider()
            batch_cfg = SyncConfig(
                interval_minutes=ss_cfg.batch_interval_minutes,
                trigger_second=sync_cfg.trigger_second,
                daily_reset_time=sync_cfg.daily_reset_time,
            )
            fast_cfg = SyncConfig(
                interval_minutes=ss_cfg.fast_interval_minutes,
                trigger_second=sync_cfg.trigger_second,
                daily_reset_time=sync_cfg.daily_reset_time,
            )
            next_ss_sec = seconds_until_next_sync(now, batch_cfg)
            with self._lock:
                if self._ss_countdown_seconds != next_ss_sec:
                    self._ss_countdown_seconds = next_ss_sec
                    self._bump_state_locked()

            tick_sec = now.replace(microsecond=0)
            if manual_req is not None:
                m_fast, m_t1, m_t2 = manual_req
                self.run_satusehat_cycle(fast_only=m_fast, tanggal1=m_t1, tanggal2=m_t2)
            elif startup_pending and not paused:
                startup_pending = False
                self._last_ss_batch_tick = tick_sec
                self.run_satusehat_cycle(fast_only=False)
            elif ss_cfg.enabled and not paused and self._has_satusehat_credentials():
                if should_trigger_sync(now, batch_cfg) and self._last_ss_batch_tick != tick_sec:
                    self._last_ss_batch_tick = tick_sec
                    self.run_satusehat_cycle(fast_only=False)
                elif should_trigger_sync(now, fast_cfg) and self._last_ss_fast_tick != tick_sec:
                    self._last_ss_fast_tick = tick_sec
                    self.run_satusehat_cycle(fast_only=True)

            if self._wait_next_tick(self._ss_wake_event, now):
                break
