"""Headless background sync runner for Docker and FastAPI deployment."""

from __future__ import annotations

from collections import deque
from collections.abc import Callable
from contextlib import suppress
from dataclasses import asdict
from datetime import date, datetime
import logging
import threading
from typing import Any

from mobilejkn.bpjs.client import MobileJknClient
from mobilejkn.config import AppConfig
from mobilejkn.db.connection import DatabaseManager
from mobilejkn.db.repositories import MobileJknRepository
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
        self._state_cv = threading.Condition(self._lock)
        self._wake_event = threading.Event()
        self._thread: threading.Thread | None = None

        self._is_syncing = False
        self._paused = False
        self._stop_requested = False
        self._manual_requested = False
        self._last_scheduled_tick: datetime | None = None
        self._last_daily_reset_date: date | None = None

        self._status = "Nonaktif"
        self._countdown_seconds = 0
        self._db_connected: bool | None = None
        self._db_message = "Belum dicek"
        self._last_summary: SyncSummary | None = None
        self._last_cycle_at: datetime | None = None
        self._sync_notes: dict[str, str] = {}
        self._logs: deque[dict[str, Any]] = deque(
            maxlen=max(1, int(config.ui.max_log_lines))
        )
        self._log_seq = 0
        self._state_seq = 0

        self._db = DatabaseManager(config.database)
        self._repo = MobileJknRepository(self._db)
        self._client = MobileJknClient(config.bpjs)
        self._engine = MobileJknSyncEngine(self._repo, self._client)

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
        self._state_cv.notify_all()

    def record_sync_event(self, event: SyncEvent) -> None:
        """Append a SyncEvent to the in-memory log buffer, stdout logger, and sync notes."""
        lvl = event.level.strip().lower()
        log_fn = {
            "error": logger.error,
            "warning": logger.warning,
            "warn": logger.warning,
        }.get(lvl, logger.info)
        log_fn("[%s] %s", event.category, event.message)

        keys = [k.strip() for k in (event.no_rawat, event.kodebooking) if k and k.strip()]
        with self._lock:
            self._log_seq += 1
            entry = _serialize_event(self._log_seq, event)
            self._logs.append(entry)

            if keys:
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

    def get_sync_notes(self) -> dict[str, str]:
        with self._lock:
            return dict(self._sync_notes)

    def start(self) -> None:
        """Start the background scheduler thread if not already running."""
        with self._lock:
            if self._thread is not None and self._thread.is_alive():
                return
            self._stop_requested = False
            self._wake_event.clear()
            self._thread = threading.Thread(
                target=self._run_loop,
                name="mobilejkn-sync-runner",
                daemon=True,
            )
            self._thread.start()

    def stop(self, timeout_seconds: float = 10.0) -> bool:
        """Request graceful stop and wait up to ``timeout_seconds`` for thread exit."""
        with self._lock:
            self._stop_requested = True
            thread = self._thread
            self._bump_state_locked()
        self._wake_event.set()

        if thread is not None and thread.is_alive():
            thread.join(timeout=max(0.0, timeout_seconds))
            alive = thread.is_alive()
        else:
            alive = False

        if not alive:
            self.close_resources()
            with self._lock:
                self._status = "Nonaktif"
                self._thread = None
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
            self._db = None
            self._client = None
            self._repo = None
            self._engine = None
        for obj in (db, client):
            if obj is not None:
                with suppress(Exception):
                    obj.close()

    def get_snapshot(self) -> dict[str, Any]:
        """Return a thread-safe status snapshot for REST and SSE responses."""
        with self._lock:
            summary_dict = asdict(self._last_summary) if self._last_summary is not None else None
            return {
                "status": self._status,
                "paused": self._paused,
                "is_syncing": self._is_syncing,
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
                "state_seq": self._state_seq,
                "log_seq": self._log_seq,
                "log_count": len(self._logs),
            }

    def get_logs(self, *, after_seq: int = 0) -> list[dict[str, Any]]:
        """Return buffered log entries with ``seq > after_seq``."""
        with self._lock:
            if after_seq <= 0:
                return list(self._logs)
            return [item for item in self._logs if item["seq"] > after_seq]

    def wait_for_update(self, last_state_seq: int, timeout: float = 1.0) -> bool:
        """Block until ``state_seq`` advances beyond ``last_state_seq`` or timeout expires."""
        with self._state_cv:
            if self._state_seq != last_state_seq or self._stop_requested:
                return True
            self._state_cv.wait(timeout=timeout)
            return self._state_seq != last_state_seq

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

                wait_seconds = max(0.05, 1.0 - (now.microsecond / 1_000_000.0))
                self._wake_event.wait(timeout=wait_seconds)
                with self._lock:
                    self._wake_event.clear()
                    if self._stop_requested:
                        break
        finally:
            self.close_resources()
            with self._lock:
                self._status = "Nonaktif"
                self._bump_state_locked()
