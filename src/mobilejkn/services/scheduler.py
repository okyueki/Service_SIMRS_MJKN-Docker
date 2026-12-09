"""Pure scheduling helpers for Mobile JKN sync intervals and daily date reset."""

from __future__ import annotations

from datetime import date, datetime, time, timedelta

from mobilejkn.config import SyncConfig


def parse_reset_time(raw_value: str) -> time | None:
    """Parse an ``HH:MM:SS`` time string, returning ``None`` when invalid."""
    text = raw_value.strip()
    if not text:
        return None
    try:
        return datetime.strptime(text, "%H:%M:%S").time()
    except ValueError:
        return None


def should_trigger_sync(now: datetime, sync_cfg: SyncConfig) -> bool:
    """Return True when ``now`` falls on the configured interval minute-of-day and trigger second."""
    if sync_cfg.interval_minutes <= 0 or not (0 <= sync_cfg.trigger_second < 60):
        return False
    minute_of_day = now.hour * 60 + now.minute
    return (
        minute_of_day % sync_cfg.interval_minutes == 0
        and now.second == sync_cfg.trigger_second
    )


def should_daily_reset(now: datetime, sync_cfg: SyncConfig) -> bool:
    """Return True when ``now`` matches ``sync_cfg.daily_reset_time`` to the second."""
    target = parse_reset_time(sync_cfg.daily_reset_time)
    if target is None:
        return False
    return (now.hour, now.minute, now.second) == (
        target.hour,
        target.minute,
        target.second,
    )


def should_trigger_daily_reset_catchup(
    now: datetime,
    sync_cfg: SyncConfig,
    last_reset_date: date | None,
    *,
    catchup_window_seconds: int = 300,
) -> bool:
    """Return True once per day at or within the catch-up window after ``daily_reset_time``."""
    if last_reset_date == now.date():
        return False
    if should_daily_reset(now, sync_cfg):
        return True
    target = parse_reset_time(sync_cfg.daily_reset_time)
    if target is None:
        return False
    target_dt = datetime.combine(now.date(), target)
    elapsed = (now - target_dt).total_seconds()
    return 0 <= elapsed <= max(0, catchup_window_seconds)


def seconds_until_next_sync(now: datetime, sync_cfg: SyncConfig) -> int:
    """Compute positive whole seconds from ``now`` until the next scheduled sync tick."""
    if sync_cfg.interval_minutes <= 0 or not (0 <= sync_cfg.trigger_second < 60):
        return 0

    now_sec = now.replace(microsecond=0)
    base_minute = now_sec.replace(second=0)
    max_search_minutes = min(sync_cfg.interval_minutes, 1440) + 2
    for offset in range(max_search_minutes):
        candidate_minute = base_minute + timedelta(minutes=offset)
        minute_of_day = candidate_minute.hour * 60 + candidate_minute.minute
        if minute_of_day % sync_cfg.interval_minutes != 0:
            continue
        candidate = candidate_minute.replace(second=sync_cfg.trigger_second)
        if candidate > now_sec:
            return int((candidate - now_sec).total_seconds())
    return 0
