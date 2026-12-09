"""Weekday mapping helpers matching SIMKES Khanza Indonesian day names."""

from __future__ import annotations

from datetime import datetime

_WEEKDAY_TO_INDONESIAN = (
    "SENIN",
    "SELASA",
    "RABU",
    "KAMIS",
    "JUMAT",
    "SABTU",
    "AKHAD",
)


def indonesian_day_name(dt: datetime) -> str:
    """Return the uppercase Indonesian day name used in Khanza jadwal (Sunday = AKHAD)."""
    return _WEEKDAY_TO_INDONESIAN[dt.weekday()]
