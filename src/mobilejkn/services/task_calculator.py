"""Pure datetime calculations and BPJS payload builders for Mobile JKN tasks."""

from __future__ import annotations

from datetime import datetime, timedelta
import re
from typing import Any

_TRAILING_DIGITS_RE = re.compile(r"(\d{1,4})$", re.ASCII)
_MYSQL_DATETIME_FORMATS = ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d %H:%M")
_BPJS_DATETIME_FORMATS = (
    "%Y-%m-%d %H:%M:%S",
    "%d-%m-%Y %H:%M:%S",
    "%Y-%m-%d %H:%M",
    "%d-%m-%Y %H:%M",
)


def _try_strptime(text: str, formats: tuple[str, ...]) -> datetime | None:
    for fmt in formats:
        try:
            return datetime.strptime(text, fmt)
        except ValueError:
            continue
    return None


def parse_bpjs_task_time(value: Any) -> datetime | None:
    """Parse BPJS /antrean/getlisttask timestamps (WIB/WITA/WIT strings or epoch ms)."""
    if value is None:
        return None
    if isinstance(value, datetime):
        return value
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        ts = float(value)
        if ts <= 0:
            return None
        if ts > 1_000_000_000_000:
            ts /= 1000.0
        return datetime.fromtimestamp(ts)

    text = str(value).strip()
    if not text or text.startswith("0000-00-00"):
        return None
    if text.isdigit():
        num = int(text)
        if num <= 0:
            return None
        if num > 1_000_000_000_000:
            num = int(num / 1000)
        return datetime.fromtimestamp(num)

    for suffix in (" WIB", " WITA", " WIT"):
        if text.upper().endswith(suffix):
            text = text[: -len(suffix)].strip()
            break

    return _try_strptime(text, _BPJS_DATETIME_FORMATS)


def extract_no_rawat_digit14(no_rawat: str) -> int:
    """Return the 14th character (index 13) of no_rawat as int, or 0 if invalid/short."""
    if not isinstance(no_rawat, str) or len(no_rawat) < 14:
        return 0
    ch = no_rawat[13]
    if "0" <= ch <= "9":
        return int(ch)
    return 0


def parse_mysql_datetime(value: str | datetime | None) -> datetime | None:
    """Parse a MySQL datetime string safely, returning None for empty or zero dates."""
    if value is None:
        return None
    if isinstance(value, datetime):
        return value
    if not isinstance(value, str):
        return None

    text = value.strip()
    if not text or text.startswith("0000-00-00"):
        return None

    # Fast C-level ISO parser avoids strptime/locale overhead on hot sync paths.
    if (
        len(text) >= 16
        and text[4] == "-"
        and text[7] == "-"
        and text[10] == " "
        and "+" not in text
        and "Z" not in text
    ):
        try:
            return datetime.fromisoformat(text)
        except ValueError:
            pass

    return _try_strptime(text, _MYSQL_DATETIME_FORMATS)


def format_mysql_datetime(dt: datetime) -> str:
    """Format a datetime as MySQL 'YYYY-MM-DD HH:MM:SS'."""
    return dt.strftime("%Y-%m-%d %H:%M:%S")


def to_epoch_millis(dt: datetime) -> int:
    """Convert a datetime to Unix epoch milliseconds (naive datetimes use local time)."""
    return int(dt.timestamp() * 1000)


def compute_checkin_task1_time(validasi: datetime, no_rawat: str) -> datetime:
    """Compute Task 1 timestamp for Mobile JKN check-in patients."""
    modulus = extract_no_rawat_digit14(no_rawat) % 7
    return validasi - timedelta(minutes=33 + modulus)


def compute_checkin_task2_time(validasi: datetime, no_rawat: str) -> datetime:
    """Compute Task 2 timestamp for Mobile JKN check-in patients."""
    modulus = extract_no_rawat_digit14(no_rawat) % 4
    return validasi - timedelta(minutes=18 + modulus)


def _normalize_time_str(value: Any) -> str:
    """Normalize a MySQL TIME value (str or timedelta) to zero-padded HH:MM[:SS]."""
    if isinstance(value, timedelta):
        total_seconds = int(value.total_seconds())
        hours, remainder = divmod(total_seconds, 3600)
        minutes, seconds = divmod(remainder, 60)
        return f"{hours:02d}:{minutes:02d}:{seconds:02d}"
    text = str(value).strip()
    if len(text) >= 4 and ":" in text:
        head, tail = text.split(":", 1)
        if len(head) == 1 and head.isdigit():
            return f"0{head}:{tail}"
    return text


def _parse_date_and_time(tgl_registrasi: Any, jam: Any) -> datetime:
    """Combine registration date and time string into a datetime or raise ValueError."""
    date_part = str(tgl_registrasi).strip()
    time_part = _normalize_time_str(jam)
    parsed = parse_mysql_datetime(f"{date_part} {time_part}")
    if parsed is None:
        raise ValueError(f"Invalid date/time combination: {tgl_registrasi!r} {jam!r}")
    return parsed


def compute_onsite_base_time(tgl_registrasi: str, jam_reg: str, jam_mulai: str) -> datetime:
    """Return max(tgl_registrasi + jam_reg, tgl_registrasi + jam_mulai) for onsite Task 3."""
    reg_dt = _parse_date_and_time(tgl_registrasi, jam_reg)
    start_dt = _parse_date_and_time(tgl_registrasi, jam_mulai)
    return max(reg_dt, start_dt)


def compute_onsite_task1_time(base_dt: datetime, no_rawat: str) -> datetime:
    """Compute Task 1 timestamp for onsite / Non-JKN patients."""
    modulus = extract_no_rawat_digit14(no_rawat) % 9
    return base_dt - timedelta(minutes=38 + modulus)


def compute_onsite_task2_time(base_dt: datetime, no_rawat: str) -> datetime:
    """Compute Task 2 timestamp for onsite / Non-JKN patients."""
    modulus = extract_no_rawat_digit14(no_rawat) % 6
    return base_dt - timedelta(minutes=13 + modulus)


def compute_estimated_service_millis(tgl_registrasi: str, jam_mulai: str, no_reg: int) -> int:
    """Compute BPJS estimasidilayani epoch millis as jam_mulai + (no_reg * 5 minutes)."""
    start_dt = _parse_date_and_time(tgl_registrasi, jam_mulai)
    estimated_dt = start_dt + timedelta(minutes=int(no_reg) * 5)
    return to_epoch_millis(estimated_dt)


def _coerce_kode_dokter(kd_dokter_bpjs: int | str) -> int | str:
    """Convert numeric doctor codes to int while keeping non-numeric strings as str."""
    if isinstance(kd_dokter_bpjs, int) and not isinstance(kd_dokter_bpjs, bool):
        return kd_dokter_bpjs
    if isinstance(kd_dokter_bpjs, str):
        cleaned = kd_dokter_bpjs.strip()
        if cleaned.isascii() and cleaned.isdigit():
            return int(cleaned)
        return kd_dokter_bpjs
    return str(kd_dokter_bpjs)


def build_non_jkn_antrean_payload(
    row: dict[str, Any],
    kd_poli_bpjs: str,
    kd_dokter_bpjs: int | str,
    jadwal: dict[str, Any],
) -> dict[str, Any]:
    """Build the BPJS /antrean/add JSON payload for a Non-JKN registration."""
    tgl_registrasi = str(row["tgl_registrasi"]).strip()
    jam_mulai = _normalize_time_str(jadwal["jam_mulai"])
    jam_selesai = _normalize_time_str(jadwal["jam_selesai"])
    no_reg_str = str(row["no_reg"]).strip()
    no_reg_int = int(no_reg_str)
    kuota = int(jadwal["kuota"])
    sisa_kuota = kuota - no_reg_int

    stts_daftar = str(row.get("stts_daftar") or "-")
    pasien_baru = 1 if stts_daftar == "Baru" else 0

    return {
        "kodebooking": str(row["no_rawat"]),
        "jenispasien": "NON JKN",
        "nomorkartu": "-",
        "nik": "-",
        "nohp": "-",
        "kodepoli": str(kd_poli_bpjs),
        "namapoli": str(row["nm_poli"]),
        "pasienbaru": pasien_baru,
        "norm": str(row["no_rkm_medis"]),
        "tanggalperiksa": tgl_registrasi,
        "kodedokter": _coerce_kode_dokter(kd_dokter_bpjs),
        "namadokter": str(row["nm_dokter"]),
        "jampraktek": f"{jam_mulai[:5]}-{jam_selesai[:5]}",
        "jeniskunjungan": 3,
        "nomorreferensi": "-",
        "nomorantrean": no_reg_str,
        "angkaantrean": no_reg_int,
        "estimasidilayani": compute_estimated_service_millis(
            tgl_registrasi, jam_mulai, no_reg_int
        ),
        "sisakuotajkn": sisa_kuota,
        "kuotajkn": kuota,
        "sisakuotanonjkn": sisa_kuota,
        "kuotanonjkn": kuota,
        "keterangan": "Peserta harap 30 menit lebih awal guna pencatatan administrasi.",
    }


def build_farmasi_payload(
    kodebooking: str,
    noresep: str,
    is_racikan: bool,
) -> dict[str, Any] | None:
    """Build the BPJS /antrean/farmasi/add JSON payload, or None if noresep lacks digits."""
    if not isinstance(noresep, str):
        return None
    cleaned = noresep.strip()
    if not cleaned:
        return None

    match = _TRAILING_DIGITS_RE.search(cleaned)
    if match is None:
        return None

    return {
        "kodebooking": str(kodebooking),
        "jenisresep": "Racikan" if is_racikan else "Non Racikan",
        "nomorantrean": int(match.group(1)),
        "keterangan": "Resep dibuat secara elektronik di poli",
    }
