"""Repository queries against Khanza HMS MySQL tables."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from datetime import date, datetime
from typing import Any

import pymysql

from mobilejkn.services.day_mapper import indonesian_day_name

from .connection import DatabaseManager


def _chunked(items: list[str], size: int = 500) -> Iterator[list[str]]:
    """Yield deduplicated non-empty strings in bounded chunks for SQL IN (...) queries."""
    unique = list(dict.fromkeys(items))
    for i in range(0, len(unique), size):
        yield unique[i : i + size]


def _clean_datetime_str(value: Any) -> str | None:
    """Normalize a MySQL datetime/string value, returning None for empty or zero dates."""
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.strftime("%Y-%m-%d %H:%M:%S")
    text = str(value).strip()
    if not text or text.startswith("0000-00-00"):
        return None
    return text


class MobileJknRepository:
    """Data access layer for Mobile JKN sync and UI inspection queries."""

    def __init__(self, db: DatabaseManager) -> None:
        self._db = db

    @contextmanager
    def _cursor(self) -> Iterator[Any]:
        """Acquire a serialized cursor from DatabaseManager, with fallback for test fakes."""
        session_cursor = getattr(self._db, "session_cursor", None)
        if callable(session_cursor):
            with session_cursor() as cursor:
                yield cursor
            return
        conn = self._db.get_connection()
        with conn.cursor() as cursor:
            yield cursor

    def _fetchone(self, sql: str, params: tuple[Any, ...] = ()) -> dict[str, Any] | None:
        with self._cursor() as cursor:
            cursor.execute(sql, params)
            row = cursor.fetchone()
            return dict(row) if row is not None else None

    def _fetchall(self, sql: str, params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
        with self._cursor() as cursor:
            cursor.execute(sql, params)
            rows = cursor.fetchall()
            return [dict(row) for row in rows]

    def _execute(self, sql: str, params: tuple[Any, ...] = ()) -> int:
        with self._cursor() as cursor:
            return int(cursor.execute(sql, params))

    def get_kode_bpjs(self) -> str:
        """Return the BPJS payment code (kd_pj) configured in password_asuransi."""
        row = self._fetchone("SELECT kd_pj FROM password_asuransi LIMIT 1")
        if not row or row.get("kd_pj") is None:
            return ""
        return str(row["kd_pj"]).strip()

    def get_kode_ppk(self) -> str:
        """Return the hospital PPK code configured in setting."""
        row = self._fetchone("SELECT kode_ppk FROM setting LIMIT 1")
        if not row or row.get("kode_ppk") is None:
            return ""
        return str(row["kode_ppk"]).strip()

    def get_aplicares_rooms_with_live_counts(self) -> list[dict[str, Any]]:
        """Return Aplicares room mappings enriched with live bed capacity and availability."""
        sql = (
            "SELECT "
            "ak.kode_kelas_aplicare, "
            "ak.kd_bangsal, "
            "b.nm_bangsal, "
            "ak.kelas, "
            "ak.kapasitas AS stored_kapasitas, "
            "ak.tersedia AS stored_tersedia, "
            "ak.tersediapria AS stored_tersediapria, "
            "ak.tersediawanita AS stored_tersediawanita, "
            "ak.tersediapriawanita AS stored_tersediapriawanita, "
            "COALESCE(k.kapasitas_live, 0) AS kapasitas_live, "
            "COALESCE(k.tersedia_live, 0) AS tersedia_live "
            "FROM aplicare_ketersediaan_kamar AS ak "
            "INNER JOIN bangsal AS b ON ak.kd_bangsal = b.kd_bangsal "
            "LEFT JOIN ("
            "SELECT kd_bangsal, kelas, "
            "COUNT(kd_kamar) AS kapasitas_live, "
            "SUM(CASE WHEN status = 'KOSONG' THEN 1 ELSE 0 END) AS tersedia_live "
            "FROM kamar WHERE statusdata = '1' "
            "GROUP BY kd_bangsal, kelas"
            ") AS k ON ak.kd_bangsal = k.kd_bangsal AND ak.kelas = k.kelas "
            "ORDER BY b.nm_bangsal ASC, ak.kode_kelas_aplicare ASC"
        )
        return self._fetchall(sql)

    def update_local_aplicares_availability(
        self,
        kode_kelas_aplicare: str,
        kd_bangsal: str,
        kelas: str,
        *,
        kapasitas: int,
        tersedia: int,
        tersediapria: int,
        tersediawanita: int,
        tersediapriawanita: int,
    ) -> int:
        """Update cached bed counts inside ``aplicare_ketersediaan_kamar``."""
        sql = (
            "UPDATE aplicare_ketersediaan_kamar "
            "SET kapasitas = %s, tersedia = %s, "
            "tersediapria = %s, tersediawanita = %s, tersediapriawanita = %s "
            "WHERE kode_kelas_aplicare = %s AND kd_bangsal = %s AND kelas = %s"
        )
        return self._execute(
            sql,
            (
                int(kapasitas),
                int(tersedia),
                int(tersediapria),
                int(tersediawanita),
                int(tersediapriawanita),
                kode_kelas_aplicare,
                kd_bangsal,
                kelas,
            ),
        )

    def upsert_local_aplicares_room(
        self,
        kode_kelas_aplicare: str,
        kd_bangsal: str,
        kelas: str,
        *,
        kapasitas: int,
        tersedia: int,
        tersediapria: int,
        tersediawanita: int,
        tersediapriawanita: int,
    ) -> None:
        """Insert or update a room mapping row in ``aplicare_ketersediaan_kamar``."""
        sql = (
            "INSERT INTO aplicare_ketersediaan_kamar "
            "(kode_kelas_aplicare, kd_bangsal, kelas, kapasitas, tersedia, "
            "tersediapria, tersediawanita, tersediapriawanita) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s, %s) "
            "ON DUPLICATE KEY UPDATE "
            "kapasitas = VALUES(kapasitas), tersedia = VALUES(tersedia), "
            "tersediapria = VALUES(tersediapria), tersediawanita = VALUES(tersediawanita), "
            "tersediapriawanita = VALUES(tersediapriawanita)"
        )
        self._execute(
            sql,
            (
                kode_kelas_aplicare,
                kd_bangsal,
                kelas,
                int(kapasitas),
                int(tersedia),
                int(tersediapria),
                int(tersediawanita),
                int(tersediapriawanita),
            ),
        )

    def delete_local_aplicares_room(self, kode_kelas_aplicare: str, kd_bangsal: str) -> int:
        """Delete a mapping row from ``aplicare_ketersediaan_kamar``."""
        return self._execute(
            "DELETE FROM aplicare_ketersediaan_kamar "
            "WHERE kode_kelas_aplicare = %s AND kd_bangsal = %s",
            (kode_kelas_aplicare, kd_bangsal),
        )

    def get_aplicares_bangsal_kelas_options(self) -> list[dict[str, Any]]:
        """Return active ward+class combinations from ``kamar`` and ``bangsal``."""
        sql = (
            "SELECT k.kd_bangsal, b.nm_bangsal, k.kelas, "
            "COUNT(k.kd_kamar) AS kapasitas_live, "
            "SUM(CASE WHEN k.status = 'KOSONG' THEN 1 ELSE 0 END) AS tersedia_live "
            "FROM kamar AS k "
            "INNER JOIN bangsal AS b ON k.kd_bangsal = b.kd_bangsal "
            "WHERE k.statusdata = '1' AND b.status = '1' "
            "GROUP BY k.kd_bangsal, b.nm_bangsal, k.kelas "
            "ORDER BY b.nm_bangsal ASC, k.kelas ASC"
        )
        return self._fetchall(sql)

    def get_pending_cancellations(self, tgl1: date, tgl2: date) -> list[dict[str, Any]]:
        """Return unsent cancellations and sent cancellations still missing Task 99."""
        start = "SUBDATE(%s, INTERVAL 6 DAY)" if tgl1 == tgl2 else "%s"
        sql = (
            "SELECT batal.* FROM referensi_mobilejkn_bpjs_batal AS batal "
            f"WHERE tanggalbatal BETWEEN CONCAT({start}, ' 00:00:00') "
            "AND CONCAT(%s, ' 23:59:59') "
            "AND (batal.statuskirim = 'Belum' OR (batal.statuskirim = 'Sudah' "
            "AND batal.no_rawat_batal <> '' AND NOT EXISTS ("
            "SELECT 1 FROM referensi_mobilejkn_bpjs_taskid AS task "
            "WHERE task.no_rawat = batal.no_rawat_batal AND task.taskid = '99'"
            ")))"
        )
        return self._fetchall(sql, (tgl1.isoformat(), tgl2.isoformat()))

    def get_cancellations_overview(self, tgl1: date, tgl2: date) -> list[dict[str, Any]]:
        """Return all Mobile JKN cancellations (all statuses) in the date range for UI display."""
        sql = (
            "SELECT * FROM referensi_mobilejkn_bpjs_batal "
            "WHERE DATE(tanggalbatal) BETWEEN %s AND %s "
            "ORDER BY tanggalbatal DESC"
        )
        return self._fetchall(sql, (tgl1.isoformat(), tgl2.isoformat()))

    def mark_cancellation_sent(self, nomorreferensi: str) -> None:
        """Mark a cancellation record as sent ('Sudah') by its referral number."""
        sql = (
            "UPDATE referensi_mobilejkn_bpjs_batal "
            "SET statuskirim = 'Sudah' "
            "WHERE nomorreferensi = %s"
        )
        self._execute(sql, (nomorreferensi,))

    def get_checked_in_bookings(self, tgl1: date, tgl2: date) -> list[dict[str, Any]]:
        """Return checked-in Mobile JKN bookings joined with registration and master data."""
        sql = (
            "SELECT "
            "referensi_mobilejkn_bpjs.nobooking, "
            "referensi_mobilejkn_bpjs.no_rawat, "
            "reg_periksa.no_rkm_medis, "
            "pasien.nm_pasien, "
            "referensi_mobilejkn_bpjs.tanggalperiksa, "
            "poliklinik.nm_poli, "
            "dokter.nm_dokter, "
            "referensi_mobilejkn_bpjs.jampraktek, "
            "referensi_mobilejkn_bpjs.jeniskunjungan, "
            "referensi_mobilejkn_bpjs.nomorreferensi, "
            "referensi_mobilejkn_bpjs.status, "
            "referensi_mobilejkn_bpjs.validasi, "
            "referensi_mobilejkn_bpjs.kodepoli, "
            "referensi_mobilejkn_bpjs.pasienbaru, "
            "referensi_mobilejkn_bpjs.kodedokter, "
            "referensi_mobilejkn_bpjs.nomorantrean, "
            "referensi_mobilejkn_bpjs.angkaantrean, "
            "referensi_mobilejkn_bpjs.estimasidilayani, "
            "referensi_mobilejkn_bpjs.sisakuotajkn, "
            "referensi_mobilejkn_bpjs.kuotajkn, "
            "referensi_mobilejkn_bpjs.sisakuotanonjkn, "
            "referensi_mobilejkn_bpjs.kuotanonjkn, "
            "reg_periksa.stts "
            "FROM referensi_mobilejkn_bpjs "
            "INNER JOIN reg_periksa ON referensi_mobilejkn_bpjs.no_rawat = reg_periksa.no_rawat "
            "INNER JOIN pasien ON reg_periksa.no_rkm_medis = pasien.no_rkm_medis "
            "INNER JOIN poliklinik ON reg_periksa.kd_poli = poliklinik.kd_poli "
            "INNER JOIN dokter ON reg_periksa.kd_dokter = dokter.kd_dokter "
            "WHERE referensi_mobilejkn_bpjs.status = 'Checkin' "
            "AND referensi_mobilejkn_bpjs.tanggalperiksa BETWEEN %s AND %s "
            "ORDER BY referensi_mobilejkn_bpjs.tanggalperiksa"
        )
        return self._fetchall(sql, (tgl1.isoformat(), tgl2.isoformat()))

    def get_onsite_registrations(self, tgl1: date, tgl2: date) -> list[dict[str, Any]]:
        """Return onsite registrations not present in referensi_mobilejkn_bpjs."""
        sql = (
            "SELECT "
            "reg_periksa.no_reg, "
            "reg_periksa.no_rawat, "
            "reg_periksa.tgl_registrasi, "
            "reg_periksa.jam_reg, "
            "reg_periksa.kd_dokter, "
            "dokter.nm_dokter, "
            "reg_periksa.kd_poli, "
            "poliklinik.nm_poli, "
            "reg_periksa.stts_daftar, "
            "reg_periksa.no_rkm_medis, "
            "pasien.nm_pasien, "
            "reg_periksa.kd_pj, "
            "reg_periksa.stts "
            "FROM reg_periksa "
            "INNER JOIN dokter ON reg_periksa.kd_dokter = dokter.kd_dokter "
            "INNER JOIN poliklinik ON reg_periksa.kd_poli = poliklinik.kd_poli "
            "LEFT JOIN pasien ON reg_periksa.no_rkm_medis = pasien.no_rkm_medis "
            "WHERE reg_periksa.tgl_registrasi BETWEEN %s AND %s "
            "AND reg_periksa.no_rawat NOT IN ("
            "SELECT referensi_mobilejkn_bpjs.no_rawat "
            "FROM referensi_mobilejkn_bpjs "
            "WHERE referensi_mobilejkn_bpjs.tanggalperiksa BETWEEN %s AND %s "
            "AND referensi_mobilejkn_bpjs.no_rawat IS NOT NULL"
            ") "
            "ORDER BY reg_periksa.tgl_registrasi, reg_periksa.jam_reg"
        )
        d1 = tgl1.isoformat()
        d2 = tgl2.isoformat()
        return self._fetchall(sql, (d1, d2, d1, d2))

    def get_doctor_schedule(self, hari_kerja: str, kd_dokter: str, kd_poli: str) -> dict[str, Any] | None:
        """Return matching doctor schedule row from jadwal, or None if not found."""
        sql = (
            "SELECT * FROM jadwal "
            "WHERE hari_kerja = %s AND kd_dokter = %s AND kd_poli = %s "
            "LIMIT 1"
        )
        return self._fetchone(sql, (hari_kerja, kd_dokter, kd_poli))

    def get_khanza_jadwal_by_bpjs_poli(
        self, kd_poli_bpjs: str, hari_kerja: str
    ) -> list[dict[str, Any]]:
        """Return local Khanza jadwal + BPJS doctor mappings for one BPJS poli code and day."""
        sql = (
            "SELECT j.hari_kerja, j.kd_dokter, d.nm_dokter, j.kd_poli, p.nm_poli, "
            "j.jam_mulai, j.jam_selesai, j.kuota, m_dok.kd_dokter_bpjs "
            "FROM jadwal j "
            "INNER JOIN maping_poli_bpjs m_poli ON j.kd_poli = m_poli.kd_poli_rs "
            "INNER JOIN dokter d ON j.kd_dokter = d.kd_dokter "
            "INNER JOIN poliklinik p ON j.kd_poli = p.kd_poli "
            "LEFT JOIN maping_dokter_dpjpvclaim m_dok ON j.kd_dokter = m_dok.kd_dokter "
            "WHERE m_poli.kd_poli_bpjs = %s AND j.hari_kerja = %s "
            "ORDER BY j.jam_mulai ASC, d.nm_dokter ASC"
        )
        return self._fetchall(sql, (kd_poli_bpjs, hari_kerja))

    def get_bpjs_mappings(self, kd_dokter: str, kd_poli: str) -> tuple[str, str]:
        """Return (kd_dokter_bpjs, kd_poli_bpjs) mapping strings, defaulting to empty string."""
        dokter_row = self._fetchone(
            "SELECT kd_dokter_bpjs FROM maping_dokter_dpjpvclaim WHERE kd_dokter = %s LIMIT 1",
            (kd_dokter,),
        )
        poli_row = self._fetchone(
            "SELECT kd_poli_bpjs FROM maping_poli_bpjs WHERE kd_poli_rs = %s LIMIT 1",
            (kd_poli,),
        )
        kd_dokter_bpjs = (
            str(dokter_row["kd_dokter_bpjs"]).strip()
            if dokter_row and dokter_row.get("kd_dokter_bpjs") is not None
            else ""
        )
        kd_poli_bpjs = (
            str(poli_row["kd_poli_bpjs"]).strip()
            if poli_row and poli_row.get("kd_poli_bpjs") is not None
            else ""
        )
        return (kd_dokter_bpjs, kd_poli_bpjs)

    def get_sent_task_ids(self, no_rawat: str) -> set[str]:
        """Return set of Task ID strings already persisted for a registration."""
        rows = self._fetchall(
            "SELECT taskid FROM referensi_mobilejkn_bpjs_taskid WHERE no_rawat = %s",
            (no_rawat,),
        )
        return {str(row["taskid"]) for row in rows if row.get("taskid") is not None}

    def get_task_ids_map(self, no_rawat_list: list[str]) -> dict[str, set[str]]:
        """Batch-fetch sent Task IDs keyed by no_rawat for UI inspection tables."""
        if not no_rawat_list:
            return {}
        unique_ids = list(dict.fromkeys(no_rawat_list))
        result: dict[str, set[str]] = {nr: set() for nr in unique_ids}
        for chunk in _chunked(unique_ids):
            placeholders = ", ".join(["%s"] * len(chunk))
            sql = (
                f"SELECT no_rawat, taskid FROM referensi_mobilejkn_bpjs_taskid "
                f"WHERE no_rawat IN ({placeholders})"
            )
            for row in self._fetchall(sql, tuple(chunk)):
                nr = row.get("no_rawat")
                tid = row.get("taskid")
                if nr is not None and tid is not None:
                    result.setdefault(str(nr), set()).add(str(tid))
        return result

    def get_common_task_inputs_map(
        self,
        *,
        need_t4: list[str],
        need_t5: list[str],
        need_resep: list[str],
    ) -> dict[str, dict[str, Any]]:
        """Batch-fetch Task 4/5/6/7 source timestamps for pending visits in bulk queries."""
        pemeriksaan_map: dict[str, str | None] = {}
        mutasi_diterima_map: dict[str, str | None] = {}
        mutasi_kembali_map: dict[str, str | None] = {}
        resep_map: dict[str, dict[str, Any] | None] = {}

        for chunk in _chunked(need_t4):
            ph4 = ", ".join(["%s"] * len(chunk))
            rows = self._fetchall(
                f"SELECT no_rawat, MIN(CONCAT(tgl_perawatan, ' ', jam_rawat)) AS waktu "
                f"FROM pemeriksaan_ralan WHERE no_rawat IN ({ph4}) GROUP BY no_rawat",
                tuple(chunk),
            )
            for row in rows:
                nr = str(row.get("no_rawat") or "").strip()
                if nr:
                    pemeriksaan_map[nr] = _clean_datetime_str(row.get("waktu"))

        for chunk in _chunked([*need_t4, *need_t5]):
            phm = ", ".join(["%s"] * len(chunk))
            rows = self._fetchall(
                f"SELECT no_rawat, "
                f"IF(CAST(diterima AS CHAR) = '0000-00-00 00:00:00', '', diterima) AS diterima, "
                f"IF(CAST(kembali AS CHAR) = '0000-00-00 00:00:00', '', kembali) AS kembali "
                f"FROM mutasi_berkas WHERE no_rawat IN ({phm})",
                tuple(chunk),
            )
            for row in rows:
                nr = str(row.get("no_rawat") or "").strip()
                if not nr:
                    continue
                if nr not in mutasi_diterima_map:
                    mutasi_diterima_map[nr] = _clean_datetime_str(row.get("diterima"))
                if nr not in mutasi_kembali_map:
                    mutasi_kembali_map[nr] = _clean_datetime_str(row.get("kembali"))

        chosen_rows: dict[str, dict[str, Any]] = {}
        for chunk in _chunked(need_resep):
            phr = ", ".join(["%s"] * len(chunk))
            rows = self._fetchall(
                "SELECT no_rawat, no_resep, "
                "IF(status = 'ralan' AND CAST(tgl_perawatan AS CHAR) <> '0000-00-00', CONCAT(tgl_perawatan, ' ', jam), '') AS tgl_jam_perawatan, "
                "IF(status = 'ralan' AND CONCAT(tgl_penyerahan, ' ', jam_penyerahan) <> '0000-00-00 00:00:00', "
                "CONCAT(tgl_penyerahan, ' ', jam_penyerahan), '') AS tgl_jam_penyerahan "
                f"FROM resep_obat WHERE no_rawat IN ({phr}) "
                "ORDER BY no_rawat ASC, (status = 'ralan') DESC, "
                "(CAST(tgl_perawatan AS CHAR) <> '0000-00-00') DESC, no_resep ASC",
                tuple(chunk),
            )
            for row in rows:
                nr = str(row.get("no_rawat") or "").strip()
                no_resep = str(row.get("no_resep") or "").strip()
                if nr and no_resep and nr not in chosen_rows:
                    chosen_rows[nr] = row

        racikan_counts: dict[str, int] = {}
        resep_nos = [str(r["no_resep"]).strip() for r in chosen_rows.values()]
        for chunk in _chunked(resep_nos):
            ph_rac = ", ".join(["%s"] * len(chunk))
            rac_rows = self._fetchall(
                f"SELECT no_resep, COUNT(no_resep) AS racikan_count "
                f"FROM resep_dokter_racikan WHERE no_resep IN ({ph_rac}) GROUP BY no_resep",
                tuple(chunk),
            )
            for rrow in rac_rows:
                no_res = str(rrow.get("no_resep") or "").strip()
                if no_res:
                    racikan_counts[no_res] = int(rrow.get("racikan_count") or 0)

        for nr, row in chosen_rows.items():
            no_resep = str(row["no_resep"]).strip()
            resep_map[nr] = {
                "no_resep": no_resep,
                "tgl_jam_perawatan": _clean_datetime_str(row.get("tgl_jam_perawatan")),
                "tgl_jam_penyerahan": _clean_datetime_str(row.get("tgl_jam_penyerahan")),
                "is_racikan": racikan_counts.get(no_resep, 0) > 0,
            }

        return {
            "pemeriksaan_ralan": pemeriksaan_map,
            "mutasi_diterima": mutasi_diterima_map,
            "mutasi_kembali": mutasi_kembali_map,
            "resep_obat": resep_map,
        }

    def get_clinical_activity_map(self, no_rawat_list: list[str]) -> dict[str, dict[str, int]]:
        """Batch-fetch outpatient clinical activity counts keyed by ``no_rawat``."""
        if not no_rawat_list:
            return {}
        unique_ids = list(dict.fromkeys(no_rawat_list))
        result: dict[str, dict[str, int]] = {
            nr: {
                "soap": 0,
                "tindakan": 0,
                "resep": 0,
                "lab": 0,
                "rad": 0,
                "nota": 0,
            }
            for nr in unique_ids
        }

        sources: tuple[tuple[str, str], ...] = (
            ("pemeriksaan_ralan", "soap"),
            ("rawat_jl_dr", "tindakan"),
            ("rawat_jl_pr", "tindakan"),
            ("rawat_jl_drpr", "tindakan"),
            ("resep_obat", "resep"),
            ("permintaan_lab", "lab"),
            ("permintaan_radiologi", "rad"),
            ("nota_jalan", "nota"),
        )
        for chunk in _chunked(unique_ids):
            placeholders = ", ".join(["%s"] * len(chunk))
            params = tuple(chunk)
            for table, bucket in sources:
                sql = (
                    f"SELECT no_rawat, COUNT(*) AS cnt FROM {table} "
                    f"WHERE no_rawat IN ({placeholders}) GROUP BY no_rawat"
                )
                try:
                    rows = self._fetchall(sql, params)
                except pymysql.err.ProgrammingError:
                    continue
                for row in rows:
                    nr = row.get("no_rawat")
                    if nr is None:
                        continue
                    key = str(nr)
                    if key in result:
                        result[key][bucket] += int(row.get("cnt") or 0)
        return result

    def insert_task_id(self, no_rawat: str, task_id: str, waktu_str: str) -> bool:
        """Persist a Task ID timestamp, returning False on duplicate/integrity error."""
        sql = "INSERT INTO referensi_mobilejkn_bpjs_taskid (no_rawat, taskid, waktu) VALUES (%s, %s, %s)"
        try:
            self._execute(sql, (no_rawat, task_id, waktu_str))
            return True
        except pymysql.IntegrityError:
            return False

    def get_pemeriksaan_ralan_time(self, no_rawat: str) -> str | None:
        """Return first outpatient SOAP examination timestamp for Task 4."""
        sql = (
            "SELECT CONCAT(tgl_perawatan, ' ', jam_rawat) AS waktu "
            "FROM pemeriksaan_ralan "
            "WHERE no_rawat = %s "
            "ORDER BY tgl_perawatan ASC, jam_rawat ASC "
            "LIMIT 1"
        )
        row = self._fetchone(sql, (no_rawat,))
        return _clean_datetime_str(row.get("waktu") if row else None)

    def get_mutasi_berkas_diterima(self, no_rawat: str) -> str | None:
        """Return file-received timestamp from mutasi_berkas as Task 4 fallback."""
        sql = (
            "SELECT IF(CAST(diterima AS CHAR) = '0000-00-00 00:00:00', '', diterima) AS waktu "
            "FROM mutasi_berkas "
            "WHERE no_rawat = %s "
            "LIMIT 1"
        )
        row = self._fetchone(sql, (no_rawat,))
        return _clean_datetime_str(row.get("waktu") if row else None)

    def get_mutasi_berkas_kembali(self, no_rawat: str) -> str | None:
        """Return file-returned timestamp from mutasi_berkas for Task 5."""
        sql = (
            "SELECT IF(CAST(kembali AS CHAR) = '0000-00-00 00:00:00', '', kembali) AS waktu "
            "FROM mutasi_berkas "
            "WHERE no_rawat = %s "
            "LIMIT 1"
        )
        row = self._fetchone(sql, (no_rawat,))
        return _clean_datetime_str(row.get("waktu") if row else None)

    def get_reg_periksa_status_now(self, no_rawat: str, status: str) -> str | None:
        """Return DB NOW() timestamp if reg_periksa matches the given status."""
        sql = (
            "SELECT NOW() AS waktu "
            "FROM reg_periksa "
            "WHERE stts = %s AND no_rawat = %s "
            "LIMIT 1"
        )
        row = self._fetchone(sql, (status, no_rawat))
        return _clean_datetime_str(row.get("waktu") if row else None)

    def _has_racikan(self, no_resep: str) -> bool:
        count_row = self._fetchone(
            "SELECT COUNT(no_resep) AS racikan_count "
            "FROM resep_dokter_racikan "
            "WHERE no_resep = %s",
            (no_resep,),
        )
        if not count_row:
            return False
        raw_count = count_row.get("racikan_count")
        if raw_count is None:
            raw_count = next(iter(count_row.values()))
        return int(raw_count or 0) > 0

    def get_resep_obat_info(self, no_rawat: str) -> dict[str, Any] | None:
        """Return prescription metadata and racikan flag for pharmacy queue & Task 6/7."""
        sql = (
            "SELECT "
            "no_resep, "
            "IF(status = 'ralan' AND CAST(tgl_perawatan AS CHAR) <> '0000-00-00', CONCAT(tgl_perawatan, ' ', jam), '') AS tgl_jam_perawatan, "
            "IF(status = 'ralan' AND CONCAT(tgl_penyerahan, ' ', jam_penyerahan) <> '0000-00-00 00:00:00', "
            "CONCAT(tgl_penyerahan, ' ', jam_penyerahan), '') AS tgl_jam_penyerahan "
            "FROM resep_obat "
            "WHERE no_rawat = %s "
            "ORDER BY (status = 'ralan') DESC, (CAST(tgl_perawatan AS CHAR) <> '0000-00-00') DESC, no_resep ASC "
            "LIMIT 1"
        )
        row = self._fetchone(sql, (no_rawat,))
        if not row or not row.get("no_resep"):
            return None

        no_resep = str(row["no_resep"]).strip()
        if not no_resep:
            return None

        return {
            "no_resep": no_resep,
            "tgl_jam_perawatan": _clean_datetime_str(row.get("tgl_jam_perawatan")),
            "tgl_jam_penyerahan": _clean_datetime_str(row.get("tgl_jam_penyerahan")),
            "is_racikan": self._has_racikan(no_resep),
        }

    def get_db_now(self) -> datetime:
        """Return current database server timestamp."""
        row = self._fetchone("SELECT NOW() AS now_dt")
        if row and row.get("now_dt") is not None:
            raw = row["now_dt"]
            if isinstance(raw, datetime):
                return raw
            return datetime.strptime(str(raw).strip(), "%Y-%m-%d %H:%M:%S")
        return datetime.now()

    def _count_mapped(self, sql: str) -> int:
        row = self._fetchone(sql)
        if not row:
            return 0
        raw_count = row.get("cnt")
        if raw_count is None:
            raw_count = next(iter(row.values()), 0)
        return int(raw_count or 0)

    def check_mapping_diagnostics(self, target_date: date | None = None) -> dict[str, Any]:
        """Inspect BPJS payment code, poli/doctor mappings, and today's jadwal completeness."""
        kode_bpjs = self.get_kode_bpjs()
        db_now = self.get_db_now()
        query_date = target_date or db_now.date()
        hari_kerja = indonesian_day_name(datetime.combine(query_date, db_now.time()))

        mapped_poli_count = self._count_mapped(
            "SELECT COUNT(*) AS cnt FROM maping_poli_bpjs "
            "WHERE kd_poli_bpjs IS NOT NULL AND TRIM(kd_poli_bpjs) <> ''"
        )
        mapped_dokter_count = self._count_mapped(
            "SELECT COUNT(*) AS cnt FROM maping_dokter_dpjpvclaim "
            "WHERE kd_dokter_bpjs IS NOT NULL AND TRIM(kd_dokter_bpjs) <> ''"
        )

        unmapped_poli = self._fetchall(
            "SELECT DISTINCT j.kd_poli, p.nm_poli "
            "FROM jadwal j "
            "INNER JOIN poliklinik p ON j.kd_poli = p.kd_poli "
            "LEFT JOIN maping_poli_bpjs m ON j.kd_poli = m.kd_poli_rs "
            "WHERE j.hari_kerja = %s "
            "AND (m.kd_poli_bpjs IS NULL OR TRIM(m.kd_poli_bpjs) = '') "
            "ORDER BY j.kd_poli",
            (hari_kerja,),
        )
        unmapped_dokter = self._fetchall(
            "SELECT DISTINCT j.kd_dokter, d.nm_dokter "
            "FROM jadwal j "
            "INNER JOIN dokter d ON j.kd_dokter = d.kd_dokter "
            "LEFT JOIN maping_dokter_dpjpvclaim m ON j.kd_dokter = m.kd_dokter "
            "WHERE j.hari_kerja = %s "
            "AND (m.kd_dokter_bpjs IS NULL OR TRIM(m.kd_dokter_bpjs) = '') "
            "ORDER BY j.kd_dokter",
            (hari_kerja,),
        )
        missing_jadwal = self._fetchall(
            "SELECT DISTINCT r.kd_dokter, d.nm_dokter, r.kd_poli, p.nm_poli "
            "FROM reg_periksa r "
            "INNER JOIN dokter d ON r.kd_dokter = d.kd_dokter "
            "INNER JOIN poliklinik p ON r.kd_poli = p.kd_poli "
            "LEFT JOIN jadwal j "
            "ON j.hari_kerja = %s AND j.kd_dokter = r.kd_dokter AND j.kd_poli = r.kd_poli "
            "WHERE r.tgl_registrasi = %s "
            "AND j.kd_dokter IS NULL "
            "ORDER BY r.kd_poli, r.kd_dokter",
            (hari_kerja, query_date.isoformat()),
        )

        return {
            "kode_bpjs": kode_bpjs,
            "hari_kerja": hari_kerja,
            "tanggal": query_date.isoformat(),
            "mapped_poli_count": mapped_poli_count,
            "mapped_dokter_count": mapped_dokter_count,
            "unmapped_poli": unmapped_poli,
            "unmapped_dokter": unmapped_dokter,
            "missing_jadwal": missing_jadwal,
        }

    def _optional_fetchone(
        self,
        sql: str,
        params: tuple[Any, ...],
        source_name: str,
        unavailable: list[str],
    ) -> dict[str, Any] | None:
        try:
            return self._fetchone(sql, params)
        except pymysql.err.ProgrammingError:
            unavailable.append(source_name)
            return None

    def _fetch_clinical_range(
        self,
        table: str,
        no_rawat: str,
        unavailable: list[str],
    ) -> dict[str, Any] | None:
        sql = (
            f"SELECT "
            f"MIN(CONCAT(tgl_perawatan, ' ', jam_rawat)) AS first_ts, "
            f"MAX(CONCAT(tgl_perawatan, ' ', jam_rawat)) AS last_ts, "
            f"COUNT(*) AS total "
            f"FROM {table} WHERE no_rawat = %s"
        )
        row = self._optional_fetchone(sql, (no_rawat,), table, unavailable)
        if not row:
            return None
        return {
            "first_ts": _clean_datetime_str(row.get("first_ts")),
            "last_ts": _clean_datetime_str(row.get("last_ts")),
            "total": int(row.get("total") or 0),
        }

    def _fetch_support_order_range(
        self,
        table: str,
        no_rawat: str,
        unavailable: list[str],
    ) -> dict[str, Any] | None:
        sql = (
            f"SELECT "
            f"MIN(IF(CAST(tgl_permintaan AS CHAR) <> '0000-00-00', CONCAT(tgl_permintaan, ' ', jam_permintaan), '')) AS first_ts, "
            f"MAX(IF(CAST(tgl_hasil AS CHAR) <> '0000-00-00', CONCAT(tgl_hasil, ' ', jam_hasil), '')) AS last_hasil_ts, "
            f"COUNT(*) AS total "
            f"FROM {table} WHERE no_rawat = %s"
        )
        row = self._optional_fetchone(sql, (no_rawat,), table, unavailable)
        if not row:
            return None
        return {
            "first_ts": _clean_datetime_str(row.get("first_ts")),
            "last_hasil_ts": _clean_datetime_str(row.get("last_hasil_ts")),
            "total": int(row.get("total") or 0),
        }

    def _fetch_resep_timeline(self, no_rawat: str) -> dict[str, Any] | None:
        sql_with_peresepan = (
            "SELECT "
            "no_resep, status, "
            "IF(CAST(tgl_peresepan AS CHAR) <> '0000-00-00', CONCAT(tgl_peresepan, ' ', jam_peresepan), '') AS peresepan_ts, "
            "IF(CAST(tgl_perawatan AS CHAR) <> '0000-00-00', CONCAT(tgl_perawatan, ' ', jam), '') AS perawatan_ts, "
            "IF(CONCAT(tgl_penyerahan, ' ', jam_penyerahan) <> '0000-00-00 00:00:00', "
            "CONCAT(tgl_penyerahan, ' ', jam_penyerahan), '') AS penyerahan_ts "
            "FROM resep_obat WHERE no_rawat = %s "
            "ORDER BY (status = 'ralan') DESC, (CAST(tgl_perawatan AS CHAR) <> '0000-00-00') DESC, no_resep ASC LIMIT 1"
        )
        try:
            row = self._fetchone(sql_with_peresepan, (no_rawat,))
        except pymysql.err.ProgrammingError:
            sql_fallback = (
                "SELECT "
                "no_resep, status, "
                "IF(CAST(tgl_perawatan AS CHAR) <> '0000-00-00', CONCAT(tgl_perawatan, ' ', jam), '') AS perawatan_ts, "
                "IF(CONCAT(tgl_penyerahan, ' ', jam_penyerahan) <> '0000-00-00 00:00:00', "
                "CONCAT(tgl_penyerahan, ' ', jam_penyerahan), '') AS penyerahan_ts "
                "FROM resep_obat WHERE no_rawat = %s "
                "ORDER BY (status = 'ralan') DESC, (CAST(tgl_perawatan AS CHAR) <> '0000-00-00') DESC, no_resep ASC LIMIT 1"
            )
            row = self._fetchone(sql_fallback, (no_rawat,))

        if not row or not row.get("no_resep"):
            return None

        no_resep = str(row["no_resep"]).strip()
        if not no_resep:
            return None

        return {
            "no_resep": no_resep,
            "status": str(row.get("status") or "ralan").strip(),
            "peresepan_ts": _clean_datetime_str(row.get("peresepan_ts")),
            "perawatan_ts": _clean_datetime_str(row.get("perawatan_ts")),
            "penyerahan_ts": _clean_datetime_str(row.get("penyerahan_ts")),
            "is_racikan": self._has_racikan(no_resep),
        }

    def get_service_timeline_raw(self, no_rawat: str) -> dict[str, Any]:
        """Collect read-only clinical and queue timestamps for ``no_rawat`` across Khanza tables."""
        unavailable: list[str] = []

        reg_row = self._fetchone(
            "SELECT no_rawat, tgl_registrasi, jam_reg, stts, kd_pj "
            "FROM reg_periksa WHERE no_rawat = %s LIMIT 1",
            (no_rawat,),
        )
        mobile_jkn = self._optional_fetchone(
            "SELECT nobooking, validasi, status "
            "FROM referensi_mobilejkn_bpjs WHERE no_rawat = %s LIMIT 1",
            (no_rawat,),
            "referensi_mobilejkn_bpjs",
            unavailable,
        )
        if mobile_jkn is not None:
            mobile_jkn["validasi"] = _clean_datetime_str(mobile_jkn.get("validasi"))

        sent_rows = self._fetchall(
            "SELECT taskid, waktu FROM referensi_mobilejkn_bpjs_taskid "
            "WHERE no_rawat = %s ORDER BY CAST(taskid AS UNSIGNED) ASC",
            (no_rawat,),
        )
        sent_tasks = [
            {
                "taskid": str(r.get("taskid") or "").strip(),
                "waktu": _clean_datetime_str(r.get("waktu")) or str(r.get("waktu") or "").strip(),
            }
            for r in sent_rows
        ]

        mutasi_row = self._optional_fetchone(
            "SELECT dikirim, diterima, kembali FROM mutasi_berkas WHERE no_rawat = %s LIMIT 1",
            (no_rawat,),
            "mutasi_berkas",
            unavailable,
        )
        mutasi_berkas = (
            {
                "dikirim": _clean_datetime_str(mutasi_row.get("dikirim")),
                "diterima": _clean_datetime_str(mutasi_row.get("diterima")),
                "kembali": _clean_datetime_str(mutasi_row.get("kembali")),
            }
            if mutasi_row is not None
            else None
        )

        return {
            "reg_periksa": reg_row,
            "mobile_jkn": mobile_jkn,
            "sent_tasks": sent_tasks,
            "mutasi_berkas": mutasi_berkas,
            "pemeriksaan_ralan": self._fetch_clinical_range("pemeriksaan_ralan", no_rawat, unavailable),
            "rawat_jl_dr": self._fetch_clinical_range("rawat_jl_dr", no_rawat, unavailable),
            "rawat_jl_pr": self._fetch_clinical_range("rawat_jl_pr", no_rawat, unavailable),
            "rawat_jl_drpr": self._fetch_clinical_range("rawat_jl_drpr", no_rawat, unavailable),
            "permintaan_lab": self._fetch_support_order_range("permintaan_lab", no_rawat, unavailable),
            "permintaan_radiologi": self._fetch_support_order_range("permintaan_radiologi", no_rawat, unavailable),
            "resep_obat": self._fetch_resep_timeline(no_rawat),
            "unavailable_sources": unavailable,
        }

    def get_manual_task_context(self, no_rawat: str) -> dict[str, Any]:
        """Collect timeline snapshot plus registration/schedule metadata for manual task recovery."""
        raw_data = self.get_service_timeline_raw(no_rawat)
        reg_detail = self._fetchone(
            "SELECT r.no_reg, r.no_rawat, r.tgl_registrasi, r.jam_reg, r.kd_dokter, "
            "r.kd_poli, r.stts_daftar, r.no_rkm_medis, r.kd_pj, r.stts, "
            "p.nm_pasien, d.nm_dokter, pol.nm_poli "
            "FROM reg_periksa r "
            "LEFT JOIN pasien p ON r.no_rkm_medis = p.no_rkm_medis "
            "LEFT JOIN dokter d ON r.kd_dokter = d.kd_dokter "
            "LEFT JOIN poliklinik pol ON r.kd_poli = pol.kd_poli "
            "WHERE r.no_rawat = %s LIMIT 1",
            (no_rawat,),
        )
        jadwal: dict[str, Any] | None = None
        bpjs_mappings = ("", "")
        kode_bpjs = self.get_kode_bpjs()
        if reg_detail:
            tgl_str = str(reg_detail.get("tgl_registrasi") or "").strip()
            jam_str = str(reg_detail.get("jam_reg") or "00:00:00").strip()
            try:
                reg_dt = datetime.strptime(f"{tgl_str} {jam_str[:8]}", "%Y-%m-%d %H:%M:%S")
                hari_kerja = indonesian_day_name(reg_dt)
            except ValueError:
                hari_kerja = indonesian_day_name(self.get_db_now())
            kd_dokter = str(reg_detail.get("kd_dokter") or "").strip()
            kd_poli = str(reg_detail.get("kd_poli") or "").strip()
            if kd_dokter and kd_poli:
                jadwal = self.get_doctor_schedule(hari_kerja, kd_dokter, kd_poli)
                bpjs_mappings = self.get_bpjs_mappings(kd_dokter, kd_poli)

        resep_raw = raw_data.get("resep_obat")
        resep_info: dict[str, Any] | None = None
        if isinstance(resep_raw, dict) and resep_raw.get("no_resep"):
            is_ralan = str(resep_raw.get("status") or "").strip().lower() == "ralan"
            resep_info = {
                "no_resep": resep_raw["no_resep"],
                "tgl_jam_perawatan": resep_raw.get("perawatan_ts") if is_ralan else None,
                "tgl_jam_penyerahan": resep_raw.get("penyerahan_ts") if is_ralan else None,
                "is_racikan": bool(resep_raw.get("is_racikan")),
            }
        return {
            "raw_data": raw_data,
            "reg_detail": reg_detail,
            "jadwal": jadwal,
            "bpjs_mappings": bpjs_mappings,
            "kode_bpjs": kode_bpjs,
            "resep_info": resep_info,
        }


def format_mapping_diagnostics(diag: dict[str, Any]) -> tuple[bool, str, str]:
    """Format mapping diagnostics into ``(ok, short_status, multiline_detail)``."""
    kode_bpjs = str(diag.get("kode_bpjs") or "").strip()
    hari_kerja = str(diag.get("hari_kerja") or "-")
    tanggal = str(diag.get("tanggal") or "-")
    mapped_poli = int(diag.get("mapped_poli_count") or 0)
    mapped_dokter = int(diag.get("mapped_dokter_count") or 0)
    unmapped_poli: list[dict[str, Any]] = list(diag.get("unmapped_poli") or [])
    unmapped_dokter: list[dict[str, Any]] = list(diag.get("unmapped_dokter") or [])
    missing_jadwal: list[dict[str, Any]] = list(diag.get("missing_jadwal") or [])

    issues: list[str] = []
    if not kode_bpjs:
        issues.append("password_asuransi.kd_pj (kode BPJS) belum diisi")
    if unmapped_poli:
        issues.append(f"{len(unmapped_poli)} poli jadwal {hari_kerja} belum dimapping")
    if unmapped_dokter:
        issues.append(f"{len(unmapped_dokter)} dokter jadwal {hari_kerja} belum dimapping")
    if missing_jadwal:
        issues.append(f"{len(missing_jadwal)} dokter/poli registrasi {tanggal} belum punya jadwal {hari_kerja}")

    lines = [
        f"Tanggal / Hari: {tanggal} ({hari_kerja})",
        f"Kode Bayar BPJS (password_asuransi): {kode_bpjs or '[KOSONG]'}",
        f"Total Mapping Tersimpan: {mapped_poli} Poli, {mapped_dokter} Dokter",
    ]
    if unmapped_poli:
        lines.append("Poli belum dimapping (maping_poli_bpjs):")
        lines.extend(f"  - {r.get('kd_poli')}: {r.get('nm_poli')}" for r in unmapped_poli)
    if unmapped_dokter:
        lines.append("Dokter belum dimapping (maping_dokter_dpjpvclaim):")
        lines.extend(f"  - {r.get('kd_dokter')}: {r.get('nm_dokter')}" for r in unmapped_dokter)
    if missing_jadwal:
        lines.append(f"Registrasi {tanggal} tanpa jadwal {hari_kerja} (tabel jadwal):")
        lines.extend(
            f"  - Poli {r.get('kd_poli')} ({r.get('nm_poli')}) / Dokter {r.get('kd_dokter')} ({r.get('nm_dokter')})"
            for r in missing_jadwal
        )

    ok = len(issues) == 0
    if ok:
        short = f"Mapping DB lengkap ({mapped_poli} poli, {mapped_dokter} dokter, kd_pj={kode_bpjs})."
    else:
        short = "; ".join(issues) + "."
    return (ok, short, "\n".join(lines))
