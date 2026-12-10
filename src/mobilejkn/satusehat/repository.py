"""MySQL/MariaDB repository queries for Kemenkes Satu Sehat core FHIR sync."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date, datetime
from typing import Any

import pymysql

from mobilejkn.db.connection import DatabaseManager


@dataclass(frozen=True)
class VitalSignSpec:
    """Table-driven specification for vital sign FHIR Observation sync."""

    key: str
    label: str
    source_column: str
    target_table: str
    system: str
    code: str
    display: str
    category_code: str = "vital-signs"
    category_display: str = "Vital Signs"
    unit_display: str | None = None
    unit_code: str | None = None
    include_ranap: bool = True
    kind: str = "quantity"  # quantity | tensi | kesadaran


TTV_SPECS: tuple[VitalSignSpec, ...] = (
    VitalSignSpec(
        key="suhu",
        label="Suhu Badan",
        source_column="suhu_tubuh",
        target_table="satu_sehat_observationttvsuhu",
        system="http://loinc.org",
        code="8310-5",
        display="Body temperature",
        unit_display="degree Celsius",
        unit_code="Cel",
    ),
    VitalSignSpec(
        key="respirasi",
        label="Respirasi",
        source_column="respirasi",
        target_table="satu_sehat_observationttvrespirasi",
        system="http://loinc.org",
        code="9279-1",
        display="Respiratory rate",
        unit_display="breaths/minute",
        unit_code="/min",
    ),
    VitalSignSpec(
        key="nadi",
        label="Nadi",
        source_column="nadi",
        target_table="satu_sehat_observationttvnadi",
        system="http://loinc.org",
        code="8867-4",
        display="Heart rate",
        unit_display="beats/minute",
        unit_code="/min",
    ),
    VitalSignSpec(
        key="spo2",
        label="SpO2",
        source_column="spo2",
        target_table="satu_sehat_observationttvspo2",
        system="http://loinc.org",
        code="59408-5",
        display="Oxygen saturation",
        unit_display="percent saturation",
        unit_code="%",
    ),
    VitalSignSpec(
        key="gcs",
        label="GCS",
        source_column="gcs",
        target_table="satu_sehat_observationttvgcs",
        system="http://loinc.org",
        code="9269-2",
        display="Glasgow coma score total",
        unit_display=None,
        unit_code="{score}",
    ),
    VitalSignSpec(
        key="kesadaran",
        label="Kesadaran",
        source_column="kesadaran",
        target_table="satu_sehat_observationttvkesadaran",
        system="http://snomed.info/sct",
        code="1104441000000107",
        display="ACVPU (Alert Confusion Voice Pain Unresponsive) scale score",
        category_code="exam",
        category_display="Exam",
        kind="kesadaran",
    ),
    VitalSignSpec(
        key="tensi",
        label="Tensi",
        source_column="tensi",
        target_table="satu_sehat_observationttvtensi",
        system="http://loinc.org",
        code="35094-2",
        display="Blood pressure panel",
        unit_display="mmHg",
        unit_code="mm[Hg]",
        kind="tensi",
    ),
    VitalSignSpec(
        key="tb",
        label="Tinggi Badan",
        source_column="tinggi",
        target_table="satu_sehat_observationttvtb",
        system="http://loinc.org",
        code="8302-2",
        display="Body height",
        unit_display="centimeter",
        unit_code="cm",
    ),
    VitalSignSpec(
        key="bb",
        label="Berat Badan",
        source_column="berat",
        target_table="satu_sehat_observationttvbb",
        system="http://loinc.org",
        code="29463-7",
        display="Body Weight",
        unit_display="kilogram",
        unit_code="kg",
    ),
    VitalSignSpec(
        key="lp",
        label="Lingkar Perut",
        source_column="lingkar_perut",
        target_table="satu_sehat_observationttvlp",
        system="http://loinc.org",
        code="8280-0",
        display="Waist Circumference at umbilicus by Tape measure",
        unit_display="centimeter",
        unit_code="cm",
        include_ranap=False,
    ),
)


class SatuSehatRepository:
    """Dedicated Khanza SQL repository for Kemenkes Satu Sehat Stage-1 sync."""

    def __init__(self, db: DatabaseManager) -> None:
        self._db = db

    @contextmanager
    def _cursor(self) -> Iterator[Any]:
        session_cursor = getattr(self._db, "session_cursor", None)
        if callable(session_cursor):
            with session_cursor() as cursor:
                yield cursor
            return
        conn = self._db.get_connection()
        with conn.cursor() as cursor:
            yield cursor

    def _fetchall_safe(
        self,
        sql: str,
        params: tuple[Any, ...],
        unavailable: list[str],
        source_label: str,
    ) -> list[dict[str, Any]]:
        try:
            with self._cursor() as cursor:
                cursor.execute(sql, params)
                return [dict(r) for r in cursor.fetchall()]
        except pymysql.err.ProgrammingError:
            if source_label not in unavailable:
                unavailable.append(source_label)
            return []

    def _execute(self, sql: str, params: tuple[Any, ...]) -> int:
        with self._cursor() as cursor:
            return int(cursor.execute(sql, params))

    def _count_safe(
        self, sql: str, params: tuple[Any, ...] = ()
    ) -> int | None:
        try:
            with self._cursor() as cursor:
                cursor.execute(sql, params)
                row = cursor.fetchone()
                if not row:
                    return 0
                val = row.get("cnt") if isinstance(row, dict) else row[0]
                return int(val or 0)
        except pymysql.err.ProgrammingError:
            return None

    # --- Encounter ---

    def get_encounters(
        self,
        tgl1: date,
        tgl2: date,
        *,
        radiology_only: bool = False,
        unavailable: list[str] | None = None,
    ) -> list[dict[str, Any]]:
        """Fetch visits eligible for Satu Sehat Encounter POST or finish PUT."""
        unavail = unavailable if unavailable is not None else []
        rad_join = (
            "INNER JOIN permintaan_radiologi pr ON pr.no_rawat = r.no_rawat "
            if radiology_only
            else ""
        )
        where_extra = "" if radiology_only else "r.status_bayar = 'Sudah Bayar' AND "
        group_by = "GROUP BY r.no_rawat " if radiology_only else ""
        sql = (
            "SELECT r.tgl_registrasi, r.jam_reg, r.no_rawat, r.kd_poli, r.status_lanjut, "
            "p.nm_pasien, p.no_ktp, pg.nama AS nm_dokter, pg.no_ktp AS ktp_dokter, "
            "pol.nm_poli, map_lok.id_lokasi_satusehat, "
            "IFNULL(sse.id_encounter, '') AS id_encounter "
            "FROM reg_periksa r "
            "INNER JOIN pasien p ON r.no_rkm_medis = p.no_rkm_medis "
            "INNER JOIN pegawai pg ON pg.nik = r.kd_dokter "
            "INNER JOIN poliklinik pol ON r.kd_poli = pol.kd_poli "
            "INNER JOIN satu_sehat_mapping_lokasi_ralan map_lok ON map_lok.kd_poli = pol.kd_poli "
            "LEFT JOIN satu_sehat_encounter sse ON sse.no_rawat = r.no_rawat "
            f"{rad_join}"
            f"WHERE {where_extra}r.tgl_registrasi BETWEEN %s AND %s "
            f"{group_by}"
            "ORDER BY r.tgl_registrasi, r.jam_reg"
        )
        return self._fetchall_safe(
            sql, (tgl1.isoformat(), tgl2.isoformat()), unavail, "satu_sehat_encounter"
        )

    def save_encounter(self, no_rawat: str, id_encounter: str) -> int:
        return self._execute(
            "INSERT INTO satu_sehat_encounter (no_rawat, id_encounter) VALUES (%s, %s) "
            "ON DUPLICATE KEY UPDATE id_encounter = VALUES(id_encounter)",
            (no_rawat, id_encounter),
        )

    # --- Condition ---

    def get_pending_conditions(
        self, tgl1: date, tgl2: date, *, unavailable: list[str] | None = None
    ) -> list[dict[str, Any]]:
        unavail = unavailable if unavailable is not None else []
        sql = (
            "SELECT r.tgl_registrasi, r.jam_reg, r.no_rawat, r.status_lanjut, "
            "p.nm_pasien, p.no_ktp, sse.id_encounter, "
            "dp.kd_penyakit, dp.status AS status_diagnosa, py.nm_penyakit "
            "FROM reg_periksa r "
            "INNER JOIN pasien p ON r.no_rkm_medis = p.no_rkm_medis "
            "INNER JOIN satu_sehat_encounter sse ON sse.no_rawat = r.no_rawat "
            "INNER JOIN diagnosa_pasien dp ON dp.no_rawat = r.no_rawat "
            "INNER JOIN penyakit py ON dp.kd_penyakit = py.kd_penyakit "
            "LEFT JOIN satu_sehat_condition ssc ON ssc.no_rawat = dp.no_rawat "
            "AND ssc.kd_penyakit = dp.kd_penyakit AND ssc.status = dp.status "
            "WHERE r.tgl_registrasi BETWEEN %s AND %s "
            "AND (ssc.id_condition IS NULL OR ssc.id_condition = '')"
        )
        return self._fetchall_safe(
            sql, (tgl1.isoformat(), tgl2.isoformat()), unavail, "satu_sehat_condition"
        )

    def save_condition(
        self, no_rawat: str, kd_penyakit: str, status: str, id_condition: str
    ) -> int:
        return self._execute(
            "INSERT INTO satu_sehat_condition (no_rawat, kd_penyakit, status, id_condition) "
            "VALUES (%s, %s, %s, %s) ON DUPLICATE KEY UPDATE id_condition = VALUES(id_condition)",
            (no_rawat, kd_penyakit, status, id_condition),
        )

    # --- Observation TTV ---

    def get_pending_vital_observations(
        self,
        spec: VitalSignSpec,
        status_lanjut: str,
        tgl1: date,
        tgl2: date,
        *,
        unavailable: list[str] | None = None,
    ) -> list[dict[str, Any]]:
        unavail = unavailable if unavailable is not None else []
        src_table = "pemeriksaan_ralan" if status_lanjut == "Ralan" else "pemeriksaan_ranap"
        sql = (
            f"SELECT r.no_rawat, p.nm_pasien, p.no_ktp, sse.id_encounter, "
            f"pg.no_ktp AS ktp_praktisi, src.tgl_perawatan, src.jam_rawat, "
            f"src.{spec.source_column} AS vital_value "
            f"FROM reg_periksa r "
            f"INNER JOIN pasien p ON r.no_rkm_medis = p.no_rkm_medis "
            f"INNER JOIN satu_sehat_encounter sse ON sse.no_rawat = r.no_rawat "
            f"INNER JOIN {src_table} src ON src.no_rawat = r.no_rawat "
            f"INNER JOIN pegawai pg ON src.nip = pg.nik "
            f"LEFT JOIN {spec.target_table} tgt ON tgt.no_rawat = src.no_rawat "
            f"AND tgt.tgl_perawatan = src.tgl_perawatan AND tgt.jam_rawat = src.jam_rawat "
            f"AND tgt.status = %s "
            f"WHERE src.{spec.source_column} <> '' AND r.tgl_registrasi BETWEEN %s AND %s "
            f"AND (tgt.id_observation IS NULL OR tgt.id_observation = '')"
        )
        return self._fetchall_safe(
            sql,
            (status_lanjut, tgl1.isoformat(), tgl2.isoformat()),
            unavail,
            spec.target_table,
        )

    def save_vital_observation(
        self,
        target_table: str,
        no_rawat: str,
        tgl_perawatan: str,
        jam_rawat: str,
        status: str,
        id_observation: str,
    ) -> int:
        return self._execute(
            f"INSERT INTO {target_table} "
            "(no_rawat, tgl_perawatan, jam_rawat, status, id_observation) "
            "VALUES (%s, %s, %s, %s, %s) "
            "ON DUPLICATE KEY UPDATE id_observation = VALUES(id_observation)",
            (no_rawat, tgl_perawatan, jam_rawat, status, id_observation),
        )

    # --- Procedure ---

    def get_pending_procedures(
        self, tgl1: date, tgl2: date, *, unavailable: list[str] | None = None
    ) -> list[dict[str, Any]]:
        unavail = unavailable if unavailable is not None else []
        sql = (
            "SELECT r.tgl_registrasi, r.jam_reg, r.no_rawat, r.status_lanjut, "
            "p.nm_pasien, p.no_ktp, sse.id_encounter, "
            "pp.kode, pp.status AS status_prosedur, icd9.deskripsi_panjang "
            "FROM reg_periksa r "
            "INNER JOIN pasien p ON r.no_rkm_medis = p.no_rkm_medis "
            "INNER JOIN satu_sehat_encounter sse ON sse.no_rawat = r.no_rawat "
            "INNER JOIN prosedur_pasien pp ON pp.no_rawat = r.no_rawat "
            "INNER JOIN icd9 ON pp.kode = icd9.kode "
            "LEFT JOIN satu_sehat_procedure ssp ON ssp.no_rawat = pp.no_rawat "
            "AND ssp.kode = pp.kode AND ssp.status = pp.status "
            "WHERE r.tgl_registrasi BETWEEN %s AND %s "
            "AND (ssp.id_procedure IS NULL OR ssp.id_procedure = '')"
        )
        return self._fetchall_safe(
            sql, (tgl1.isoformat(), tgl2.isoformat()), unavail, "satu_sehat_procedure"
        )

    def save_procedure(
        self, no_rawat: str, kode: str, status: str, id_procedure: str
    ) -> int:
        return self._execute(
            "INSERT INTO satu_sehat_procedure (no_rawat, kode, status, id_procedure) "
            "VALUES (%s, %s, %s, %s) ON DUPLICATE KEY UPDATE id_procedure = VALUES(id_procedure)",
            (no_rawat, kode, status, id_procedure),
        )

    # --- Immunization (Vaksin) ---

    def get_pending_immunizations(
        self, tgl1: date, tgl2: date, *, unavailable: list[str] | None = None
    ) -> list[dict[str, Any]]:
        unavail = unavailable if unavailable is not None else []
        sql = (
            "SELECT r.no_rawat, p.no_ktp, sse.id_encounter, "
            "smv.vaksin_code, smv.vaksin_system, smv.kode_brng, smv.vaksin_display, "
            "smv.route_code, smv.route_system, smv.route_display, "
            "smv.dose_quantity_code, smv.dose_quantity_system, smv.dose_quantity_unit, "
            "dpo.no_batch, dpo.no_faktur, dpo.tgl_perawatan, dpo.jam, dpo.jml, "
            "ap.aturan, map_lok.id_lokasi_satusehat, pol.nm_poli, pg.no_ktp AS ktp_praktisi, "
            "IFNULL(db.tgl_kadaluarsa, '') AS tgl_kadaluarsa "
            "FROM reg_periksa r "
            "INNER JOIN pasien p ON r.no_rkm_medis = p.no_rkm_medis "
            "INNER JOIN satu_sehat_encounter sse ON sse.no_rawat = r.no_rawat "
            "INNER JOIN detail_pemberian_obat dpo ON dpo.no_rawat = r.no_rawat "
            "INNER JOIN satu_sehat_mapping_vaksin smv ON smv.kode_brng = dpo.kode_brng "
            "INNER JOIN aturan_pakai ap ON ap.tgl_perawatan = dpo.tgl_perawatan "
            "AND ap.jam = dpo.jam AND ap.no_rawat = dpo.no_rawat AND ap.kode_brng = dpo.kode_brng "
            "INNER JOIN satu_sehat_mapping_lokasi_ralan map_lok ON map_lok.kd_poli = r.kd_poli "
            "INNER JOIN poliklinik pol ON pol.kd_poli = map_lok.kd_poli "
            "INNER JOIN pegawai pg ON r.kd_dokter = pg.nik "
            "LEFT JOIN data_batch db ON db.no_batch = dpo.no_batch "
            "AND db.kode_brng = dpo.kode_brng AND db.no_faktur = dpo.no_faktur "
            "LEFT JOIN satu_sehat_immunization ssi ON ssi.no_rawat = dpo.no_rawat "
            "AND ssi.tgl_perawatan = dpo.tgl_perawatan AND ssi.jam = dpo.jam "
            "AND ssi.kode_brng = dpo.kode_brng AND ssi.no_batch = dpo.no_batch "
            "AND ssi.no_faktur = dpo.no_faktur "
            "WHERE dpo.no_batch <> '' AND r.tgl_registrasi BETWEEN %s AND %s "
            "AND (ssi.id_immunization IS NULL OR ssi.id_immunization = '')"
        )
        return self._fetchall_safe(
            sql, (tgl1.isoformat(), tgl2.isoformat()), unavail, "satu_sehat_immunization"
        )

    def save_immunization(
        self,
        no_rawat: str,
        tgl_perawatan: str,
        jam: str,
        kode_brng: str,
        no_batch: str,
        no_faktur: str,
        id_immunization: str,
    ) -> int:
        return self._execute(
            "INSERT INTO satu_sehat_immunization "
            "(no_rawat, tgl_perawatan, jam, kode_brng, no_batch, no_faktur, id_immunization) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s) "
            "ON DUPLICATE KEY UPDATE id_immunization = VALUES(id_immunization)",
            (no_rawat, tgl_perawatan, jam, kode_brng, no_batch, no_faktur, id_immunization),
        )

    # --- Medication / MedicationRequest / MedicationDispense ---

    def get_mapped_medications(
        self, *, unavailable: list[str] | None = None
    ) -> list[dict[str, Any]]:
        unavail = unavailable if unavailable is not None else []
        sql = (
            "SELECT smo.obat_code, smo.obat_system, db.status, smo.kode_brng, smo.obat_display, "
            "smo.form_code, smo.form_system, smo.form_display, "
            "IFNULL(ssm.id_medication, '') AS id_medication "
            "FROM satu_sehat_mapping_obat smo "
            "INNER JOIN databarang db ON smo.kode_brng = db.kode_brng "
            "INNER JOIN satu_sehat_medication ssm ON ssm.kode_brng = smo.kode_brng "
            "WHERE ssm.id_medication <> '' "
            "ORDER BY smo.obat_display"
        )
        return self._fetchall_safe(sql, (), unavail, "satu_sehat_medication")

    def get_pending_medication_requests(
        self,
        status_lanjut: str,
        *,
        racikan: bool,
        tgl1: date,
        tgl2: date,
        unavailable: list[str] | None = None,
    ) -> list[dict[str, Any]]:
        unavail = unavailable if unavailable is not None else []
        if racikan:
            sql = (
                "SELECT r.tgl_registrasi, r.jam_reg, r.no_rawat, p.nm_pasien, p.no_ktp, "
                "pg.nama AS nm_dokter, pg.no_ktp AS ktp_praktisi, sse.id_encounter, "
                "smo.obat_display, smo.route_code, smo.route_system, smo.route_display, "
                "smo.denominator_code, smo.denominator_system, "
                "ro.tgl_peresepan, ro.jam_peresepan, rd.jml, ssm.id_medication, "
                "rc.aturan_pakai, rc.no_resep, rd.kode_brng, rd.no_racik "
                "FROM reg_periksa r "
                "INNER JOIN pasien p ON r.no_rkm_medis = p.no_rkm_medis "
                "INNER JOIN resep_obat ro ON r.no_rawat = ro.no_rawat "
                "INNER JOIN pegawai pg ON ro.kd_dokter = pg.nik "
                "INNER JOIN satu_sehat_encounter sse ON sse.no_rawat = r.no_rawat "
                "INNER JOIN resep_dokter_racikan rc ON rc.no_resep = ro.no_resep "
                "INNER JOIN resep_dokter_racikan_detail rd ON rd.no_resep = rc.no_resep AND rd.no_racik = rc.no_racik "
                "INNER JOIN satu_sehat_mapping_obat smo ON smo.kode_brng = rd.kode_brng "
                "INNER JOIN satu_sehat_medication ssm ON ssm.kode_brng = smo.kode_brng "
                "LEFT JOIN satu_sehat_medicationrequest_racikan ssmr ON ssmr.no_resep = rd.no_resep "
                "AND ssmr.kode_brng = rd.kode_brng AND ssmr.no_racik = rd.no_racik "
                "WHERE r.status_lanjut = %s AND r.tgl_registrasi BETWEEN %s AND %s "
                "AND (ssmr.id_medicationrequest IS NULL OR ssmr.id_medicationrequest = '')"
            )
            label = "satu_sehat_medicationrequest_racikan"
        else:
            sql = (
                "SELECT r.tgl_registrasi, r.jam_reg, r.no_rawat, p.nm_pasien, p.no_ktp, "
                "pg.nama AS nm_dokter, pg.no_ktp AS ktp_praktisi, sse.id_encounter, "
                "smo.obat_display, smo.route_code, smo.route_system, smo.route_display, "
                "smo.denominator_code, smo.denominator_system, "
                "ro.tgl_peresepan, ro.jam_peresepan, rd.jml, ssm.id_medication, "
                "rd.aturan_pakai, rd.no_resep, rd.kode_brng, '' AS no_racik "
                "FROM reg_periksa r "
                "INNER JOIN pasien p ON r.no_rkm_medis = p.no_rkm_medis "
                "INNER JOIN resep_obat ro ON r.no_rawat = ro.no_rawat "
                "INNER JOIN pegawai pg ON ro.kd_dokter = pg.nik "
                "INNER JOIN satu_sehat_encounter sse ON sse.no_rawat = r.no_rawat "
                "INNER JOIN resep_dokter rd ON rd.no_resep = ro.no_resep "
                "INNER JOIN satu_sehat_mapping_obat smo ON smo.kode_brng = rd.kode_brng "
                "INNER JOIN satu_sehat_medication ssm ON ssm.kode_brng = smo.kode_brng "
                "LEFT JOIN satu_sehat_medicationrequest ssmr ON ssmr.no_resep = rd.no_resep "
                "AND ssmr.kode_brng = rd.kode_brng "
                "WHERE r.status_lanjut = %s AND r.tgl_registrasi BETWEEN %s AND %s "
                "AND (ssmr.id_medicationrequest IS NULL OR ssmr.id_medicationrequest = '')"
            )
            label = "satu_sehat_medicationrequest"
        return self._fetchall_safe(
            sql, (status_lanjut, tgl1.isoformat(), tgl2.isoformat()), unavail, label
        )

    def save_medication_request(
        self,
        no_resep: str,
        kode_brng: str,
        id_medicationrequest: str,
        *,
        no_racik: str = "",
    ) -> int:
        if no_racik:
            return self._execute(
                "INSERT INTO satu_sehat_medicationrequest_racikan "
                "(no_resep, kode_brng, no_racik, id_medicationrequest) VALUES (%s, %s, %s, %s) "
                "ON DUPLICATE KEY UPDATE id_medicationrequest = VALUES(id_medicationrequest)",
                (no_resep, kode_brng, no_racik, id_medicationrequest),
            )
        return self._execute(
            "INSERT INTO satu_sehat_medicationrequest "
            "(no_resep, kode_brng, id_medicationrequest) VALUES (%s, %s, %s) "
            "ON DUPLICATE KEY UPDATE id_medicationrequest = VALUES(id_medicationrequest)",
            (no_resep, kode_brng, id_medicationrequest),
        )

    def get_pending_medication_dispenses(
        self,
        status_lanjut: str,
        tgl1: date,
        tgl2: date,
        *,
        unavailable: list[str] | None = None,
    ) -> list[dict[str, Any]]:
        unavail = unavailable if unavailable is not None else []
        sql = (
            "SELECT r.tgl_registrasi, r.jam_reg, r.no_rawat, p.nm_pasien, p.no_ktp, "
            "pg.nama AS nm_dokter, pg.no_ktp AS ktp_praktisi, sse.id_encounter, "
            "smo.obat_display, smo.route_code, smo.route_system, smo.route_display, "
            "smo.denominator_code, smo.denominator_system, "
            "ro.tgl_peresepan, ro.jam_peresepan, dpo.jml, ssm.id_medication, "
            "ap.aturan, ro.no_resep, dpo.kode_brng, dpo.no_batch, dpo.no_faktur, "
            "dpo.tgl_perawatan, dpo.jam, map_depo.id_lokasi_satusehat, b.nm_bangsal, "
            "IFNULL(ssmr.id_medicationrequest, '') AS id_medicationrequest "
            "FROM reg_periksa r "
            "INNER JOIN pasien p ON r.no_rkm_medis = p.no_rkm_medis "
            "INNER JOIN resep_obat ro ON r.no_rawat = ro.no_rawat "
            "INNER JOIN pegawai pg ON ro.kd_dokter = pg.nik "
            "INNER JOIN satu_sehat_encounter sse ON sse.no_rawat = r.no_rawat "
            "INNER JOIN detail_pemberian_obat dpo ON dpo.no_rawat = ro.no_rawat "
            "AND dpo.tgl_perawatan = ro.tgl_perawatan AND dpo.jam = ro.jam "
            "INNER JOIN aturan_pakai ap ON ap.no_rawat = dpo.no_rawat "
            "AND ap.tgl_perawatan = dpo.tgl_perawatan AND ap.jam = dpo.jam AND ap.kode_brng = dpo.kode_brng "
            "INNER JOIN satu_sehat_mapping_obat smo ON smo.kode_brng = dpo.kode_brng "
            "INNER JOIN bangsal b ON b.kd_bangsal = dpo.kd_bangsal "
            "INNER JOIN satu_sehat_mapping_lokasi_depo_farmasi map_depo ON map_depo.kd_bangsal = b.kd_bangsal "
            "INNER JOIN satu_sehat_medication ssm ON ssm.kode_brng = smo.kode_brng "
            "LEFT JOIN satu_sehat_medicationrequest ssmr ON ssmr.no_resep = ro.no_resep AND ssmr.kode_brng = dpo.kode_brng "
            "LEFT JOIN satu_sehat_medicationdispense ssmd ON ssmd.no_rawat = dpo.no_rawat "
            "AND ssmd.tgl_perawatan = dpo.tgl_perawatan AND ssmd.jam = dpo.jam "
            "AND ssmd.kode_brng = dpo.kode_brng AND ssmd.no_batch = dpo.no_batch "
            "AND ssmd.no_faktur = dpo.no_faktur "
            "WHERE r.status_lanjut = %s AND r.tgl_registrasi BETWEEN %s AND %s "
            "AND (ssmd.id_medicationdispanse IS NULL OR ssmd.id_medicationdispanse = '')"
        )
        return self._fetchall_safe(
            sql,
            (status_lanjut, tgl1.isoformat(), tgl2.isoformat()),
            unavail,
            "satu_sehat_medicationdispense",
        )

    def save_medication_dispense(
        self,
        no_rawat: str,
        tgl_perawatan: str,
        jam: str,
        kode_brng: str,
        no_batch: str,
        no_faktur: str,
        id_medicationdispense: str,
    ) -> int:
        return self._execute(
            "INSERT INTO satu_sehat_medicationdispense "
            "(no_rawat, tgl_perawatan, jam, kode_brng, no_batch, no_faktur, id_medicationdispanse) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s) "
            "ON DUPLICATE KEY UPDATE id_medicationdispanse = VALUES(id_medicationdispanse)",
            (no_rawat, tgl_perawatan, jam, kode_brng, no_batch, no_faktur, id_medicationdispense),
        )

    # --- Overview / Dashboard Counters ---

    def get_resource_status_summary(self, tgl1: date, tgl2: date) -> list[dict[str, Any]]:
        """Return sent vs pending counts per Stage-1 Satu Sehat resource for the dashboard."""
        d1, d2 = tgl1.isoformat(), tgl2.isoformat()
        specs = [
            (
                "Encounter",
                "satu_sehat_encounter",
                "SELECT COUNT(*) AS cnt FROM reg_periksa WHERE status_bayar = 'Sudah Bayar' AND tgl_registrasi BETWEEN %s AND %s",
                "SELECT COUNT(*) AS cnt FROM reg_periksa r INNER JOIN satu_sehat_encounter s ON s.no_rawat = r.no_rawat WHERE r.tgl_registrasi BETWEEN %s AND %s AND s.id_encounter <> ''",
                (d1, d2),
            ),
            (
                "Condition (Diagnosa)",
                "satu_sehat_condition",
                "SELECT COUNT(*) AS cnt FROM diagnosa_pasien dp INNER JOIN reg_periksa r ON r.no_rawat = dp.no_rawat WHERE r.tgl_registrasi BETWEEN %s AND %s",
                "SELECT COUNT(*) AS cnt FROM satu_sehat_condition s INNER JOIN reg_periksa r ON r.no_rawat = s.no_rawat WHERE r.tgl_registrasi BETWEEN %s AND %s AND s.id_condition <> ''",
                (d1, d2),
            ),
            (
                "Procedure (ICD-9)",
                "satu_sehat_procedure",
                "SELECT COUNT(*) AS cnt FROM prosedur_pasien pp INNER JOIN reg_periksa r ON r.no_rawat = pp.no_rawat WHERE r.tgl_registrasi BETWEEN %s AND %s",
                "SELECT COUNT(*) AS cnt FROM satu_sehat_procedure s INNER JOIN reg_periksa r ON r.no_rawat = s.no_rawat WHERE r.tgl_registrasi BETWEEN %s AND %s AND s.id_procedure <> ''",
                (d1, d2),
            ),
            (
                "Observation (TTV Suhu)",
                "satu_sehat_observationttvsuhu",
                "SELECT COUNT(*) AS cnt FROM pemeriksaan_ralan pr INNER JOIN reg_periksa r ON r.no_rawat = pr.no_rawat WHERE pr.suhu_tubuh <> '' AND r.tgl_registrasi BETWEEN %s AND %s",
                "SELECT COUNT(*) AS cnt FROM satu_sehat_observationttvsuhu s INNER JOIN reg_periksa r ON r.no_rawat = s.no_rawat WHERE r.tgl_registrasi BETWEEN %s AND %s AND s.id_observation <> ''",
                (d1, d2),
            ),
            (
                "Immunization (Vaksin)",
                "satu_sehat_immunization",
                "SELECT COUNT(*) AS cnt FROM detail_pemberian_obat dpo INNER JOIN satu_sehat_mapping_vaksin smv ON smv.kode_brng = dpo.kode_brng INNER JOIN reg_periksa r ON r.no_rawat = dpo.no_rawat WHERE dpo.no_batch <> '' AND r.tgl_registrasi BETWEEN %s AND %s",
                "SELECT COUNT(*) AS cnt FROM satu_sehat_immunization s INNER JOIN reg_periksa r ON r.no_rawat = s.no_rawat WHERE r.tgl_registrasi BETWEEN %s AND %s AND s.id_immunization <> ''",
                (d1, d2),
            ),
            (
                "MedicationRequest",
                "satu_sehat_medicationrequest",
                "SELECT COUNT(*) AS cnt FROM resep_dokter rd INNER JOIN resep_obat ro ON ro.no_resep = rd.no_resep INNER JOIN reg_periksa r ON r.no_rawat = ro.no_rawat WHERE r.tgl_registrasi BETWEEN %s AND %s",
                "SELECT COUNT(*) AS cnt FROM satu_sehat_medicationrequest s INNER JOIN resep_obat ro ON ro.no_resep = s.no_resep INNER JOIN reg_periksa r ON r.no_rawat = ro.no_rawat WHERE r.tgl_registrasi BETWEEN %s AND %s AND s.id_medicationrequest <> ''",
                (d1, d2),
            ),
            (
                "MedicationDispense",
                "satu_sehat_medicationdispense",
                "SELECT COUNT(*) AS cnt FROM detail_pemberian_obat dpo INNER JOIN satu_sehat_mapping_obat smo ON smo.kode_brng = dpo.kode_brng INNER JOIN reg_periksa r ON r.no_rawat = dpo.no_rawat WHERE r.tgl_registrasi BETWEEN %s AND %s",
                "SELECT COUNT(*) AS cnt FROM satu_sehat_medicationdispense s INNER JOIN reg_periksa r ON r.no_rawat = s.no_rawat WHERE r.tgl_registrasi BETWEEN %s AND %s AND s.id_medicationdispanse <> ''",
                (d1, d2),
            ),
        ]

        items: list[dict[str, Any]] = []
        for resource, table, total_sql, sent_sql, params in specs:
            total = self._count_safe(total_sql, params)
            sent = self._count_safe(sent_sql, params)
            table_ready = total is not None and sent is not None
            items.append(
                {
                    "resource": resource,
                    "table": table,
                    "table_ready": table_ready,
                    "total": total if total is not None else 0,
                    "sent": sent if sent is not None else 0,
                    "pending": max(0, (total or 0) - (sent or 0)) if table_ready else 0,
                }
            )
        return items