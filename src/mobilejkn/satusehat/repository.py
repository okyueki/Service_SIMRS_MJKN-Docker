"""MySQL/MariaDB repository queries for Kemenkes Satu Sehat core FHIR sync."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from typing import Any

import pymysql

from mobilejkn.db.connection import DatabaseManager
from mobilejkn.db.repositories import MobileJknRepository, _chunked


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


@dataclass(frozen=True)
class LabModeSpec:
    """Table mapping specification shared between Lab PK and Lab MB pipelines."""

    key: str
    label: str
    order_table: str
    detail_table: str
    sr_table: str
    spec_table: str
    obs_table: str
    diag_table: str


LAB_MODE_SPECS: dict[str, LabModeSpec] = {
    "pk": LabModeSpec(
        key="pk",
        label="Lab PK",
        order_table="permintaan_lab",
        detail_table="permintaan_detail_permintaan_lab",
        sr_table="satu_sehat_servicerequest_lab",
        spec_table="satu_sehat_specimen_lab",
        obs_table="satu_sehat_observation_lab",
        diag_table="satu_sehat_diagnosticreport_lab",
    ),
    "mb": LabModeSpec(
        key="mb",
        label="Lab MB",
        order_table="permintaan_labmb",
        detail_table="permintaan_detail_permintaan_labmb",
        sr_table="satu_sehat_servicerequest_lab_mb",
        spec_table="satu_sehat_specimen_lab_mb",
        obs_table="satu_sehat_observation_lab_mb",
        diag_table="satu_sehat_diagnosticreport_lab_mb",
    ),
}


def fmt_date_key(value: Any) -> str:
    """Normalize SQL DATE/datetime/string to ``YYYY-MM-DD``."""
    if isinstance(value, datetime):
        return value.date().isoformat()
    if isinstance(value, date):
        return value.isoformat()
    text = str(value or "").strip()
    return text[:10] if len(text) >= 10 else text


def fmt_time_key(value: Any) -> str:
    """Normalize SQL TIME/timedelta/string to ``HH:MM:SS``."""
    if isinstance(value, timedelta):
        total = max(0, int(value.total_seconds()))
        h = (total // 3600) % 24
        m = (total % 3600) // 60
        s = total % 60
        return f"{h:02d}:{m:02d}:{s:02d}"
    if isinstance(value, time):
        return value.strftime("%H:%M:%S")
    text = str(value or "").strip()
    if len(text) == 5:
        return f"{text}:00"
    return text[:8] if len(text) >= 8 else (text or "00:00:00")


class SatuSehatRepository(MobileJknRepository):
    """Dedicated Khanza SQL repository for Kemenkes Satu Sehat Stage-1 sync."""

    def _fetchall_safe(
        self,
        sql: str,
        params: tuple[Any, ...],
        unavailable: list[str],
        source_label: str,
    ) -> list[dict[str, Any]]:
        try:
            return self._fetchall(sql, params)
        except pymysql.err.ProgrammingError:
            if source_label not in unavailable:
                unavailable.append(source_label)
            return []

    def _count_safe(self, sql: str, params: tuple[Any, ...] = ()) -> int | None:
        try:
            row = self._fetchone(sql, params)
            if not row:
                return 0
            val = row.get("cnt") if "cnt" in row else next(iter(row.values()), 0)
            return int(val or 0)
        except pymysql.err.ProgrammingError:
            return None

    def _scope_filter(
        self,
        tgl1: date,
        tgl2: date,
        no_rawat: str | None = None,
        *,
        date_column: str = "r.tgl_registrasi",
    ) -> tuple[str, tuple[Any, ...]]:
        """Build date-range or single-``no_rawat`` WHERE predicate and SQL parameters."""
        clean_nr = (no_rawat or "").strip()
        if clean_nr:
            return ("r.no_rawat = %s", (clean_nr,))
        return (f"{date_column} BETWEEN %s AND %s", (tgl1.isoformat(), tgl2.isoformat()))

    # --- Encounter ---

    def get_encounters(
        self,
        tgl1: date,
        tgl2: date,
        *,
        radiology_only: bool = False,
        require_paid: bool = False,
        no_rawat: str | None = None,
        unavailable: list[str] | None = None,
    ) -> list[dict[str, Any]]:
        """Fetch visits eligible for Satu Sehat Encounter POST or finish PUT."""
        unavail = unavailable if unavailable is not None else []
        clean_nr = (no_rawat or "").strip()
        rad_join = (
            "INNER JOIN permintaan_radiologi pr ON pr.no_rawat = r.no_rawat "
            if radiology_only
            else ""
        )
        where_extra = (
            "r.status_bayar = 'Sudah Bayar' AND "
            if (require_paid and not radiology_only and not clean_nr)
            else ""
        )
        scope_sql, scope_params = self._scope_filter(tgl1, tgl2, clean_nr)
        group_by = "GROUP BY r.no_rawat " if radiology_only else ""
        sql = (
            "SELECT r.tgl_registrasi, r.jam_reg, r.no_rawat, r.kd_poli, "
            "r.status_lanjut, r.status_bayar, "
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
            f"WHERE {where_extra}{scope_sql} "
            f"{group_by}"
            "ORDER BY r.tgl_registrasi, r.jam_reg"
        )
        return self._fetchall_safe(
            sql, scope_params, unavail, "satu_sehat_encounter"
        )

    def save_encounter(self, no_rawat: str, id_encounter: str) -> int:
        return self._execute(
            "INSERT INTO satu_sehat_encounter (no_rawat, id_encounter) VALUES (%s, %s) "
            "ON DUPLICATE KEY UPDATE id_encounter = VALUES(id_encounter)",
            (no_rawat, id_encounter),
        )

    # --- Condition ---

    def get_pending_conditions(
        self,
        tgl1: date,
        tgl2: date,
        *,
        no_rawat: str | None = None,
        unavailable: list[str] | None = None,
    ) -> list[dict[str, Any]]:
        unavail = unavailable if unavailable is not None else []
        scope_sql, scope_params = self._scope_filter(tgl1, tgl2, no_rawat)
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
            f"WHERE {scope_sql} "
            "AND (ssc.id_condition IS NULL OR ssc.id_condition = '')"
        )
        return self._fetchall_safe(sql, scope_params, unavail, "satu_sehat_condition")

    def save_condition(
        self, no_rawat: str, kd_penyakit: str, status: str, id_condition: str
    ) -> int:
        return self._execute(
            "INSERT INTO satu_sehat_condition (no_rawat, kd_penyakit, status, id_condition) "
            "VALUES (%s, %s, %s, %s) ON DUPLICATE KEY UPDATE id_condition = VALUES(id_condition)",
            (no_rawat, kd_penyakit, status, id_condition),
        )

    # --- Observation TTV (batched: 1 main query per Ralan/Ranap instead of 19!) ---

    def get_pending_vitals_batch(
        self,
        status_lanjut: str,
        tgl1: date,
        tgl2: date,
        *,
        no_rawat: str | None = None,
        unavailable: list[str] | None = None,
    ) -> dict[str, list[dict[str, Any]]]:
        """Scan ``pemeriksaan_ralan`` or ``pemeriksaan_ranap`` once and partition pending vitals."""
        unavail = unavailable if unavailable is not None else []
        specs = tuple(
            s for s in TTV_SPECS if status_lanjut == "Ralan" or s.include_ranap
        )
        src_table = "pemeriksaan_ralan" if status_lanjut == "Ralan" else "pemeriksaan_ranap"
        vital_cols = ", ".join(f"src.{s.source_column}" for s in specs)
        non_empty_any = " OR ".join(f"src.{s.source_column} <> ''" for s in specs)
        scope_sql, scope_params = self._scope_filter(tgl1, tgl2, no_rawat)
        sql = (
            f"SELECT r.no_rawat, p.nm_pasien, p.no_ktp, sse.id_encounter, "
            f"pg.no_ktp AS ktp_praktisi, src.tgl_perawatan, src.jam_rawat, {vital_cols} "
            f"FROM reg_periksa r "
            f"INNER JOIN pasien p ON r.no_rkm_medis = p.no_rkm_medis "
            f"INNER JOIN satu_sehat_encounter sse ON sse.no_rawat = r.no_rawat "
            f"INNER JOIN {src_table} src ON src.no_rawat = r.no_rawat "
            f"INNER JOIN pegawai pg ON src.nip = pg.nik "
            f"WHERE {scope_sql} AND ({non_empty_any})"
        )
        base_rows = self._fetchall_safe(sql, scope_params, unavail, src_table)
        if not base_rows:
            return {}

        no_rawat_list = [str(r.get("no_rawat") or "").strip() for r in base_rows if r.get("no_rawat")]
        grouped: dict[str, list[dict[str, Any]]] = {}

        for spec in specs:
            candidates = [
                r for r in base_rows if str(r.get(spec.source_column) or "").strip() != ""
            ]
            if not candidates:
                continue

            sent_keys: set[tuple[str, str, str]] = set()
            table_missing = False
            for chunk in _chunked(no_rawat_list):
                ph = ", ".join(["%s"] * len(chunk))
                sent_sql = (
                    f"SELECT no_rawat, tgl_perawatan, jam_rawat FROM {spec.target_table} "
                    f"WHERE status = %s AND id_observation <> '' AND no_rawat IN ({ph})"
                )
                before_cnt = len(unavail)
                sent_rows = self._fetchall_safe(
                    sent_sql, (status_lanjut, *chunk), unavail, spec.target_table
                )
                if len(unavail) > before_cnt and spec.target_table in unavail:
                    table_missing = True
                    break
                for sr in sent_rows:
                    sent_keys.add(
                        (
                            str(sr.get("no_rawat") or "").strip(),
                            fmt_date_key(sr.get("tgl_perawatan")),
                            fmt_time_key(sr.get("jam_rawat")),
                        )
                    )
            if table_missing:
                continue

            pending_for_spec: list[dict[str, Any]] = []
            for r in candidates:
                key = (
                    str(r.get("no_rawat") or "").strip(),
                    fmt_date_key(r.get("tgl_perawatan")),
                    fmt_time_key(r.get("jam_rawat")),
                )
                if key in sent_keys:
                    continue
                pending_for_spec.append(
                    {
                        "no_rawat": r.get("no_rawat"),
                        "nm_pasien": r.get("nm_pasien"),
                        "no_ktp": r.get("no_ktp"),
                        "id_encounter": r.get("id_encounter"),
                        "ktp_praktisi": r.get("ktp_praktisi"),
                        "tgl_perawatan": r.get("tgl_perawatan"),
                        "jam_rawat": r.get("jam_rawat"),
                        "vital_value": r.get(spec.source_column),
                    }
                )
            if pending_for_spec:
                grouped[spec.key] = pending_for_spec

        return grouped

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
        self,
        tgl1: date,
        tgl2: date,
        *,
        no_rawat: str | None = None,
        unavailable: list[str] | None = None,
    ) -> list[dict[str, Any]]:
        unavail = unavailable if unavailable is not None else []
        scope_sql, scope_params = self._scope_filter(tgl1, tgl2, no_rawat)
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
            f"WHERE {scope_sql} "
            "AND (ssp.id_procedure IS NULL OR ssp.id_procedure = '')"
        )
        return self._fetchall_safe(sql, scope_params, unavail, "satu_sehat_procedure")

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
        self,
        tgl1: date,
        tgl2: date,
        *,
        no_rawat: str | None = None,
        unavailable: list[str] | None = None,
    ) -> list[dict[str, Any]]:
        unavail = unavailable if unavailable is not None else []
        scope_sql, scope_params = self._scope_filter(tgl1, tgl2, no_rawat)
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
            f"WHERE dpo.no_batch <> '' AND {scope_sql} "
            "AND (ssi.id_immunization IS NULL OR ssi.id_immunization = '')"
        )
        return self._fetchall_safe(sql, scope_params, unavail, "satu_sehat_immunization")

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
        no_rawat: str | None = None,
        unavailable: list[str] | None = None,
    ) -> list[dict[str, Any]]:
        unavail = unavailable if unavailable is not None else []
        scope_sql, scope_params = self._scope_filter(tgl1, tgl2, no_rawat)
        if racikan:
            extra_join = (
                "INNER JOIN resep_dokter_racikan rc ON rc.no_resep = ro.no_resep "
                "INNER JOIN resep_dokter_racikan_detail rd ON rd.no_resep = rc.no_resep AND rd.no_racik = rc.no_racik "
                "INNER JOIN satu_sehat_mapping_obat smo ON smo.kode_brng = rd.kode_brng "
                "INNER JOIN satu_sehat_medication ssm ON ssm.kode_brng = smo.kode_brng "
                "LEFT JOIN satu_sehat_medicationrequest_racikan ssmr ON ssmr.no_resep = rd.no_resep "
                "AND ssmr.kode_brng = rd.kode_brng AND ssmr.no_racik = rd.no_racik "
            )
            extra_cols = "rc.aturan_pakai, rc.no_resep, rd.kode_brng, rd.no_racik "
            label = "satu_sehat_medicationrequest_racikan"
        else:
            extra_join = (
                "INNER JOIN resep_dokter rd ON rd.no_resep = ro.no_resep "
                "INNER JOIN satu_sehat_mapping_obat smo ON smo.kode_brng = rd.kode_brng "
                "INNER JOIN satu_sehat_medication ssm ON ssm.kode_brng = smo.kode_brng "
                "LEFT JOIN satu_sehat_medicationrequest ssmr ON ssmr.no_resep = rd.no_resep "
                "AND ssmr.kode_brng = rd.kode_brng "
            )
            extra_cols = "rd.aturan_pakai, rd.no_resep, rd.kode_brng, '' AS no_racik "
            label = "satu_sehat_medicationrequest"

        sql = (
            "SELECT r.tgl_registrasi, r.jam_reg, r.no_rawat, p.nm_pasien, p.no_ktp, "
            "pg.nama AS nm_dokter, pg.no_ktp AS ktp_praktisi, sse.id_encounter, "
            "smo.obat_display, smo.route_code, smo.route_system, smo.route_display, "
            "smo.denominator_code, smo.denominator_system, "
            "ro.tgl_peresepan, ro.jam_peresepan, rd.jml, ssm.id_medication, "
            f"{extra_cols}"
            "FROM reg_periksa r "
            "INNER JOIN pasien p ON r.no_rkm_medis = p.no_rkm_medis "
            "INNER JOIN resep_obat ro ON r.no_rawat = ro.no_rawat "
            "INNER JOIN pegawai pg ON ro.kd_dokter = pg.nik "
            "INNER JOIN satu_sehat_encounter sse ON sse.no_rawat = r.no_rawat "
            f"{extra_join}"
            f"WHERE r.status_lanjut = %s AND {scope_sql} "
            "AND (ssmr.id_medicationrequest IS NULL OR ssmr.id_medicationrequest = '')"
        )
        return self._fetchall_safe(
            sql, (status_lanjut, *scope_params), unavail, label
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
        no_rawat: str | None = None,
        unavailable: list[str] | None = None,
    ) -> list[dict[str, Any]]:
        unavail = unavailable if unavailable is not None else []
        scope_sql, scope_params = self._scope_filter(tgl1, tgl2, no_rawat)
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
            f"WHERE r.status_lanjut = %s AND {scope_sql} "
            "AND (ssmd.id_medicationdispanse IS NULL OR ssmd.id_medicationdispanse = '')"
        )
        return self._fetchall_safe(
            sql,
            (status_lanjut, *scope_params),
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

    # --- Stage 2A: Radiologi ---

    def get_pending_rad_service_requests(
        self,
        tgl1: date,
        tgl2: date,
        *,
        no_rawat: str | None = None,
        unavailable: list[str] | None = None,
    ) -> list[dict[str, Any]]:
        unavail = unavailable if unavailable is not None else []
        scope_sql, scope_params = self._scope_filter(tgl1, tgl2, no_rawat)
        sql = (
            "SELECT r.no_rawat, r.no_rkm_medis, p.nm_pasien, p.no_ktp, "
            "r.kd_dokter, pg.nama, pg.no_ktp AS ktp_dokter, "
            "sse.id_encounter, pr.noorder, pr.tgl_permintaan, pr.jam_permintaan, "
            "pr.diagnosa_klinis, jpr.nm_perawatan, "
            "smr.code, smr.`system`, smr.display, ppr.kd_jenis_prw "
            "FROM reg_periksa r "
            "INNER JOIN pasien p ON r.no_rkm_medis = p.no_rkm_medis "
            "INNER JOIN pegawai pg ON pg.nik = r.kd_dokter "
            "INNER JOIN satu_sehat_encounter sse ON sse.no_rawat = r.no_rawat "
            "INNER JOIN permintaan_radiologi pr ON pr.no_rawat = r.no_rawat "
            "INNER JOIN permintaan_pemeriksaan_radiologi ppr ON ppr.noorder = pr.noorder "
            "INNER JOIN jns_perawatan_radiologi jpr ON jpr.kd_jenis_prw = ppr.kd_jenis_prw "
            "INNER JOIN satu_sehat_mapping_radiologi smr ON smr.kd_jenis_prw = jpr.kd_jenis_prw "
            "LEFT JOIN satu_sehat_servicerequest_radiologi ssr ON ssr.noorder = ppr.noorder "
            "AND ssr.kd_jenis_prw = ppr.kd_jenis_prw "
            f"WHERE {scope_sql} "
            "AND (ssr.id_servicerequest IS NULL OR ssr.id_servicerequest = '')"
        )
        return self._fetchall_safe(
            sql, scope_params, unavail, "satu_sehat_servicerequest_radiologi"
        )

    def save_rad_service_request(
        self, noorder: str, kd_jenis_prw: str, id_servicerequest: str
    ) -> int:
        return self._execute(
            "INSERT INTO satu_sehat_servicerequest_radiologi "
            "(noorder, kd_jenis_prw, id_servicerequest) VALUES (%s, %s, %s) "
            "ON DUPLICATE KEY UPDATE id_servicerequest = VALUES(id_servicerequest)",
            (noorder, kd_jenis_prw, id_servicerequest),
        )

    def get_pending_rad_specimens(
        self,
        tgl1: date,
        tgl2: date,
        *,
        no_rawat: str | None = None,
        unavailable: list[str] | None = None,
    ) -> list[dict[str, Any]]:
        unavail = unavailable if unavailable is not None else []
        scope_sql, scope_params = self._scope_filter(tgl1, tgl2, no_rawat)
        sql = (
            "SELECT r.no_rawat, r.tgl_registrasi, r.jam_reg, p.nm_pasien, p.no_ktp, "
            "pr.noorder, pr.tgl_sampel, pr.jam_sampel, "
            "smr.sampel_code, smr.sampel_system, smr.sampel_display, "
            "ssr.id_servicerequest, ppr.kd_jenis_prw "
            "FROM reg_periksa r "
            "INNER JOIN pasien p ON r.no_rkm_medis = p.no_rkm_medis "
            "INNER JOIN permintaan_radiologi pr ON pr.no_rawat = r.no_rawat "
            "INNER JOIN permintaan_pemeriksaan_radiologi ppr ON ppr.noorder = pr.noorder "
            "INNER JOIN jns_perawatan_radiologi jpr ON jpr.kd_jenis_prw = ppr.kd_jenis_prw "
            "INNER JOIN satu_sehat_mapping_radiologi smr ON smr.kd_jenis_prw = jpr.kd_jenis_prw "
            "INNER JOIN satu_sehat_servicerequest_radiologi ssr ON ssr.noorder = ppr.noorder "
            "AND ssr.kd_jenis_prw = ppr.kd_jenis_prw "
            "LEFT JOIN satu_sehat_specimen_radiologi sspr ON sspr.noorder = ssr.noorder "
            "AND sspr.kd_jenis_prw = ssr.kd_jenis_prw "
            f"WHERE {scope_sql} "
            "AND (sspr.id_specimen IS NULL OR sspr.id_specimen = '')"
        )
        return self._fetchall_safe(
            sql, scope_params, unavail, "satu_sehat_specimen_radiologi"
        )

    def save_rad_specimen(
        self, noorder: str, kd_jenis_prw: str, id_specimen: str
    ) -> int:
        return self._execute(
            "INSERT INTO satu_sehat_specimen_radiologi "
            "(noorder, kd_jenis_prw, id_specimen) VALUES (%s, %s, %s) "
            "ON DUPLICATE KEY UPDATE id_specimen = VALUES(id_specimen)",
            (noorder, kd_jenis_prw, id_specimen),
        )

    def get_pending_rad_observations(
        self,
        tgl1: date,
        tgl2: date,
        *,
        no_rawat: str | None = None,
        unavailable: list[str] | None = None,
    ) -> list[dict[str, Any]]:
        unavail = unavailable if unavailable is not None else []
        scope_sql, scope_params = self._scope_filter(tgl1, tgl2, no_rawat)
        sql = (
            "SELECT r.no_rawat, r.no_rkm_medis, p.nm_pasien, p.no_ktp, pr.noorder, "
            "pr.tgl_hasil, pr.jam_hasil, jpr.nm_perawatan, "
            "smr.code, smr.`system`, smr.display, hr.hasil, ppr.kd_jenis_prw, "
            "sspr.id_specimen, pg.no_ktp AS ktp_praktisi, sse.id_encounter "
            "FROM reg_periksa r "
            "INNER JOIN pasien p ON r.no_rkm_medis = p.no_rkm_medis "
            "INNER JOIN permintaan_radiologi pr ON pr.no_rawat = r.no_rawat "
            "INNER JOIN permintaan_pemeriksaan_radiologi ppr ON ppr.noorder = pr.noorder "
            "INNER JOIN jns_perawatan_radiologi jpr ON jpr.kd_jenis_prw = ppr.kd_jenis_prw "
            "INNER JOIN satu_sehat_mapping_radiologi smr ON smr.kd_jenis_prw = jpr.kd_jenis_prw "
            "INNER JOIN satu_sehat_specimen_radiologi sspr ON sspr.noorder = ppr.noorder "
            "AND sspr.kd_jenis_prw = ppr.kd_jenis_prw "
            "INNER JOIN periksa_radiologi prd ON prd.no_rawat = pr.no_rawat "
            "AND prd.tgl_periksa = pr.tgl_hasil AND prd.jam = pr.jam_hasil "
            "AND prd.dokter_perujuk = pr.dokter_perujuk "
            "INNER JOIN hasil_radiologi hr ON hr.no_rawat = prd.no_rawat "
            "AND hr.tgl_periksa = prd.tgl_periksa AND hr.jam = prd.jam "
            "INNER JOIN satu_sehat_encounter sse ON sse.no_rawat = r.no_rawat "
            "INNER JOIN pegawai pg ON pg.nik = prd.kd_dokter "
            "LEFT JOIN satu_sehat_observation_radiologi sso ON sso.noorder = sspr.noorder "
            "AND sso.kd_jenis_prw = sspr.kd_jenis_prw "
            f"WHERE {scope_sql} "
            "AND (sso.id_observation IS NULL OR sso.id_observation = '')"
        )
        return self._fetchall_safe(
            sql, scope_params, unavail, "satu_sehat_observation_radiologi"
        )

    def save_rad_observation(
        self, noorder: str, kd_jenis_prw: str, id_observation: str
    ) -> int:
        return self._execute(
            "INSERT INTO satu_sehat_observation_radiologi "
            "(noorder, kd_jenis_prw, id_observation) VALUES (%s, %s, %s) "
            "ON DUPLICATE KEY UPDATE id_observation = VALUES(id_observation)",
            (noorder, kd_jenis_prw, id_observation),
        )

    def get_pending_rad_diagnostic_reports(
        self,
        tgl1: date,
        tgl2: date,
        *,
        no_rawat: str | None = None,
        unavailable: list[str] | None = None,
    ) -> list[dict[str, Any]]:
        unavail = unavailable if unavailable is not None else []
        scope_sql, scope_params = self._scope_filter(tgl1, tgl2, no_rawat)
        sql = (
            "SELECT r.no_rawat, r.no_rkm_medis, p.nm_pasien, p.no_ktp, "
            "prd.kd_dokter, pg.nama, pg.no_ktp AS ktp_dokter, sse.id_encounter, "
            "pr.noorder, pr.tgl_hasil, pr.jam_hasil, pr.diagnosa_klinis, "
            "jpr.nm_perawatan, smr.code, smr.`system`, smr.display, "
            "ssr.id_servicerequest, ppr.kd_jenis_prw, sspr.id_specimen, "
            "sso.id_observation, hr.hasil "
            "FROM reg_periksa r "
            "INNER JOIN pasien p ON r.no_rkm_medis = p.no_rkm_medis "
            "INNER JOIN satu_sehat_encounter sse ON sse.no_rawat = r.no_rawat "
            "INNER JOIN permintaan_radiologi pr ON pr.no_rawat = r.no_rawat "
            "INNER JOIN permintaan_pemeriksaan_radiologi ppr ON ppr.noorder = pr.noorder "
            "INNER JOIN jns_perawatan_radiologi jpr ON jpr.kd_jenis_prw = ppr.kd_jenis_prw "
            "INNER JOIN satu_sehat_mapping_radiologi smr ON smr.kd_jenis_prw = jpr.kd_jenis_prw "
            "INNER JOIN satu_sehat_servicerequest_radiologi ssr ON ssr.noorder = ppr.noorder "
            "AND ssr.kd_jenis_prw = ppr.kd_jenis_prw "
            "INNER JOIN satu_sehat_specimen_radiologi sspr ON sspr.noorder = ssr.noorder "
            "AND sspr.kd_jenis_prw = ssr.kd_jenis_prw "
            "INNER JOIN periksa_radiologi prd ON prd.no_rawat = pr.no_rawat "
            "AND prd.tgl_periksa = pr.tgl_hasil AND prd.jam = pr.jam_hasil "
            "AND prd.dokter_perujuk = pr.dokter_perujuk "
            "INNER JOIN hasil_radiologi hr ON hr.no_rawat = prd.no_rawat "
            "AND hr.tgl_periksa = prd.tgl_periksa AND hr.jam = prd.jam "
            "INNER JOIN satu_sehat_observation_radiologi sso ON sso.noorder = sspr.noorder "
            "AND sso.kd_jenis_prw = sspr.kd_jenis_prw "
            "INNER JOIN pegawai pg ON pg.nik = prd.kd_dokter "
            "LEFT JOIN satu_sehat_diagnosticreport_radiologi ssdr ON ssdr.noorder = ssr.noorder "
            "AND ssdr.kd_jenis_prw = ssr.kd_jenis_prw "
            f"WHERE {scope_sql} "
            "AND (ssdr.id_diagnosticreport IS NULL OR ssdr.id_diagnosticreport = '')"
        )
        return self._fetchall_safe(
            sql, scope_params, unavail, "satu_sehat_diagnosticreport_radiologi"
        )

    def save_rad_diagnostic_report(
        self, noorder: str, kd_jenis_prw: str, id_diagnosticreport: str
    ) -> int:
        return self._execute(
            "INSERT INTO satu_sehat_diagnosticreport_radiologi "
            "(noorder, kd_jenis_prw, id_diagnosticreport) VALUES (%s, %s, %s) "
            "ON DUPLICATE KEY UPDATE id_diagnosticreport = VALUES(id_diagnosticreport)",
            (noorder, kd_jenis_prw, id_diagnosticreport),
        )

    # --- Stage 2A: Laboratorium PK & Mikrobiologi (MB) ---

    def get_pending_lab_service_requests(
        self,
        lab_mode: str,
        tgl1: date,
        tgl2: date,
        *,
        no_rawat: str | None = None,
        unavailable: list[str] | None = None,
    ) -> list[dict[str, Any]]:
        spec = LAB_MODE_SPECS[lab_mode]
        unavail = unavailable if unavailable is not None else []
        scope_sql, scope_params = self._scope_filter(tgl1, tgl2, no_rawat)
        sql = (
            "SELECT r.no_rawat, r.no_rkm_medis, p.nm_pasien, p.no_ktp, "
            "r.kd_dokter, pg.nama, pg.no_ktp AS ktp_dokter, sse.id_encounter, "
            "pl.noorder, pl.tgl_permintaan, pl.jam_permintaan, pl.diagnosa_klinis, "
            "tl.Pemeriksaan, sml.code, sml.`system`, sml.display, "
            "pd.id_template, pd.kd_jenis_prw "
            "FROM reg_periksa r "
            "INNER JOIN pasien p ON r.no_rkm_medis = p.no_rkm_medis "
            "INNER JOIN pegawai pg ON pg.nik = r.kd_dokter "
            "INNER JOIN satu_sehat_encounter sse ON sse.no_rawat = r.no_rawat "
            f"INNER JOIN {spec.order_table} pl ON pl.no_rawat = r.no_rawat "
            f"INNER JOIN {spec.detail_table} pd ON pd.noorder = pl.noorder "
            "INNER JOIN template_laboratorium tl ON tl.id_template = pd.id_template "
            "INNER JOIN satu_sehat_mapping_lab sml ON sml.id_template = tl.id_template "
            f"LEFT JOIN {spec.sr_table} ssr ON ssr.noorder = pd.noorder "
            "AND ssr.id_template = pd.id_template AND ssr.kd_jenis_prw = pd.kd_jenis_prw "
            f"WHERE {scope_sql} "
            "AND (ssr.id_servicerequest IS NULL OR ssr.id_servicerequest = '')"
        )
        return self._fetchall_safe(sql, scope_params, unavail, spec.sr_table)

    def save_lab_service_request(
        self,
        lab_mode: str,
        noorder: str,
        kd_jenis_prw: str,
        id_template: str | int,
        id_servicerequest: str,
    ) -> int:
        spec = LAB_MODE_SPECS[lab_mode]
        return self._execute(
            f"INSERT INTO {spec.sr_table} "
            "(noorder, kd_jenis_prw, id_template, id_servicerequest) VALUES (%s, %s, %s, %s) "
            "ON DUPLICATE KEY UPDATE id_servicerequest = VALUES(id_servicerequest)",
            (noorder, kd_jenis_prw, str(id_template), id_servicerequest),
        )

    def get_pending_lab_specimens(
        self,
        lab_mode: str,
        tgl1: date,
        tgl2: date,
        *,
        no_rawat: str | None = None,
        unavailable: list[str] | None = None,
    ) -> list[dict[str, Any]]:
        spec = LAB_MODE_SPECS[lab_mode]
        unavail = unavailable if unavailable is not None else []
        scope_sql, scope_params = self._scope_filter(tgl1, tgl2, no_rawat)
        sql = (
            "SELECT r.no_rawat, r.no_rkm_medis, r.tgl_registrasi, r.jam_reg, "
            "p.nm_pasien, p.no_ktp, pl.noorder, pl.tgl_sampel, pl.jam_sampel, "
            "tl.Pemeriksaan, sml.sampel_code, sml.sampel_system, sml.sampel_display, "
            "ssr.id_servicerequest, pd.id_template, pd.kd_jenis_prw "
            "FROM reg_periksa r "
            "INNER JOIN pasien p ON r.no_rkm_medis = p.no_rkm_medis "
            f"INNER JOIN {spec.order_table} pl ON pl.no_rawat = r.no_rawat "
            f"INNER JOIN {spec.detail_table} pd ON pd.noorder = pl.noorder "
            "INNER JOIN template_laboratorium tl ON tl.id_template = pd.id_template "
            "INNER JOIN satu_sehat_mapping_lab sml ON sml.id_template = tl.id_template "
            f"INNER JOIN {spec.sr_table} ssr ON ssr.noorder = pd.noorder "
            "AND ssr.id_template = pd.id_template AND ssr.kd_jenis_prw = pd.kd_jenis_prw "
            f"LEFT JOIN {spec.spec_table} sss ON sss.noorder = ssr.noorder "
            "AND sss.id_template = ssr.id_template AND sss.kd_jenis_prw = ssr.kd_jenis_prw "
            f"WHERE {scope_sql} "
            "AND (sss.id_specimen IS NULL OR sss.id_specimen = '')"
        )
        return self._fetchall_safe(sql, scope_params, unavail, spec.spec_table)

    def save_lab_specimen(
        self,
        lab_mode: str,
        noorder: str,
        kd_jenis_prw: str,
        id_template: str | int,
        id_specimen: str,
    ) -> int:
        spec = LAB_MODE_SPECS[lab_mode]
        return self._execute(
            f"INSERT INTO {spec.spec_table} "
            "(noorder, kd_jenis_prw, id_template, id_specimen) VALUES (%s, %s, %s, %s) "
            "ON DUPLICATE KEY UPDATE id_specimen = VALUES(id_specimen)",
            (noorder, kd_jenis_prw, str(id_template), id_specimen),
        )

    def get_pending_lab_observations(
        self,
        lab_mode: str,
        tgl1: date,
        tgl2: date,
        *,
        no_rawat: str | None = None,
        unavailable: list[str] | None = None,
    ) -> list[dict[str, Any]]:
        spec = LAB_MODE_SPECS[lab_mode]
        unavail = unavailable if unavailable is not None else []
        scope_sql, scope_params = self._scope_filter(tgl1, tgl2, no_rawat)
        sql = (
            "SELECT r.no_rawat, r.no_rkm_medis, p.nm_pasien, p.no_ktp, "
            "pl.noorder, pl.tgl_hasil, pl.jam_hasil, tl.Pemeriksaan, "
            "sml.code, sml.`system`, sml.display, "
            "dpl.nilai, dpl.nilai_rujukan, dpl.keterangan, dpl.kd_jenis_prw, "
            "pd.id_template, sss.id_specimen, plab.kd_dokter, pg.nama, "
            "pg.no_ktp AS ktp_praktisi, sse.id_encounter, tl.satuan "
            "FROM reg_periksa r "
            "INNER JOIN pasien p ON r.no_rkm_medis = p.no_rkm_medis "
            f"INNER JOIN {spec.order_table} pl ON pl.no_rawat = r.no_rawat "
            f"INNER JOIN {spec.detail_table} pd ON pd.noorder = pl.noorder "
            "INNER JOIN template_laboratorium tl ON tl.id_template = pd.id_template "
            "INNER JOIN satu_sehat_mapping_lab sml ON sml.id_template = tl.id_template "
            f"INNER JOIN {spec.spec_table} sss ON sss.noorder = pd.noorder "
            "AND sss.id_template = pd.id_template AND sss.kd_jenis_prw = pd.kd_jenis_prw "
            "INNER JOIN periksa_lab plab ON plab.no_rawat = pl.no_rawat "
            "AND plab.tgl_periksa = pl.tgl_hasil AND plab.jam = pl.jam_hasil "
            "AND plab.dokter_perujuk = pl.dokter_perujuk "
            "INNER JOIN detail_periksa_lab dpl ON dpl.no_rawat = plab.no_rawat "
            "AND dpl.tgl_periksa = plab.tgl_periksa AND dpl.jam = plab.jam "
            "AND dpl.id_template = pd.id_template AND dpl.kd_jenis_prw = pd.kd_jenis_prw "
            "INNER JOIN satu_sehat_encounter sse ON sse.no_rawat = r.no_rawat "
            "INNER JOIN pegawai pg ON pg.nik = plab.kd_dokter "
            f"LEFT JOIN {spec.obs_table} sso ON sso.noorder = sss.noorder "
            "AND sso.id_template = sss.id_template AND sso.kd_jenis_prw = sss.kd_jenis_prw "
            f"WHERE {scope_sql} "
            "AND (sso.id_observation IS NULL OR sso.id_observation = '')"
        )
        return self._fetchall_safe(sql, scope_params, unavail, spec.obs_table)

    def save_lab_observation(
        self,
        lab_mode: str,
        noorder: str,
        kd_jenis_prw: str,
        id_template: str | int,
        id_observation: str,
    ) -> int:
        spec = LAB_MODE_SPECS[lab_mode]
        return self._execute(
            f"INSERT INTO {spec.obs_table} "
            "(noorder, kd_jenis_prw, id_template, id_observation) VALUES (%s, %s, %s, %s) "
            "ON DUPLICATE KEY UPDATE id_observation = VALUES(id_observation)",
            (noorder, kd_jenis_prw, str(id_template), id_observation),
        )

    def get_pending_lab_diagnostic_reports(
        self,
        lab_mode: str,
        tgl1: date,
        tgl2: date,
        *,
        no_rawat: str | None = None,
        unavailable: list[str] | None = None,
    ) -> list[dict[str, Any]]:
        spec = LAB_MODE_SPECS[lab_mode]
        unavail = unavailable if unavailable is not None else []
        scope_sql, scope_params = self._scope_filter(tgl1, tgl2, no_rawat)
        sql = (
            "SELECT r.no_rawat, r.no_rkm_medis, p.nm_pasien, p.no_ktp, "
            "plab.kd_dokter, pg.nama, pg.no_ktp AS ktp_dokter, sse.id_encounter, "
            "pl.noorder, pl.tgl_hasil, pl.jam_hasil, pl.diagnosa_klinis, "
            "tl.Pemeriksaan, sml.code, sml.`system`, sml.display, "
            "ssr.id_servicerequest, pd.id_template, sss.id_specimen, "
            "sso.id_observation, skl.kesan, tl.kd_jenis_prw "
            "FROM reg_periksa r "
            "INNER JOIN pasien p ON r.no_rkm_medis = p.no_rkm_medis "
            "INNER JOIN satu_sehat_encounter sse ON sse.no_rawat = r.no_rawat "
            f"INNER JOIN {spec.order_table} pl ON pl.no_rawat = r.no_rawat "
            f"INNER JOIN {spec.detail_table} pd ON pd.noorder = pl.noorder "
            "INNER JOIN template_laboratorium tl ON tl.id_template = pd.id_template "
            "INNER JOIN satu_sehat_mapping_lab sml ON sml.id_template = tl.id_template "
            f"INNER JOIN {spec.sr_table} ssr ON ssr.noorder = pd.noorder "
            "AND ssr.id_template = pd.id_template AND ssr.kd_jenis_prw = pd.kd_jenis_prw "
            f"INNER JOIN {spec.spec_table} sss ON sss.noorder = ssr.noorder "
            "AND sss.id_template = ssr.id_template AND sss.kd_jenis_prw = ssr.kd_jenis_prw "
            "INNER JOIN periksa_lab plab ON plab.no_rawat = pl.no_rawat "
            "AND plab.tgl_periksa = pl.tgl_hasil AND plab.jam = pl.jam_hasil "
            "AND plab.dokter_perujuk = pl.dokter_perujuk "
            "INNER JOIN saran_kesan_lab skl ON skl.no_rawat = plab.no_rawat "
            "AND skl.tgl_periksa = plab.tgl_periksa AND skl.jam = plab.jam "
            f"INNER JOIN {spec.obs_table} sso ON sso.noorder = sss.noorder "
            "AND sso.id_template = sss.id_template AND sso.kd_jenis_prw = sss.kd_jenis_prw "
            "INNER JOIN pegawai pg ON pg.nik = plab.kd_dokter "
            f"LEFT JOIN {spec.diag_table} ssdl ON ssdl.noorder = ssr.noorder "
            "AND ssdl.id_template = ssr.id_template AND ssdl.kd_jenis_prw = ssr.kd_jenis_prw "
            f"WHERE {scope_sql} "
            "AND (ssdl.id_diagnosticreport IS NULL OR ssdl.id_diagnosticreport = '')"
        )
        return self._fetchall_safe(sql, scope_params, unavail, spec.diag_table)

    def save_lab_diagnostic_report(
        self,
        lab_mode: str,
        noorder: str,
        kd_jenis_prw: str,
        id_template: str | int,
        id_diagnosticreport: str,
    ) -> int:
        spec = LAB_MODE_SPECS[lab_mode]
        return self._execute(
            f"INSERT INTO {spec.diag_table} "
            "(noorder, kd_jenis_prw, id_template, id_diagnosticreport) VALUES (%s, %s, %s, %s) "
            "ON DUPLICATE KEY UPDATE id_diagnosticreport = VALUES(id_diagnosticreport)",
            (noorder, kd_jenis_prw, str(id_template), id_diagnosticreport),
        )

    # --- Stage 2B: ClinicalImpression, CarePlan, AllergyIntolerance, Diet/Gizi, MedicationStatement ---

    def get_pending_clinical_impressions(
        self,
        status_lanjut: str,
        tgl1: date,
        tgl2: date,
        *,
        no_rawat: str | None = None,
        unavailable: list[str] | None = None,
    ) -> list[dict[str, Any]]:
        unavail = unavailable if unavailable is not None else []
        soap_table = "pemeriksaan_ralan" if status_lanjut == "Ralan" else "pemeriksaan_ranap"
        scope_sql, scope_params = self._scope_filter(tgl1, tgl2, no_rawat)
        sql = (
            "SELECT r.no_rawat, p.no_ktp, sse.id_encounter, pg.no_ktp AS ktp_praktisi, "
            "pem.tgl_perawatan, pem.jam_rawat, pem.penilaian, pem.keluhan, pem.pemeriksaan, "
            "ssc.kd_penyakit, py.nm_penyakit, ssc.id_condition "
            "FROM reg_periksa r "
            "INNER JOIN pasien p ON r.no_rkm_medis = p.no_rkm_medis "
            "INNER JOIN satu_sehat_encounter sse ON sse.no_rawat = r.no_rawat "
            "INNER JOIN satu_sehat_condition ssc ON ssc.no_rawat = r.no_rawat AND ssc.status = %s "
            "INNER JOIN penyakit py ON py.kd_penyakit = ssc.kd_penyakit "
            f"INNER JOIN {soap_table} pem ON pem.no_rawat = r.no_rawat "
            "INNER JOIN pegawai pg ON pem.nip = pg.nik "
            "LEFT JOIN satu_sehat_clinicalimpression ssci ON ssci.no_rawat = pem.no_rawat "
            "AND ssci.tgl_perawatan = pem.tgl_perawatan AND ssci.jam_rawat = pem.jam_rawat "
            "AND ssci.status = %s "
            f"WHERE pem.penilaian <> '' AND {scope_sql} "
            "AND (ssci.id_clinicalimpression IS NULL OR ssci.id_clinicalimpression = '')"
        )
        return self._fetchall_safe(
            sql,
            (status_lanjut, status_lanjut, *scope_params),
            unavail,
            "satu_sehat_clinicalimpression",
        )

    def save_clinical_impression(
        self,
        no_rawat: str,
        tgl_perawatan: str,
        jam_rawat: str,
        status: str,
        id_clinicalimpression: str,
    ) -> int:
        return self._execute(
            "INSERT INTO satu_sehat_clinicalimpression "
            "(no_rawat, tgl_perawatan, jam_rawat, status, id_clinicalimpression) "
            "VALUES (%s, %s, %s, %s, %s) "
            "ON DUPLICATE KEY UPDATE id_clinicalimpression = VALUES(id_clinicalimpression)",
            (no_rawat, tgl_perawatan, jam_rawat, status, id_clinicalimpression),
        )

    def get_pending_care_plans(
        self,
        status_lanjut: str,
        tgl1: date,
        tgl2: date,
        *,
        no_rawat: str | None = None,
        unavailable: list[str] | None = None,
    ) -> list[dict[str, Any]]:
        unavail = unavailable if unavailable is not None else []
        soap_table = "pemeriksaan_ralan" if status_lanjut == "Ralan" else "pemeriksaan_ranap"
        scope_sql, scope_params = self._scope_filter(tgl1, tgl2, no_rawat)
        sql = (
            "SELECT r.tgl_registrasi, r.jam_reg, r.no_rawat, r.no_rkm_medis, "
            "p.nm_pasien, p.no_ktp, sse.id_encounter, pem.rtl, "
            "pg.nama, pg.no_ktp AS ktp_praktisi, pem.tgl_perawatan, pem.jam_rawat "
            "FROM reg_periksa r "
            "INNER JOIN pasien p ON r.no_rkm_medis = p.no_rkm_medis "
            "INNER JOIN satu_sehat_encounter sse ON sse.no_rawat = r.no_rawat "
            f"INNER JOIN {soap_table} pem ON pem.no_rawat = r.no_rawat "
            "INNER JOIN pegawai pg ON pem.nip = pg.nik "
            "LEFT JOIN satu_sehat_careplan sscp ON sscp.no_rawat = pem.no_rawat "
            "AND sscp.tgl_perawatan = pem.tgl_perawatan AND sscp.jam_rawat = pem.jam_rawat "
            f"WHERE pem.rtl <> '' AND {scope_sql} "
            "AND (sscp.id_careplan IS NULL OR sscp.id_careplan = '')"
        )
        return self._fetchall_safe(
            sql, scope_params, unavail, "satu_sehat_careplan"
        )

    def save_care_plan(
        self,
        no_rawat: str,
        tgl_perawatan: str,
        jam_rawat: str,
        status: str,
        id_careplan: str,
    ) -> int:
        return self._execute(
            "INSERT INTO satu_sehat_careplan "
            "(no_rawat, tgl_perawatan, jam_rawat, status, id_careplan) "
            "VALUES (%s, %s, %s, %s, %s) "
            "ON DUPLICATE KEY UPDATE id_careplan = VALUES(id_careplan)",
            (no_rawat, tgl_perawatan, jam_rawat, status, id_careplan),
        )

    def get_pending_allergies(
        self,
        status_lanjut: str,
        tgl1: date,
        tgl2: date,
        *,
        no_rawat: str | None = None,
        unavailable: list[str] | None = None,
    ) -> list[dict[str, Any]]:
        unavail = unavailable if unavailable is not None else []
        soap_table = "pemeriksaan_ralan" if status_lanjut == "Ralan" else "pemeriksaan_ranap"
        scope_sql, scope_params = self._scope_filter(tgl1, tgl2, no_rawat)
        sql = (
            "SELECT r.tgl_registrasi, r.jam_reg, r.no_rawat, r.no_rkm_medis, "
            "p.nm_pasien, p.no_ktp, sse.id_encounter, pem.alergi, "
            "pg.nama, pg.no_ktp AS ktp_praktisi, pem.tgl_perawatan, pem.jam_rawat "
            "FROM reg_periksa r "
            "INNER JOIN pasien p ON r.no_rkm_medis = p.no_rkm_medis "
            "INNER JOIN satu_sehat_encounter sse ON sse.no_rawat = r.no_rawat "
            f"INNER JOIN {soap_table} pem ON pem.no_rawat = r.no_rawat "
            "INNER JOIN pegawai pg ON pem.nip = pg.nik "
            "LEFT JOIN satu_sehat_allergy_intolerance ssai ON ssai.no_rawat = pem.no_rawat "
            "AND ssai.tgl_perawatan = pem.tgl_perawatan AND ssai.jam_rawat = pem.jam_rawat "
            f"WHERE pem.alergi <> '' AND {scope_sql} "
            "AND (ssai.id_allergy_intolerance IS NULL OR ssai.id_allergy_intolerance = '')"
        )
        return self._fetchall_safe(
            sql, scope_params, unavail, "satu_sehat_allergy_intolerance"
        )

    def save_allergy(
        self,
        no_rawat: str,
        tgl_perawatan: str,
        jam_rawat: str,
        status: str,
        id_allergy_intolerance: str,
    ) -> int:
        return self._execute(
            "INSERT INTO satu_sehat_allergy_intolerance "
            "(no_rawat, tgl_perawatan, jam_rawat, status, id_allergy_intolerance) "
            "VALUES (%s, %s, %s, %s, %s) "
            "ON DUPLICATE KEY UPDATE id_allergy_intolerance = VALUES(id_allergy_intolerance)",
            (no_rawat, tgl_perawatan, jam_rawat, status, id_allergy_intolerance),
        )

    def get_pending_diets(
        self,
        tgl1: date,
        tgl2: date,
        *,
        no_rawat: str | None = None,
        unavailable: list[str] | None = None,
    ) -> list[dict[str, Any]]:
        unavail = unavailable if unavailable is not None else []
        scope_sql, scope_params = self._scope_filter(tgl1, tgl2, no_rawat)
        sql = (
            "SELECT r.tgl_registrasi, r.jam_reg, r.no_rawat, r.no_rkm_medis, "
            "p.nm_pasien, p.no_ktp, sse.id_encounter, cag.instruksi, "
            "pg.nama, pg.no_ktp AS ktp_praktisi, cag.tanggal "
            "FROM reg_periksa r "
            "INNER JOIN pasien p ON r.no_rkm_medis = p.no_rkm_medis "
            "INNER JOIN satu_sehat_encounter sse ON sse.no_rawat = r.no_rawat "
            "INNER JOIN catatan_adime_gizi cag ON cag.no_rawat = r.no_rawat "
            "INNER JOIN pegawai pg ON cag.nip = pg.nik "
            "LEFT JOIN satu_sehat_diet ssd ON ssd.no_rawat = cag.no_rawat "
            "AND ssd.tanggal = cag.tanggal "
            f"WHERE cag.instruksi <> '' AND {scope_sql} "
            "AND (ssd.id_diet IS NULL OR ssd.id_diet = '')"
        )
        return self._fetchall_safe(sql, scope_params, unavail, "satu_sehat_diet")

    def save_diet(self, no_rawat: str, tanggal: str, id_diet: str) -> int:
        return self._execute(
            "INSERT INTO satu_sehat_diet (no_rawat, tanggal, id_diet) VALUES (%s, %s, %s) "
            "ON DUPLICATE KEY UPDATE id_diet = VALUES(id_diet)",
            (no_rawat, tanggal, id_diet),
        )

    def get_pending_medication_statements(
        self,
        status_lanjut: str,
        *,
        racikan: bool,
        tgl1: date,
        tgl2: date,
        no_rawat: str | None = None,
        unavailable: list[str] | None = None,
    ) -> list[dict[str, Any]]:
        unavail = unavailable if unavailable is not None else []
        scope_sql, scope_params = self._scope_filter(tgl1, tgl2, no_rawat)
        if not racikan:
            target_table = "satu_sehat_medicationstatement"
            sql = (
                "SELECT r.tgl_registrasi, r.jam_reg, r.no_rawat, r.no_rkm_medis, "
                "p.nm_pasien, p.no_ktp, sse.id_encounter, "
                "smo.obat_code, smo.obat_system, rd.kode_brng, smo.obat_display, "
                "smo.route_code, smo.route_system, smo.route_display, "
                "smo.denominator_code, smo.denominator_system, "
                "ro.tgl_penyerahan, ro.jam_penyerahan, rd.jml, ssm.id_medication, "
                "rd.aturan_pakai, rd.no_resep "
                "FROM reg_periksa r "
                "INNER JOIN pasien p ON r.no_rkm_medis = p.no_rkm_medis "
                "INNER JOIN resep_obat ro ON r.no_rawat = ro.no_rawat "
                "INNER JOIN satu_sehat_encounter sse ON sse.no_rawat = r.no_rawat "
                "INNER JOIN resep_dokter rd ON rd.no_resep = ro.no_resep "
                "INNER JOIN satu_sehat_mapping_obat smo ON smo.kode_brng = rd.kode_brng "
                "INNER JOIN satu_sehat_medication ssm ON ssm.kode_brng = smo.kode_brng "
                "LEFT JOIN satu_sehat_medicationstatement ssms ON ssms.no_resep = rd.no_resep "
                "AND ssms.kode_brng = rd.kode_brng "
                f"WHERE r.status_lanjut = %s AND ro.tgl_penyerahan <> '0000-00-00' AND {scope_sql} "
                "AND (ssms.id_medicationstatement IS NULL OR ssms.id_medicationstatement = '')"
            )
        else:
            target_table = "satu_sehat_medicationstatement_racikan"
            sql = (
                "SELECT r.tgl_registrasi, r.jam_reg, r.no_rawat, r.no_rkm_medis, "
                "p.nm_pasien, p.no_ktp, sse.id_encounter, "
                "smo.obat_code, smo.obat_system, rd.kode_brng, smo.obat_display, "
                "smo.route_code, smo.route_system, smo.route_display, "
                "smo.denominator_code, smo.denominator_system, "
                "ro.tgl_penyerahan, ro.jam_penyerahan, rd.jml, ssm.id_medication, "
                "rk.aturan_pakai, rk.no_resep, rd.no_racik "
                "FROM reg_periksa r "
                "INNER JOIN pasien p ON r.no_rkm_medis = p.no_rkm_medis "
                "INNER JOIN resep_obat ro ON r.no_rawat = ro.no_rawat "
                "INNER JOIN satu_sehat_encounter sse ON sse.no_rawat = r.no_rawat "
                "INNER JOIN resep_dokter_racikan rk ON rk.no_resep = ro.no_resep "
                "INNER JOIN resep_dokter_racikan_detail rd ON rd.no_resep = rk.no_resep "
                "AND rd.no_racik = rk.no_racik "
                "INNER JOIN satu_sehat_mapping_obat smo ON smo.kode_brng = rd.kode_brng "
                "INNER JOIN satu_sehat_medication ssm ON ssm.kode_brng = smo.kode_brng "
                "LEFT JOIN satu_sehat_medicationstatement_racikan ssms ON ssms.no_resep = rd.no_resep "
                "AND ssms.kode_brng = rd.kode_brng AND ssms.no_racik = rd.no_racik "
                f"WHERE r.status_lanjut = %s AND ro.tgl_penyerahan <> '0000-00-00' AND {scope_sql} "
                "AND (ssms.id_medicationstatement IS NULL OR ssms.id_medicationstatement = '')"
            )
        return self._fetchall_safe(sql, (status_lanjut, *scope_params), unavail, target_table)

    def save_medication_statement(
        self,
        no_resep: str,
        kode_brng: str,
        id_medicationstatement: str,
        *,
        racikan: bool = False,
        no_racik: str = "",
    ) -> int:
        if not racikan:
            return self._execute(
                "INSERT INTO satu_sehat_medicationstatement "
                "(no_resep, kode_brng, id_medicationstatement) VALUES (%s, %s, %s) "
                "ON DUPLICATE KEY UPDATE id_medicationstatement = VALUES(id_medicationstatement)",
                (no_resep, kode_brng, id_medicationstatement),
            )
        return self._execute(
            "INSERT INTO satu_sehat_medicationstatement_racikan "
            "(no_resep, kode_brng, no_racik, id_medicationstatement) VALUES (%s, %s, %s, %s) "
            "ON DUPLICATE KEY UPDATE id_medicationstatement = VALUES(id_medicationstatement)",
            (no_resep, kode_brng, no_racik, id_medicationstatement),
        )

    # --- Stage 2B: QuestionnaireResponse (Telaah Resep & Obat) ---

    def get_pending_questionnaire_responses(
        self,
        tgl1: date,
        tgl2: date,
        *,
        no_rawat: str | None = None,
        unavailable: list[str] | None = None,
    ) -> list[dict[str, Any]]:
        """Fetch pharmacy review records (telaah_farmasi) not yet sent as QuestionnaireResponse."""
        unavail = unavailable if unavailable is not None else []
        scope_sql, scope_params = self._scope_filter(
            tgl1, tgl2, no_rawat, date_column="ro.tgl_peresepan"
        )
        sql = (
            "SELECT r.tgl_registrasi, r.jam_reg, r.no_rawat, r.no_rkm_medis, "
            "p.nm_pasien, p.no_ktp, pg.nama, pg.no_ktp AS ktp_praktisi, "
            "sse.id_encounter, ro.tgl_peresepan, ro.jam_peresepan, ro.no_resep, "
            "tf.resep_identifikasi_pasien, tf.resep_ket_identifikasi_pasien, "
            "tf.resep_tepat_obat, tf.resep_ket_tepat_obat, "
            "tf.resep_tepat_dosis, tf.resep_ket_tepat_dosis, "
            "tf.resep_tepat_cara_pemberian, tf.resep_ket_tepat_cara_pemberian, "
            "tf.resep_tepat_waktu_pemberian, tf.resep_ket_tepat_waktu_pemberian, "
            "tf.resep_ada_tidak_duplikasi_obat, tf.resep_ket_ada_tidak_duplikasi_obat, "
            "tf.resep_interaksi_obat, tf.resep_ket_interaksi_obat, "
            "tf.resep_kontra_indikasi_obat, tf.resep_ket_kontra_indikasi_obat, "
            "tf.obat_tepat_pasien, tf.obat_tepat_obat, tf.obat_tepat_dosis, "
            "tf.obat_tepat_cara_pemberian, tf.obat_tepat_waktu_pemberian "
            "FROM reg_periksa r "
            "INNER JOIN pasien p ON r.no_rkm_medis = p.no_rkm_medis "
            "INNER JOIN resep_obat ro ON r.no_rawat = ro.no_rawat "
            "INNER JOIN telaah_farmasi tf ON tf.no_resep = ro.no_resep "
            "INNER JOIN pegawai pg ON tf.nip = pg.nik "
            "INNER JOIN satu_sehat_encounter sse ON sse.no_rawat = r.no_rawat "
            "LEFT JOIN satu_sehat_questionresponse_telaah_farmasi ssqr "
            "ON ssqr.no_resep = ro.no_resep "
            f"WHERE {scope_sql} "
            "AND (ssqr.id_questionresponse IS NULL OR ssqr.id_questionresponse = '')"
        )
        return self._fetchall_safe(
            sql,
            scope_params,
            unavail,
            "satu_sehat_questionresponse_telaah_farmasi",
        )

    def save_questionnaire_response(self, no_resep: str, id_questionresponse: str) -> int:
        return self._execute(
            "INSERT INTO satu_sehat_questionresponse_telaah_farmasi "
            "(no_resep, id_questionresponse) VALUES (%s, %s) "
            "ON DUPLICATE KEY UPDATE id_questionresponse = VALUES(id_questionresponse)",
            (no_resep, id_questionresponse),
        )

    # --- Orthanc DICOM Router ---

    def get_radiology_patients_for_dicom(
        self,
        tgl1: date,
        tgl2: date,
        *,
        no_rawat: str | None = None,
        unavailable: list[str] | None = None,
    ) -> list[dict[str, Any]]:
        """Fetch distinct patient MRNs with radiology exams for Orthanc DICOM forwarding."""
        unavail = unavailable if unavailable is not None else []
        scope_sql, scope_params = self._scope_filter(
            tgl1, tgl2, no_rawat, date_column="pr.tgl_periksa"
        )
        sql = (
            "SELECT r.no_rkm_medis, MIN(r.no_rawat) AS no_rawat, "
            "MIN(pr.tgl_periksa) AS min_tgl, MAX(pr.tgl_periksa) AS max_tgl "
            "FROM periksa_radiologi pr "
            "INNER JOIN reg_periksa r ON r.no_rawat = pr.no_rawat "
            f"WHERE {scope_sql} "
            "GROUP BY r.no_rkm_medis"
        )
        return self._fetchall_safe(sql, scope_params, unavail, "periksa_radiologi")

    # --- Overview / Dashboard Counters ---

    def get_resource_status_summary(
        self,
        tgl1: date,
        tgl2: date,
        *,
        require_paid_for_encounter: bool = False,
    ) -> list[dict[str, Any]]:
        """Return sent, pending, and prerequisite-ready counts per Stage-1 Satu Sehat resource."""
        d1, d2 = tgl1.isoformat(), tgl2.isoformat()
        paid_clause = "status_bayar = 'Sudah Bayar' AND " if require_paid_for_encounter else ""
        paid_r_clause = "r.status_bayar = 'Sudah Bayar' AND " if require_paid_for_encounter else ""
        child_wait_note = (
            "Sebagian menunggu Encounter / Sudah Bayar"
            if require_paid_for_encounter
            else "Sebagian menunggu Encounter / NIK"
        )
        specs = [
            (
                "Encounter",
                "satu_sehat_encounter",
                f"SELECT COUNT(*) AS cnt FROM reg_periksa WHERE {paid_clause}tgl_registrasi BETWEEN %s AND %s",
                "SELECT COUNT(*) AS cnt FROM reg_periksa r INNER JOIN satu_sehat_encounter s ON s.no_rawat = r.no_rawat WHERE r.tgl_registrasi BETWEEN %s AND %s AND s.id_encounter <> ''",
                f"SELECT COUNT(*) AS cnt FROM reg_periksa r INNER JOIN pasien p ON r.no_rkm_medis = p.no_rkm_medis INNER JOIN pegawai pg ON pg.nik = r.kd_dokter INNER JOIN satu_sehat_mapping_lokasi_ralan ml ON ml.kd_poli = r.kd_poli LEFT JOIN satu_sehat_encounter s ON s.no_rawat = r.no_rawat WHERE {paid_r_clause}r.tgl_registrasi BETWEEN %s AND %s AND p.no_ktp <> '' AND pg.no_ktp <> '' AND (s.id_encounter IS NULL OR s.id_encounter = '')",
                "Cek mapping lokasi poli / NIK pasien & dokter",
            ),
            (
                "Condition (Diagnosa)",
                "satu_sehat_condition",
                "SELECT COUNT(*) AS cnt FROM diagnosa_pasien dp INNER JOIN reg_periksa r ON r.no_rawat = dp.no_rawat WHERE r.tgl_registrasi BETWEEN %s AND %s",
                "SELECT COUNT(*) AS cnt FROM satu_sehat_condition s INNER JOIN reg_periksa r ON r.no_rawat = s.no_rawat WHERE r.tgl_registrasi BETWEEN %s AND %s AND s.id_condition <> ''",
                "SELECT COUNT(*) AS cnt FROM diagnosa_pasien dp INNER JOIN reg_periksa r ON r.no_rawat = dp.no_rawat INNER JOIN satu_sehat_encounter sse ON sse.no_rawat = r.no_rawat LEFT JOIN satu_sehat_condition s ON s.no_rawat = dp.no_rawat AND s.kd_penyakit = dp.kd_penyakit AND s.status = dp.status WHERE r.tgl_registrasi BETWEEN %s AND %s AND (s.id_condition IS NULL OR s.id_condition = '')",
                child_wait_note,
            ),
            (
                "Procedure (ICD-9)",
                "satu_sehat_procedure",
                "SELECT COUNT(*) AS cnt FROM prosedur_pasien pp INNER JOIN reg_periksa r ON r.no_rawat = pp.no_rawat WHERE r.tgl_registrasi BETWEEN %s AND %s",
                "SELECT COUNT(*) AS cnt FROM satu_sehat_procedure s INNER JOIN reg_periksa r ON r.no_rawat = s.no_rawat WHERE r.tgl_registrasi BETWEEN %s AND %s AND s.id_procedure <> ''",
                "SELECT COUNT(*) AS cnt FROM prosedur_pasien pp INNER JOIN reg_periksa r ON r.no_rawat = pp.no_rawat INNER JOIN satu_sehat_encounter sse ON sse.no_rawat = r.no_rawat LEFT JOIN satu_sehat_procedure s ON s.no_rawat = pp.no_rawat AND s.kode = pp.kode AND s.status = pp.status WHERE r.tgl_registrasi BETWEEN %s AND %s AND (s.id_procedure IS NULL OR s.id_procedure = '')",
                child_wait_note,
            ),
            (
                "Observation (TTV Suhu)",
                "satu_sehat_observationttvsuhu",
                "SELECT ((SELECT COUNT(*) FROM pemeriksaan_ralan pr INNER JOIN reg_periksa r ON r.no_rawat = pr.no_rawat WHERE pr.suhu_tubuh <> '' AND r.tgl_registrasi BETWEEN %s AND %s) + (SELECT COUNT(*) FROM pemeriksaan_ranap pr INNER JOIN reg_periksa r ON r.no_rawat = pr.no_rawat WHERE pr.suhu_tubuh <> '' AND r.tgl_registrasi BETWEEN %s AND %s)) AS cnt",
                "SELECT COUNT(*) AS cnt FROM satu_sehat_observationttvsuhu s INNER JOIN reg_periksa r ON r.no_rawat = s.no_rawat WHERE r.tgl_registrasi BETWEEN %s AND %s AND s.id_observation <> ''",
                "SELECT ((SELECT COUNT(*) FROM pemeriksaan_ralan pr INNER JOIN reg_periksa r ON r.no_rawat = pr.no_rawat INNER JOIN satu_sehat_encounter sse ON sse.no_rawat = r.no_rawat LEFT JOIN satu_sehat_observationttvsuhu s ON s.no_rawat = pr.no_rawat AND s.tgl_perawatan = pr.tgl_perawatan AND s.jam_rawat = pr.jam_rawat AND s.status = 'Ralan' WHERE pr.suhu_tubuh <> '' AND r.tgl_registrasi BETWEEN %s AND %s AND (s.id_observation IS NULL OR s.id_observation = '')) + (SELECT COUNT(*) FROM pemeriksaan_ranap pr INNER JOIN reg_periksa r ON r.no_rawat = pr.no_rawat INNER JOIN satu_sehat_encounter sse ON sse.no_rawat = r.no_rawat LEFT JOIN satu_sehat_observationttvsuhu s ON s.no_rawat = pr.no_rawat AND s.tgl_perawatan = pr.tgl_perawatan AND s.jam_rawat = pr.jam_rawat AND s.status = 'Ranap' WHERE pr.suhu_tubuh <> '' AND r.tgl_registrasi BETWEEN %s AND %s AND (s.id_observation IS NULL OR s.id_observation = ''))) AS cnt",
                "Sebagian menunggu Encounter / NIK",
            ),
            (
                "Immunization (Vaksin)",
                "satu_sehat_immunization",
                "SELECT COUNT(*) AS cnt FROM detail_pemberian_obat dpo INNER JOIN satu_sehat_mapping_vaksin smv ON smv.kode_brng = dpo.kode_brng INNER JOIN reg_periksa r ON r.no_rawat = dpo.no_rawat WHERE dpo.no_batch <> '' AND r.tgl_registrasi BETWEEN %s AND %s",
                "SELECT COUNT(*) AS cnt FROM satu_sehat_immunization s INNER JOIN reg_periksa r ON r.no_rawat = s.no_rawat WHERE r.tgl_registrasi BETWEEN %s AND %s AND s.id_immunization <> ''",
                None,
                "",
            ),
            (
                "MedicationRequest",
                "satu_sehat_medicationrequest",
                "SELECT COUNT(*) AS cnt FROM resep_dokter rd INNER JOIN resep_obat ro ON ro.no_resep = rd.no_resep INNER JOIN reg_periksa r ON r.no_rawat = ro.no_rawat WHERE r.tgl_registrasi BETWEEN %s AND %s",
                "SELECT COUNT(*) AS cnt FROM satu_sehat_medicationrequest s INNER JOIN resep_obat ro ON ro.no_resep = s.no_resep INNER JOIN reg_periksa r ON r.no_rawat = ro.no_rawat WHERE r.tgl_registrasi BETWEEN %s AND %s AND s.id_medicationrequest <> ''",
                "SELECT COUNT(*) AS cnt FROM resep_dokter rd INNER JOIN resep_obat ro ON ro.no_resep = rd.no_resep INNER JOIN reg_periksa r ON r.no_rawat = ro.no_rawat INNER JOIN satu_sehat_encounter sse ON sse.no_rawat = r.no_rawat INNER JOIN satu_sehat_mapping_obat smo ON smo.kode_brng = rd.kode_brng INNER JOIN satu_sehat_medication ssm ON ssm.kode_brng = smo.kode_brng LEFT JOIN satu_sehat_medicationrequest s ON s.no_resep = rd.no_resep AND s.kode_brng = rd.kode_brng WHERE r.tgl_registrasi BETWEEN %s AND %s AND (s.id_medicationrequest IS NULL OR s.id_medicationrequest = '')",
                "Sebagian obat belum mapping KFA / Medication / Encounter",
            ),
            (
                "MedicationDispense",
                "satu_sehat_medicationdispense",
                "SELECT COUNT(*) AS cnt FROM detail_pemberian_obat dpo INNER JOIN satu_sehat_mapping_obat smo ON smo.kode_brng = dpo.kode_brng INNER JOIN reg_periksa r ON r.no_rawat = dpo.no_rawat WHERE r.tgl_registrasi BETWEEN %s AND %s",
                "SELECT COUNT(*) AS cnt FROM satu_sehat_medicationdispense s INNER JOIN reg_periksa r ON r.no_rawat = s.no_rawat WHERE r.tgl_registrasi BETWEEN %s AND %s AND s.id_medicationdispanse <> ''",
                "SELECT COUNT(*) AS cnt FROM detail_pemberian_obat dpo INNER JOIN reg_periksa r ON r.no_rawat = dpo.no_rawat INNER JOIN resep_obat ro ON ro.no_rawat = r.no_rawat AND dpo.tgl_perawatan = ro.tgl_perawatan AND dpo.jam = ro.jam INNER JOIN aturan_pakai ap ON ap.no_rawat = dpo.no_rawat AND ap.tgl_perawatan = dpo.tgl_perawatan AND ap.jam = dpo.jam AND ap.kode_brng = dpo.kode_brng INNER JOIN satu_sehat_encounter sse ON sse.no_rawat = r.no_rawat INNER JOIN satu_sehat_mapping_lokasi_depo_farmasi md ON md.kd_bangsal = dpo.kd_bangsal INNER JOIN satu_sehat_medication ssm ON ssm.kode_brng = dpo.kode_brng LEFT JOIN satu_sehat_medicationdispense s ON s.no_rawat = dpo.no_rawat AND s.tgl_perawatan = dpo.tgl_perawatan AND s.jam = dpo.jam AND s.kode_brng = dpo.kode_brng AND s.no_batch = dpo.no_batch AND s.no_faktur = dpo.no_faktur WHERE r.tgl_registrasi BETWEEN %s AND %s AND (s.id_medicationdispanse IS NULL OR s.id_medicationdispanse = '')",
                "Sebagian menunggu mapping depo / aturan pakai / Medication / Encounter",
            ),
            # --- Stage 2A: Radiologi + Lab PK/MB ---
            (
                "ServiceRequest Radiologi",
                "satu_sehat_servicerequest_radiologi",
                "SELECT COUNT(*) AS cnt FROM permintaan_pemeriksaan_radiologi ppr INNER JOIN permintaan_radiologi pr ON pr.noorder = ppr.noorder INNER JOIN satu_sehat_mapping_radiologi smr ON smr.kd_jenis_prw = ppr.kd_jenis_prw INNER JOIN reg_periksa r ON r.no_rawat = pr.no_rawat WHERE r.tgl_registrasi BETWEEN %s AND %s",
                "SELECT COUNT(*) AS cnt FROM satu_sehat_servicerequest_radiologi s INNER JOIN permintaan_radiologi pr ON pr.noorder = s.noorder INNER JOIN reg_periksa r ON r.no_rawat = pr.no_rawat WHERE r.tgl_registrasi BETWEEN %s AND %s AND s.id_servicerequest <> ''",
                None,
                "",
            ),
            (
                "DiagnosticReport Radiologi",
                "satu_sehat_diagnosticreport_radiologi",
                "SELECT COUNT(*) AS cnt FROM permintaan_pemeriksaan_radiologi ppr INNER JOIN permintaan_radiologi pr ON pr.noorder = ppr.noorder INNER JOIN satu_sehat_mapping_radiologi smr ON smr.kd_jenis_prw = ppr.kd_jenis_prw INNER JOIN reg_periksa r ON r.no_rawat = pr.no_rawat WHERE pr.tgl_hasil <> '0000-00-00' AND r.tgl_registrasi BETWEEN %s AND %s",
                "SELECT COUNT(*) AS cnt FROM satu_sehat_diagnosticreport_radiologi s INNER JOIN permintaan_radiologi pr ON pr.noorder = s.noorder INNER JOIN reg_periksa r ON r.no_rawat = pr.no_rawat WHERE r.tgl_registrasi BETWEEN %s AND %s AND s.id_diagnosticreport <> ''",
                None,
                "",
            ),
            (
                "ServiceRequest Lab PK",
                "satu_sehat_servicerequest_lab",
                "SELECT COUNT(*) AS cnt FROM permintaan_detail_permintaan_lab pd INNER JOIN permintaan_lab pl ON pl.noorder = pd.noorder INNER JOIN satu_sehat_mapping_lab sml ON sml.id_template = pd.id_template INNER JOIN reg_periksa r ON r.no_rawat = pl.no_rawat WHERE r.tgl_registrasi BETWEEN %s AND %s",
                "SELECT COUNT(*) AS cnt FROM satu_sehat_servicerequest_lab s INNER JOIN permintaan_lab pl ON pl.noorder = s.noorder INNER JOIN reg_periksa r ON r.no_rawat = pl.no_rawat WHERE r.tgl_registrasi BETWEEN %s AND %s AND s.id_servicerequest <> ''",
                None,
                "",
            ),
            (
                "DiagnosticReport Lab PK",
                "satu_sehat_diagnosticreport_lab",
                "SELECT COUNT(*) AS cnt FROM permintaan_detail_permintaan_lab pd INNER JOIN permintaan_lab pl ON pl.noorder = pd.noorder INNER JOIN satu_sehat_mapping_lab sml ON sml.id_template = pd.id_template INNER JOIN reg_periksa r ON r.no_rawat = pl.no_rawat WHERE pl.tgl_hasil <> '0000-00-00' AND r.tgl_registrasi BETWEEN %s AND %s",
                "SELECT COUNT(*) AS cnt FROM satu_sehat_diagnosticreport_lab s INNER JOIN permintaan_lab pl ON pl.noorder = s.noorder INNER JOIN reg_periksa r ON r.no_rawat = pl.no_rawat WHERE r.tgl_registrasi BETWEEN %s AND %s AND s.id_diagnosticreport <> ''",
                None,
                "",
            ),
            (
                "ServiceRequest Lab MB",
                "satu_sehat_servicerequest_lab_mb",
                "SELECT COUNT(*) AS cnt FROM permintaan_detail_permintaan_labmb pd INNER JOIN permintaan_labmb pl ON pl.noorder = pd.noorder INNER JOIN satu_sehat_mapping_lab sml ON sml.id_template = pd.id_template INNER JOIN reg_periksa r ON r.no_rawat = pl.no_rawat WHERE r.tgl_registrasi BETWEEN %s AND %s",
                "SELECT COUNT(*) AS cnt FROM satu_sehat_servicerequest_lab_mb s INNER JOIN permintaan_labmb pl ON pl.noorder = s.noorder INNER JOIN reg_periksa r ON r.no_rawat = pl.no_rawat WHERE r.tgl_registrasi BETWEEN %s AND %s AND s.id_servicerequest <> ''",
                None,
                "",
            ),
            (
                "DiagnosticReport Lab MB",
                "satu_sehat_diagnosticreport_lab_mb",
                "SELECT COUNT(*) AS cnt FROM permintaan_detail_permintaan_labmb pd INNER JOIN permintaan_labmb pl ON pl.noorder = pd.noorder INNER JOIN satu_sehat_mapping_lab sml ON sml.id_template = pd.id_template INNER JOIN reg_periksa r ON r.no_rawat = pl.no_rawat WHERE pl.tgl_hasil <> '0000-00-00' AND r.tgl_registrasi BETWEEN %s AND %s",
                "SELECT COUNT(*) AS cnt FROM satu_sehat_diagnosticreport_lab_mb s INNER JOIN permintaan_labmb pl ON pl.noorder = s.noorder INNER JOIN reg_periksa r ON r.no_rawat = pl.no_rawat WHERE r.tgl_registrasi BETWEEN %s AND %s AND s.id_diagnosticreport <> ''",
                None,
                "",
            ),
            # --- Stage 2B: Clinical Complementary ---
            (
                "ClinicalImpression",
                "satu_sehat_clinicalimpression",
                "SELECT ((SELECT COUNT(*) FROM pemeriksaan_ralan pem INNER JOIN reg_periksa r ON r.no_rawat = pem.no_rawat WHERE pem.penilaian <> '' AND r.tgl_registrasi BETWEEN %s AND %s) + (SELECT COUNT(*) FROM pemeriksaan_ranap pem INNER JOIN reg_periksa r ON r.no_rawat = pem.no_rawat WHERE pem.penilaian <> '' AND r.tgl_registrasi BETWEEN %s AND %s)) AS cnt",
                "SELECT COUNT(*) AS cnt FROM satu_sehat_clinicalimpression s INNER JOIN reg_periksa r ON r.no_rawat = s.no_rawat WHERE r.tgl_registrasi BETWEEN %s AND %s AND s.id_clinicalimpression <> ''",
                None,
                "",
            ),
            (
                "CarePlan",
                "satu_sehat_careplan",
                "SELECT ((SELECT COUNT(*) FROM pemeriksaan_ralan pem INNER JOIN reg_periksa r ON r.no_rawat = pem.no_rawat WHERE pem.rtl <> '' AND r.tgl_registrasi BETWEEN %s AND %s) + (SELECT COUNT(*) FROM pemeriksaan_ranap pem INNER JOIN reg_periksa r ON r.no_rawat = pem.no_rawat WHERE pem.rtl <> '' AND r.tgl_registrasi BETWEEN %s AND %s)) AS cnt",
                "SELECT COUNT(*) AS cnt FROM satu_sehat_careplan s INNER JOIN reg_periksa r ON r.no_rawat = s.no_rawat WHERE r.tgl_registrasi BETWEEN %s AND %s AND s.id_careplan <> ''",
                None,
                "",
            ),
            (
                "AllergyIntolerance",
                "satu_sehat_allergy_intolerance",
                "SELECT ((SELECT COUNT(*) FROM pemeriksaan_ralan pem INNER JOIN reg_periksa r ON r.no_rawat = pem.no_rawat WHERE pem.alergi <> '' AND r.tgl_registrasi BETWEEN %s AND %s) + (SELECT COUNT(*) FROM pemeriksaan_ranap pem INNER JOIN reg_periksa r ON r.no_rawat = pem.no_rawat WHERE pem.alergi <> '' AND r.tgl_registrasi BETWEEN %s AND %s)) AS cnt",
                "SELECT COUNT(*) AS cnt FROM satu_sehat_allergy_intolerance s INNER JOIN reg_periksa r ON r.no_rawat = s.no_rawat WHERE r.tgl_registrasi BETWEEN %s AND %s AND s.id_allergy_intolerance <> ''",
                None,
                "",
            ),
            (
                "Diet / Gizi (Composition)",
                "satu_sehat_diet",
                "SELECT COUNT(*) AS cnt FROM catatan_adime_gizi cag INNER JOIN reg_periksa r ON r.no_rawat = cag.no_rawat WHERE cag.instruksi <> '' AND r.tgl_registrasi BETWEEN %s AND %s",
                "SELECT COUNT(*) AS cnt FROM satu_sehat_diet s INNER JOIN reg_periksa r ON r.no_rawat = s.no_rawat WHERE r.tgl_registrasi BETWEEN %s AND %s AND s.id_diet <> ''",
                None,
                "",
            ),
            (
                "MedicationStatement",
                "satu_sehat_medicationstatement",
                "SELECT COUNT(*) AS cnt FROM resep_dokter rd INNER JOIN resep_obat ro ON ro.no_resep = rd.no_resep INNER JOIN reg_periksa r ON r.no_rawat = ro.no_rawat WHERE ro.tgl_penyerahan <> '0000-00-00' AND r.tgl_registrasi BETWEEN %s AND %s",
                "SELECT COUNT(*) AS cnt FROM satu_sehat_medicationstatement s INNER JOIN resep_obat ro ON ro.no_resep = s.no_resep INNER JOIN reg_periksa r ON r.no_rawat = ro.no_rawat WHERE r.tgl_registrasi BETWEEN %s AND %s AND s.id_medicationstatement <> ''",
                None,
                "",
            ),
            (
                "QuestionnaireResponse (Telaah Resep)",
                "satu_sehat_questionresponse_telaah_farmasi",
                "SELECT COUNT(*) AS cnt FROM telaah_farmasi tf INNER JOIN resep_obat ro ON ro.no_resep = tf.no_resep WHERE ro.tgl_peresepan BETWEEN %s AND %s",
                "SELECT COUNT(*) AS cnt FROM satu_sehat_questionresponse_telaah_farmasi s INNER JOIN resep_obat ro ON ro.no_resep = s.no_resep WHERE ro.tgl_peresepan BETWEEN %s AND %s AND s.id_questionresponse <> ''",
                None,
                "",
            ),
        ]

        items: list[dict[str, Any]] = []
        for resource, table, total_sql, sent_sql, ready_sql, note_hint in specs:
            total_params = (d1, d2) * max(1, total_sql.count("%s") // 2)
            sent_params = (d1, d2) * max(1, sent_sql.count("%s") // 2)
            total = self._count_safe(total_sql, total_params)
            sent = self._count_safe(sent_sql, sent_params)
            table_ready = total is not None and sent is not None
            pending = max(0, (total or 0) - (sent or 0)) if table_ready else 0
            ready = pending
            if table_ready and ready_sql and pending > 0:
                ready_params = (d1, d2) * max(1, ready_sql.count("%s") // 2)
                ready_val = self._count_safe(ready_sql, ready_params)
                if ready_val is not None:
                    ready = min(pending, max(0, ready_val))
            blocked = max(0, pending - ready) if table_ready else 0
            items.append(
                {
                    "resource": resource,
                    "table": table,
                    "table_ready": table_ready,
                    "total": total if total is not None else 0,
                    "sent": sent if sent is not None else 0,
                    "pending": pending,
                    "ready": ready,
                    "blocked": blocked,
                    "note": note_hint if blocked > 0 else "",
                }
            )
        return items

    def get_visit_details(
        self,
        tgl1: date,
        tgl2: date,
        *,
        limit: int = 150,
        finished_encounters: set[str] | None = None,
        require_paid_for_encounter: bool = False,
    ) -> list[dict[str, Any]]:
        """Fetch per-visit Satu Sehat Stage-1 progress across Ralan/Ranap core resources in bulk."""
        unavailable: list[str] = []
        row_limit = max(1, min(500, int(limit)))
        visits = self._fetchall_safe(
            "SELECT r.no_rawat, r.tgl_registrasi, r.jam_reg, r.status_lanjut, r.status_bayar, "
            "p.no_rkm_medis, p.nm_pasien, p.no_ktp AS nik_pasien, "
            "pol.nm_poli, pg.no_ktp AS nik_dokter, "
            "IFNULL(map_lok.id_lokasi_satusehat, '') AS id_lokasi_satusehat, "
            "IFNULL(sse.id_encounter, '') AS id_encounter "
            "FROM reg_periksa r "
            "INNER JOIN pasien p ON r.no_rkm_medis = p.no_rkm_medis "
            "INNER JOIN poliklinik pol ON r.kd_poli = pol.kd_poli "
            "LEFT JOIN pegawai pg ON pg.nik = r.kd_dokter "
            "LEFT JOIN satu_sehat_mapping_lokasi_ralan map_lok ON map_lok.kd_poli = pol.kd_poli "
            "LEFT JOIN satu_sehat_encounter sse ON sse.no_rawat = r.no_rawat "
            "WHERE r.tgl_registrasi BETWEEN %s AND %s "
            "ORDER BY r.tgl_registrasi DESC, r.jam_reg DESC "
            "LIMIT %s",
            (tgl1.isoformat(), tgl2.isoformat(), row_limit),
            unavailable,
            "satu_sehat_encounter",
        )
        if not visits:
            return []

        nr_list = [str(v.get("no_rawat") or "").strip() for v in visits if v.get("no_rawat")]
        placeholders = ", ".join(["%s"] * len(nr_list))
        nr_params = tuple(nr_list)

        def _merge_counts(target: dict[str, list[int]], sql: str, params: tuple[Any, ...], label: str) -> None:
            for r in self._fetchall_safe(sql, params, unavailable, label):
                nr = str(r.get("no_rawat") or "").strip()
                if not nr:
                    continue
                cur = target.setdefault(nr, [0, 0])
                cur[0] += int(r.get("tot") or 0)
                cur[1] += int(r.get("sent") or 0)

        diag_map: dict[str, list[int]] = {}
        _merge_counts(
            diag_map,
            f"SELECT dp.no_rawat, COUNT(*) AS tot, "
            f"SUM(CASE WHEN ssc.id_condition IS NOT NULL AND ssc.id_condition <> '' THEN 1 ELSE 0 END) AS sent "
            f"FROM diagnosa_pasien dp LEFT JOIN satu_sehat_condition ssc ON ssc.no_rawat = dp.no_rawat "
            f"AND ssc.kd_penyakit = dp.kd_penyakit AND ssc.status = dp.status "
            f"WHERE dp.no_rawat IN ({placeholders}) GROUP BY dp.no_rawat",
            nr_params,
            "satu_sehat_condition",
        )

        ttv_map: dict[str, list[int]] = {}
        for src_tbl, st_lbl in (("pemeriksaan_ralan", "Ralan"), ("pemeriksaan_ranap", "Ranap")):
            _merge_counts(
                ttv_map,
                f"SELECT pr.no_rawat, COUNT(*) AS tot, "
                f"SUM(CASE WHEN obs.id_observation IS NOT NULL AND obs.id_observation <> '' THEN 1 ELSE 0 END) AS sent "
                f"FROM {src_tbl} pr LEFT JOIN satu_sehat_observationttvsuhu obs ON obs.no_rawat = pr.no_rawat "
                f"AND obs.tgl_perawatan = pr.tgl_perawatan AND obs.jam_rawat = pr.jam_rawat AND obs.status = %s "
                f"WHERE pr.suhu_tubuh <> '' AND pr.no_rawat IN ({placeholders}) GROUP BY pr.no_rawat",
                (st_lbl, *nr_params),
                "satu_sehat_observationttvsuhu",
            )

        proc_map: dict[str, list[int]] = {}
        _merge_counts(
            proc_map,
            f"SELECT pp.no_rawat, COUNT(*) AS tot, "
            f"SUM(CASE WHEN ssp.id_procedure IS NOT NULL AND ssp.id_procedure <> '' THEN 1 ELSE 0 END) AS sent "
            f"FROM prosedur_pasien pp LEFT JOIN satu_sehat_procedure ssp ON ssp.no_rawat = pp.no_rawat "
            f"AND ssp.kode = pp.kode AND ssp.status = pp.status "
            f"WHERE pp.no_rawat IN ({placeholders}) GROUP BY pp.no_rawat",
            nr_params,
            "satu_sehat_procedure",
        )

        resep_map: dict[str, list[int]] = {}
        _merge_counts(
            resep_map,
            f"SELECT ro.no_rawat, COUNT(*) AS tot, "
            f"SUM(CASE WHEN ssmr.id_medicationrequest IS NOT NULL AND ssmr.id_medicationrequest <> '' THEN 1 ELSE 0 END) AS sent "
            f"FROM resep_obat ro INNER JOIN resep_dokter rd ON rd.no_resep = ro.no_resep "
            f"LEFT JOIN satu_sehat_medicationrequest ssmr ON ssmr.no_resep = rd.no_resep AND ssmr.kode_brng = rd.kode_brng "
            f"WHERE ro.no_rawat IN ({placeholders}) GROUP BY ro.no_rawat",
            nr_params,
            "satu_sehat_medicationrequest",
        )
        _merge_counts(
            resep_map,
            f"SELECT ro.no_rawat, COUNT(*) AS tot, "
            f"SUM(CASE WHEN ssmr.id_medicationrequest IS NOT NULL AND ssmr.id_medicationrequest <> '' THEN 1 ELSE 0 END) AS sent "
            f"FROM resep_obat ro INNER JOIN resep_dokter_racikan_detail rd ON rd.no_resep = ro.no_resep "
            f"LEFT JOIN satu_sehat_medicationrequest_racikan ssmr ON ssmr.no_resep = rd.no_resep AND ssmr.kode_brng = rd.kode_brng AND ssmr.no_racik = rd.no_racik "
            f"WHERE ro.no_rawat IN ({placeholders}) GROUP BY ro.no_rawat",
            nr_params,
            "satu_sehat_medicationrequest_racikan",
        )

        finished_set = finished_encounters or set()
        result: list[dict[str, Any]] = []
        for v in visits:
            nr = str(v.get("no_rawat") or "").strip()
            id_enc = str(v.get("id_encounter") or "").strip()
            bayar = str(v.get("status_bayar") or "").strip()
            issues = [
                msg
                for val, msg in (
                    (v.get("nik_pasien"), "NIK Pasien kosong"),
                    (v.get("nik_dokter"), "NIK Dokter kosong"),
                    (v.get("id_lokasi_satusehat"), "Poli belum mapping lokasi"),
                )
                if not str(val or "").strip()
            ]

            d_tot, d_sent = diag_map.get(nr, [0, 0])
            t_tot, t_sent = ttv_map.get(nr, [0, 0])
            p_tot, p_sent = proc_map.get(nr, [0, 0])
            r_tot, r_sent = resep_map.get(nr, [0, 0])

            enc_finished = bool(id_enc) and (nr in finished_set)
            encounter_status = (
                "finished"
                if enc_finished
                else ("arrived" if id_enc else "belum_kirim")
            )
            any_sent = bool(id_enc) or (d_sent + t_sent + p_sent + r_sent) > 0
            all_sub_done = (d_sent >= d_tot) and (t_sent >= t_tot) and (p_sent >= p_tot) and (r_sent >= r_tot)
            if id_enc and all_sub_done:
                status_kirim = "Lengkap"
            elif any_sent:
                status_kirim = "Sebagian"
            elif issues:
                status_kirim = "Kendala Mapping/NIK"
            elif require_paid_for_encounter and bayar != "Sudah Bayar":
                status_kirim = "Belum Bayar"
            else:
                status_kirim = "Pending"

            if issues:
                catatan = ", ".join(issues)
            elif id_enc:
                if enc_finished:
                    catatan = "-"
                elif bayar != "Sudah Bayar":
                    catatan = "Encounter arrived (menunggu Sudah Bayar untuk finished)"
                else:
                    catatan = "Encounter arrived (siap PUT finished)"
            elif require_paid_for_encounter and bayar != "Sudah Bayar":
                catatan = "Menunggu Sudah Bayar"
            elif bayar != "Sudah Bayar":
                catatan = "Siap kirim arrived (Belum Bayar)"
            else:
                catatan = "Siap kirim"

            result.append(
                {
                    "no_rawat": nr,
                    "tgl_registrasi": fmt_date_key(v.get("tgl_registrasi")),
                    "jam_reg": fmt_time_key(v.get("jam_reg")),
                    "no_rkm_medis": str(v.get("no_rkm_medis") or "").strip(),
                    "nm_pasien": str(v.get("nm_pasien") or "").strip(),
                    "nm_poli": str(v.get("nm_poli") or "").strip(),
                    "status_lanjut": str(v.get("status_lanjut") or "").strip(),
                    "status_bayar": bayar,
                    "id_encounter": id_enc,
                    "encounter_status": encounter_status,
                    "diag": f"{d_sent}/{d_tot}",
                    "ttv": f"{t_sent}/{t_tot}",
                    "proc": f"{p_sent}/{p_tot}",
                    "resep": f"{r_sent}/{r_tot}",
                    "status_kirim": status_kirim,
                    "catatan": catatan,
                }
            )
        return result