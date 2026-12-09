"""Pure read-only clinical service and timestamp timeline detector."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any

from mobilejkn.services.task_calculator import (
    _normalize_time_str,
    build_non_jkn_antrean_payload,
    compute_checkin_task1_time,
    compute_checkin_task2_time,
    compute_onsite_base_time,
    compute_onsite_task1_time,
    compute_onsite_task2_time,
    parse_bpjs_task_time,
    parse_mysql_datetime,
)


KROSCEK_TERLAYANI_MACET = "Terlayani (Task Macet)"
KROSCEK_TERLAYANI_FARMASI = "Terlayani (Farmasi Belum)"
KROSCEK_TERLAYANI_LENGKAP = "Terlayani (Lengkap)"
KROSCEK_KLAIM_SUDAH_KOSONG = "Klaim Sudah (Tanpa Jejak)"
KROSCEK_TASK_TANPA_JEJAK = "Task Ada (Tanpa Jejak)"
KROSCEK_POTENSI_BATAL = "Belum Dilayani (Potensi Batal)"
KROSCEK_BATAL_BELUM_T99 = "Batal RS (Belum T99)"
KROSCEK_BATAL_SELESAI = "Batal (T99)"


def classify_queue_kroscek(
    row: dict[str, Any],
    sent_ids: set[str],
    activity: dict[str, int] | None,
) -> tuple[str, str]:
    """Classify a queue row into ``(jejak_layanan, kroscek_status)`` for batch cross-check."""
    counts = activity or {}
    soap = int(counts.get("soap") or 0)
    tindakan = int(counts.get("tindakan") or 0)
    resep = int(counts.get("resep") or 0)
    lab = int(counts.get("lab") or 0)
    rad = int(counts.get("rad") or 0)
    nota = int(counts.get("nota") or 0)

    traces: list[str] = []
    if soap > 0:
        traces.append("SOAP")
    if tindakan > 0:
        traces.append("Tindakan")
    if resep > 0:
        traces.append("Resep")
    if lab > 0:
        traces.append("Lab")
    if rad > 0:
        traces.append("Rad")
    if nota > 0:
        traces.append("Nota")

    jejak_layanan = ", ".join(traces) if traces else "-"
    has_clinical = len(traces) > 0

    stts = str(row.get("stts") or "").strip()
    jkn_status = str(row.get("status") or "").strip()

    if "99" in sent_ids:
        return (jejak_layanan, KROSCEK_BATAL_SELESAI)
    if stts == "Batal" or jkn_status == "Batal":
        return (jejak_layanan, KROSCEK_BATAL_BELUM_T99)

    if has_clinical:
        core_poli_done = {"1", "2", "3", "4", "5"}.issubset(sent_ids)
        if not core_poli_done:
            return (jejak_layanan, KROSCEK_TERLAYANI_MACET)
        if resep > 0 and ("6" not in sent_ids or "7" not in sent_ids):
            return (jejak_layanan, KROSCEK_TERLAYANI_FARMASI)
        return (jejak_layanan, KROSCEK_TERLAYANI_LENGKAP)

    if stts == "Sudah":
        return (jejak_layanan, KROSCEK_KLAIM_SUDAH_KOSONG)
    if any(tid in sent_ids for tid in ("4", "5", "6", "7")):
        return (jejak_layanan, KROSCEK_TASK_TANPA_JEJAK)
    return (jejak_layanan, KROSCEK_POTENSI_BATAL)


@dataclass
class DetectedServiceEvent:
    """Single chronological clinical or queue event detected for a patient visit."""

    service_type: str
    label: str
    timestamp: datetime
    source_table: str
    detail: str
    task_hint: str | None = None


@dataclass
class ServiceTimelineReport:
    """Complete read-only service timeline, recommendations, and anomaly warnings."""

    no_rawat: str
    detected_services: list[str] = field(default_factory=list)
    events: list[DetectedServiceEvent] = field(default_factory=list)
    sent_tasks: dict[str, str] = field(default_factory=dict)
    recommended_times: dict[str, datetime | None] = field(
        default_factory=lambda: {"4": None, "5": None, "6": None, "7": None}
    )
    warnings: list[str] = field(default_factory=list)
    unavailable_sources: list[str] = field(default_factory=list)


_CLINICAL_RANGE_SOURCES: tuple[tuple[str, str, str, str, str], ...] = (
    ("pemeriksaan_ralan", "soap_poli", "SOAP Poli", "pemeriksaan_ralan", "SOAP"),
    ("rawat_jl_dr", "tindakan_dokter", "Tindakan Dokter", "rawat_jl_dr", "tindakan dokter"),
    ("rawat_jl_pr", "tindakan_perawat", "Tindakan Perawat", "rawat_jl_pr", "tindakan perawat"),
    ("rawat_jl_drpr", "tindakan_drpr", "Tindakan Dokter & Perawat", "rawat_jl_drpr", "tindakan dr+pr"),
)


def _parse_combined_date_time(date_val: Any, time_val: Any) -> datetime | None:
    if date_val is None or time_val is None:
        return None
    d_str = str(date_val).strip()
    if not d_str or d_str.startswith("0000-00-00"):
        return None
    return parse_mysql_datetime(f"{d_str} {_normalize_time_str(time_val)}")


def _append_service(services: list[str], name: str) -> None:
    if name not in services:
        services.append(name)


def _extract_range_events(
    raw_data: dict[str, Any],
    services: list[str],
    events: list[DetectedServiceEvent],
    poli_start_candidates: list[datetime],
    poli_end_candidates: list[datetime],
) -> None:
    """Extract earliest/latest timestamps from SOAP and outpatient procedure tables."""
    for key, service_type, service_name, source_table, unit_label in _CLINICAL_RANGE_SOURCES:
        info = raw_data.get(key)
        if not isinstance(info, dict):
            continue
        first_dt = parse_mysql_datetime(info.get("first_ts"))
        last_dt = parse_mysql_datetime(info.get("last_ts"))
        total = int(info.get("total") or 0)
        if first_dt is None and last_dt is None:
            continue

        _append_service(services, service_name)
        count_detail = f"{total} {unit_label}" if total > 0 else unit_label
        if first_dt is not None:
            poli_start_candidates.append(first_dt)
            poli_end_candidates.append(first_dt)
            events.append(
                DetectedServiceEvent(
                    service_type=service_type,
                    label=f"{service_name} (Awal)" if last_dt and last_dt != first_dt else service_name,
                    timestamp=first_dt,
                    source_table=source_table,
                    detail=count_detail,
                    task_hint="4",
                )
            )
        if last_dt is not None and last_dt != first_dt:
            poli_end_candidates.append(last_dt)
            events.append(
                DetectedServiceEvent(
                    service_type=service_type,
                    label=f"{service_name} (Akhir)",
                    timestamp=last_dt,
                    source_table=source_table,
                    detail=count_detail,
                    task_hint="5",
                )
            )


def _extract_support_orders(
    raw_data: dict[str, Any],
    services: list[str],
    events: list[DetectedServiceEvent],
    poli_start_candidates: list[datetime],
) -> None:
    """Extract Lab and Radiology order/result timestamps."""
    order_defs = (
        ("permintaan_lab", "lab", "Order Lab", "permintaan_lab"),
        ("permintaan_radiologi", "radiologi", "Order Radiologi", "permintaan_radiologi"),
    )
    for key, service_type, service_name, source_table in order_defs:
        info = raw_data.get(key)
        if not isinstance(info, dict):
            continue
        req_dt = parse_mysql_datetime(info.get("first_ts"))
        res_dt = parse_mysql_datetime(info.get("last_hasil_ts"))
        total = int(info.get("total") or 0)
        if req_dt is None and res_dt is None:
            continue

        _append_service(services, service_name)
        detail = f"{total} permintaan" if total > 0 else service_name
        if req_dt is not None:
            poli_start_candidates.append(req_dt)
            events.append(
                DetectedServiceEvent(
                    service_type=service_type,
                    label=service_name,
                    timestamp=req_dt,
                    source_table=source_table,
                    detail=detail,
                    task_hint="4",
                )
            )
        if res_dt is not None:
            events.append(
                DetectedServiceEvent(
                    service_type=service_type,
                    label=f"Hasil {service_name.replace('Order ', '')}",
                    timestamp=res_dt,
                    source_table=source_table,
                    detail=detail,
                )
            )


def _extract_resep_events(
    raw_data: dict[str, Any],
    services: list[str],
    events: list[DetectedServiceEvent],
    poli_end_candidates: list[datetime],
) -> tuple[datetime | None, datetime | None, datetime | None]:
    """Extract prescription written, pharmacy validation (Task 6), and handover (Task 7)."""
    resep = raw_data.get("resep_obat")
    if not isinstance(resep, dict):
        return (None, None, None)

    no_resep = str(resep.get("no_resep") or "").strip()
    is_racikan = bool(resep.get("is_racikan", False))
    resep_kind = "Racikan" if is_racikan else "Non Racikan"
    detail = f"no_resep={no_resep or '-'} ({resep_kind})"

    peresepan_dt = parse_mysql_datetime(resep.get("peresepan_ts"))
    perawatan_dt = parse_mysql_datetime(resep.get("perawatan_ts"))
    penyerahan_dt = parse_mysql_datetime(resep.get("penyerahan_ts"))

    if peresepan_dt is not None or perawatan_dt is not None or penyerahan_dt is not None or no_resep:
        _append_service(services, "Resep/Farmasi")

    if peresepan_dt is not None:
        poli_end_candidates.append(peresepan_dt)
        events.append(
            DetectedServiceEvent(
                service_type="resep",
                label="Resep Ditulis di Poli",
                timestamp=peresepan_dt,
                source_table="resep_obat.tgl_peresepan",
                detail=detail,
                task_hint="5",
            )
        )

    is_ralan = str(resep.get("status") or "ralan").strip().lower() == "ralan"
    task6_dt = perawatan_dt if is_ralan else None
    task7_dt = penyerahan_dt if is_ralan else None

    if perawatan_dt is not None:
        events.append(
            DetectedServiceEvent(
                service_type="resep",
                label="Validasi Resep Farmasi",
                timestamp=perawatan_dt,
                source_table="resep_obat.tgl_perawatan",
                detail=detail,
                task_hint="6" if is_ralan else None,
            )
        )
    if penyerahan_dt is not None:
        events.append(
            DetectedServiceEvent(
                service_type="resep",
                label="Penyerahan Obat Farmasi",
                timestamp=penyerahan_dt,
                source_table="resep_obat.tgl_penyerahan",
                detail=detail,
                task_hint="7" if is_ralan else None,
            )
        )
    return (peresepan_dt, task6_dt, task7_dt)


def analyze_service_timeline(no_rawat: str, raw_data: dict[str, Any]) -> ServiceTimelineReport:
    """Analyze raw Khanza table snapshots into a chronological read-only service timeline."""
    services: list[str] = []
    events: list[DetectedServiceEvent] = []
    warnings: list[str] = []
    poli_start_candidates: list[datetime] = []
    poli_end_candidates: list[datetime] = []

    sent_tasks: dict[str, str] = {}
    for item in raw_data.get("sent_tasks") or ():
        tid = str(item.get("taskid") or "").strip()
        if tid:
            sent_tasks[tid] = str(item.get("waktu") or "").strip()

    reg_dt: datetime | None = None
    reg = raw_data.get("reg_periksa")
    if isinstance(reg, dict):
        reg_dt = _parse_combined_date_time(reg.get("tgl_registrasi"), reg.get("jam_reg"))
        if reg_dt is not None:
            _append_service(services, "Registrasi")
            events.append(
                DetectedServiceEvent(
                    service_type="registrasi",
                    label="Registrasi Kunjungan",
                    timestamp=reg_dt,
                    source_table="reg_periksa",
                    detail=f"stts={reg.get('stts') or '-'}, kd_pj={reg.get('kd_pj') or '-'}",
                )
            )
        if str(reg.get("stts") or "").strip() == "Batal":
            _append_service(services, "Batal")

    validasi_dt: datetime | None = None
    mobile_jkn = raw_data.get("mobile_jkn")
    if isinstance(mobile_jkn, dict):
        validasi_dt = parse_mysql_datetime(mobile_jkn.get("validasi"))
        if validasi_dt is not None:
            _append_service(services, "Check-in JKN")
            events.append(
                DetectedServiceEvent(
                    service_type="checkin_jkn",
                    label="Check-in Mobile JKN",
                    timestamp=validasi_dt,
                    source_table="referensi_mobilejkn_bpjs",
                    detail=f"nobooking={mobile_jkn.get('nobooking') or '-'} ({mobile_jkn.get('status') or '-'})",
                    task_hint="3",
                )
            )

    mutasi_diterima_dt: datetime | None = None
    mutasi_kembali_dt: datetime | None = None
    mutasi = raw_data.get("mutasi_berkas")
    if isinstance(mutasi, dict):
        dikirim_dt = parse_mysql_datetime(mutasi.get("dikirim"))
        mutasi_diterima_dt = parse_mysql_datetime(mutasi.get("diterima"))
        mutasi_kembali_dt = parse_mysql_datetime(mutasi.get("kembali"))
        if dikirim_dt is not None or mutasi_diterima_dt is not None or mutasi_kembali_dt is not None:
            _append_service(services, "Mutasi Berkas")
        if dikirim_dt is not None:
            events.append(
                DetectedServiceEvent(
                    service_type="mutasi_berkas",
                    label="Berkas Dikirim ke Poli",
                    timestamp=dikirim_dt,
                    source_table="mutasi_berkas.dikirim",
                    detail="Mutasi berkas",
                )
            )
        if mutasi_diterima_dt is not None:
            poli_start_candidates.append(mutasi_diterima_dt)
            events.append(
                DetectedServiceEvent(
                    service_type="mutasi_berkas",
                    label="Berkas Diterima Poli",
                    timestamp=mutasi_diterima_dt,
                    source_table="mutasi_berkas.diterima",
                    detail="Fallback Task 4",
                    task_hint="4",
                )
            )
        if mutasi_kembali_dt is not None:
            events.append(
                DetectedServiceEvent(
                    service_type="mutasi_berkas",
                    label="Berkas Kembali dari Poli",
                    timestamp=mutasi_kembali_dt,
                    source_table="mutasi_berkas.kembali",
                    detail="Sumber Task 5",
                    task_hint="5",
                )
            )

    _extract_range_events(raw_data, services, events, poli_start_candidates, poli_end_candidates)
    _extract_support_orders(raw_data, services, events, poli_start_candidates)
    peresepan_dt, task6_dt, task7_dt = _extract_resep_events(
        raw_data, services, events, poli_end_candidates
    )

    task4_dt = min(poli_start_candidates) if poli_start_candidates else None

    if mutasi_kembali_dt is not None:
        task5_dt: datetime | None = mutasi_kembali_dt
    elif poli_end_candidates:
        if task6_dt is not None:
            before_task6 = [dt for dt in poli_end_candidates if dt <= task6_dt]
            task5_dt = max(before_task6) if before_task6 else max(poli_end_candidates)
        else:
            task5_dt = max(poli_end_candidates)
    else:
        task5_dt = None

    if mutasi_diterima_dt is None and mutasi_kembali_dt is None:
        warnings.append("mutasi_berkas kosong/tidak dipakai (mode ERM tanpa berkas fisik).")

    task3_anchor = parse_mysql_datetime(sent_tasks.get("3")) or validasi_dt or reg_dt
    if task3_anchor is not None and task4_dt is not None and task4_dt < task3_anchor:
        warnings.append(
            f"Anomali urutan: kandidat Task 4 ({task4_dt:%H:%M:%S}) lebih awal dari Task 3/registrasi ({task3_anchor:%H:%M:%S})."
        )

    if task5_dt is not None and task6_dt is not None and task5_dt > task6_dt:
        warnings.append(
            f"Anomali urutan: kandidat Task 5 ({task5_dt:%H:%M:%S}) lebih lambat dari Task 6 validasi resep ({task6_dt:%H:%M:%S})."
        )

    if peresepan_dt is not None and task6_dt is None:
        warnings.append("Resep sudah ditulis di poli (tgl_peresepan), tetapi belum divalidasi farmasi (Task 6).")
    elif task6_dt is not None and task7_dt is None:
        warnings.append("Resep sudah divalidasi farmasi (Task 6), tetapi obat belum diserahkan (Task 7).")

    events.sort(key=lambda ev: (ev.timestamp, ev.source_table, ev.label))
    unavailable = [str(s) for s in (raw_data.get("unavailable_sources") or ())]

    return ServiceTimelineReport(
        no_rawat=no_rawat,
        detected_services=services,
        events=events,
        sent_tasks=sent_tasks,
        recommended_times={"4": task4_dt, "5": task5_dt, "6": task6_dt, "7": task7_dt},
        warnings=warnings,
        unavailable_sources=unavailable,
    )


TASK_LABELS: dict[str, str] = {
    "1": "Mulai Tunggu Admisi",
    "2": "Akhir Tunggu Admisi",
    "3": "Mulai Tunggu Poli",
    "4": "Mulai Pelayanan Poli",
    "5": "Selesai Pelayanan Poli",
    "6": "Validasi Resep Farmasi",
    "7": "Penyerahan Obat Farmasi",
}


@dataclass
class ManualTaskStep:
    """Single Task ID row (T1..T7) prepared for manual inspection/submission."""

    task_id: str
    label: str
    sent_local: datetime | None = None
    suggested_time: datetime | None = None
    bpjs_time: datetime | None = None
    selected_default: bool = False


@dataclass
class ManualTaskPlan:
    """Complete manual task recovery plan for one patient visit."""

    no_rawat: str
    kodebooking: str
    is_checkin: bool
    nm_pasien: str
    stts: str
    steps: list[ManualTaskStep] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)
    needs_add_antrean: bool = False
    add_antrean_payload: dict[str, Any] | None = None
    resep_info: dict[str, Any] | None = None


def build_manual_task_plan(
    no_rawat: str,
    context: dict[str, Any],
    bpjs_tasks: list[dict[str, Any]] | None = None,
) -> ManualTaskPlan:
    """Build suggested T1..T7 timestamps and BPJS reconciliation hints for one visit."""
    raw_data = dict(context.get("raw_data") or {})
    reg_detail = context.get("reg_detail") or raw_data.get("reg_periksa") or {}
    jadwal = context.get("jadwal")
    bpjs_mappings = context.get("bpjs_mappings") or ("", "")
    kode_bpjs = str(context.get("kode_bpjs") or "").strip()
    resep_info = context.get("resep_info")

    report = analyze_service_timeline(no_rawat, raw_data)
    mobile_jkn = raw_data.get("mobile_jkn")
    nobooking = (
        str(mobile_jkn.get("nobooking") or "").strip()
        if isinstance(mobile_jkn, dict)
        else ""
    )
    is_checkin = bool(nobooking)
    kodebooking = nobooking if is_checkin else no_rawat

    nm_pasien = str(reg_detail.get("nm_pasien") or "-").strip()
    stts = str(reg_detail.get("stts") or "-").strip()
    warnings: list[str] = list(report.warnings)

    sent_local: dict[str, datetime] = {}
    for tid, raw_ts in report.sent_tasks.items():
        parsed = parse_mysql_datetime(raw_ts)
        if parsed is not None:
            sent_local[tid] = parsed

    bpjs_map: dict[str, datetime] = {}
    for item in bpjs_tasks or ():
        tid = str(item.get("taskid") or "").strip()
        if not tid:
            continue
        parsed_bpjs = parse_bpjs_task_time(item.get("wakturs") or item.get("waktu"))
        if parsed_bpjs is not None:
            bpjs_map[tid] = parsed_bpjs

    suggested: dict[str, datetime | None] = {str(i): None for i in range(1, 8)}
    if is_checkin:
        validasi = parse_mysql_datetime(
            mobile_jkn.get("validasi") if isinstance(mobile_jkn, dict) else None
        )
        if validasi is not None:
            suggested["1"] = compute_checkin_task1_time(validasi, no_rawat)
            suggested["2"] = compute_checkin_task2_time(validasi, no_rawat)
            suggested["3"] = validasi
        else:
            warnings.append("Waktu validasi Check-in Mobile JKN kosong; isi waktu T1-T3 secara manual.")
    else:
        tgl_reg = str(reg_detail.get("tgl_registrasi") or "").strip()
        jam_reg = str(reg_detail.get("jam_reg") or "").strip()
        jam_mulai = str(jadwal.get("jam_mulai") or jam_reg).strip() if isinstance(jadwal, dict) else jam_reg
        try:
            base_dt = compute_onsite_base_time(tgl_reg, jam_reg, jam_mulai)
            suggested["1"] = compute_onsite_task1_time(base_dt, no_rawat)
            suggested["2"] = compute_onsite_task2_time(base_dt, no_rawat)
            suggested["3"] = base_dt
        except ValueError:
            warnings.append("Tanggal/jam registrasi onsite tidak valid; isi waktu T1-T3 secara manual.")

    for tid in ("4", "5", "6", "7"):
        suggested[tid] = report.recommended_times.get(tid)

    if suggested["5"] is None and stts == "Sudah":
        anchor = suggested["4"] or sent_local.get("4") or suggested["3"] or sent_local.get("3")
        if anchor is not None:
            suggested["5"] = anchor + timedelta(minutes=5)

    needs_add_antrean = False
    add_antrean_payload: dict[str, Any] | None = None
    kd_pj = str(reg_detail.get("kd_pj") or "").strip()
    if (
        not is_checkin
        and kd_pj != kode_bpjs
        and "1" not in sent_local
        and "1" not in bpjs_map
    ):
        needs_add_antrean = True
        kd_dokter_bpjs, kd_poli_bpjs = bpjs_mappings
        if isinstance(jadwal, dict) and kd_dokter_bpjs and kd_poli_bpjs:
            try:
                add_antrean_payload = build_non_jkn_antrean_payload(
                    reg_detail, kd_poli_bpjs, kd_dokter_bpjs, jadwal
                )
            except (KeyError, TypeError, ValueError) as exc:
                warnings.append(f"Payload /antrean/add Non-JKN gagal dibentuk: {exc}")
        else:
            warnings.append(
                "Pasien Non-JKN belum terdaftar di BPJS (/antrean/add), tetapi jadwal/mapping BPJS belum lengkap."
            )

    steps: list[ManualTaskStep] = []
    for tid in ("1", "2", "3", "4", "5", "6", "7"):
        local_dt = sent_local.get(tid)
        bpjs_dt = bpjs_map.get(tid)
        cand_dt = bpjs_dt or suggested.get(tid)
        # Auto-select missing poli tasks (T1..T5) or validated pharmacy tasks (T6/T7) with timestamps.
        is_unsent = local_dt is None and bpjs_dt is None
        default_pick = is_unsent and cand_dt is not None and (tid in {"1", "2", "3", "4", "5"} or suggested.get(tid) is not None)
        steps.append(
            ManualTaskStep(
                task_id=tid,
                label=TASK_LABELS[tid],
                sent_local=local_dt,
                suggested_time=cand_dt,
                bpjs_time=bpjs_dt,
                selected_default=default_pick,
            )
        )

    return ManualTaskPlan(
        no_rawat=no_rawat,
        kodebooking=kodebooking,
        is_checkin=is_checkin,
        nm_pasien=nm_pasien,
        stts=stts,
        steps=steps,
        warnings=warnings,
        needs_add_antrean=needs_add_antrean,
        add_antrean_payload=add_antrean_payload,
        resep_info=resep_info,
    )


def validate_manual_task_selection(
    selected_tasks: list[tuple[str, datetime]],
    sent_local: dict[str, datetime],
    *,
    now: datetime | None = None,
) -> list[str]:
    """Validate task contiguity, monotonic increasing timestamps, and future-time guard."""
    if not selected_tasks:
        return ["Pilih minimal satu Task ID untuk dikirim."]

    errors: list[str] = []
    seen_ids: set[str] = set()
    duplicates: list[str] = []
    for tid, _dt in selected_tasks:
        if tid in seen_ids and tid not in duplicates:
            duplicates.append(tid)
        seen_ids.add(tid)
    if duplicates:
        errors.append(f"Duplikat Task ID pada permintaan: {', '.join(duplicates)}.")

    selected_map = {tid: dt for tid, dt in selected_tasks}
    combined = {**sent_local, **selected_map}

    for tid in sorted(selected_map.keys(), key=int):
        tid_num = int(tid)
        if tid_num > 1:
            prev_tid = str(tid_num - 1)
            if prev_tid not in combined:
                errors.append(
                    f"Task {tid} tidak bisa dikirim sebelum Task {prev_tid} terkirim atau ikut dipilih."
                )

    current_now = now or datetime.now()
    for tid, dt in selected_map.items():
        if dt > current_now + timedelta(minutes=1):
            errors.append(
                f"Waktu Task {tid} ({dt:%Y-%m-%d %H:%M:%S}) tidak boleh melebihi waktu sekarang."
            )

    prev_tid: str | None = None
    prev_dt: datetime | None = None
    for tid in ("1", "2", "3", "4", "5", "6", "7"):
        if tid not in combined:
            continue
        curr_dt = combined[tid]
        if prev_tid is not None and prev_dt is not None and curr_dt <= prev_dt:
            errors.append(
                f"Waktu Task {tid} ({curr_dt:%H:%M:%S}) harus lebih lambat dari Task {prev_tid} ({prev_dt:%H:%M:%S})."
            )
        prev_tid = tid
        prev_dt = curr_dt

    return errors
