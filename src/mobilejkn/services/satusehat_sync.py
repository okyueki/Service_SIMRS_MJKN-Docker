"""Core FHIR R4 sync engine and payload builders for Kemenkes Satu Sehat (Stage 1)."""

from __future__ import annotations

from collections import Counter, deque
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from datetime import date, datetime
import json
from pathlib import Path
import re
import sqlite3
import threading
import time
from typing import Any

from mobilejkn.satusehat.client import SatuSehatClient, SatuSehatResponse
from mobilejkn.satusehat.orthanc_client import OrthancClient
from mobilejkn.satusehat.repository import (
    TTV_SPECS,
    SatuSehatRepository,
    VitalSignSpec,
    fmt_date_key,
    fmt_time_key,
)
from mobilejkn.services.sync_engine import SyncEvent

_KESADARAN_MAP = {
    "Compos Mentis": "Alert",
    "Somnolence": "Voice",
    "Sopor": "Pain",
    "Coma": "Unresponsive",
}
_NUM_RE = re.compile(r"\d+(?:\.\d+)?")
_TTV_BY_KEY: dict[str, VitalSignSpec] = {spec.key: spec for spec in TTV_SPECS}


@dataclass
class SatuSehatSyncSummary:
    """Outcome counters and per-phase durations for one Satu Sehat sync cycle."""

    mode: str = "full"
    processed: int = 0
    succeeded: int = 0
    failed: int = 0
    skipped: int = 0
    by_resource: dict[str, int] = field(default_factory=dict)
    timings: dict[str, float] = field(default_factory=dict)
    errors: list[str] = field(default_factory=list)
    traces: list[dict[str, Any]] = field(default_factory=list)


def _fmt_iso_wib(tgl: Any, jam: Any) -> str:
    d = fmt_date_key(tgl)
    t = fmt_time_key(jam)
    return f"{d}T{t}+07:00" if d else ""


def _is_valid_date(val: Any) -> bool:
    d = fmt_date_key(val)
    return bool(d) and not d.startswith("0000-00-00")


def _fmt_iso_wib_dt(dt_val: Any) -> str:
    if isinstance(dt_val, datetime):
        return dt_val.strftime("%Y-%m-%dT%H:%M:%S+07:00")
    raw = str(dt_val or "").strip()
    if not raw or raw.startswith("0000-00-00"):
        return ""
    parts = raw.replace("T", " ").split(" ", 1)
    d = fmt_date_key(parts[0])
    t = fmt_time_key(parts[1] if len(parts) > 1 else "00:00:00")
    return f"{d}T{t}+07:00" if d else ""


def _fmt_narrative(raw: Any) -> str:
    return (
        str(raw or "")
        .replace("\r\n", "<br>")
        .replace("\r", "<br>")
        .replace("\n", "<br>")
        .replace("\t", " ")
        .strip()
    )


def _dedupe_rows(
    rows: list[dict[str, Any]], key_fn: Callable[[dict[str, Any]], tuple[Any, ...]]
) -> list[dict[str, Any]]:
    seen: set[tuple[Any, ...]] = set()
    out: list[dict[str, Any]] = []
    for row in rows:
        k = key_fn(row)
        if k not in seen:
            seen.add(k)
            out.append(row)
    return out


def load_allergy_rules(explicit_path: str | Path | None = None) -> list[dict[str, str]]:
    """Load optional Khanza ``alergisatusehat.iyem`` keyword-to-FHIR allergy mappings."""
    candidates: list[Path] = []
    if explicit_path:
        candidates.append(Path(explicit_path))
    candidates.extend(
        [
            Path("/app/data/alergisatusehat.iyem"),
            Path("cache/alergisatusehat.iyem"),
        ]
    )
    for path in candidates:
        if not path.is_file():
            continue
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except Exception:
            continue
        raw_list = data.get("alergi") if isinstance(data, dict) else None
        if not isinstance(raw_list, list):
            continue
        rules: list[dict[str, str]] = []
        for item in raw_list:
            if not isinstance(item, dict):
                continue
            kw = str(item.get("keyword") or "").strip()
            cat = str(item.get("category") or "").strip()
            if kw and cat:
                rules.append(
                    {
                        "keyword": kw.lower(),
                        "category": cat,
                        "coding_system": str(item.get("coding_system") or "").strip(),
                        "coding_code": str(item.get("coding_code") or "").strip(),
                        "coding_display": str(item.get("coding_display") or "").strip(),
                        "text": str(item.get("text") or kw).strip(),
                    }
                )
        return rules
    return []


def _parse_number(raw: Any) -> float | None:
    text = str(raw or "").strip().replace(",", ".")
    if not text:
        return None
    try:
        return float(text)
    except ValueError:
        m = _NUM_RE.search(text)
        return float(m.group(0)) if m else None


def _parse_signa(aturan: Any) -> tuple[float, int]:
    """Parse Khanza aturan pakai like '3x1' into ``(dose_qty, daily_frequency)``."""
    parts = str(aturan or "").lower().split("x", 1)
    first = _parse_number(parts[0]) if parts else None
    second = _parse_number(parts[1]) if len(parts) > 1 else None
    dose_qty = first if (first is not None and first > 0) else 1.0
    freq = max(1, int(round(second))) if (second is not None and second > 0) else 1
    return (dose_qty, freq)


def _parse_tensi(raw: Any) -> tuple[float, float] | None:
    text = str(raw or "").strip()
    if not text or "/" not in text:
        return None
    left, right = text.split("/", 1)
    sys_val = _parse_number(left)
    dia_val = _parse_number(right)
    if sys_val is None or dia_val is None:
        return None
    return (sys_val, dia_val)


def map_kesadaran_text(raw: Any) -> str:
    """Translate Khanza consciousness label to Satu Sehat ACVPU display text."""
    text = str(raw or "").strip()
    for src, dst in _KESADARAN_MAP.items():
        text = text.replace(src, dst)
    return text or "Alert"


# --- FHIR R4 Payload Builders ---


def build_encounter_payload(
    row: dict[str, Any],
    *,
    organization_id: str,
    patient_id: str,
    practitioner_id: str,
    encounter_id: str = "",
) -> dict[str, Any]:
    """Build FHIR R4 Encounter create (arrived) or finish (PUT) payload."""
    kd_poli = str(row.get("kd_poli") or "").strip()
    status_lanjut = str(row.get("status_lanjut") or "Ralan").strip()
    if kd_poli == "IGDK":
        class_code, class_display = ("EMER", "emergency")
    elif status_lanjut == "Ralan":
        class_code, class_display = ("AMB", "ambulatory")
    else:
        class_code, class_display = ("IMP", "inpatient encounter")

    start_iso = _fmt_iso_wib(row.get("tgl_registrasi"), row.get("jam_reg"))
    status_val = "finished" if encounter_id else "arrived"

    payload: dict[str, Any] = {
        "resourceType": "Encounter",
        "status": status_val,
        "class": {
            "system": "http://terminology.hl7.org/CodeSystem/v3-ActCode",
            "code": class_code,
            "display": class_display,
        },
        "subject": {
            "reference": f"Patient/{patient_id}",
            "display": str(row.get("nm_pasien") or "").strip(),
        },
        "participant": [
            {
                "type": [
                    {
                        "coding": [
                            {
                                "system": "http://terminology.hl7.org/CodeSystem/v3-ParticipationType",
                                "code": "ATND",
                                "display": "attender",
                            }
                        ]
                    }
                ],
                "individual": {
                    "reference": f"Practitioner/{practitioner_id}",
                    "display": str(row.get("nm_dokter") or "").strip(),
                },
            }
        ],
        "period": {"start": start_iso},
        "location": [
            {
                "location": {
                    "reference": f"Location/{str(row.get('id_lokasi_satusehat') or '').strip()}",
                    "display": str(row.get("nm_poli") or "").strip(),
                }
            }
        ],
        "statusHistory": [
            {
                "status": "arrived",
                "period": {"start": start_iso, "end": start_iso},
            }
        ],
        "serviceProvider": {"reference": f"Organization/{organization_id.strip()}"},
        "identifier": [
            {
                "system": f"http://sys-ids.kemkes.go.id/encounter/{organization_id.strip()}",
                "value": str(row.get("no_rawat") or "").strip(),
            }
        ],
    }
    if encounter_id:
        payload["id"] = encounter_id
    return payload


def build_condition_payload(row: dict[str, Any], *, patient_id: str) -> dict[str, Any]:
    """Build FHIR R4 Condition (ICD-10 encounter diagnosis) payload."""
    tgl = fmt_date_key(row.get("tgl_registrasi"))
    jam = fmt_time_key(row.get("jam_reg"))
    nm_pasien = str(row.get("nm_pasien") or "").strip()
    return {
        "resourceType": "Condition",
        "clinicalStatus": {
            "coding": [
                {
                    "system": "http://terminology.hl7.org/CodeSystem/condition-clinical",
                    "code": "active",
                    "display": "Active",
                }
            ]
        },
        "category": [
            {
                "coding": [
                    {
                        "system": "http://terminology.hl7.org/CodeSystem/condition-category",
                        "code": "encounter-diagnosis",
                        "display": "Encounter Diagnosis",
                    }
                ]
            }
        ],
        "code": {
            "coding": [
                {
                    "system": "http://hl7.org/fhir/sid/icd-10",
                    "code": str(row.get("kd_penyakit") or "").strip(),
                    "display": str(row.get("nm_penyakit") or "").strip(),
                }
            ]
        },
        "subject": {"reference": f"Patient/{patient_id}", "display": nm_pasien},
        "encounter": {
            "reference": f"Encounter/{str(row.get('id_encounter') or '').strip()}",
            "display": f"Diagnosa pasien {nm_pasien} tanggal {tgl} {jam}",
        },
    }


def build_vital_observation_payload(
    spec: VitalSignSpec,
    row: dict[str, Any],
    *,
    status_lanjut: str,
    patient_id: str,
    practitioner_id: str,
) -> dict[str, Any] | None:
    """Build FHIR R4 Observation payload from a ``VitalSignSpec`` and row, or None if invalid."""
    tgl = fmt_date_key(row.get("tgl_perawatan"))
    jam = fmt_time_key(row.get("jam_rawat"))
    iso_dt = f"{tgl}T{jam}+07:00"
    area_label = "Rawat Jalan/IGD" if status_lanjut == "Ralan" else "Rawat Inap"

    payload: dict[str, Any] = {
        "resourceType": "Observation",
        "status": "final",
        "category": [
            {
                "coding": [
                    {
                        "system": "http://terminology.hl7.org/CodeSystem/observation-category",
                        "code": spec.category_code,
                        "display": spec.category_display,
                    }
                ]
            }
        ],
        "code": {
            "coding": [
                {
                    "system": spec.system,
                    "code": spec.code,
                    "display": spec.display,
                }
            ]
        },
        "subject": {"reference": f"Patient/{patient_id}"},
        "performer": [{"reference": f"Practitioner/{practitioner_id}"}],
        "encounter": {
            "reference": f"Encounter/{str(row.get('id_encounter') or '').strip()}",
            "display": (
                f"Pemeriksaan Fisik {spec.label} di {area_label}, "
                f"Pasien {str(row.get('nm_pasien') or '').strip()} Pada Tanggal {tgl} Jam {jam}"
            ),
        },
        "effectiveDateTime": iso_dt,
        "issued": iso_dt,
    }

    raw_val = row.get("vital_value")
    if spec.kind == "kesadaran":
        payload["valueCodeableConcept"] = {"text": map_kesadaran_text(raw_val)}
        return payload

    if spec.kind == "tensi":
        parsed = _parse_tensi(raw_val)
        if parsed is None:
            return None
        systolic, diastolic = parsed
        payload["code"]["text"] = "Blood pressure systolic & diastolic"
        payload["component"] = [
            {
                "code": {
                    "coding": [
                        {
                            "system": "http://loinc.org",
                            "code": "8480-6",
                            "display": "Systolic blood pressure",
                        }
                    ]
                },
                "valueQuantity": {
                    "value": systolic,
                    "unit": "mmHg",
                    "system": "http://unitsofmeasure.org",
                    "code": "mm[Hg]",
                },
            },
            {
                "code": {
                    "coding": [
                        {
                            "system": "http://loinc.org",
                            "code": "8462-4",
                            "display": "Diastolic blood pressure",
                        }
                    ]
                },
                "valueQuantity": {
                    "value": diastolic,
                    "unit": "mmHg",
                    "system": "http://unitsofmeasure.org",
                    "code": "mm[Hg]",
                },
            },
        ]
        return payload

    numeric = _parse_number(raw_val)
    if numeric is None:
        return None
    vq: dict[str, Any] = {
        "value": numeric,
        "system": "http://unitsofmeasure.org",
        "code": spec.unit_code,
    }
    if spec.unit_display:
        vq["unit"] = spec.unit_display
    payload["valueQuantity"] = vq
    return payload


def build_procedure_payload(row: dict[str, Any], *, patient_id: str) -> dict[str, Any]:
    """Build FHIR R4 Procedure (ICD-9-CM) payload."""
    start_iso = _fmt_iso_wib(row.get("tgl_registrasi"), row.get("jam_reg"))
    nm_pasien = str(row.get("nm_pasien") or "").strip()
    return {
        "resourceType": "Procedure",
        "status": "completed",
        "category": {
            "coding": [
                {
                    "system": "http://snomed.info/sct",
                    "code": "103693007",
                    "display": "Diagnostic procedure",
                }
            ],
            "text": "Diagnostic procedure",
        },
        "code": {
            "coding": [
                {
                    "system": "http://hl7.org/fhir/sid/icd-9-cm",
                    "code": str(row.get("kode") or "").strip(),
                    "display": str(row.get("deskripsi_panjang") or "").strip(),
                }
            ]
        },
        "subject": {"reference": f"Patient/{patient_id}", "display": nm_pasien},
        "encounter": {
            "reference": f"Encounter/{str(row.get('id_encounter') or '').strip()}",
            "display": f"Prosedur kepada {nm_pasien} tanggal {start_iso}",
        },
        "performedPeriod": {"start": start_iso, "end": start_iso},
    }


def build_immunization_payload(
    row: dict[str, Any], *, patient_id: str, practitioner_id: str
) -> dict[str, Any]:
    """Build FHIR R4 Immunization payload matching Khanza Satu Sehat schema."""
    occ_iso = _fmt_iso_wib(row.get("tgl_perawatan"), row.get("jam"))
    qty = _parse_number(row.get("jml")) or 1.0
    dose_num = max(1, int(round(_parse_number(row.get("aturan")) or 1)))
    payload: dict[str, Any] = {
        "resourceType": "Immunization",
        "status": "completed",
        "vaccineCode": {
            "coding": [
                {
                    "system": str(row.get("vaksin_system") or "").strip(),
                    "code": str(row.get("vaksin_code") or "").strip(),
                    "display": str(row.get("vaksin_display") or "").strip(),
                }
            ]
        },
        "patient": {"reference": f"Patient/{patient_id}"},
        "encounter": {"reference": f"Encounter/{str(row.get('id_encounter') or '').strip()}"},
        "occurrenceDateTime": occ_iso,
        "recorded": occ_iso,
        "primarySource": True,
        "location": {
            "reference": f"Location/{str(row.get('id_lokasi_satusehat') or '').strip()}",
            "display": str(row.get("nm_poli") or "").strip(),
        },
        "lotNumber": str(row.get("no_batch") or "").strip(),
        "route": {
            "coding": [
                {
                    "system": str(row.get("route_system") or "").strip(),
                    "code": str(row.get("route_code") or "").strip(),
                    "display": str(row.get("route_display") or "").strip(),
                }
            ]
        },
        "doseQuantity": {
            "value": qty,
            "unit": str(row.get("dose_quantity_unit") or "").strip(),
            "system": str(row.get("dose_quantity_system") or "").strip(),
            "code": str(row.get("dose_quantity_code") or "").strip(),
        },
        "performer": [
            {
                "function": {
                    "coding": [
                        {
                            "system": "http://terminology.hl7.org/CodeSystem/v2-0443",
                            "code": "AP",
                            "display": "Administering Provider",
                        }
                    ]
                },
                "actor": {"reference": f"Practitioner/{practitioner_id}"},
            }
        ],
        "reasonCode": [
            {
                "coding": [
                    {
                        "system": "http://terminology.kemkes.go.id/CodeSystem/immunization-reason",
                        "code": "IM-Program",
                        "display": "Imunisasi Program",
                    }
                ]
            }
        ],
        "protocolApplied": [{"doseNumberPositiveInt": dose_num}],
    }
    exp_date = fmt_date_key(row.get("tgl_kadaluarsa"))
    if exp_date and not exp_date.startswith("0000"):
        payload["expirationDate"] = exp_date
    return payload


def build_medication_payload(row: dict[str, Any], *, organization_id: str) -> dict[str, Any]:
    """Build FHIR R4 Medication PUT update payload."""
    status_raw = str(row.get("status") or "1").strip()
    med_status = "inactive" if status_raw == "0" else "active"
    return {
        "resourceType": "Medication",
        "id": str(row.get("id_medication") or "").strip(),
        "meta": {
            "profile": ["https://fhir.kemkes.go.id/r4/StructureDefinition/Medication"]
        },
        "identifier": [
            {
                "system": f"http://sys-ids.kemkes.go.id/medication/{organization_id.strip()}",
                "use": "official",
                "value": str(row.get("kode_brng") or "").strip(),
            }
        ],
        "code": {
            "coding": [
                {
                    "system": str(row.get("obat_system") or "").strip(),
                    "code": str(row.get("obat_code") or "").strip(),
                    "display": str(row.get("obat_display") or "").strip(),
                }
            ]
        },
        "status": med_status,
        "form": {
            "coding": [
                {
                    "system": str(row.get("form_system") or "").strip(),
                    "code": str(row.get("form_code") or "").strip(),
                    "display": str(row.get("form_display") or "").strip(),
                }
            ]
        },
        "extension": [
            {
                "url": "https://fhir.kemkes.go.id/r4/StructureDefinition/MedicationType",
                "valueCodeableConcept": {
                    "coding": [
                        {
                            "system": "http://terminology.kemkes.go.id/CodeSystem/medication-type",
                            "code": "NC",
                            "display": "Non-compound",
                        }
                    ]
                },
            }
        ],
    }


def build_medication_request_payload(
    row: dict[str, Any],
    *,
    organization_id: str,
    status_lanjut: str,
    patient_id: str,
    practitioner_id: str,
) -> dict[str, Any]:
    """Build FHIR R4 MedicationRequest payload for Ralan/Ranap (non-racikan or racikan)."""
    cat_code = "outpatient" if status_lanjut == "Ralan" else "inpatient"
    cat_display = "Outpatient" if status_lanjut == "Ralan" else "Inpatient"
    no_racik = str(row.get("no_racik") or "").strip()
    kode_brng = str(row.get("kode_brng") or "").strip()
    item_val = f"{kode_brng}-{no_racik}" if no_racik else kode_brng
    dose_qty, freq = _parse_signa(row.get("aturan_pakai"))
    disp_qty = _parse_number(row.get("jml")) or 1.0
    denom_code = str(row.get("denominator_code") or "").strip()
    denom_sys = str(row.get("denominator_system") or "").strip()

    return {
        "resourceType": "MedicationRequest",
        "identifier": [
            {
                "system": f"http://sys-ids.kemkes.go.id/prescription/{organization_id.strip()}",
                "use": "official",
                "value": str(row.get("no_resep") or "").strip(),
            },
            {
                "system": f"http://sys-ids.kemkes.go.id/prescription-item/{organization_id.strip()}",
                "use": "official",
                "value": item_val,
            },
        ],
        "status": "completed",
        "intent": "order",
        "category": [
            {
                "coding": [
                    {
                        "system": "http://terminology.hl7.org/CodeSystem/medicationrequest-category",
                        "code": cat_code,
                        "display": cat_display,
                    }
                ]
            }
        ],
        "medicationReference": {
            "reference": f"Medication/{str(row.get('id_medication') or '').strip()}",
            "display": str(row.get("obat_display") or "").strip(),
        },
        "subject": {
            "reference": f"Patient/{patient_id}",
            "display": str(row.get("nm_pasien") or "").strip(),
        },
        "encounter": {"reference": f"Encounter/{str(row.get('id_encounter') or '').strip()}"},
        "authoredOn": _fmt_iso_wib(row.get("tgl_peresepan"), row.get("jam_peresepan")),
        "requester": {
            "reference": f"Practitioner/{practitioner_id}",
            "display": str(row.get("nm_dokter") or "").strip(),
        },
        "dosageInstruction": [
            {
                "sequence": 1,
                "patientInstruction": str(row.get("aturan_pakai") or "").strip(),
                "timing": {"repeat": {"frequency": freq, "period": 1, "periodUnit": "d"}},
                "route": {
                    "coding": [
                        {
                            "system": str(row.get("route_system") or "").strip(),
                            "code": str(row.get("route_code") or "").strip(),
                            "display": str(row.get("route_display") or "").strip(),
                        }
                    ]
                },
                "doseAndRate": [
                    {
                        "doseQuantity": {
                            "value": dose_qty,
                            "unit": denom_code,
                            "system": denom_sys,
                            "code": denom_code,
                        }
                    }
                ],
            }
        ],
        "dispenseRequest": {
            "quantity": {
                "value": disp_qty,
                "unit": denom_code,
                "system": denom_sys,
                "code": denom_code,
            },
            "performer": {"reference": f"Organization/{organization_id.strip()}"},
        },
    }


def build_medication_dispense_payload(
    row: dict[str, Any],
    *,
    organization_id: str,
    status_lanjut: str,
    patient_id: str,
    practitioner_id: str,
) -> dict[str, Any]:
    """Build FHIR R4 MedicationDispense payload for Ralan/Ranap in WIB (+07:00)."""
    cat_code = "outpatient" if status_lanjut == "Ralan" else "inpatient"
    cat_display = "Outpatient" if status_lanjut == "Ralan" else "Inpatient"
    dose_qty, freq = _parse_signa(row.get("aturan"))
    disp_qty = _parse_number(row.get("jml")) or 1.0
    denom_code = str(row.get("denominator_code") or "").strip()
    denom_sys = str(row.get("denominator_system") or "").strip()

    payload: dict[str, Any] = {
        "resourceType": "MedicationDispense",
        "identifier": [
            {
                "system": f"http://sys-ids.kemkes.go.id/prescription/{organization_id.strip()}",
                "use": "official",
                "value": str(row.get("no_resep") or "").strip(),
            },
            {
                "system": f"http://sys-ids.kemkes.go.id/prescription-item/{organization_id.strip()}",
                "use": "official",
                "value": str(row.get("kode_brng") or "").strip(),
            },
        ],
        "status": "completed",
        "category": {
            "coding": [
                {
                    "system": "http://terminology.hl7.org/fhir/CodeSystem/medicationdispense-category",
                    "code": cat_code,
                    "display": cat_display,
                }
            ]
        },
        "medicationReference": {
            "reference": f"Medication/{str(row.get('id_medication') or '').strip()}",
            "display": str(row.get("obat_display") or "").strip(),
        },
        "subject": {
            "reference": f"Patient/{patient_id}",
            "display": str(row.get("nm_pasien") or "").strip(),
        },
        "context": {"reference": f"Encounter/{str(row.get('id_encounter') or '').strip()}"},
        "performer": [
            {
                "actor": {
                    "reference": f"Practitioner/{practitioner_id}",
                    "display": str(row.get("nm_dokter") or "").strip(),
                }
            }
        ],
        "location": {
            "reference": f"Location/{str(row.get('id_lokasi_satusehat') or '').strip()}",
            "display": str(row.get("nm_bangsal") or "").strip(),
        },
        "quantity": {"system": denom_sys, "code": denom_code, "value": disp_qty},
        "whenPrepared": _fmt_iso_wib(row.get("tgl_peresepan"), row.get("jam_peresepan")),
        "whenHandedOver": _fmt_iso_wib(row.get("tgl_perawatan"), row.get("jam")),
        "dosageInstruction": [
            {
                "sequence": 1,
                "text": str(row.get("aturan") or "").strip(),
                "timing": {"repeat": {"frequency": freq, "period": 1, "periodUnit": "d"}},
                "route": {
                    "coding": [
                        {
                            "system": str(row.get("route_system") or "").strip(),
                            "code": str(row.get("route_code") or "").strip(),
                            "display": str(row.get("route_display") or "").strip(),
                        }
                    ]
                },
                "doseAndRate": [
                    {
                        "doseQuantity": {
                            "value": dose_qty,
                            "unit": denom_code,
                            "system": denom_sys,
                            "code": denom_code,
                        }
                    }
                ],
            }
        ],
    }
    id_req = str(row.get("id_medicationrequest") or "").strip()
    if id_req:
        payload["authorizingPrescription"] = [{"reference": f"MedicationRequest/{id_req}"}]
    return payload


def build_service_request_payload(
    row: dict[str, Any],
    *,
    organization_id: str,
    patient_id: str,
    practitioner_id: str,
    kind: str,  # "rad" | "lab"
) -> dict[str, Any]:
    """Build FHIR R4 ServiceRequest payload for Radiology or Lab PK/MB."""
    org = organization_id.strip()
    noorder = str(row.get("noorder") or "").strip()
    if kind == "rad":
        id_sys = f"http://sys-ids.kemkes.go.id/acsn/{org}"
        id_val = f"{noorder.replace('PR', '')}{str(row.get('kd_jenis_prw') or '').strip()}"
        cat_code, cat_display = ("363679005", "Imaging")
        order_label = str(row.get("nm_perawatan") or "").strip()
        perf_display = "Ruang Radiologi/Petugas Radiologi"
    else:
        id_sys = f"http://sys-ids.kemkes.go.id/servicerequest/{org}"
        id_val = f"{noorder}.{str(row.get('id_template') or '').strip()}"
        cat_code, cat_display = ("108252007", "Laboratory procedure")
        order_label = str(row.get("Pemeriksaan") or row.get("nm_perawatan") or "").strip()
        perf_display = "Ruang Laborat/Petugas Laborat"

    tgl_permintaan = fmt_date_key(row.get("tgl_permintaan"))
    jam_permintaan = fmt_time_key(row.get("jam_permintaan"))
    return {
        "resourceType": "ServiceRequest",
        "identifier": [{"system": id_sys, "value": id_val}],
        "status": "active",
        "intent": "order",
        "category": [
            {
                "coding": [
                    {
                        "system": "http://snomed.info/sct",
                        "code": cat_code,
                        "display": cat_display,
                    }
                ]
            }
        ],
        "code": {
            "coding": [
                {
                    "system": str(row.get("system") or "").strip(),
                    "code": str(row.get("code") or "").strip(),
                    "display": str(row.get("display") or "").strip(),
                }
            ],
            "text": order_label,
        },
        "subject": {"reference": f"Patient/{patient_id}"},
        "encounter": {
            "reference": f"Encounter/{str(row.get('id_encounter') or '').strip()}",
            "display": (
                f"Permintaan {order_label} atas nama pasien {str(row.get('nm_pasien') or '').strip()} "
                f"No.RM {str(row.get('no_rkm_medis') or '').strip()} "
                f"No.Rawat {str(row.get('no_rawat') or '').strip()}, "
                f"pada tanggal {tgl_permintaan} {jam_permintaan}"
            ),
        },
        "authoredOn": _fmt_iso_wib(tgl_permintaan, jam_permintaan),
        "requester": {
            "reference": f"Practitioner/{practitioner_id}",
            "display": str(row.get("nama") or "").strip(),
        },
        "performer": [
            {
                "reference": f"Organization/{org}",
                "display": perf_display,
            }
        ],
        "reasonCode": [{"text": str(row.get("diagnosa_klinis") or "-").strip() or "-"}],
    }


def build_specimen_payload(
    row: dict[str, Any],
    *,
    organization_id: str,
    patient_id: str,
    kind: str,  # "rad" | "lab"
) -> dict[str, Any] | None:
    """Build FHIR R4 Specimen payload for Radiology or Lab PK/MB."""
    if not _is_valid_date(row.get("tgl_sampel")):
        return None
    org = organization_id.strip()
    noorder = str(row.get("noorder") or "").strip()
    suffix = (
        str(row.get("kd_jenis_prw") or "").strip()
        if kind == "rad"
        else str(row.get("id_template") or "").strip()
    )
    return {
        "resourceType": "Specimen",
        "identifier": [
            {
                "system": f"http://sys-ids.kemkes.go.id/specimen/{org}",
                "value": f"{noorder}.{suffix}",
            }
        ],
        "status": "available",
        "type": {
            "coding": [
                {
                    "system": str(row.get("sampel_system") or "").strip(),
                    "code": str(row.get("sampel_code") or "").strip(),
                    "display": str(row.get("sampel_display") or "").strip(),
                }
            ]
        },
        "subject": {
            "reference": f"Patient/{patient_id}",
            "display": str(row.get("nm_pasien") or "").strip(),
        },
        "request": [
            {"reference": f"ServiceRequest/{str(row.get('id_servicerequest') or '').strip()}"}
        ],
        "receivedTime": _fmt_iso_wib(row.get("tgl_sampel"), row.get("jam_sampel")),
    }


def build_diagnostic_observation_payload(
    row: dict[str, Any],
    *,
    organization_id: str,
    patient_id: str,
    practitioner_id: str,
    kind: str,  # "rad" | "lab"
) -> dict[str, Any] | None:
    """Build FHIR R4 Observation payload for Radiology or Lab PK/MB results."""
    if not _is_valid_date(row.get("tgl_hasil")):
        return None
    org = organization_id.strip()
    noorder = str(row.get("noorder") or "").strip()
    tgl_hasil = fmt_date_key(row.get("tgl_hasil"))
    jam_hasil = fmt_time_key(row.get("jam_hasil"))
    issued_iso = _fmt_iso_wib(tgl_hasil, jam_hasil)

    if kind == "rad":
        id_val = f"{noorder}.{str(row.get('kd_jenis_prw') or '').strip()}"
        cat_code, cat_display = ("imaging", "Imaging")
        val_text = _fmt_narrative(row.get("hasil"))
        enc_display = (
            f"Hasil Pemeriksaan Radiologi {str(row.get('nm_perawatan') or '').strip()} "
            f"No.Rawat {str(row.get('no_rawat') or '').strip()}, "
            f"Atas Nama Pasien {str(row.get('nm_pasien') or '').strip()}, "
            f"No.RM {str(row.get('no_rkm_medis') or '').strip()}, "
            f"Pada Tanggal {tgl_hasil} {jam_hasil}"
        )
    else:
        id_val = f"{noorder}.{str(row.get('id_template') or '').strip()}"
        cat_code, cat_display = ("laboratory", "Laboratory")
        nilai = str(row.get("nilai") or "").strip()
        satuan = str(row.get("satuan") or "").strip()
        rujukan = str(row.get("nilai_rujukan") or "").strip()
        ket = str(row.get("keterangan") or "").strip()
        raw_val = f"Hasil Lab : {nilai} {satuan}, Nilai Rujukan : {rujukan}"
        if ket:
            raw_val += f", Keterangan : {ket}"
        val_text = _fmt_narrative(raw_val)
        label = str(row.get("Pemeriksaan") or row.get("display") or "").strip()
        enc_display = (
            f"Hasil Pemeriksaan Lab {label} No.Rawat {str(row.get('no_rawat') or '').strip()}, "
            f"Atas Nama Pasien {str(row.get('nm_pasien') or '').strip()}, "
            f"No.RM {str(row.get('no_rkm_medis') or '').strip()}, "
            f"Pada Tanggal {tgl_hasil} {jam_hasil}"
        )

    if not val_text:
        return None
    return {
        "resourceType": "Observation",
        "identifier": [
            {
                "system": f"http://sys-ids.kemkes.go.id/observation/{org}",
                "value": id_val,
            }
        ],
        "status": "final",
        "category": [
            {
                "coding": [
                    {
                        "system": "http://terminology.hl7.org/CodeSystem/observation-category",
                        "code": cat_code,
                        "display": cat_display,
                    }
                ]
            }
        ],
        "code": {
            "coding": [
                {
                    "system": str(row.get("system") or "").strip(),
                    "code": str(row.get("code") or "").strip(),
                    "display": str(row.get("display") or "").strip(),
                }
            ]
        },
        "subject": {"reference": f"Patient/{patient_id}"},
        "performer": [{"reference": f"Practitioner/{practitioner_id}"}],
        "encounter": {
            "reference": f"Encounter/{str(row.get('id_encounter') or '').strip()}",
            "display": enc_display,
        },
        "specimen": {"reference": f"Specimen/{str(row.get('id_specimen') or '').strip()}"},
        "effectiveDateTime": issued_iso,
        "issued": issued_iso,
        "valueString": val_text,
    }


def build_diagnostic_report_payload(
    row: dict[str, Any],
    *,
    organization_id: str,
    patient_id: str,
    practitioner_id: str,
    kind: str,  # "rad" | "lab"
) -> dict[str, Any] | None:
    """Build FHIR R4 DiagnosticReport payload for Radiology or Lab PK/MB."""
    if not _is_valid_date(row.get("tgl_hasil")):
        return None
    org = organization_id.strip()
    noorder = str(row.get("noorder") or "").strip()
    issued_iso = _fmt_iso_wib(row.get("tgl_hasil"), row.get("jam_hasil"))
    if kind == "rad":
        sys_suffix, cat_code, cat_display = ("rad", "RAD", "Radiology")
        id_val = f"{noorder}.{str(row.get('kd_jenis_prw') or '').strip()}"
        conclusion = _fmt_narrative(row.get("hasil"))
    else:
        sys_suffix, cat_code, cat_display = ("lab", "LAB", "Laboratory")
        id_val = f"{noorder}.{str(row.get('id_template') or '').strip()}"
        conclusion = _fmt_narrative(row.get("kesan"))

    return {
        "resourceType": "DiagnosticReport",
        "identifier": [
            {
                "system": f"http://sys-ids.kemkes.go.id/diagnostic/{org}/{sys_suffix}",
                "use": "official",
                "value": id_val,
            }
        ],
        "status": "final",
        "category": [
            {
                "coding": [
                    {
                        "system": "http://terminology.hl7.org/CodeSystem/v2-0074",
                        "code": cat_code,
                        "display": cat_display,
                    }
                ]
            }
        ],
        "code": {
            "coding": [
                {
                    "code": str(row.get("code") or "").strip(),
                    "display": str(row.get("display") or "").strip(),
                    "system": str(row.get("system") or "").strip(),
                }
            ]
        },
        "subject": {"reference": f"Patient/{patient_id}"},
        "encounter": {"reference": f"Encounter/{str(row.get('id_encounter') or '').strip()}"},
        "effectiveDateTime": issued_iso,
        "issued": issued_iso,
        "performer": [{"reference": f"Practitioner/{practitioner_id}"}],
        "specimen": [{"reference": f"Specimen/{str(row.get('id_specimen') or '').strip()}"}],
        "result": [{"reference": f"Observation/{str(row.get('id_observation') or '').strip()}"}],
        "basedOn": [
            {"reference": f"ServiceRequest/{str(row.get('id_servicerequest') or '').strip()}"}
        ],
        "conclusion": conclusion,
    }


def build_clinical_impression_payload(
    row: dict[str, Any],
    *,
    patient_id: str,
    practitioner_id: str,
) -> dict[str, Any]:
    """Build FHIR R4 ClinicalImpression payload from SOAP assessment + Condition."""
    iso_dt = _fmt_iso_wib(row.get("tgl_perawatan"), row.get("jam_rawat"))
    keluhan = _fmt_narrative(row.get("keluhan"))
    pemeriksaan = _fmt_narrative(row.get("pemeriksaan"))
    return {
        "resourceType": "ClinicalImpression",
        "status": "completed",
        "description": f"{keluhan}, {pemeriksaan}".strip(" ,"),
        "subject": {"reference": f"Patient/{patient_id}"},
        "encounter": {"reference": f"Encounter/{str(row.get('id_encounter') or '').strip()}"},
        "effectiveDateTime": iso_dt,
        "date": iso_dt,
        "assessor": {"reference": f"Practitioner/{practitioner_id}"},
        "summary": _fmt_narrative(row.get("penilaian")),
        "finding": [
            {
                "itemCodeableConcept": {
                    "coding": [
                        {
                            "system": "http://hl7.org/fhir/sid/icd-10",
                            "code": str(row.get("kd_penyakit") or "").strip(),
                            "display": str(row.get("nm_penyakit") or "").strip(),
                        }
                    ]
                },
                "itemReference": {
                    "reference": f"Condition/{str(row.get('id_condition') or '').strip()}"
                },
            }
        ],
        "prognosisCodeableConcept": [
            {
                "coding": [
                    {
                        "system": "http://terminology.kemkes.go.id/CodeSystem/clinical-term",
                        "code": "PR000001",
                        "display": "Prognosis",
                    }
                ]
            }
        ],
    }


def build_care_plan_payload(
    row: dict[str, Any],
    *,
    organization_id: str,
    patient_id: str,
    practitioner_id: str,
    status_lanjut: str,
) -> dict[str, Any]:
    """Build FHIR R4 CarePlan payload from SOAP RTL instructions."""
    cat_code, cat_display = (
        ("736271009", "Outpatient care plan")
        if status_lanjut == "Ralan"
        else ("736353004", "Inpatient care plan")
    )
    nm_pasien = str(row.get("nm_pasien") or "").strip()
    no_rawat = str(row.get("no_rawat") or "").strip()
    tgl_reg = fmt_date_key(row.get("tgl_registrasi"))
    return {
        "resourceType": "CarePlan",
        "identifier": {
            "system": f"http://sys-ids.kemkes.go.id/careplan/{organization_id.strip()}",
            "value": no_rawat,
        },
        "title": "Instruksi Medik dan Keperawatan Pasien",
        "status": "active",
        "category": [
            {
                "coding": [
                    {
                        "system": "http://snomed.info/sct",
                        "code": cat_code,
                        "display": cat_display,
                    }
                ]
            }
        ],
        "intent": "plan",
        "description": _fmt_narrative(row.get("rtl")),
        "subject": {"reference": f"Patient/{patient_id}", "display": nm_pasien},
        "encounter": {
            "reference": f"Encounter/{str(row.get('id_encounter') or '').strip()}",
            "display": f"Kunjungan {nm_pasien} pada tanggal {tgl_reg} dengan nomor kunjungan {no_rawat}",
        },
        "created": _fmt_iso_wib(row.get("tgl_perawatan"), row.get("jam_rawat")),
        "author": {
            "reference": f"Practitioner/{practitioner_id}",
            "display": str(row.get("nama") or "").strip(),
        },
    }


def match_allergy_rule(
    raw_alergi: Any, rules: list[dict[str, str]]
) -> dict[str, str] | None:
    """Return the first matching allergy mapping rule for free-text allergy input."""
    text = str(raw_alergi or "").strip().lower()
    if not text or not rules:
        return None
    return next((r for r in rules if r["keyword"] in text), None)


def build_allergy_intolerance_payload(
    row: dict[str, Any],
    *,
    organization_id: str,
    patient_id: str,
    practitioner_id: str,
    rules: list[dict[str, str]],
) -> dict[str, Any] | None:
    """Build FHIR R4 AllergyIntolerance payload if keyword matches loaded allergy rules."""
    matched = match_allergy_rule(row.get("alergi"), rules)
    if matched is None:
        return None
    nm_pasien = str(row.get("nm_pasien") or "").strip()
    no_rawat = str(row.get("no_rawat") or "").strip()
    tgl_reg = fmt_date_key(row.get("tgl_registrasi"))
    jam_reg = fmt_time_key(row.get("jam_reg"))
    return {
        "resourceType": "AllergyIntolerance",
        "identifier": [
            {
                "system": f"http://sys-ids.kemkes.go.id/allergy/{organization_id.strip()}",
                "value": no_rawat,
            }
        ],
        "clinicalStatus": {
            "coding": [
                {
                    "system": "http://terminology.hl7.org/CodeSystem/allergyintolerance-clinical",
                    "code": "active",
                    "display": "Active",
                }
            ]
        },
        "verificationStatus": {
            "coding": [
                {
                    "system": "http://terminology.hl7.org/CodeSystem/allergyintolerance-verification",
                    "code": "confirmed",
                    "display": "Confirmed",
                }
            ]
        },
        "category": [matched["category"]],
        "code": {
            "coding": [
                {
                    "system": matched["coding_system"],
                    "code": matched["coding_code"],
                    "display": matched["coding_display"],
                }
            ],
            "text": matched["text"],
        },
        "patient": {"reference": f"Patient/{patient_id}", "display": nm_pasien},
        "encounter": {
            "reference": f"Encounter/{str(row.get('id_encounter') or '').strip()}",
            "display": f"Kunjungan {nm_pasien} pada tanggal {tgl_reg} {jam_reg} dengan nomor kunjungan {no_rawat}",
        },
        "recordedDate": _fmt_iso_wib(row.get("tgl_perawatan"), row.get("jam_rawat")),
        "recorder": {
            "reference": f"Practitioner/{practitioner_id}",
            "display": str(row.get("nama") or "").strip(),
        },
    }


def build_diet_composition_payload(
    row: dict[str, Any],
    *,
    organization_id: str,
    patient_id: str,
    practitioner_id: str,
) -> dict[str, Any] | None:
    """Build FHIR R4 Composition payload for ADIME nutrition/diet instructions."""
    date_iso = _fmt_iso_wib_dt(row.get("tanggal"))
    div_text = _fmt_narrative(row.get("instruksi"))
    if not date_iso or not div_text:
        return None
    org = organization_id.strip()
    nm_pasien = str(row.get("nm_pasien") or "").strip()
    no_rawat = str(row.get("no_rawat") or "").strip()
    tgl_reg = fmt_date_key(row.get("tgl_registrasi"))
    return {
        "resourceType": "Composition",
        "identifier": {
            "system": f"http://sys-ids.kemkes.go.id/composition/{org}",
            "value": no_rawat,
        },
        "status": "final",
        "type": {
            "coding": [
                {
                    "system": "http://loinc.org",
                    "code": "18842-5",
                    "display": "Discharge summary",
                }
            ]
        },
        "category": [
            {
                "coding": [
                    {
                        "system": "http://loinc.org",
                        "code": "LP173421-1",
                        "display": "Report",
                    }
                ]
            }
        ],
        "subject": {"reference": f"Patient/{patient_id}", "display": nm_pasien},
        "encounter": {
            "reference": f"Encounter/{str(row.get('id_encounter') or '').strip()}",
            "display": f"Kunjungan {nm_pasien} pada tanggal {tgl_reg} dengan nomor kunjungan {no_rawat}",
        },
        "date": date_iso,
        "author": [
            {
                "reference": f"Practitioner/{practitioner_id}",
                "display": str(row.get("nama") or "").strip(),
            }
        ],
        "title": "Modul Gizi",
        "custodian": {"reference": f"Organization/{org}"},
        "section": [
            {
                "code": {
                    "coding": [
                        {
                            "system": "http://loinc.org",
                            "code": "42344-2",
                            "display": "Discharge diet (narrative)",
                        }
                    ]
                },
                "text": {"status": "additional", "div": div_text},
            }
        ],
    }


def build_medication_statement_payload(
    row: dict[str, Any],
    *,
    organization_id: str,
    status_lanjut: str,
    patient_id: str,
) -> dict[str, Any] | None:
    """Build FHIR R4 MedicationStatement payload for dispensed prescriptions."""
    if not _is_valid_date(row.get("tgl_penyerahan")):
        return None
    dose_qty, freq = _parse_signa(row.get("aturan_pakai"))
    no_resep = str(row.get("no_resep") or "").strip()
    kode_brng = str(row.get("kode_brng") or "").strip()
    no_racik = str(row.get("no_racik") or "").strip()
    id_val = f"{no_resep}-{kode_brng}-{no_racik}" if no_racik else f"{no_resep}-{kode_brng}"
    cat_code, cat_disp = (
        ("outpatient", "Outpatient")
        if status_lanjut == "Ralan"
        else ("inpatient", "Inpatient")
    )
    nm_pasien = str(row.get("nm_pasien") or "").strip()
    denom_code = str(row.get("denominator_code") or "").strip()
    denom_sys = str(row.get("denominator_system") or "").strip()
    return {
        "resourceType": "MedicationStatement",
        "identifier": [
            {
                "system": f"http://sys-ids.kemkes.go.id/medicationstatement/{organization_id.strip()}",
                "use": "official",
                "value": id_val,
            }
        ],
        "status": "completed",
        "category": {
            "coding": [
                {
                    "system": "http://terminology.hl7.org/CodeSystem/medication-statement-category",
                    "code": cat_code,
                    "display": cat_disp,
                }
            ]
        },
        "medicationReference": {
            "reference": f"Medication/{str(row.get('id_medication') or '').strip()}",
            "display": str(row.get("obat_display") or "").strip(),
        },
        "subject": {"reference": f"Patient/{patient_id}", "display": nm_pasien},
        "dosage": [
            {
                "text": str(row.get("aturan_pakai") or "").strip(),
                "timing": {"repeat": {"frequency": freq, "period": 1, "periodUnit": "d"}},
                "route": {
                    "coding": [
                        {
                            "system": str(row.get("route_system") or "").strip(),
                            "code": str(row.get("route_code") or "").strip(),
                            "display": str(row.get("route_display") or "").strip(),
                        }
                    ]
                },
                "doseAndRate": [
                    {
                        "doseQuantity": {
                            "value": dose_qty,
                            "unit": denom_code,
                            "system": denom_sys,
                            "code": denom_code,
                        }
                    }
                ],
            }
        ],
        "dateAsserted": _fmt_iso_wib(row.get("tgl_penyerahan"), row.get("jam_penyerahan")),
        "informationSource": {
            "reference": f"Patient/{patient_id}",
            "display": nm_pasien,
        },
        "context": {
            "reference": f"Encounter/{str(row.get('id_encounter') or '').strip()}"
        },
        "note": [
            {"text": "Sudah dilakukan proses telaah obat oleh petugas dan obat sudah diserahkan ke pasien"}
        ],
    }


_TELAAH_IDENTITAS_ITEMS: tuple[tuple[str, str, str], ...] = (
    ("no-rawat", "No. Rawat", "no_rawat"),
    ("no-rm", "No. RM", "no_rkm_medis"),
    ("no-resep", "No. Resep", "no_resep"),
)

_TELAAH_RESEP_ITEMS: tuple[tuple[str, str, str], ...] = (
    ("tr-1-tepat-identifikasi-pasien", "1. Tepat Identifikasi Pasien", "resep_identifikasi_pasien"),
    ("tr-1-tepat-identifikasi-pasien-ket", "Keterangan", "resep_ket_identifikasi_pasien"),
    ("tr-2-tepat-obat", "2. Tepat Obat", "resep_tepat_obat"),
    ("tr-2-tepat-obat-ket", "Keterangan", "resep_ket_tepat_obat"),
    ("tr-3-tepat-dosis", "3. Tepat Dosis", "resep_tepat_dosis"),
    ("tr-3-tepat-dosis-ket", "Keterangan", "resep_ket_tepat_dosis"),
    ("tr-4-tepat-cara-pemberian", "4. Tepat Cara Pemberian", "resep_tepat_cara_pemberian"),
    ("tr-4-tepat-cara-pemberian-ket", "Keterangan", "resep_ket_tepat_cara_pemberian"),
    ("tr-5-tepat-waktu-pemberian", "5. Tepat Waktu Pemberian", "resep_tepat_waktu_pemberian"),
    ("tr-5-tepat-waktu-pemberian-ket", "Keterangan", "resep_ket_tepat_waktu_pemberian"),
    ("tr-6-duplikasi-obat", "6. Ada Tidak Duplikasi Obat", "resep_ada_tidak_duplikasi_obat"),
    ("tr-6-duplikasi-obat-ket", "Keterangan", "resep_ket_ada_tidak_duplikasi_obat"),
    ("tr-7-interaksi-obat", "7. Interaksi Obat", "resep_interaksi_obat"),
    ("tr-7-interaksi-obat-ket", "Keterangan", "resep_ket_interaksi_obat"),
    ("tr-8-kontra-indikasi-obat", "8. Kontra Indikasi Obat", "resep_kontra_indikasi_obat"),
    ("tr-8-kontra-indikasi-obat-ket", "Keterangan", "resep_ket_kontra_indikasi_obat"),
)

_TELAAH_OBAT_ITEMS: tuple[tuple[str, str, str], ...] = (
    ("to-1-tepat-pasien", "1. Tepat Pasien", "obat_tepat_pasien"),
    ("to-2-tepat-obat", "2. Tepat Obat", "obat_tepat_obat"),
    ("to-3-tepat-dosis", "3. Tepat Dosis", "obat_tepat_dosis"),
    ("to-4-tepat-cara-pemberian", "4. Tepat Cara Pemberian", "obat_tepat_cara_pemberian"),
    ("to-5-tepat-waktu-pemberian", "5. Tepat Waktu Pemberian", "obat_tepat_waktu_pemberian"),
)


def _qr_answer_items(
    row: dict[str, Any], specs: tuple[tuple[str, str, str], ...]
) -> list[dict[str, Any]]:
    return [
        {
            "linkId": link_id,
            "text": text,
            "answer": [{"valueString": str(row.get(col) or "").strip()}],
        }
        for link_id, text, col in specs
    ]


def build_questionnaire_response_payload(
    row: dict[str, Any],
    *,
    patient_id: str,
    practitioner_id: str,
) -> dict[str, Any] | None:
    """Build FHIR R4 QuestionnaireResponse payload for pharmacy review (telaah_farmasi)."""
    if not _is_valid_date(row.get("tgl_peresepan")):
        return None
    return {
        "resourceType": "QuestionnaireResponse",
        "status": "completed",
        "authored": _fmt_iso_wib(row.get("tgl_peresepan"), row.get("jam_peresepan")),
        "subject": {
            "reference": f"Patient/{patient_id}",
            "display": str(row.get("nm_pasien") or "").strip(),
        },
        "source": {"reference": f"Patient/{patient_id}"},
        "encounter": {"reference": f"Encounter/{str(row.get('id_encounter') or '').strip()}"},
        "author": {
            "reference": f"Practitioner/{practitioner_id}",
            "display": str(row.get("nama") or "").strip(),
        },
        "item": [
            {
                "linkId": "identitas",
                "text": "Identitas",
                "item": _qr_answer_items(row, _TELAAH_IDENTITAS_ITEMS),
            },
            {
                "linkId": "telaah-resep",
                "text": "Pengkajian Resep",
                "item": _qr_answer_items(row, _TELAAH_RESEP_ITEMS),
            },
            {
                "linkId": "telaah-obat",
                "text": "Pengkajian Obat",
                "item": _qr_answer_items(row, _TELAAH_OBAT_ITEMS),
            },
        ],
    }


class SatuSehatSyncEngine:
    """Orchestrates Stage-1 Kemenkes Satu Sehat core clinical FHIR sync."""

    def __init__(
        self,
        repo: SatuSehatRepository,
        client: SatuSehatClient,
        *,
        organization_id: str,
        max_workers: int = 4,
        sync_medication_master: bool = False,
        require_paid_for_encounter: bool = False,
        state_db_path: str | Path | None = None,
        allergy_mapping_path: str | Path | None = None,
        orthanc_client: OrthancClient | None = None,
    ) -> None:
        self._repo = repo
        self._client = client
        self._orthanc_client = orthanc_client
        self._organization_id = organization_id.strip()
        self._max_workers = max(1, min(16, int(max_workers)))
        self._sync_medication_master = bool(sync_medication_master)
        self._require_paid_for_encounter = bool(require_paid_for_encounter)
        self._state_lock = threading.Lock()
        self._state_db_conn: sqlite3.Connection | None = None
        self._state_db_configured = bool(state_db_path)
        self._sent_dicom_studies: set[str] = set()
        self._finished_encounters: set[str] = self._init_finished_state(state_db_path)
        self._allergy_rules: list[dict[str, str]] = load_allergy_rules(allergy_mapping_path)
        self._trace_lock = threading.Lock()
        self._trace_seq = 0
        self._recent_traces: deque[dict[str, Any]] = deque(maxlen=100)
        self._failed_traces: deque[dict[str, Any]] = deque(maxlen=100)
        self._consecutive_429 = 0
        self._rate_limit_tripped = threading.Event()

    def _init_finished_state(self, state_db_path: str | Path | None) -> set[str]:
        """Open optional local SQLite state DB and preload persistent sync state."""
        if not state_db_path:
            return set()
        conn: sqlite3.Connection | None = None
        try:
            db_path = Path(state_db_path)
            db_path.parent.mkdir(parents=True, exist_ok=True)
            conn = sqlite3.connect(str(db_path), check_same_thread=False)
            conn.execute(
                "CREATE TABLE IF NOT EXISTS encounter_finished ("
                "no_rawat TEXT PRIMARY KEY, "
                "id_encounter TEXT NOT NULL, "
                "finished_at TEXT NOT NULL)"
            )
            conn.execute(
                "CREATE TABLE IF NOT EXISTS dicom_router_sent ("
                "dedup_key TEXT PRIMARY KEY, "
                "modality TEXT NOT NULL, "
                "study_instance_uid TEXT NOT NULL DEFAULT '', "
                "orthanc_study_id TEXT NOT NULL DEFAULT '', "
                "sent_at TEXT NOT NULL)"
            )
            conn.commit()
            rows = conn.execute("SELECT no_rawat FROM encounter_finished").fetchall()
            dicom_rows = conn.execute("SELECT dedup_key FROM dicom_router_sent").fetchall()
            self._sent_dicom_studies = {
                str(r[0]).strip() for r in dicom_rows if r and str(r[0]).strip()
            }
            self._state_db_conn = conn
            return {str(r[0]).strip() for r in rows if r and str(r[0]).strip()}
        except Exception:
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass
            self._state_db_conn = None
            self._sent_dicom_studies = set()
            return set()

    def _mark_encounter_finished(self, no_rawat: str, encounter_id: str) -> None:
        nr = no_rawat.strip()
        if not nr:
            return
        with self._state_lock:
            self._finished_encounters.add(nr)
            if self._state_db_conn is not None:
                try:
                    self._state_db_conn.execute(
                        "INSERT OR REPLACE INTO encounter_finished (no_rawat, id_encounter, finished_at) "
                        "VALUES (?, ?, ?)",
                        (nr, encounter_id.strip(), datetime.now().isoformat(timespec="seconds")),
                    )
                    self._state_db_conn.commit()
                except Exception:
                    pass
            elif len(self._finished_encounters) > 10000:
                self._finished_encounters.clear()
                self._finished_encounters.add(nr)

    def get_finished_encounters(self) -> set[str]:
        """Return a snapshot copy of encounters confirmed finished via PUT."""
        with self._state_lock:
            return set(self._finished_encounters)

    @staticmethod
    def _dicom_study_identity(
        modality: str, study: dict[str, Any]
    ) -> tuple[str, str, tuple[str, ...]]:
        """Return Orthanc ID, StudyInstanceUID, and stable dedup keys for a study.

        StudyInstanceUID is the primary identity because it survives an Orthanc
        database rebuild that changes Orthanc's internal Study ID. The Orthanc
        ID is also recorded as a secondary key when both values are available,
        so a later response missing the UID can still be recognised. If the
        UID is unavailable, the Orthanc ID is the fallback identity.
        """
        study_id = str(study.get("ID") or "").strip()
        main_tags = study.get("MainDicomTags")
        study_uid = ""
        if isinstance(main_tags, dict):
            study_uid = str(main_tags.get("StudyInstanceUID") or "").strip()
        if not study_uid:
            study_uid = str(study.get("StudyInstanceUID") or "").strip()

        clean_modality = modality.strip() or "DICOMROUTER"
        keys: list[str] = []
        if study_uid:
            keys.append(f"{clean_modality}|uid:{study_uid}")
        if study_id:
            keys.append(f"{clean_modality}|orthanc:{study_id}")
        return study_id, study_uid, tuple(keys)

    def _is_dicom_study_sent(self, dedup_keys: tuple[str, ...]) -> bool:
        with self._state_lock:
            return any(key in self._sent_dicom_studies for key in dedup_keys)

    def _mark_dicom_study_sent(
        self,
        *,
        modality: str,
        study_id: str,
        study_uid: str,
        dedup_keys: tuple[str, ...],
    ) -> bool:
        """Record a successfully forwarded study in memory and SQLite state.

        Returns False only when a configured SQLite state DB could not be
        written; the in-memory record still prevents resending until restart.
        """
        if not dedup_keys:
            return False
        sent_at = datetime.now().isoformat(timespec="seconds")
        with self._state_lock:
            self._sent_dicom_studies.update(dedup_keys)
            if self._state_db_conn is None:
                return not self._state_db_configured
            try:
                self._state_db_conn.executemany(
                    "INSERT OR IGNORE INTO dicom_router_sent "
                    "(dedup_key, modality, study_instance_uid, orthanc_study_id, sent_at) "
                    "VALUES (?, ?, ?, ?, ?)",
                    [
                        (key, modality, study_uid, study_id, sent_at)
                        for key in dedup_keys
                    ],
                )
                self._state_db_conn.commit()
            except Exception:
                try:
                    self._state_db_conn.rollback()
                except Exception:
                    pass
                return False
        return True

    @staticmethod
    def _validate_orthanc_store_response(result: Any) -> None:
        """Raise when Orthanc reports that some instances failed to store.

        OrthancClient returns ``{}`` for a successful HTTP response with an
        empty/non-JSON body, preserving the previous behaviour for that case.
        A JSON response containing FailedInstancesCount is authoritative: any
        positive count means the study must not be marked as sent.
        """
        if not isinstance(result, dict):
            raise RuntimeError("Respons Orthanc store tidak valid")
        failed = result.get("FailedInstancesCount")
        if failed is None:
            return
        try:
            if isinstance(failed, bool):
                raise ValueError("boolean is not a count")
            failed_count = int(failed)
            if isinstance(failed, float) and not failed.is_integer():
                raise ValueError("count is not an integer")
        except (TypeError, ValueError) as exc:
            raise RuntimeError(
                f"FailedInstancesCount Orthanc tidak valid: {failed!r}"
            ) from exc
        if failed_count > 0:
            raise RuntimeError(
                f"Orthanc gagal mengirim {failed_count} instance ke DICOM Router"
            )

    def close(self) -> None:
        """Close local state database connection if opened."""
        with self._state_lock:
            conn = self._state_db_conn
            self._state_db_conn = None
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass

    def _record_trace(
        self,
        *,
        resource: str,
        method: str,
        path: str,
        no_rawat: str,
        payload: dict[str, Any] | None,
        resp: SatuSehatResponse,
        summary: SatuSehatSyncSummary | None = None,
    ) -> dict[str, Any]:
        with self._trace_lock:
            self._trace_seq += 1
            entry: dict[str, Any] = {
                "seq": self._trace_seq,
                "timestamp": datetime.now().isoformat(timespec="seconds"),
                "resource": resource,
                "method": method,
                "path": path,
                "no_rawat": no_rawat,
                "ok": resp.ok,
                "status_code": resp.status_code,
                "resource_id": resp.resource_id,
                "message": resp.message,
                "request_json": payload,
                "response_json": resp.raw,
            }
            self._recent_traces.append(entry)
            if not resp.ok:
                self._failed_traces.append(entry)
            if resp.status_code == 429:
                self._consecutive_429 += 1
                if self._consecutive_429 >= 3:
                    self._rate_limit_tripped.set()
            elif resp.ok:
                self._consecutive_429 = 0
        if summary is not None and len(summary.traces) < 100:
            summary.traces.append(entry)
        return entry

    def get_traces(
        self,
        *,
        errors_only: bool = False,
        no_rawat: str | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        """Return newest-first FHIR exchange traces (preserving latest failures separately)."""
        clean_nr = (no_rawat or "").strip()
        with self._trace_lock:
            if errors_only:
                pool = list(self._failed_traces)
            else:
                merged = {item["seq"]: item for item in (*self._failed_traces, *self._recent_traces)}
                pool = sorted(merged.values(), key=lambda x: x["seq"])
        if clean_nr:
            pool = [item for item in pool if item.get("no_rawat") == clean_nr]
        pool.reverse()
        return pool[: max(1, min(200, int(limit)))]

    def _emit(
        self,
        on_event: Callable[[SyncEvent], None] | None,
        level: str,
        message: str,
        *,
        no_rawat: str | None = None,
    ) -> None:
        if on_event is not None:
            on_event(
                SyncEvent(
                    level=level,
                    message=message,
                    timestamp=datetime.now(),
                    category="satusehat",
                    no_rawat=no_rawat,
                )
            )

    def _is_rate_limit_tripped(self) -> bool:
        if self._rate_limit_tripped.is_set():
            return True
        fn = getattr(self._client, "is_rate_limit_tripped", None)
        if callable(fn) and fn():
            self._rate_limit_tripped.set()
            return True
        return False

    def _run_batch(
        self,
        rows: list[dict[str, Any]],
        worker_fn: Callable[[dict[str, Any]], tuple[bool, bool, str, Any]],
        save_fn: Callable[[dict[str, Any], Any], None] | None,
        summary: SatuSehatSyncSummary,
        resource_name: str,
        skip_reasons: Counter[str],
        on_event: Callable[[SyncEvent], None] | None,
    ) -> None:
        """Execute HTTP work concurrently while keeping MySQL writes on the coordinator thread."""
        if not rows or self._is_rate_limit_tripped():
            return

        def _guarded_worker(row: dict[str, Any]) -> tuple[bool, bool, str, Any]:
            if self._is_rate_limit_tripped():
                return (False, True, "Dihentikan sementara (HTTP 429 kuota penuh)", None)
            return worker_fn(row)

        workers = min(self._max_workers, len(rows))
        with ThreadPoolExecutor(max_workers=workers) as pool:
            future_map = {pool.submit(_guarded_worker, row): row for row in rows}
            for fut in as_completed(future_map):
                row = future_map[fut]
                summary.processed += 1
                no_rawat = str(row.get("no_rawat") or "").strip() or None
                try:
                    ok, skipped, msg, persist_arg = fut.result()
                except Exception as exc:
                    ok, skipped, msg, persist_arg = (False, False, str(exc), None)

                if skipped:
                    summary.skipped += 1
                    skip_reasons[msg] += 1
                    continue

                if ok:
                    if save_fn is not None and persist_arg is not None:
                        try:
                            save_fn(row, persist_arg)
                        except Exception as exc:
                            summary.failed += 1
                            err = f"{resource_name} simpan lokal gagal: {exc}"
                            summary.errors.append(err)
                            self._emit(on_event, "error", err, no_rawat=no_rawat)
                            continue
                    summary.succeeded += 1
                    summary.by_resource[resource_name] = summary.by_resource.get(resource_name, 0) + 1
                    self._emit(on_event, "success", msg, no_rawat=no_rawat)
                else:
                    summary.failed += 1
                    summary.errors.append(msg)
                    self._emit(on_event, "warning", msg, no_rawat=no_rawat)

    def _resolve_ids(
        self, row: dict[str, Any], *, need_practitioner: bool = False
    ) -> tuple[str, str, str | None]:
        nik_pasien = str(row.get("no_ktp") or "").strip()
        if not nik_pasien:
            return ("", "", "NIK pasien kosong")
        nik_praktisi = str(row.get("ktp_praktisi") or row.get("ktp_dokter") or "").strip()
        if need_practitioner and not nik_praktisi:
            return ("", "", "NIK dokter/praktisi kosong")

        patient_id = self._client.lookup_patient_id(nik_pasien)
        if not patient_id:
            if getattr(self._client, "consecutive_429", 0) > 0:
                return ("", "", "Lookup NIK Patient gagal (HTTP 429 rate limit)")
            return ("", "", "Patient IHS ID tidak ditemukan untuk NIK")

        practitioner_id = ""
        if need_practitioner:
            practitioner_id = self._client.lookup_practitioner_id(nik_praktisi)
            if not practitioner_id:
                if getattr(self._client, "consecutive_429", 0) > 0:
                    return ("", "", "Lookup NIK Practitioner gagal (HTTP 429 rate limit)")
                return ("", "", "Practitioner IHS ID tidak ditemukan untuk NIK")
        return (patient_id, practitioner_id, None)

    def _post_resource_batch(
        self,
        *,
        rows: list[dict[str, Any]],
        fhir_path: str,
        resource_name: str,
        need_practitioner: bool,
        payload_fn: Callable[[dict[str, Any], str, str], dict[str, Any] | None],
        label_fn: Callable[[dict[str, Any]], str],
        save_fn: Callable[[dict[str, Any], str], None],
        summary: SatuSehatSyncSummary,
        skip_reasons: Counter[str],
        on_event: Callable[[SyncEvent], None] | None,
        precheck_fn: Callable[[dict[str, Any]], str | None] | None = None,
    ) -> None:
        """Shared pipeline for FHIR POST resources: precheck -> resolve NIK -> build -> POST -> persist."""
        if not rows:
            return

        def _work(row: dict[str, Any]) -> tuple[bool, bool, str, Any]:
            if precheck_fn is not None:
                pre_skip = precheck_fn(row)
                if pre_skip:
                    return (False, True, pre_skip, None)
            patient_id, practitioner_id, skip_reason = self._resolve_ids(
                row, need_practitioner=need_practitioner
            )
            if skip_reason:
                return (False, True, skip_reason, None)
            payload = payload_fn(row, patient_id, practitioner_id)
            if payload is None:
                return (False, True, f"Nilai {resource_name} tidak valid", None)
            resp = self._client.request_fhir("POST", fhir_path, payload)
            no_rawat = str(row.get("no_rawat") or "").strip()
            self._record_trace(
                resource=resource_name,
                method="POST",
                path=fhir_path,
                no_rawat=no_rawat,
                payload=payload,
                resp=resp,
                summary=summary,
            )
            item_label = label_fn(row)
            if resp.ok and resp.resource_id:
                return (
                    True,
                    False,
                    f"{resource_name} {item_label} -> {resp.resource_id}",
                    resp.resource_id,
                )
            return (
                False,
                False,
                f"{resource_name} {item_label} gagal: {resp.message}",
                None,
            )

        self._run_batch(rows, _work, save_fn, summary, resource_name, skip_reasons, on_event)

    def _sync_encounters(
        self,
        tgl1: date,
        tgl2: date,
        *,
        radiology_only: bool,
        no_rawat: str | None = None,
        summary: SatuSehatSyncSummary,
        unavailable: list[str],
        skip_reasons: Counter[str],
        on_event: Callable[[SyncEvent], None] | None,
    ) -> None:
        rows = self._repo.get_encounters(
            tgl1,
            tgl2,
            radiology_only=radiology_only,
            require_paid=self._require_paid_for_encounter,
            no_rawat=no_rawat,
            unavailable=unavailable,
        )
        clean_nr = (no_rawat or "").strip()
        finished_snapshot = self.get_finished_encounters()
        eligible: list[dict[str, Any]] = []
        for row in rows:
            nr = str(row.get("no_rawat") or "").strip()
            existing_id = str(row.get("id_encounter") or "").strip()
            is_paid = str(row.get("status_bayar") or "").strip() == "Sudah Bayar"
            if existing_id:
                if radiology_only:
                    continue
                if not is_paid:
                    skip_reasons["Encounter belum Sudah Bayar (tetap arrived)"] += 1
                    if clean_nr:
                        self._emit(
                            on_event,
                            "info",
                            f"Encounter {nr} ({existing_id}) tetap status 'arrived' karena belum Sudah Bayar; lanjut sinkron resource klinis lain.",
                            no_rawat=nr,
                        )
                    continue
                if not clean_nr and nr in finished_snapshot:
                    continue
            eligible.append(row)

        def _work(row: dict[str, Any]) -> tuple[bool, bool, str, Any]:
            patient_id, practitioner_id, skip_reason = self._resolve_ids(
                row, need_practitioner=True
            )
            if skip_reason:
                return (False, True, skip_reason, None)
            nr = str(row.get("no_rawat") or "").strip()
            existing_id = str(row.get("id_encounter") or "").strip()
            payload = build_encounter_payload(
                row,
                organization_id=self._organization_id,
                patient_id=patient_id,
                practitioner_id=practitioner_id,
                encounter_id=existing_id,
            )
            if existing_id:
                method = "PUT"
                path = f"/Encounter/{existing_id}"
                action = "PUT finish"
            else:
                method = "POST"
                path = "/Encounter"
                action = "POST"
            resp: SatuSehatResponse = self._client.request_fhir(method, path, payload)
            self._record_trace(
                resource="Encounter",
                method=method,
                path=path,
                no_rawat=nr,
                payload=payload,
                resp=resp,
                summary=summary,
            )
            if resp.ok and (resp.resource_id or existing_id):
                rid = resp.resource_id or existing_id
                return (
                    True,
                    False,
                    f"Encounter {action} {nr} -> {rid}",
                    (rid, bool(existing_id)),
                )
            return (False, False, f"Encounter {action} {nr} gagal: {resp.message}", None)

        def _save(row: dict[str, Any], arg: Any) -> None:
            rid, was_existing = arg
            no_rawat_val = str(row.get("no_rawat") or "").strip()
            self._repo.save_encounter(no_rawat_val, rid)
            if was_existing:
                self._mark_encounter_finished(no_rawat_val, rid)

        self._run_batch(eligible, _work, _save, summary, "Encounter", skip_reasons, on_event)

    def _sync_vital_signs(
        self,
        tgl1: date,
        tgl2: date,
        *,
        no_rawat: str | None = None,
        summary: SatuSehatSyncSummary,
        unavailable: list[str],
        skip_reasons: Counter[str],
        on_event: Callable[[SyncEvent], None] | None,
    ) -> None:
        for status_lanjut in ("Ralan", "Ranap"):
            grouped = self._repo.get_pending_vitals_batch(
                status_lanjut, tgl1, tgl2, no_rawat=no_rawat, unavailable=unavailable
            )
            for spec_key, rows in grouped.items():
                spec = _TTV_BY_KEY[spec_key]
                self._post_resource_batch(
                    rows=rows,
                    fhir_path="/Observation",
                    resource_name=f"Observation ({spec.key})",
                    need_practitioner=True,
                    payload_fn=lambda r, pid, drid, _sp=spec, _st=status_lanjut: build_vital_observation_payload(
                        _sp, r, status_lanjut=_st, patient_id=pid, practitioner_id=drid
                    ),
                    label_fn=lambda r, _st=status_lanjut: f"({_st}) {str(r.get('no_rawat') or '').strip()}",
                    save_fn=lambda r, rid, _tbl=spec.target_table, _st=status_lanjut: self._repo.save_vital_observation(
                        _tbl,
                        str(r.get("no_rawat") or "").strip(),
                        fmt_date_key(r.get("tgl_perawatan")),
                        fmt_time_key(r.get("jam_rawat")),
                        _st,
                        rid,
                    ),
                    summary=summary,
                    skip_reasons=skip_reasons,
                    on_event=on_event,
                )

    def _sync_medications(
        self,
        summary: SatuSehatSyncSummary,
        unavailable: list[str],
        skip_reasons: Counter[str],
        on_event: Callable[[SyncEvent], None] | None,
    ) -> None:
        rows = self._repo.get_mapped_medications(unavailable=unavailable)

        def _work(row: dict[str, Any]) -> tuple[bool, bool, str, Any]:
            med_id = str(row.get("id_medication") or "").strip()
            kode = str(row.get("kode_brng") or "").strip()
            if not med_id:
                return (False, True, "ID Medication kosong", None)
            path = f"/Medication/{med_id}"
            payload = build_medication_payload(row, organization_id=self._organization_id)
            resp = self._client.request_fhir("PUT", path, payload)
            self._record_trace(
                resource="Medication",
                method="PUT",
                path=path,
                no_rawat="",
                payload=payload,
                resp=resp,
                summary=summary,
            )
            if resp.ok:
                return (True, False, f"Medication PUT {kode} -> {med_id}", None)
            return (False, False, f"Medication PUT {kode} gagal: {resp.message}", None)

        self._run_batch(rows, _work, None, summary, "Medication", skip_reasons, on_event)

    def _sync_rad_service_requests(
        self,
        tgl1: date,
        tgl2: date,
        *,
        no_rawat: str | None = None,
        summary: SatuSehatSyncSummary,
        unavailable: list[str],
        skip_reasons: Counter[str],
        on_event: Callable[[SyncEvent], None] | None,
    ) -> None:
        """Send pending radiology ServiceRequest resources (used by both fast and full cycles)."""
        rad_label = lambda r: f"{str(r.get('noorder') or '').strip()}/{str(r.get('kd_jenis_prw') or '').strip()}"
        self._post_resource_batch(
            rows=self._repo.get_pending_rad_service_requests(
                tgl1, tgl2, no_rawat=no_rawat, unavailable=unavailable
            ),
            fhir_path="/ServiceRequest",
            resource_name="ServiceRequestRadiologi",
            need_practitioner=True,
            payload_fn=lambda r, pid, drid: build_service_request_payload(
                r,
                organization_id=self._organization_id,
                patient_id=pid,
                practitioner_id=drid,
                kind="rad",
            ),
            label_fn=rad_label,
            save_fn=lambda r, rid: self._repo.save_rad_service_request(
                str(r.get("noorder") or "").strip(),
                str(r.get("kd_jenis_prw") or "").strip(),
                rid,
            ),
            summary=summary,
            skip_reasons=skip_reasons,
            on_event=on_event,
        )

    def _sync_radiology_pipeline(
        self,
        tgl1: date,
        tgl2: date,
        *,
        no_rawat: str | None = None,
        summary: SatuSehatSyncSummary,
        unavailable: list[str],
        skip_reasons: Counter[str],
        on_event: Callable[[SyncEvent], None] | None,
    ) -> None:
        """Run Stage 2A Radiology chain: ServiceRequest -> Specimen -> Observation -> DiagnosticReport."""
        rad_label = lambda r: f"{str(r.get('noorder') or '').strip()}/{str(r.get('kd_jenis_prw') or '').strip()}"
        self._sync_rad_service_requests(
            tgl1,
            tgl2,
            no_rawat=no_rawat,
            summary=summary,
            unavailable=unavailable,
            skip_reasons=skip_reasons,
            on_event=on_event,
        )
        self._post_resource_batch(
            rows=self._repo.get_pending_rad_specimens(
                tgl1, tgl2, no_rawat=no_rawat, unavailable=unavailable
            ),
            fhir_path="/Specimen",
            resource_name="SpecimenRadiologi",
            need_practitioner=False,
            payload_fn=lambda r, pid, _dr: build_specimen_payload(
                r, organization_id=self._organization_id, patient_id=pid, kind="rad"
            ),
            label_fn=rad_label,
            save_fn=lambda r, rid: self._repo.save_rad_specimen(
                str(r.get("noorder") or "").strip(),
                str(r.get("kd_jenis_prw") or "").strip(),
                rid,
            ),
            summary=summary,
            skip_reasons=skip_reasons,
            on_event=on_event,
        )
        self._post_resource_batch(
            rows=self._repo.get_pending_rad_observations(
                tgl1, tgl2, no_rawat=no_rawat, unavailable=unavailable
            ),
            fhir_path="/Observation",
            resource_name="ObservationRadiologi",
            need_practitioner=True,
            payload_fn=lambda r, pid, drid: build_diagnostic_observation_payload(
                r,
                organization_id=self._organization_id,
                patient_id=pid,
                practitioner_id=drid,
                kind="rad",
            ),
            label_fn=rad_label,
            save_fn=lambda r, rid: self._repo.save_rad_observation(
                str(r.get("noorder") or "").strip(),
                str(r.get("kd_jenis_prw") or "").strip(),
                rid,
            ),
            summary=summary,
            skip_reasons=skip_reasons,
            on_event=on_event,
        )
        self._post_resource_batch(
            rows=self._repo.get_pending_rad_diagnostic_reports(
                tgl1, tgl2, no_rawat=no_rawat, unavailable=unavailable
            ),
            fhir_path="/DiagnosticReport",
            resource_name="DiagnosticReportRadiologi",
            need_practitioner=True,
            payload_fn=lambda r, pid, drid: build_diagnostic_report_payload(
                r,
                organization_id=self._organization_id,
                patient_id=pid,
                practitioner_id=drid,
                kind="rad",
            ),
            label_fn=rad_label,
            save_fn=lambda r, rid: self._repo.save_rad_diagnostic_report(
                str(r.get("noorder") or "").strip(),
                str(r.get("kd_jenis_prw") or "").strip(),
                rid,
            ),
            summary=summary,
            skip_reasons=skip_reasons,
            on_event=on_event,
        )

    def _sync_lab_pipeline(
        self,
        lab_mode: str,
        tgl1: date,
        tgl2: date,
        *,
        no_rawat: str | None = None,
        summary: SatuSehatSyncSummary,
        unavailable: list[str],
        skip_reasons: Counter[str],
        on_event: Callable[[SyncEvent], None] | None,
    ) -> None:
        """Run Stage 2A Lab PK or MB chain: ServiceRequest -> Specimen -> Observation -> DiagnosticReport."""
        tag = "LabPK" if lab_mode == "pk" else "LabMB"
        lab_label = lambda r: f"{str(r.get('noorder') or '').strip()}.{str(r.get('id_template') or '').strip()}"
        self._post_resource_batch(
            rows=self._repo.get_pending_lab_service_requests(
                lab_mode, tgl1, tgl2, no_rawat=no_rawat, unavailable=unavailable
            ),
            fhir_path="/ServiceRequest",
            resource_name=f"ServiceRequest{tag}",
            need_practitioner=True,
            payload_fn=lambda r, pid, drid: build_service_request_payload(
                r,
                organization_id=self._organization_id,
                patient_id=pid,
                practitioner_id=drid,
                kind="lab",
            ),
            label_fn=lab_label,
            save_fn=lambda r, rid: self._repo.save_lab_service_request(
                lab_mode,
                str(r.get("noorder") or "").strip(),
                str(r.get("kd_jenis_prw") or "").strip(),
                str(r.get("id_template") or "").strip(),
                rid,
            ),
            summary=summary,
            skip_reasons=skip_reasons,
            on_event=on_event,
        )
        self._post_resource_batch(
            rows=self._repo.get_pending_lab_specimens(
                lab_mode, tgl1, tgl2, no_rawat=no_rawat, unavailable=unavailable
            ),
            fhir_path="/Specimen",
            resource_name=f"Specimen{tag}",
            need_practitioner=False,
            payload_fn=lambda r, pid, _dr: build_specimen_payload(
                r, organization_id=self._organization_id, patient_id=pid, kind="lab"
            ),
            label_fn=lab_label,
            save_fn=lambda r, rid: self._repo.save_lab_specimen(
                lab_mode,
                str(r.get("noorder") or "").strip(),
                str(r.get("kd_jenis_prw") or "").strip(),
                str(r.get("id_template") or "").strip(),
                rid,
            ),
            summary=summary,
            skip_reasons=skip_reasons,
            on_event=on_event,
        )
        self._post_resource_batch(
            rows=self._repo.get_pending_lab_observations(
                lab_mode, tgl1, tgl2, no_rawat=no_rawat, unavailable=unavailable
            ),
            fhir_path="/Observation",
            resource_name=f"Observation{tag}",
            need_practitioner=True,
            payload_fn=lambda r, pid, drid: build_diagnostic_observation_payload(
                r,
                organization_id=self._organization_id,
                patient_id=pid,
                practitioner_id=drid,
                kind="lab",
            ),
            label_fn=lab_label,
            save_fn=lambda r, rid: self._repo.save_lab_observation(
                lab_mode,
                str(r.get("noorder") or "").strip(),
                str(r.get("kd_jenis_prw") or "").strip(),
                str(r.get("id_template") or "").strip(),
                rid,
            ),
            summary=summary,
            skip_reasons=skip_reasons,
            on_event=on_event,
        )
        self._post_resource_batch(
            rows=self._repo.get_pending_lab_diagnostic_reports(
                lab_mode, tgl1, tgl2, no_rawat=no_rawat, unavailable=unavailable
            ),
            fhir_path="/DiagnosticReport",
            resource_name=f"DiagnosticReport{tag}",
            need_practitioner=True,
            payload_fn=lambda r, pid, drid: build_diagnostic_report_payload(
                r,
                organization_id=self._organization_id,
                patient_id=pid,
                practitioner_id=drid,
                kind="lab",
            ),
            label_fn=lab_label,
            save_fn=lambda r, rid: self._repo.save_lab_diagnostic_report(
                lab_mode,
                str(r.get("noorder") or "").strip(),
                str(r.get("kd_jenis_prw") or "").strip(),
                str(r.get("id_template") or "").strip(),
                rid,
            ),
            summary=summary,
            skip_reasons=skip_reasons,
            on_event=on_event,
        )

    def _sync_dicom_router(
        self,
        tgl1: date,
        tgl2: date,
        *,
        no_rawat: str | None = None,
        summary: SatuSehatSyncSummary,
        unavailable: list[str],
        skip_reasons: Counter[str],
        on_event: Callable[[SyncEvent], None] | None,
    ) -> None:
        """Forward radiology Orthanc studies to DICOMROUTER modality (Khanza kirimdicomrouter)."""
        if self._orthanc_client is None or not self._orthanc_client.is_enabled():
            return
        rows = self._repo.get_radiology_patients_for_dicom(
            tgl1, tgl2, no_rawat=no_rawat, unavailable=unavailable
        )
        modality = self._orthanc_client.modality
        attempted_keys: set[str] = set()
        for row in rows:
            mrn = str(row.get("no_rkm_medis") or "").strip()
            nr = str(row.get("no_rawat") or "").strip() or None
            if not mrn:
                continue
            find_t1, find_t2 = tgl1, tgl2
            if no_rawat:
                min_key = fmt_date_key(row.get("min_tgl"))
                max_key = fmt_date_key(row.get("max_tgl"))
                if min_key and max_key:
                    try:
                        find_t1 = date.fromisoformat(min_key)
                        find_t2 = date.fromisoformat(max_key)
                    except ValueError:
                        pass
            try:
                studies = self._orthanc_client.find_studies(mrn, find_t1, find_t2)
            except Exception as exc:
                summary.processed += 1
                summary.failed += 1
                err = f"DicomRouter find {mrn} gagal: {exc}"
                summary.errors.append(err)
                self._emit(on_event, "warning", err, no_rawat=nr)
                continue

            identified_studies = [
                identity
                for identity in (
                    self._dicom_study_identity(modality, study) for study in studies
                )
                if identity[0]
            ]
            if not identified_studies:
                summary.processed += 1
                summary.skipped += 1
                skip_reasons["Study DICOM tidak ditemukan di Orthanc"] += 1
                continue

            for study_id, study_uid, dedup_keys in identified_studies:
                summary.processed += 1
                if self._is_dicom_study_sent(dedup_keys):
                    summary.skipped += 1
                    skip_reasons["Study DICOM sudah pernah terkirim ke DICOM Router"] += 1
                    continue
                if any(key in attempted_keys for key in dedup_keys):
                    summary.skipped += 1
                    skip_reasons["Study DICOM duplikat dalam siklus yang sama"] += 1
                    continue
                attempted_keys.update(dedup_keys)
                try:
                    result = self._orthanc_client.send_study_to_modality(study_id)
                    self._validate_orthanc_store_response(result)
                except Exception as exc:
                    summary.failed += 1
                    err = f"DicomRouter store {mrn} ({study_id}) gagal: {exc}"
                    summary.errors.append(err)
                    self._emit(on_event, "warning", err, no_rawat=nr)
                else:
                    persisted = self._mark_dicom_study_sent(
                        modality=modality,
                        study_id=study_id,
                        study_uid=study_uid,
                        dedup_keys=dedup_keys,
                    )
                    summary.succeeded += 1
                    summary.by_resource["DicomRouter"] = summary.by_resource.get("DicomRouter", 0) + 1
                    self._emit(on_event, "success", f"DicomRouter {mrn} -> study {study_id}", no_rawat=nr)
                    if not persisted:
                        self._emit(
                            on_event,
                            "warning",
                            "DicomRouter terkirim, tetapi catatan anti-duplikasi "
                            "gagal disimpan ke state DB; study dapat terkirim "
                            "ulang setelah restart.",
                            no_rawat=nr,
                        )

    def _run_dicom_router_phase(
        self,
        tgl1: date,
        tgl2: date,
        *,
        no_rawat: str | None,
        summary: SatuSehatSyncSummary,
        unavailable: list[str],
        skip_reasons: Counter[str],
        on_event: Callable[[SyncEvent], None] | None,
    ) -> None:
        """Run DicomRouter once for a fast, full, or manual cycle.

        This deliberately bypasses the SATUSEHAT HTTP 429 gate used by FHIR
        phases: Orthanc forwarding is a separate local service and should not
        be stopped by SATUSEHAT quota exhaustion.
        """
        if self._orthanc_client is None or not self._orthanc_client.is_enabled():
            return
        started = time.perf_counter()
        self._sync_dicom_router(
            tgl1,
            tgl2,
            no_rawat=no_rawat,
            summary=summary,
            unavailable=unavailable,
            skip_reasons=skip_reasons,
            on_event=on_event,
        )
        summary.timings["DicomRouter"] = round(time.perf_counter() - started, 3)

    def run_cycle(
        self,
        tgl1: date,
        tgl2: date,
        *,
        fast_only: bool = False,
        no_rawat: str | None = None,
        sync_medication_master: bool | None = None,
        on_event: Callable[[SyncEvent], None] | None = None,
    ) -> SatuSehatSyncSummary:
        """Execute fast Encounter check, single ``no_rawat`` manual sync, or full clinical batch."""
        clean_nr = (no_rawat or "").strip() or None
        mode = "manual" if clean_nr else ("fast" if fast_only else "full")
        summary = SatuSehatSyncSummary(mode=mode)

        if not self._organization_id:
            msg = "Satu Sehat dilewati: organization_id belum diisi."
            summary.errors.append(msg)
            self._emit(on_event, "warning", msg, no_rawat=clean_nr)
            return summary

        if not self._client.has_credentials():
            msg = "Satu Sehat dilewati: client_id / client_secret belum diisi."
            summary.errors.append(msg)
            self._emit(on_event, "warning", msg, no_rawat=clean_nr)
            return summary

        unavailable: list[str] = []
        skip_reasons: Counter[str] = Counter()
        run_med_master = (
            self._sync_medication_master
            if sync_medication_master is None
            else bool(sync_medication_master)
        )
        scope_label = f"No. Rawat {clean_nr}" if clean_nr else f"{tgl1.isoformat()}..{tgl2.isoformat()}"
        self._emit(
            on_event,
            "info",
            f"Memulai sinkronisasi Satu Sehat ({mode}) {scope_label}...",
            no_rawat=clean_nr,
        )

        with self._trace_lock:
            self._consecutive_429 = 0
            self._rate_limit_tripped.clear()
        reset_fn = getattr(self._client, "reset_rate_limit_streak", None)
        if callable(reset_fn):
            reset_fn()

        def _timed(phase: str, fn: Callable[[], None]) -> None:
            if self._is_rate_limit_tripped():
                return
            t_start = time.perf_counter()
            fn()
            summary.timings[phase] = round(time.perf_counter() - t_start, 3)

        if fast_only and not clean_nr:
            _timed(
                "EncounterRad",
                lambda: self._sync_encounters(
                    tgl1,
                    tgl2,
                    radiology_only=True,
                    summary=summary,
                    unavailable=unavailable,
                    skip_reasons=skip_reasons,
                    on_event=on_event,
                ),
            )
            _timed(
                "ServiceRequestRadiologi",
                lambda: self._sync_rad_service_requests(
                    tgl1,
                    tgl2,
                    summary=summary,
                    unavailable=unavailable,
                    skip_reasons=skip_reasons,
                    on_event=on_event,
                ),
            )
            self._run_dicom_router_phase(
                tgl1,
                tgl2,
                no_rawat=clean_nr,
                summary=summary,
                unavailable=unavailable,
                skip_reasons=skip_reasons,
                on_event=on_event,
            )
        else:
            if run_med_master and not clean_nr:
                _timed(
                    "Medication",
                    lambda: self._sync_medications(summary, unavailable, skip_reasons, on_event),
                )

            _timed(
                "Encounter",
                lambda: self._sync_encounters(
                    tgl1,
                    tgl2,
                    radiology_only=False,
                    no_rawat=clean_nr,
                    summary=summary,
                    unavailable=unavailable,
                    skip_reasons=skip_reasons,
                    on_event=on_event,
                ),
            )
            _timed(
                "Condition",
                lambda: self._post_resource_batch(
                    rows=self._repo.get_pending_conditions(
                        tgl1, tgl2, no_rawat=clean_nr, unavailable=unavailable
                    ),
                    fhir_path="/Condition",
                    resource_name="Condition",
                    need_practitioner=False,
                    payload_fn=lambda r, pid, _dr: build_condition_payload(r, patient_id=pid),
                    label_fn=lambda r: f"{str(r.get('no_rawat') or '').strip()}/{str(r.get('kd_penyakit') or '').strip()}",
                    save_fn=lambda r, rid: self._repo.save_condition(
                        str(r.get("no_rawat") or "").strip(),
                        str(r.get("kd_penyakit") or "").strip(),
                        str(r.get("status_diagnosa") or r.get("status_lanjut") or "Ralan").strip(),
                        rid,
                    ),
                    summary=summary,
                    skip_reasons=skip_reasons,
                    on_event=on_event,
                ),
            )
            _timed(
                "ObservationTTV",
                lambda: self._sync_vital_signs(
                    tgl1,
                    tgl2,
                    no_rawat=clean_nr,
                    summary=summary,
                    unavailable=unavailable,
                    skip_reasons=skip_reasons,
                    on_event=on_event,
                ),
            )
            _timed(
                "Procedure",
                lambda: self._post_resource_batch(
                    rows=self._repo.get_pending_procedures(
                        tgl1, tgl2, no_rawat=clean_nr, unavailable=unavailable
                    ),
                    fhir_path="/Procedure",
                    resource_name="Procedure",
                    need_practitioner=False,
                    payload_fn=lambda r, pid, _dr: build_procedure_payload(r, patient_id=pid),
                    label_fn=lambda r: f"{str(r.get('no_rawat') or '').strip()}/{str(r.get('kode') or '').strip()}",
                    save_fn=lambda r, rid: self._repo.save_procedure(
                        str(r.get("no_rawat") or "").strip(),
                        str(r.get("kode") or "").strip(),
                        str(r.get("status_prosedur") or r.get("status_lanjut") or "Ralan").strip(),
                        rid,
                    ),
                    summary=summary,
                    skip_reasons=skip_reasons,
                    on_event=on_event,
                ),
            )
            _timed(
                "Immunization",
                lambda: self._post_resource_batch(
                    rows=self._repo.get_pending_immunizations(
                        tgl1, tgl2, no_rawat=clean_nr, unavailable=unavailable
                    ),
                    fhir_path="/Immunization",
                    resource_name="Immunization",
                    need_practitioner=True,
                    payload_fn=lambda r, pid, drid: build_immunization_payload(
                        r, patient_id=pid, practitioner_id=drid
                    ),
                    label_fn=lambda r: f"{str(r.get('no_rawat') or '').strip()}/{str(r.get('kode_brng') or '').strip()}",
                    save_fn=lambda r, rid: self._repo.save_immunization(
                        str(r.get("no_rawat") or "").strip(),
                        fmt_date_key(r.get("tgl_perawatan")),
                        fmt_time_key(r.get("jam")),
                        str(r.get("kode_brng") or "").strip(),
                        str(r.get("no_batch") or "").strip(),
                        str(r.get("no_faktur") or "").strip(),
                        rid,
                    ),
                    summary=summary,
                    skip_reasons=skip_reasons,
                    on_event=on_event,
                ),
            )
            _timed(
                "MedicationRequest",
                lambda: [
                    self._post_resource_batch(
                        rows=self._repo.get_pending_medication_requests(
                            st,
                            racikan=rac,
                            tgl1=tgl1,
                            tgl2=tgl2,
                            no_rawat=clean_nr,
                            unavailable=unavailable,
                        ),
                        fhir_path="/MedicationRequest",
                        resource_name="MedicationRequest",
                        need_practitioner=True,
                        payload_fn=lambda r, pid, drid, _st=st: build_medication_request_payload(
                            r,
                            organization_id=self._organization_id,
                            status_lanjut=_st,
                            patient_id=pid,
                            practitioner_id=drid,
                        ),
                        label_fn=lambda r, _st=st: f"({_st}) {str(r.get('no_resep') or '').strip()}/{str(r.get('kode_brng') or '').strip()}",
                        save_fn=lambda r, rid: self._repo.save_medication_request(
                            str(r.get("no_resep") or "").strip(),
                            str(r.get("kode_brng") or "").strip(),
                            rid,
                            no_racik=str(r.get("no_racik") or "").strip(),
                        ),
                        summary=summary,
                        skip_reasons=skip_reasons,
                        on_event=on_event,
                    )
                    for st in ("Ralan", "Ranap")
                    for rac in (False, True)
                ],
            )
            _timed(
                "MedicationDispense",
                lambda: [
                    self._post_resource_batch(
                        rows=self._repo.get_pending_medication_dispenses(
                            st, tgl1, tgl2, no_rawat=clean_nr, unavailable=unavailable
                        ),
                        fhir_path="/MedicationDispense",
                        resource_name="MedicationDispense",
                        need_practitioner=True,
                        payload_fn=lambda r, pid, drid, _st=st: build_medication_dispense_payload(
                            r,
                            organization_id=self._organization_id,
                            status_lanjut=_st,
                            patient_id=pid,
                            practitioner_id=drid,
                        ),
                        label_fn=lambda r, _st=st: f"({_st}) {str(r.get('no_rawat') or '').strip()}/{str(r.get('kode_brng') or '').strip()}",
                        save_fn=lambda r, rid: self._repo.save_medication_dispense(
                            str(r.get("no_rawat") or "").strip(),
                            fmt_date_key(r.get("tgl_perawatan")),
                            fmt_time_key(r.get("jam")),
                            str(r.get("kode_brng") or "").strip(),
                            str(r.get("no_batch") or "").strip(),
                            str(r.get("no_faktur") or "").strip(),
                            rid,
                        ),
                        summary=summary,
                        skip_reasons=skip_reasons,
                        on_event=on_event,
                    )
                    for st in ("Ralan", "Ranap")
                ],
            )
            # --- Stage 2B: Clinical Complementary ---
            _timed(
                "ClinicalImpression",
                lambda: [
                    self._post_resource_batch(
                        rows=_dedupe_rows(
                            self._repo.get_pending_clinical_impressions(
                                st, tgl1, tgl2, no_rawat=clean_nr, unavailable=unavailable
                            ),
                            lambda r: (
                                str(r.get("no_rawat") or "").strip(),
                                fmt_date_key(r.get("tgl_perawatan")),
                                fmt_time_key(r.get("jam_rawat")),
                            ),
                        ),
                        fhir_path="/ClinicalImpression",
                        resource_name="ClinicalImpression",
                        need_practitioner=True,
                        payload_fn=lambda r, pid, drid: build_clinical_impression_payload(
                            r, patient_id=pid, practitioner_id=drid
                        ),
                        label_fn=lambda r, _st=st: f"({_st}) {str(r.get('no_rawat') or '').strip()}",
                        save_fn=lambda r, rid, _st=st: self._repo.save_clinical_impression(
                            str(r.get("no_rawat") or "").strip(),
                            fmt_date_key(r.get("tgl_perawatan")),
                            fmt_time_key(r.get("jam_rawat")),
                            _st,
                            rid,
                        ),
                        summary=summary,
                        skip_reasons=skip_reasons,
                        on_event=on_event,
                    )
                    for st in ("Ralan", "Ranap")
                ],
            )
            _timed(
                "CarePlan",
                lambda: [
                    self._post_resource_batch(
                        rows=self._repo.get_pending_care_plans(
                            st, tgl1, tgl2, no_rawat=clean_nr, unavailable=unavailable
                        ),
                        fhir_path="/CarePlan",
                        resource_name="CarePlan",
                        need_practitioner=True,
                        payload_fn=lambda r, pid, drid, _st=st: build_care_plan_payload(
                            r,
                            organization_id=self._organization_id,
                            patient_id=pid,
                            practitioner_id=drid,
                            status_lanjut=_st,
                        ),
                        label_fn=lambda r, _st=st: f"({_st}) {str(r.get('no_rawat') or '').strip()}",
                        save_fn=lambda r, rid, _st=st: self._repo.save_care_plan(
                            str(r.get("no_rawat") or "").strip(),
                            fmt_date_key(r.get("tgl_perawatan")),
                            fmt_time_key(r.get("jam_rawat")),
                            _st,
                            rid,
                        ),
                        summary=summary,
                        skip_reasons=skip_reasons,
                        on_event=on_event,
                    )
                    for st in ("Ralan", "Ranap")
                ],
            )
            if self._allergy_rules:
                _timed(
                    "AllergyIntolerance",
                    lambda: [
                        self._post_resource_batch(
                            rows=self._repo.get_pending_allergies(
                                st, tgl1, tgl2, no_rawat=clean_nr, unavailable=unavailable
                            ),
                            fhir_path="/AllergyIntolerance",
                            resource_name="AllergyIntolerance",
                            need_practitioner=True,
                            precheck_fn=lambda r: (
                                None
                                if match_allergy_rule(r.get("alergi"), self._allergy_rules) is not None
                                else "Alergi belum cocok dengan mapping alergisatusehat.iyem"
                            ),
                            payload_fn=lambda r, pid, drid: build_allergy_intolerance_payload(
                                r,
                                organization_id=self._organization_id,
                                patient_id=pid,
                                practitioner_id=drid,
                                rules=self._allergy_rules,
                            ),
                            label_fn=lambda r, _st=st: f"({_st}) {str(r.get('no_rawat') or '').strip()}",
                            save_fn=lambda r, rid, _st=st: self._repo.save_allergy(
                                str(r.get("no_rawat") or "").strip(),
                                fmt_date_key(r.get("tgl_perawatan")),
                                fmt_time_key(r.get("jam_rawat")),
                                _st,
                                rid,
                            ),
                            summary=summary,
                            skip_reasons=skip_reasons,
                            on_event=on_event,
                        )
                        for st in ("Ralan", "Ranap")
                    ],
                )
            elif clean_nr:
                self._emit(
                    on_event,
                    "info",
                    "AllergyIntolerance dilewati karena file mapping alergisatusehat.iyem belum tersedia.",
                    no_rawat=clean_nr,
                )
            _timed(
                "DietGizi",
                lambda: self._post_resource_batch(
                    rows=self._repo.get_pending_diets(
                        tgl1, tgl2, no_rawat=clean_nr, unavailable=unavailable
                    ),
                    fhir_path="/Composition",
                    resource_name="DietGizi",
                    need_practitioner=True,
                    payload_fn=lambda r, pid, drid: build_diet_composition_payload(
                        r,
                        organization_id=self._organization_id,
                        patient_id=pid,
                        practitioner_id=drid,
                    ),
                    label_fn=lambda r: f"{str(r.get('no_rawat') or '').strip()}",
                    save_fn=lambda r, rid: self._repo.save_diet(
                        str(r.get("no_rawat") or "").strip(),
                        str(r.get("tanggal") or "").strip(),
                        rid,
                    ),
                    summary=summary,
                    skip_reasons=skip_reasons,
                    on_event=on_event,
                ),
            )
            _timed(
                "MedicationStatement",
                lambda: [
                    self._post_resource_batch(
                        rows=self._repo.get_pending_medication_statements(
                            st,
                            racikan=rac,
                            tgl1=tgl1,
                            tgl2=tgl2,
                            no_rawat=clean_nr,
                            unavailable=unavailable,
                        ),
                        fhir_path="/MedicationStatement",
                        resource_name="MedicationStatement",
                        need_practitioner=False,
                        payload_fn=lambda r, pid, _dr, _st=st: build_medication_statement_payload(
                            r,
                            organization_id=self._organization_id,
                            status_lanjut=_st,
                            patient_id=pid,
                        ),
                        label_fn=lambda r, _st=st: f"({_st}) {str(r.get('no_resep') or '').strip()}/{str(r.get('kode_brng') or '').strip()}",
                        save_fn=lambda r, rid, _rac=rac: self._repo.save_medication_statement(
                            str(r.get("no_resep") or "").strip(),
                            str(r.get("kode_brng") or "").strip(),
                            rid,
                            racikan=_rac,
                            no_racik=str(r.get("no_racik") or "").strip(),
                        ),
                        summary=summary,
                        skip_reasons=skip_reasons,
                        on_event=on_event,
                    )
                    for st in ("Ralan", "Ranap")
                    for rac in (False, True)
                ],
            )
            _timed(
                "QuestionnaireResponse",
                lambda: self._post_resource_batch(
                    rows=self._repo.get_pending_questionnaire_responses(
                        tgl1, tgl2, no_rawat=clean_nr, unavailable=unavailable
                    ),
                    fhir_path="/QuestionnaireResponse",
                    resource_name="QuestionnaireResponse",
                    need_practitioner=True,
                    payload_fn=lambda r, pid, drid: build_questionnaire_response_payload(
                        r, patient_id=pid, practitioner_id=drid
                    ),
                    label_fn=lambda r: f"{str(r.get('no_resep') or '').strip()}",
                    save_fn=lambda r, rid: self._repo.save_questionnaire_response(
                        str(r.get("no_resep") or "").strip(),
                        rid,
                    ),
                    summary=summary,
                    skip_reasons=skip_reasons,
                    on_event=on_event,
                ),
            )
            # --- Stage 2A: Radiologi & Lab PK/MB ---
            _timed(
                "Radiologi",
                lambda: self._sync_radiology_pipeline(
                    tgl1,
                    tgl2,
                    no_rawat=clean_nr,
                    summary=summary,
                    unavailable=unavailable,
                    skip_reasons=skip_reasons,
                    on_event=on_event,
                ),
            )
            for lab_mode, phase_name in (("pk", "LabPK"), ("mb", "LabMB")):
                _timed(
                    phase_name,
                    lambda _lm=lab_mode: self._sync_lab_pipeline(
                        _lm,
                        tgl1,
                        tgl2,
                        no_rawat=clean_nr,
                        summary=summary,
                        unavailable=unavailable,
                        skip_reasons=skip_reasons,
                        on_event=on_event,
                    ),
                )
            self._run_dicom_router_phase(
                tgl1,
                tgl2,
                no_rawat=clean_nr,
                summary=summary,
                unavailable=unavailable,
                skip_reasons=skip_reasons,
                on_event=on_event,
            )

        if self._is_rate_limit_tripped():
            self._emit(
                on_event,
                "warning",
                "Kuota API Satu Sehat penuh (HTTP 429 berturut-turut); sisa sinkronisasi di siklus ini dihentikan sementara.",
                no_rawat=clean_nr,
            )
        if unavailable:
            self._emit(
                on_event,
                "warning",
                "Tabel Satu Sehat belum tersedia di DB: " + ", ".join(unavailable),
            )
        if skip_reasons:
            reasons_txt = ", ".join(f"{k} ({v}x)" for k, v in skip_reasons.most_common(4))
            self._emit(on_event, "info", f"Ringkasan dilewati: {reasons_txt}")

        timing_txt = ", ".join(f"{k} {v:.2f}s" for k, v in summary.timings.items() if v >= 0.01)
        done_level = "success" if summary.failed == 0 else "warning"
        suffix = f" [{timing_txt}]" if timing_txt else ""
        self._emit(
            on_event,
            done_level,
            f"Satu Sehat ({mode}) selesai: {summary.succeeded} sukses, "
            f"{summary.failed} gagal, {summary.skipped} dilewati.{suffix}",
        )
        return summary