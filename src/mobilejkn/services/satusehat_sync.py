"""Core FHIR R4 sync engine and payload builders for Kemenkes Satu Sehat (Stage 1)."""

from __future__ import annotations

from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta
import re
from typing import Any

from mobilejkn.satusehat.client import SatuSehatClient, SatuSehatResponse
from mobilejkn.satusehat.repository import TTV_SPECS, SatuSehatRepository, VitalSignSpec
from mobilejkn.services.sync_engine import SyncEvent

_KESADARAN_MAP = {
    "Compos Mentis": "Alert",
    "Somnolence": "Voice",
    "Sopor": "Pain",
    "Coma": "Unresponsive",
}
_NUM_RE = re.compile(r"\d+(?:\.\d+)?")


@dataclass
class SatuSehatSyncSummary:
    """Outcome counters for one Satu Sehat sync cycle."""

    mode: str = "full"
    processed: int = 0
    succeeded: int = 0
    failed: int = 0
    skipped: int = 0
    by_resource: dict[str, int] = field(default_factory=dict)
    errors: list[str] = field(default_factory=list)


def _fmt_date(value: Any) -> str:
    if isinstance(value, datetime):
        return value.date().isoformat()
    if isinstance(value, date):
        return value.isoformat()
    text = str(value or "").strip()
    return text[:10] if len(text) >= 10 else text


def _fmt_time(value: Any) -> str:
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


def _fmt_iso_wib(tgl: Any, jam: Any) -> str:
    d = _fmt_date(tgl)
    t = _fmt_time(jam)
    return f"{d}T{t}+07:00" if d else ""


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
    tgl = _fmt_date(row.get("tgl_registrasi"))
    jam = _fmt_time(row.get("jam_reg"))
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
    tgl = _fmt_date(row.get("tgl_perawatan"))
    jam = _fmt_time(row.get("jam_rawat"))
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
    exp_date = _fmt_date(row.get("tgl_kadaluarsa"))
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
    """Build FHIR R4 MedicationDispense payload for Ralan/Ranap."""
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
        "whenPrepared": f"{_fmt_date(row.get('tgl_peresepan'))}T{_fmt_time(row.get('jam_peresepan'))}Z",
        "whenHandedOver": f"{_fmt_date(row.get('tgl_perawatan'))}T{_fmt_time(row.get('jam'))}Z",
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


class SatuSehatSyncEngine:
    """Orchestrates Stage-1 Kemenkes Satu Sehat core clinical FHIR sync."""

    def __init__(
        self,
        repo: SatuSehatRepository,
        client: SatuSehatClient,
        *,
        organization_id: str,
        max_workers: int = 4,
    ) -> None:
        self._repo = repo
        self._client = client
        self._organization_id = organization_id.strip()
        self._max_workers = max(1, min(16, int(max_workers)))
        # Track encounters PUT as finished in-process to avoid repeat PUTs every batch.
        self._finished_encounters: set[str] = set()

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

    def _run_batch(
        self,
        rows: list[dict[str, Any]],
        worker_fn: Callable[[dict[str, Any]], tuple[bool, bool, str, Any]],
        save_fn: Callable[[dict[str, Any], Any], None] | None,
        summary: SatuSehatSyncSummary,
        resource_name: str,
        on_event: Callable[[SyncEvent], None] | None,
    ) -> None:
        """Execute HTTP work concurrently while keeping MySQL writes on the coordinator thread."""
        if not rows:
            return
        workers = min(self._max_workers, len(rows))
        with ThreadPoolExecutor(max_workers=workers) as pool:
            future_map = {pool.submit(worker_fn, row): row for row in rows}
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
            return ("", "", f"Patient IHS ID tidak ditemukan untuk NIK pasien {nik_pasien}")

        practitioner_id = ""
        if need_practitioner:
            practitioner_id = self._client.lookup_practitioner_id(nik_praktisi)
            if not practitioner_id:
                return (
                    "",
                    "",
                    f"Practitioner IHS ID tidak ditemukan untuk NIK praktisi {nik_praktisi}",
                )
        return (patient_id, practitioner_id, None)

    def _sync_encounters(
        self,
        tgl1: date,
        tgl2: date,
        *,
        radiology_only: bool,
        summary: SatuSehatSyncSummary,
        unavailable: list[str],
        on_event: Callable[[SyncEvent], None] | None,
    ) -> None:
        rows = self._repo.get_encounters(
            tgl1, tgl2, radiology_only=radiology_only, unavailable=unavailable
        )
        eligible: list[dict[str, Any]] = []
        for row in rows:
            no_rawat = str(row.get("no_rawat") or "").strip()
            existing_id = str(row.get("id_encounter") or "").strip()
            if radiology_only and existing_id:
                continue
            if existing_id and no_rawat in self._finished_encounters:
                continue
            eligible.append(row)

        def _work(row: dict[str, Any]) -> tuple[bool, bool, str, Any]:
            patient_id, practitioner_id, skip_reason = self._resolve_ids(
                row, need_practitioner=True
            )
            if skip_reason:
                return (False, True, skip_reason, None)
            no_rawat = str(row.get("no_rawat") or "").strip()
            existing_id = str(row.get("id_encounter") or "").strip()
            payload = build_encounter_payload(
                row,
                organization_id=self._organization_id,
                patient_id=patient_id,
                practitioner_id=practitioner_id,
                encounter_id=existing_id,
            )
            if existing_id:
                resp: SatuSehatResponse = self._client.request_fhir(
                    "PUT", f"/Encounter/{existing_id}", payload
                )
                action = "PUT finish"
            else:
                resp = self._client.request_fhir("POST", "/Encounter", payload)
                action = "POST"
            if resp.ok and (resp.resource_id or existing_id):
                rid = resp.resource_id or existing_id
                return (
                    True,
                    False,
                    f"Encounter {action} {no_rawat} -> {rid}",
                    (rid, bool(existing_id)),
                )
            return (False, False, f"Encounter {action} {no_rawat} gagal: {resp.message}", None)

        def _save(row: dict[str, Any], arg: Any) -> None:
            rid, was_existing = arg
            no_rawat = str(row.get("no_rawat") or "").strip()
            self._repo.save_encounter(no_rawat, rid)
            if was_existing:
                if len(self._finished_encounters) > 5000:
                    self._finished_encounters.clear()
                self._finished_encounters.add(no_rawat)

        self._run_batch(eligible, _work, _save, summary, "Encounter", on_event)

    def _sync_conditions(
        self,
        tgl1: date,
        tgl2: date,
        summary: SatuSehatSyncSummary,
        unavailable: list[str],
        on_event: Callable[[SyncEvent], None] | None,
    ) -> None:
        rows = self._repo.get_pending_conditions(tgl1, tgl2, unavailable=unavailable)

        def _work(row: dict[str, Any]) -> tuple[bool, bool, str, Any]:
            patient_id, _, skip_reason = self._resolve_ids(row, need_practitioner=False)
            if skip_reason:
                return (False, True, skip_reason, None)
            payload = build_condition_payload(row, patient_id=patient_id)
            resp = self._client.request_fhir("POST", "/Condition", payload)
            no_rawat = str(row.get("no_rawat") or "").strip()
            kd = str(row.get("kd_penyakit") or "").strip()
            if resp.ok and resp.resource_id:
                return (True, False, f"Condition {no_rawat}/{kd} -> {resp.resource_id}", resp.resource_id)
            return (False, False, f"Condition {no_rawat}/{kd} gagal: {resp.message}", None)

        def _save(row: dict[str, Any], rid: str) -> None:
            self._repo.save_condition(
                str(row.get("no_rawat") or "").strip(),
                str(row.get("kd_penyakit") or "").strip(),
                str(row.get("status_diagnosa") or row.get("status_lanjut") or "Ralan").strip(),
                rid,
            )

        self._run_batch(rows, _work, _save, summary, "Condition", on_event)

    def _sync_vital_signs(
        self,
        tgl1: date,
        tgl2: date,
        summary: SatuSehatSyncSummary,
        unavailable: list[str],
        on_event: Callable[[SyncEvent], None] | None,
    ) -> None:
        for spec in TTV_SPECS:
            statuses = ("Ralan", "Ranap") if spec.include_ranap else ("Ralan",)
            for status_lanjut in statuses:
                rows = self._repo.get_pending_vital_observations(
                    spec, status_lanjut, tgl1, tgl2, unavailable=unavailable
                )
                if not rows:
                    continue

                def _work(
                    row: dict[str, Any],
                    _spec: VitalSignSpec = spec,
                    _st: str = status_lanjut,
                ) -> tuple[bool, bool, str, Any]:
                    patient_id, practitioner_id, skip_reason = self._resolve_ids(
                        row, need_practitioner=True
                    )
                    if skip_reason:
                        return (False, True, skip_reason, None)
                    payload = build_vital_observation_payload(
                        _spec,
                        row,
                        status_lanjut=_st,
                        patient_id=patient_id,
                        practitioner_id=practitioner_id,
                    )
                    if payload is None:
                        return (False, True, f"Nilai {_spec.label} tidak valid", None)
                    resp = self._client.request_fhir("POST", "/Observation", payload)
                    no_rawat = str(row.get("no_rawat") or "").strip()
                    if resp.ok and resp.resource_id:
                        return (
                            True,
                            False,
                            f"Observation {_spec.label} ({_st}) {no_rawat} -> {resp.resource_id}",
                            resp.resource_id,
                        )
                    return (
                        False,
                        False,
                        f"Observation {_spec.label} ({_st}) {no_rawat} gagal: {resp.message}",
                        None,
                    )

                def _save(
                    row: dict[str, Any],
                    rid: str,
                    _table: str = spec.target_table,
                    _st: str = status_lanjut,
                ) -> None:
                    self._repo.save_vital_observation(
                        _table,
                        str(row.get("no_rawat") or "").strip(),
                        _fmt_date(row.get("tgl_perawatan")),
                        _fmt_time(row.get("jam_rawat")),
                        _st,
                        rid,
                    )

                self._run_batch(rows, _work, _save, summary, f"Observation ({spec.key})", on_event)

    def _sync_procedures(
        self,
        tgl1: date,
        tgl2: date,
        summary: SatuSehatSyncSummary,
        unavailable: list[str],
        on_event: Callable[[SyncEvent], None] | None,
    ) -> None:
        rows = self._repo.get_pending_procedures(tgl1, tgl2, unavailable=unavailable)

        def _work(row: dict[str, Any]) -> tuple[bool, bool, str, Any]:
            patient_id, _, skip_reason = self._resolve_ids(row, need_practitioner=False)
            if skip_reason:
                return (False, True, skip_reason, None)
            payload = build_procedure_payload(row, patient_id=patient_id)
            resp = self._client.request_fhir("POST", "/Procedure", payload)
            no_rawat = str(row.get("no_rawat") or "").strip()
            kode = str(row.get("kode") or "").strip()
            if resp.ok and resp.resource_id:
                return (True, False, f"Procedure {no_rawat}/{kode} -> {resp.resource_id}", resp.resource_id)
            return (False, False, f"Procedure {no_rawat}/{kode} gagal: {resp.message}", None)

        def _save(row: dict[str, Any], rid: str) -> None:
            self._repo.save_procedure(
                str(row.get("no_rawat") or "").strip(),
                str(row.get("kode") or "").strip(),
                str(row.get("status_prosedur") or row.get("status_lanjut") or "Ralan").strip(),
                rid,
            )

        self._run_batch(rows, _work, _save, summary, "Procedure", on_event)

    def _sync_immunizations(
        self,
        tgl1: date,
        tgl2: date,
        summary: SatuSehatSyncSummary,
        unavailable: list[str],
        on_event: Callable[[SyncEvent], None] | None,
    ) -> None:
        rows = self._repo.get_pending_immunizations(tgl1, tgl2, unavailable=unavailable)

        def _work(row: dict[str, Any]) -> tuple[bool, bool, str, Any]:
            patient_id, practitioner_id, skip_reason = self._resolve_ids(
                row, need_practitioner=True
            )
            if skip_reason:
                return (False, True, skip_reason, None)
            payload = build_immunization_payload(
                row, patient_id=patient_id, practitioner_id=practitioner_id
            )
            resp = self._client.request_fhir("POST", "/Immunization", payload)
            no_rawat = str(row.get("no_rawat") or "").strip()
            kode = str(row.get("kode_brng") or "").strip()
            if resp.ok and resp.resource_id:
                return (True, False, f"Immunization {no_rawat}/{kode} -> {resp.resource_id}", resp.resource_id)
            return (False, False, f"Immunization {no_rawat}/{kode} gagal: {resp.message}", None)

        def _save(row: dict[str, Any], rid: str) -> None:
            self._repo.save_immunization(
                str(row.get("no_rawat") or "").strip(),
                _fmt_date(row.get("tgl_perawatan")),
                _fmt_time(row.get("jam")),
                str(row.get("kode_brng") or "").strip(),
                str(row.get("no_batch") or "").strip(),
                str(row.get("no_faktur") or "").strip(),
                rid,
            )

        self._run_batch(rows, _work, _save, summary, "Immunization", on_event)

    def _sync_medications(
        self,
        summary: SatuSehatSyncSummary,
        unavailable: list[str],
        on_event: Callable[[SyncEvent], None] | None,
    ) -> None:
        rows = self._repo.get_mapped_medications(unavailable=unavailable)

        def _work(row: dict[str, Any]) -> tuple[bool, bool, str, Any]:
            med_id = str(row.get("id_medication") or "").strip()
            kode = str(row.get("kode_brng") or "").strip()
            if not med_id:
                return (False, True, "ID Medication kosong", None)
            payload = build_medication_payload(row, organization_id=self._organization_id)
            resp = self._client.request_fhir("PUT", f"/Medication/{med_id}", payload)
            if resp.ok:
                return (True, False, f"Medication PUT {kode} -> {med_id}", None)
            return (False, False, f"Medication PUT {kode} gagal: {resp.message}", None)

        self._run_batch(rows, _work, None, summary, "Medication", on_event)

    def _sync_medication_requests(
        self,
        tgl1: date,
        tgl2: date,
        summary: SatuSehatSyncSummary,
        unavailable: list[str],
        on_event: Callable[[SyncEvent], None] | None,
    ) -> None:
        for status_lanjut in ("Ralan", "Ranap"):
            for racikan in (False, True):
                rows = self._repo.get_pending_medication_requests(
                    status_lanjut, racikan=racikan, tgl1=tgl1, tgl2=tgl2, unavailable=unavailable
                )
                if not rows:
                    continue

                def _work(
                    row: dict[str, Any], _st: str = status_lanjut
                ) -> tuple[bool, bool, str, Any]:
                    patient_id, practitioner_id, skip_reason = self._resolve_ids(
                        row, need_practitioner=True
                    )
                    if skip_reason:
                        return (False, True, skip_reason, None)
                    payload = build_medication_request_payload(
                        row,
                        organization_id=self._organization_id,
                        status_lanjut=_st,
                        patient_id=patient_id,
                        practitioner_id=practitioner_id,
                    )
                    resp = self._client.request_fhir("POST", "/MedicationRequest", payload)
                    no_resep = str(row.get("no_resep") or "").strip()
                    kode = str(row.get("kode_brng") or "").strip()
                    if resp.ok and resp.resource_id:
                        return (
                            True,
                            False,
                            f"MedicationRequest ({_st}) {no_resep}/{kode} -> {resp.resource_id}",
                            resp.resource_id,
                        )
                    return (
                        False,
                        False,
                        f"MedicationRequest ({_st}) {no_resep}/{kode} gagal: {resp.message}",
                        None,
                    )

                def _save(row: dict[str, Any], rid: str) -> None:
                    self._repo.save_medication_request(
                        str(row.get("no_resep") or "").strip(),
                        str(row.get("kode_brng") or "").strip(),
                        rid,
                        no_racik=str(row.get("no_racik") or "").strip(),
                    )

                self._run_batch(rows, _work, _save, summary, "MedicationRequest", on_event)

    def _sync_medication_dispenses(
        self,
        tgl1: date,
        tgl2: date,
        summary: SatuSehatSyncSummary,
        unavailable: list[str],
        on_event: Callable[[SyncEvent], None] | None,
    ) -> None:
        for status_lanjut in ("Ralan", "Ranap"):
            rows = self._repo.get_pending_medication_dispenses(
                status_lanjut, tgl1, tgl2, unavailable=unavailable
            )
            if not rows:
                continue

            def _work(
                row: dict[str, Any], _st: str = status_lanjut
            ) -> tuple[bool, bool, str, Any]:
                patient_id, practitioner_id, skip_reason = self._resolve_ids(
                    row, need_practitioner=True
                )
                if skip_reason:
                    return (False, True, skip_reason, None)
                payload = build_medication_dispense_payload(
                    row,
                    organization_id=self._organization_id,
                    status_lanjut=_st,
                    patient_id=patient_id,
                    practitioner_id=practitioner_id,
                )
                resp = self._client.request_fhir("POST", "/MedicationDispense", payload)
                no_rawat = str(row.get("no_rawat") or "").strip()
                kode = str(row.get("kode_brng") or "").strip()
                if resp.ok and resp.resource_id:
                    return (
                        True,
                        False,
                        f"MedicationDispense ({_st}) {no_rawat}/{kode} -> {resp.resource_id}",
                        resp.resource_id,
                    )
                return (
                    False,
                    False,
                    f"MedicationDispense ({_st}) {no_rawat}/{kode} gagal: {resp.message}",
                    None,
                )

            def _save(row: dict[str, Any], rid: str) -> None:
                self._repo.save_medication_dispense(
                    str(row.get("no_rawat") or "").strip(),
                    _fmt_date(row.get("tgl_perawatan")),
                    _fmt_time(row.get("jam")),
                    str(row.get("kode_brng") or "").strip(),
                    str(row.get("no_batch") or "").strip(),
                    str(row.get("no_faktur") or "").strip(),
                    rid,
                )

            self._run_batch(rows, _work, _save, summary, "MedicationDispense", on_event)

    def run_cycle(
        self,
        tgl1: date,
        tgl2: date,
        *,
        fast_only: bool = False,
        on_event: Callable[[SyncEvent], None] | None = None,
    ) -> SatuSehatSyncSummary:
        """Execute either fast 4-minute Encounter check or full Stage-1 clinical batch."""
        mode = "fast" if fast_only else "full"
        summary = SatuSehatSyncSummary(mode=mode)

        if not self._organization_id:
            msg = "Satu Sehat dilewati: organization_id belum diisi."
            summary.errors.append(msg)
            self._emit(on_event, "warning", msg)
            return summary

        if not self._client._config.client_id.strip() or not self._client._config.client_secret.strip():
            msg = "Satu Sehat dilewati: client_id / client_secret belum diisi."
            summary.errors.append(msg)
            self._emit(on_event, "warning", msg)
            return summary

        unavailable: list[str] = []
        self._emit(
            on_event,
            "info",
            f"Memulai sinkronisasi Satu Sehat ({mode}) {tgl1.isoformat()}..{tgl2.isoformat()}...",
        )

        if fast_only:
            self._sync_encounters(
                tgl1,
                tgl2,
                radiology_only=True,
                summary=summary,
                unavailable=unavailable,
                on_event=on_event,
            )
        else:
            self._sync_medications(summary, unavailable, on_event)
            self._sync_encounters(
                tgl1,
                tgl2,
                radiology_only=False,
                summary=summary,
                unavailable=unavailable,
                on_event=on_event,
            )
            self._sync_conditions(tgl1, tgl2, summary, unavailable, on_event)
            self._sync_vital_signs(tgl1, tgl2, summary, unavailable, on_event)
            self._sync_procedures(tgl1, tgl2, summary, unavailable, on_event)
            self._sync_immunizations(tgl1, tgl2, summary, unavailable, on_event)
            self._sync_medication_requests(tgl1, tgl2, summary, unavailable, on_event)
            self._sync_medication_dispenses(tgl1, tgl2, summary, unavailable, on_event)

        if unavailable:
            warn = "Tabel Satu Sehat belum tersedia di DB: " + ", ".join(unavailable)
            self._emit(on_event, "warning", warn)

        done_level = "success" if summary.failed == 0 else "warning"
        self._emit(
            on_event,
            done_level,
            f"Satu Sehat ({mode}) selesai: {summary.succeeded} sukses, "
            f"{summary.failed} gagal, {summary.skipped} dilewati.",
        )
        return summary