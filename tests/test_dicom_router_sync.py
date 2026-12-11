"""Focused tests for Orthanc DICOM Router fast-sync deduplication."""

from __future__ import annotations

from collections import Counter
from datetime import date
from pathlib import Path
import tempfile
import unittest
from typing import Any

from mobilejkn.services.satusehat_sync import SatuSehatSyncEngine, SatuSehatSyncSummary


class FakeRepository:
    def __init__(self, rows: list[dict[str, Any]] | None = None) -> None:
        self.rows = rows or [
            {
                "no_rkm_medis": "000001",
                "no_rawat": "2026/12/12/000001",
                "min_tgl": "2026-12-12",
                "max_tgl": "2026-12-12",
            }
        ]

    def get_radiology_patients_for_dicom(self, tgl1, tgl2, *, no_rawat=None, unavailable=None):
        return list(self.rows)


class FakeSatuSehatClient:
    def has_credentials(self) -> bool:
        return True

    def reset_rate_limit_streak(self) -> None:
        pass


class FakeOrthancClient:
    modality = "DICOMROUTER"

    def __init__(self, studies: list[dict[str, Any]] | None = None) -> None:
        self.studies = studies or [
            {
                "ID": "orthanc-study-1",
                "MainDicomTags": {"StudyInstanceUID": "1.2.3.4"},
            }
        ]
        self.send_calls: list[str] = []
        self.send_results: list[Any] = []

    def is_enabled(self) -> bool:
        return True

    def find_studies(self, patient_id, tgl1, tgl2):
        return list(self.studies)

    def send_study_to_modality(self, study_id, modality=None):
        self.send_calls.append(study_id)
        if self.send_results:
            result = self.send_results.pop(0)
            if isinstance(result, Exception):
                raise result
            return result
        return {"FailedInstancesCount": 0, "InstancesCount": 1}


class DicomRouterSyncTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp_dir = tempfile.TemporaryDirectory()
        self.state_db = Path(self.temp_dir.name) / "satusehat_state.db"
        self.engines: list[SatuSehatSyncEngine] = []

    def tearDown(self) -> None:
        for engine in self.engines:
            engine.close()
        self.temp_dir.cleanup()

    def make_engine(
        self,
        orthanc: FakeOrthancClient,
        repo: FakeRepository | None = None,
    ) -> SatuSehatSyncEngine:
        engine = SatuSehatSyncEngine(
            repo or FakeRepository(),  # type: ignore[arg-type]
            FakeSatuSehatClient(),  # type: ignore[arg-type]
            organization_id="org-test",
            state_db_path=self.state_db,
            orthanc_client=orthanc,  # type: ignore[arg-type]
        )
        self.engines.append(engine)
        return engine

    def run_dicom(self, engine: SatuSehatSyncEngine) -> tuple[SatuSehatSyncSummary, Counter]:
        summary = SatuSehatSyncSummary(mode="test")
        skip_reasons: Counter = Counter()
        engine._sync_dicom_router(
            date(2026, 12, 12),
            date(2026, 12, 12),
            summary=summary,
            unavailable=[],
            skip_reasons=skip_reasons,
            on_event=None,
        )
        return summary, skip_reasons

    def test_success_is_recorded_and_not_resent_after_restart(self) -> None:
        orthanc = FakeOrthancClient()
        first_engine = self.make_engine(orthanc)

        first_summary, _ = self.run_dicom(first_engine)
        second_summary, second_skips = self.run_dicom(first_engine)

        self.assertEqual(first_summary.succeeded, 1)
        self.assertEqual(second_summary.succeeded, 0)
        self.assertEqual(second_summary.skipped, 1)
        self.assertEqual(
            second_skips["Study DICOM sudah pernah terkirim ke DICOM Router"], 1
        )
        self.assertEqual(orthanc.send_calls, ["orthanc-study-1"])

        # Simulate a container restart: a new engine loads the same SQLite
        # state DB. Even if Orthanc's internal ID changed, the same
        # StudyInstanceUID must still be recognised as already sent.
        first_engine.close()
        orthanc.studies = [
            {
                "ID": "orthanc-study-rebuilt",
                "MainDicomTags": {"StudyInstanceUID": "1.2.3.4"},
            }
        ]
        restarted_engine = self.make_engine(orthanc)
        restarted_summary, _ = self.run_dicom(restarted_engine)

        self.assertEqual(restarted_summary.skipped, 1)
        self.assertEqual(orthanc.send_calls, ["orthanc-study-1"])

    def test_orthanc_id_fallback_is_recorded_when_uid_missing(self) -> None:
        orthanc = FakeOrthancClient(studies=[{"ID": "orthanc-only-id"}])
        engine = self.make_engine(orthanc)

        self.run_dicom(engine)
        summary, _ = self.run_dicom(engine)

        self.assertEqual(summary.skipped, 1)
        self.assertEqual(orthanc.send_calls, ["orthanc-only-id"])

    def test_failed_store_is_not_recorded_and_can_retry(self) -> None:
        orthanc = FakeOrthancClient()
        orthanc.send_results = [RuntimeError("Orthanc unavailable")]
        engine = self.make_engine(orthanc)

        failed_summary, _ = self.run_dicom(engine)
        retry_summary, _ = self.run_dicom(engine)

        self.assertEqual(failed_summary.failed, 1)
        self.assertEqual(retry_summary.succeeded, 1)
        self.assertEqual(
            orthanc.send_calls, ["orthanc-study-1", "orthanc-study-1"]
        )

    def test_failed_instances_count_is_not_recorded_and_can_retry(self) -> None:
        orthanc = FakeOrthancClient()
        orthanc.send_results = [
            {"FailedInstancesCount": 2, "InstancesCount": 3},
            {"FailedInstancesCount": 0, "InstancesCount": 3},
        ]
        engine = self.make_engine(orthanc)

        failed_summary, _ = self.run_dicom(engine)
        retry_summary, _ = self.run_dicom(engine)

        self.assertEqual(failed_summary.failed, 1)
        self.assertIn("gagal mengirim 2 instance", failed_summary.errors[0])
        self.assertEqual(retry_summary.succeeded, 1)
        self.assertEqual(len(orthanc.send_calls), 2)

    def test_duplicate_study_in_one_cycle_is_sent_once(self) -> None:
        study = {
            "ID": "orthanc-study-1",
            "MainDicomTags": {"StudyInstanceUID": "1.2.3.4"},
        }
        orthanc = FakeOrthancClient(studies=[study, dict(study)])
        engine = self.make_engine(orthanc)

        summary, skip_reasons = self.run_dicom(engine)

        self.assertEqual(summary.processed, 2)
        self.assertEqual(summary.succeeded, 1)
        self.assertEqual(summary.skipped, 1)
        self.assertEqual(
            skip_reasons["Study DICOM sudah pernah terkirim ke DICOM Router"], 1
        )
        self.assertEqual(orthanc.send_calls, ["orthanc-study-1"])

    def test_fast_cycle_runs_dicom_router(self) -> None:
        orthanc = FakeOrthancClient()
        engine = self.make_engine(orthanc)
        # Isolate this test from the FHIR fast-sync phases.
        engine._sync_encounters = lambda *args, **kwargs: None  # type: ignore[method-assign]
        engine._sync_rad_service_requests = lambda *args, **kwargs: None  # type: ignore[method-assign]

        summary = engine.run_cycle(
            date(2026, 12, 12),
            date(2026, 12, 12),
            fast_only=True,
        )

        self.assertEqual(summary.mode, "fast")
        self.assertEqual(summary.by_resource.get("DicomRouter"), 1)
        self.assertIn("DicomRouter", summary.timings)
        self.assertEqual(orthanc.send_calls, ["orthanc-study-1"])


if __name__ == "__main__":
    unittest.main()
