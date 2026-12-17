"""Testes unitários: cliente HTTP BCB SGS (retries/erros) e validação de manifesto OFFLINE."""

from __future__ import annotations

import json
import tempfile
import unittest
from datetime import date
from pathlib import Path
from unittest.mock import MagicMock

import requests

from brasildata.clients.bcb_sgs import (
    BcbSgsAuthError,
    BcbSgsClient,
    BcbSgsPermanentError,
    BcbSgsTransientError,
    OfflineSampleError,
    compute_file_sha256,
    load_offline_sample,
)


def _mock_response(
    status_code: int,
    json_data: object | None = None,
    headers: dict[str, str] | None = None,
    text_body: str = "",
) -> MagicMock:
    resp = MagicMock(spec=requests.Response)
    resp.status_code = status_code
    resp.headers = headers or {}
    resp.text = text_body
    if isinstance(json_data, Exception):
        resp.json.side_effect = json_data
    else:
        resp.json.return_value = json_data
    return resp


class TestBcbSgsClientResilience(unittest.TestCase):
    def test_retry_on_429_respects_retry_after_capped(self) -> None:
        sleeps: list[float] = []
        session = MagicMock(spec=requests.Session)
        session.headers = {}
        session.get.side_effect = [
            _mock_response(429, headers={"Retry-After": "120"}),
            _mock_response(200, json_data=[{"data": "01/06/2026", "valor": "10.50"}]),
        ]
        client = BcbSgsClient(
            max_retries=2, max_retry_after=30.0, session=session, sleep_fn=sleeps.append
        )

        res = client.fetch_series(432, date(2026, 6, 1), date(2026, 6, 15))
        self.assertEqual(res.attempts, 2)
        self.assertEqual(len(res.records), 1)
        self.assertEqual(sleeps, [30.0])  # Capado em max_retry_after=30s

    def test_retry_exhausted_on_503_raises_transient_error(self) -> None:
        sleeps: list[float] = []
        session = MagicMock(spec=requests.Session)
        session.headers = {}
        session.get.return_value = _mock_response(503)
        client = BcbSgsClient(max_retries=2, backoff_base=2.0, session=session, sleep_fn=sleeps.append)

        with self.assertRaises(BcbSgsTransientError):
            client.fetch_series(1, date(2026, 6, 1), date(2026, 6, 15))
        self.assertEqual(session.get.call_count, 3)
        self.assertEqual(sleeps, [2.0, 4.0])

    def test_no_retry_on_auth_or_permanent_error(self) -> None:
        sleeps: list[float] = []
        session = MagicMock(spec=requests.Session)
        session.headers = {}
        session.get.return_value = _mock_response(403)
        client = BcbSgsClient(max_retries=3, session=session, sleep_fn=sleeps.append)

        with self.assertRaises(BcbSgsAuthError):
            client.fetch_series(12, date(2026, 6, 1), date(2026, 6, 15))
        self.assertEqual(session.get.call_count, 1)
        self.assertEqual(sleeps, [])

        session.get.reset_mock()
        session.get.return_value = _mock_response(400, text_body="Bad Request")
        with self.assertRaises(BcbSgsPermanentError):
            client.fetch_series(12, date(2026, 6, 1), date(2026, 6, 15))
        self.assertEqual(session.get.call_count, 1)

    def test_empty_200_is_legitimate_absence_not_error(self) -> None:
        session = MagicMock(spec=requests.Session)
        session.headers = {}
        session.get.return_value = _mock_response(200, json_data=[])
        client = BcbSgsClient(max_retries=1, session=session)

        res = client.fetch_series(1, date(2026, 6, 6), date(2026, 6, 7))
        self.assertEqual(res.http_status, 200)
        self.assertEqual(res.records, ())


class TestOfflineManifestValidation(unittest.TestCase):
    def _write_fixture_sample(self, tmpdir: Path) -> tuple[Path, Path]:
        """Cria fixture temporária de teste (não é amostra real versionada)."""
        sample_path = tmpdir / "sample_fixture.json"
        manifest_path = tmpdir / "manifest_fixture.json"
        series = {
            "432": [{"data": "01/05/2026", "valor": "10.50"}],
            "433": [{"data": "01/05/2026", "valor": "0.35"}],
            "1": [{"data": "02/05/2026", "valor": "5.1200"}],
            "12": [{"data": "02/05/2026", "valor": "0.0410"}],
            "189": [{"data": "01/05/2026", "valor": "0.20"}],
        }
        sample_path.write_text(json.dumps({"series": series}), encoding="utf-8")
        sha = compute_file_sha256(sample_path)
        manifest = {
            "source": "TEST_FIXTURE",
            "collected_at": "2026-06-01T12:00:00+00:00",
            "window_start": "2025-06-01",
            "window_end": "2026-06-01",
            "sgs_codes": [432, 433, 1, 12, 189],
            "record_counts": {k: len(v) for k, v in series.items()},
            "total_records": 5,
            "sample_sha256": sha,
        }
        manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
        return sample_path, manifest_path

    def test_valid_offline_manifest_loads_successfully(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            sample_path, manifest_path = self._write_fixture_sample(Path(tmp))
            bundle = load_offline_sample(sample_path, manifest_path)
            self.assertEqual(len(bundle.series_data), 5)
            self.assertEqual(bundle.manifest["total_records"], 5)

    def test_corrupted_sha256_fails_explicitly(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            sample_path, manifest_path = self._write_fixture_sample(Path(tmp))
            sample_path.write_text(sample_path.read_text(encoding="utf-8") + " ", encoding="utf-8")
            with self.assertRaises(OfflineSampleError):
                load_offline_sample(sample_path, manifest_path)

    def test_missing_manifest_fails_explicitly(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            with self.assertRaises(OfflineSampleError):
                load_offline_sample(base / "missing.json", base / "missing_manifest.json")


if __name__ == "__main__":
    unittest.main()

