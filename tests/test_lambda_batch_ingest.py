"""Unit tests for AWS Lambda 1 (batch_ingest/app.py)."""

from __future__ import annotations

import importlib.util
import io
import json
import os
import sys
import types
import unittest
import urllib.error
from datetime import date
from pathlib import Path
from unittest.mock import MagicMock, patch


def _load_lambda_module():
    if "boto3" not in sys.modules:
        fake_boto3 = types.ModuleType("boto3")
        fake_boto3.client = MagicMock()
        sys.modules["boto3"] = fake_boto3

    app_path = Path(__file__).resolve().parents[1] / "lambdas" / "batch_ingest" / "app.py"
    spec = importlib.util.spec_from_file_location("batch_ingest_app", app_path)
    mod = importlib.util.module_from_spec(spec)
    assert spec and spec.loader
    spec.loader.exec_module(mod)
    return mod


batch_app = _load_lambda_module()


class TestLambdaBatchIngest(unittest.TestCase):
    def test_resolve_date_window_days_back(self) -> None:
        start, end = batch_app.resolve_date_window({"days_back": 3}, today=date(2026, 12, 20))
        self.assertEqual(end, "2026-12-18")
        self.assertEqual(start, "2026-12-16")

    def test_resolve_date_window_explicit(self) -> None:
        start, end = batch_app.resolve_date_window(
            {"start_date": "2026-06-01", "end_date": "2026-06-15"},
            today=date(2026, 12, 20),
        )
        self.assertEqual(start, "2026-06-01")
        self.assertEqual(end, "2026-06-15")

    def test_resolve_date_window_rejects_inverted_range(self) -> None:
        with self.assertRaises(ValueError):
            batch_app.resolve_date_window(
                {"start_date": "2026-06-20", "end_date": "2026-06-15"}
            )

    def test_fetch_json_waits_on_429_and_retries(self) -> None:
        err_429 = urllib.error.HTTPError(
            url="https://example.test",
            code=429,
            msg="Too Many Requests",
            hdrs={"Retry-After": "12"},
            fp=None,
        )
        ok_resp = MagicMock()
        ok_resp.__enter__.return_value.read.return_value = b'{"ok": true}'

        with patch.object(batch_app.urllib.request, "urlopen", side_effect=[err_429, ok_resp]), patch.object(
            batch_app.time, "sleep"
        ) as mock_sleep:
            result = batch_app.fetch_json("https://example.test", retries=2)

        self.assertEqual(result, {"ok": True})
        mock_sleep.assert_called_once_with(12.0)

    def test_lambda_handler_writes_enriched_bronze_json_to_s3(self) -> None:
        stations_csv = (
            "station,lat,lon,elev\n"
            "Kusum,28.0075,82.0939,230\n"
            "Khokana,27.6322,85.2933,1255\n"
        ).encode("utf-8")

        fake_s3 = MagicMock()
        fake_s3.get_object.return_value = {"Body": io.BytesIO(stations_csv)}

        def fake_fetch(url, params=None, **kwargs):
            if "gdacs" in url:
                return {"type": "FeatureCollection", "features": [{"id": 1}]}
            return {"daily": {"time": ["2026-12-18"], "river_discharge": [10.0]}}

        env = {
            "S3_BUCKET": "test-nepal-lake",
            "STATIONS_KEY": "bronze/lookup/stations.csv",
            "REQUEST_DELAY_SEC": "0",
        }
        with patch.dict(os.environ, env, clear=False), patch.object(
            batch_app.boto3, "client", return_value=fake_s3
        ), patch.object(batch_app, "fetch_json", side_effect=fake_fetch):
            result = batch_app.lambda_handler(
                {"start_date": "2026-12-16", "end_date": "2026-12-18"},
                None,
            )

        self.assertEqual(result["status"], "SUCCEEDED")
        self.assertEqual(result["stations_count"], 2)
        # 2 stations * 2 Open-Meteo feeds + 1 GDACS page = 5 files
        self.assertEqual(result["total_files"], 5)
        self.assertEqual(fake_s3.put_object.call_count, 5)

        first_call = fake_s3.put_object.call_args_list[0].kwargs
        self.assertEqual(first_call["Bucket"], "test-nepal-lake")
        self.assertTrue(first_call["Key"].startswith("bronze/batch/weather_history/run_date="))
        body = json.loads(first_call["Body"].decode("utf-8"))
        self.assertEqual(body["_meta"]["station"], "Kusum")
        self.assertIn("ingested_at", body["_meta"])


if __name__ == "__main__":
    unittest.main()
