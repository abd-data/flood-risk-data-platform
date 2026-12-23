"""Unit tests for AWS Lambda 2 (stream_alerts/app.py)."""

from __future__ import annotations

import base64
import importlib.util
import io
import json
import os
import sys
import types
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock, patch


def _ensure_fake_aws_modules() -> None:
    if "boto3" not in sys.modules:
        fake_boto3 = types.ModuleType("boto3")
        fake_boto3.client = MagicMock()
        sys.modules["boto3"] = fake_boto3

    if "botocore.exceptions" not in sys.modules:
        fake_botocore = types.ModuleType("botocore")
        fake_exc_mod = types.ModuleType("botocore.exceptions")

        class ClientError(Exception):
            def __init__(self, error_response, operation_name="op"):
                super().__init__(str(error_response))
                self.response = error_response
                self.operation_name = operation_name

        fake_exc_mod.ClientError = ClientError
        fake_botocore.exceptions = fake_exc_mod
        sys.modules["botocore"] = fake_botocore
        sys.modules["botocore.exceptions"] = fake_exc_mod


def _load_stream_lambda():
    _ensure_fake_aws_modules()
    app_path = Path(__file__).resolve().parents[1] / "lambdas" / "stream_alerts" / "app.py"
    spec = importlib.util.spec_from_file_location("stream_alerts_app", app_path)
    mod = importlib.util.module_from_spec(spec)
    assert spec and spec.loader
    spec.loader.exec_module(mod)
    return mod


stream_app = _load_stream_lambda()


def _kinesis_record(payload: str | dict, seq: str = "1") -> dict:
    raw = json.dumps(payload) if isinstance(payload, dict) else payload
    return {
        "kinesis": {
            "sequenceNumber": seq,
            "data": base64.b64encode(raw.encode("utf-8")).decode("ascii"),
        }
    }


SAMPLE_THRESHOLDS = {
    "generated_at": "2026-12-23T00:00:00+00:00",
    "stations": {
        "Khokana": {"median": 0.2, "p90": 5.0, "p95": 10.0, "p99": 30.0},
        "Baireni": {"median": 5.5, "p90": 31.8, "p95": 39.6, "p99": 57.3},
        "Kusum": {"median": 21.6, "p90": 467.8, "p95": 637.3, "p99": 1418.1},
    },
}


class TestLambdaStreamAlerts(unittest.TestCase):
    def setUp(self) -> None:
        stream_app._THRESHOLDS_CACHE["loaded_at"] = 0.0
        stream_app._THRESHOLDS_CACHE["stations"] = {}

    def _run_handler(
        self,
        records: list[dict],
        min_level: str = "Warning",
        skip_freshness: str = "true",
        ddb_side_effect=None,
    ):
        fake_s3 = MagicMock()
        fake_s3.get_object.return_value = {
            "Body": io.BytesIO(json.dumps(SAMPLE_THRESHOLDS).encode("utf-8"))
        }
        fake_sns = MagicMock()
        fake_sqs = MagicMock()
        fake_ddb = MagicMock()
        if ddb_side_effect is not None:
            fake_ddb.put_item.side_effect = ddb_side_effect

        def fake_client(name: str):
            return {"s3": fake_s3, "sns": fake_sns, "sqs": fake_sqs, "dynamodb": fake_ddb}[name]

        env = {
            "S3_BUCKET": "test-nepal-lake",
            "THRESHOLDS_KEY": "gold/station_thresholds.json",
            "SNS_TOPIC_ARN": "arn:aws:sns:eu-west-2:123456789012:alerts",
            "DLQ_URL": "https://sqs.eu-west-2.amazonaws.com/123456789012/dlq",
            "DEDUPE_TABLE": "test-alert-dedupe",
            "ALERT_MIN_LEVEL": min_level,
            "SKIP_FRESHNESS_CHECK": skip_freshness,
            "FRESHNESS_HOURS": "48",
            "DEDUPE_TTL_DAYS": "7",
        }
        with patch.dict(os.environ, env, clear=False), patch.object(
            stream_app.boto3, "client", side_effect=fake_client
        ):
            result = stream_app.lambda_handler({"Records": records}, None)
        return result, fake_sns, fake_sqs, fake_ddb

    def test_digest_batches_warning_and_extreme_into_one_email(self) -> None:
        records = [
            _kinesis_record({"station": "Baireni", "date": "2026-08-26", "river_discharge": 14.2}, "1"),
            _kinesis_record({"station": "Baireni", "date": "2026-08-26", "river_discharge": 43.8}, "2"),
            _kinesis_record({"station": "Baireni", "date": "2026-08-26", "river_discharge": 78.2}, "3"),
            _kinesis_record({"station": "Kusum", "date": "2026-08-26", "river_discharge": 890.0}, "4"),
        ]
        result, fake_sns, fake_sqs, fake_ddb = self._run_handler(records, min_level="Warning")

        self.assertEqual(result["processed_valid"], 4)
        self.assertEqual(result["sent_to_dlq"], 0)
        # Baireni collapsed to its highest severity (Extreme) + Kusum (Warning) = 2 rows in 1 email
        self.assertEqual(result["alerts_triggered"], 2)
        self.assertTrue(result["sns_published"])
        fake_sns.publish.assert_called_once()
        fake_sqs.send_message.assert_not_called()
        self.assertEqual(fake_ddb.put_item.call_count, 2)

        msg = fake_sns.publish.call_args.kwargs["Message"]
        self.assertIn("1 Extreme (p99+), 1 Warning (p95+)", msg)

    def test_alert_min_level_extreme_suppresses_warning(self) -> None:
        records = [
            _kinesis_record({"station": "Kusum", "date": "2026-08-26", "river_discharge": 890.0}, "1"),
        ]
        result, fake_sns, _, _ = self._run_handler(records, min_level="Extreme")

        self.assertEqual(result["alerts_triggered"], 0)
        self.assertFalse(result["sns_published"])
        fake_sns.publish.assert_not_called()

    def test_bad_records_routed_to_dlq_without_blocking_valid_events(self) -> None:
        records = [
            _kinesis_record("{corrupt json", "1"),
            _kinesis_record({"station": "FakeRiver", "date": "2026-08-26", "river_discharge": 5.0}, "2"),
            _kinesis_record({"station": "Baireni", "date": "2026-08-26", "river_discharge": -99.0}, "3"),
            _kinesis_record({"station": "Khokana", "date": "2026-08-26", "river_discharge": 34.8}, "4"),
        ]
        result, fake_sns, fake_sqs, _ = self._run_handler(records)

        self.assertEqual(result["processed_valid"], 1)
        self.assertEqual(result["sent_to_dlq"], 3)
        self.assertEqual(result["alerts_triggered"], 1)
        self.assertEqual(fake_sqs.send_message.call_count, 3)
        fake_sns.publish.assert_called_once()

    def test_freshness_check_blocks_stale_events_when_enabled(self) -> None:
        now_iso = datetime.now(timezone.utc).isoformat()
        records = [
            _kinesis_record(
                {"station": "Khokana", "date": "2026-08-26", "event_time": "2026-08-26T09:00:00Z", "river_discharge": 34.8},
                "1",
            ),
            _kinesis_record(
                {"station": "Baireni", "date": "2026-12-23", "event_time": now_iso, "river_discharge": 78.2},
                "2",
            ),
        ]
        result, fake_sns, _, _ = self._run_handler(records, skip_freshness="false")

        self.assertEqual(result["skipped_stale"], 1)
        self.assertEqual(result["alerts_triggered"], 1)
        fake_sns.publish.assert_called_once()
        self.assertIn("Baireni", fake_sns.publish.call_args.kwargs["Message"])
        self.assertNotIn("Khokana", fake_sns.publish.call_args.kwargs["Message"])

    def test_dynamodb_dedupe_suppresses_duplicate_alert(self) -> None:
        cond_err = stream_app.ClientError(
            {"Error": {"Code": "ConditionalCheckFailedException", "Message": "duplicate"}},
            "PutItem",
        )
        records = [
            _kinesis_record({"station": "Khokana", "date": "2026-08-26", "river_discharge": 34.8}, "1"),
        ]
        result, fake_sns, _, _ = self._run_handler(records, ddb_side_effect=cond_err)

        self.assertEqual(result["suppressed_dedupe"], 1)
        self.assertEqual(result["alerts_triggered"], 0)
        self.assertFalse(result["sns_published"])
        fake_sns.publish.assert_not_called()


if __name__ == "__main__":
    unittest.main()
