"""AWS Lambda 2: Kinesis -> Validation/DLQ -> Freshness -> DynamoDB Dedupe -> SNS Digest.

Hot path for Phase 2 Streaming:
- Reads batches of JSON events from Kinesis Data Stream.
- Validates required fields and numeric ranges. Corrupt/invalid records are
  routed to an SQS Dead Letter Queue (DLQ) without blocking healthy events.
- Enforces an event freshness check (default <= 48h, overrideable via
  SKIP_FRESHNESS_CHECK=true for historical demo replays).
- Compares river_discharge against cached gold/station_thresholds.json from S3.
- Deduplicates alerts via DynamoDB (station#date -> last_rank, 7-day TTL) so
  duplicate replays do not spam SNS and only escalations (Warning -> Extreme) re-alert.
- Sends ONE clean digest SNS email per batch.
"""

from __future__ import annotations

import base64
import json
import os
import time
from datetime import datetime, timedelta, timezone
from typing import Any

import boto3
from botocore.exceptions import ClientError

SEVERITY_RANK = {"Normal": 0, "Watch": 1, "Warning": 2, "Extreme": 3}

_THRESHOLDS_CACHE: dict[str, Any] = {"loaded_at": 0.0, "stations": {}}
CACHE_TTL_SEC = 300


def _parse_bool(value: str | None) -> bool:
    return str(value or "").strip().lower() in ("true", "1", "yes")


def _parse_event_timestamp(event: dict[str, Any]) -> datetime:
    """Parse event_time (preferred), ingested_at, or date midnight UTC."""
    for field in ("event_time", "ingested_at"):
        raw = event.get(field)
        if isinstance(raw, str) and raw.strip():
            text = raw.strip().replace("Z", "+00:00")
            try:
                dt = datetime.fromisoformat(text)
                return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
            except ValueError:
                pass
    return datetime.strptime(event["date"], "%Y-%m-%d").replace(tzinfo=timezone.utc)


def load_thresholds(s3_client, bucket: str, key: str, force: bool = False) -> dict[str, dict[str, Any]]:
    """Load station thresholds from S3 with a 5-minute warm-container cache."""
    now = time.time()
    if not force and _THRESHOLDS_CACHE["stations"] and (now - _THRESHOLDS_CACHE["loaded_at"]) < CACHE_TTL_SEC:
        return _THRESHOLDS_CACHE["stations"]

    obj = s3_client.get_object(Bucket=bucket, Key=key)
    payload = json.loads(obj["Body"].read().decode("utf-8"))
    stations = payload.get("stations", {})
    _THRESHOLDS_CACHE["stations"] = stations
    _THRESHOLDS_CACHE["loaded_at"] = now
    return stations


def validate_event(raw_bytes: bytes, valid_stations: set[str]) -> tuple[dict[str, Any] | None, str | None]:
    """Return (normalized_event, None) or (None, error_reason)."""
    try:
        text = raw_bytes.decode("utf-8").strip()
        event = json.loads(text)
    except Exception as exc:
        return None, f"invalid_json: {exc}"

    if not isinstance(event, dict):
        return None, "event_not_object"

    station = event.get("station")
    if not station or not isinstance(station, str):
        return None, "missing_station"
    if valid_stations and station not in valid_stations:
        return None, f"unknown_station:{station}"

    obs_date = event.get("date")
    if not obs_date or not isinstance(obs_date, str):
        return None, "missing_date"
    try:
        datetime.strptime(obs_date[:10], "%Y-%m-%d")
    except ValueError:
        return None, f"invalid_date:{obs_date}"

    discharge = event.get("river_discharge")
    if discharge is None:
        return None, "null_river_discharge"
    try:
        discharge_val = float(discharge)
    except (TypeError, ValueError):
        return None, f"non_numeric_river_discharge:{discharge}"
    if discharge_val < 0:
        return None, f"negative_river_discharge:{discharge_val}"

    rain = event.get("precipitation_sum")
    if rain is not None:
        try:
            if float(rain) < 0:
                return None, f"negative_precipitation_sum:{rain}"
        except (TypeError, ValueError):
            return None, f"non_numeric_precipitation_sum:{rain}"

    normalized = dict(event)
    normalized["river_discharge"] = discharge_val
    normalized["date"] = obs_date[:10]
    return normalized, None


def classify_risk(discharge: float, threshold: dict[str, Any]) -> tuple[str, float | None]:
    """Return (risk_level, flow_ratio_vs_median)."""
    median = float(threshold.get("median") or 0.0)
    p90 = float(threshold.get("p90") or 0.0)
    p95 = float(threshold.get("p95") or 0.0)
    p99 = float(threshold.get("p99") or 0.0)

    ratio = round(discharge / median, 2) if median > 0 else None
    if discharge >= p99:
        return "Extreme", ratio
    if discharge >= p95:
        return "Warning", ratio
    if discharge >= p90:
        return "Watch", ratio
    return "Normal", ratio


def send_to_dlq(sqs_client, dlq_url: str, raw_text: str, reason: str, sequence_number: str = "") -> None:
    """Send one malformed/invalid streaming record to SQS DLQ."""
    body = json.dumps(
        {
            "error_reason": reason,
            "kinesis_sequence_number": sequence_number,
            "failed_at": datetime.now(timezone.utc).isoformat(),
            "raw_payload": raw_text[:4096],
        }
    )
    sqs_client.send_message(QueueUrl=dlq_url, MessageBody=body)


def claim_alert_slot(
    ddb_client,
    table_name: str,
    station: str,
    obs_date: str,
    level: str,
    ttl_days: int,
) -> bool:
    """Atomically record station#date -> rank in DynamoDB if new or escalated.

    Returns True when SNS should fire, False when suppressed as a duplicate.
    """
    dedupe_key = f"{station}#{obs_date}"
    new_rank = SEVERITY_RANK[level]
    now_epoch = int(time.time())
    expires_at = now_epoch + (ttl_days * 86400)

    try:
        ddb_client.put_item(
            TableName=table_name,
            Item={
                "dedupe_key": {"S": dedupe_key},
                "station": {"S": station},
                "date": {"S": obs_date},
                "last_level": {"S": level},
                "last_rank": {"N": str(new_rank)},
                "updated_at": {"S": datetime.now(timezone.utc).isoformat()},
                "expires_at": {"N": str(expires_at)},
            },
            ConditionExpression="attribute_not_exists(dedupe_key) OR last_rank < :new_rank",
            ExpressionAttributeValues={":new_rank": {"N": str(new_rank)}},
        )
        return True
    except ClientError as exc:
        code = exc.response.get("Error", {}).get("Code", "")
        if code == "ConditionalCheckFailedException":
            return False
        raise


def format_digest_email(alerts: list[dict[str, Any]], min_level: str) -> tuple[str, str]:
    """Build ONE clean SNS digest email summarizing all new/escalated alerts."""
    extreme_count = sum(1 for a in alerts if a["risk_level"] == "Extreme")
    warning_count = sum(1 for a in alerts if a["risk_level"] == "Warning")
    top_tag = "EXTREME" if extreme_count > 0 else min_level.upper()
    subject = f"[Nepal Flood Alert - {top_tag}] {len(alerts)} event(s) detected"[:100]

    lines = [
        "Real-time Nepal Flood Risk Streaming Alert (Digest)",
        f"Generated at (UTC): {datetime.now(timezone.utc).isoformat()}",
        f"Threshold filter: >= {min_level}",
        f"Summary: {extreme_count} Extreme (p99+), {warning_count} Warning (p95+)",
        "",
        "Station | Date | Event Time | Peak Flow (m3/s) | Ratio | Level | Cutoff",
        "-" * 86,
    ]
    for a in alerts:
        ratio_str = f"{a['flow_ratio']:.2f}x" if a["flow_ratio"] is not None else "n/a"
        cutoff_key = "p99" if a["risk_level"] == "Extreme" else "p95"
        cutoff_val = a["thresholds"].get(cutoff_key, "n/a")
        lines.append(
            f"{a['station']} | {a['date']} | {a['event_time']} | "
            f"{a['river_discharge']:.2f} | {ratio_str} | {a['risk_level']} | {cutoff_key}={cutoff_val}"
        )
    lines.extend(
        [
            "",
            "Deduplication: DynamoDB tracks station+date -> last_level (7-day TTL) so only new or escalated alerts fire.",
            "Archive: Raw streaming events are saved in S3 bronze/stream/ (90-day retention) and reconciled with Batch (batch > stream).",
        ]
    )
    return subject, "\n".join(lines)


def lambda_handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    bucket = os.environ["S3_BUCKET"]
    thresholds_key = os.environ.get("THRESHOLDS_KEY", "gold/station_thresholds.json")
    sns_topic_arn = os.environ["SNS_TOPIC_ARN"]
    dlq_url = os.environ["DLQ_URL"]
    dedupe_table = os.environ.get("DEDUPE_TABLE", "").strip()
    min_level = os.environ.get("ALERT_MIN_LEVEL", "Warning").strip().title()
    if min_level not in SEVERITY_RANK:
        min_level = "Warning"
    min_rank = SEVERITY_RANK[min_level]
    skip_freshness = _parse_bool(os.environ.get("SKIP_FRESHNESS_CHECK", "false"))
    freshness_hours = int(os.environ.get("FRESHNESS_HOURS", "48"))
    dedupe_ttl_days = int(os.environ.get("DEDUPE_TTL_DAYS", "7"))

    s3_client = boto3.client("s3")
    sns_client = boto3.client("sns")
    sqs_client = boto3.client("sqs")
    ddb_client = boto3.client("dynamodb") if dedupe_table else None

    stations = load_thresholds(s3_client, bucket, thresholds_key)
    valid_stations = set(stations.keys())
    now_utc = datetime.now(timezone.utc)

    records = event.get("Records", [])
    processed = 0
    sent_to_dlq = 0
    skipped_stale = 0
    suppressed_dedupe = 0

    # Keep only the highest-severity (and highest-flow tiebreak) alert per station+date in this batch
    batch_candidates: dict[tuple[str, str], dict[str, Any]] = {}

    for rec in records:
        kinesis_meta = rec.get("kinesis", {})
        b64_data = kinesis_meta.get("data", "")
        seq_no = kinesis_meta.get("sequenceNumber", "")

        try:
            raw_bytes = base64.b64decode(b64_data)
        except Exception as exc:
            send_to_dlq(sqs_client, dlq_url, str(b64_data), f"invalid_base64: {exc}", seq_no)
            sent_to_dlq += 1
            continue

        parsed, err = validate_event(raw_bytes, valid_stations)
        if err or parsed is None:
            send_to_dlq(
                sqs_client,
                dlq_url,
                raw_bytes.decode("utf-8", errors="replace"),
                err or "validation_failed",
                seq_no,
            )
            sent_to_dlq += 1
            continue

        processed += 1
        event_ts = _parse_event_timestamp(parsed)
        if not skip_freshness and (now_utc - event_ts) > timedelta(hours=freshness_hours):
            skipped_stale += 1
            continue

        station = parsed["station"]
        obs_date = parsed["date"]
        th = stations.get(station, {})
        level, ratio = classify_risk(parsed["river_discharge"], th)

        if SEVERITY_RANK[level] < min_rank:
            continue

        key = (station, obs_date)
        existing = batch_candidates.get(key)
        candidate = {
            "station": station,
            "date": obs_date,
            "event_time": str(parsed.get("event_time") or parsed.get("ingested_at") or obs_date),
            "river_discharge": parsed["river_discharge"],
            "flow_ratio": ratio,
            "risk_level": level,
            "thresholds": th,
        }
        if existing is None:
            batch_candidates[key] = candidate
        else:
            prev_rank = SEVERITY_RANK[existing["risk_level"]]
            curr_rank = SEVERITY_RANK[level]
            if curr_rank > prev_rank or (
                curr_rank == prev_rank and candidate["river_discharge"] > existing["river_discharge"]
            ):
                batch_candidates[key] = candidate

    alerts_to_send: list[dict[str, Any]] = []
    for candidate in batch_candidates.values():
        if ddb_client is not None:
            should_alert = claim_alert_slot(
                ddb_client,
                dedupe_table,
                candidate["station"],
                candidate["date"],
                candidate["risk_level"],
                dedupe_ttl_days,
            )
            if not should_alert:
                suppressed_dedupe += 1
                continue
        alerts_to_send.append(candidate)

    sns_published = False
    if alerts_to_send:
        subject, message = format_digest_email(alerts_to_send, min_level)
        sns_client.publish(TopicArn=sns_topic_arn, Subject=subject, Message=message)
        sns_published = True

    summary = {
        "records_received": len(records),
        "processed_valid": processed,
        "sent_to_dlq": sent_to_dlq,
        "skipped_stale": skipped_stale,
        "suppressed_dedupe": suppressed_dedupe,
        "alerts_triggered": len(alerts_to_send),
        "sns_published": sns_published,
        "min_level": min_level,
        "skip_freshness_check": skip_freshness,
    }
    print(json.dumps(summary))
    return summary
