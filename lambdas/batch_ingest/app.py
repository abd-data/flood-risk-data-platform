"""AWS Lambda 1: Pull Open-Meteo & GDACS data directly into S3 bronze/batch/.

Zero third-party dependencies (stdlib + boto3 provided by AWS Lambda runtime).
Supports both incremental daily runs (days_back) and explicit backfills
(start_date / end_date).
"""

from __future__ import annotations

import csv
import io
import json
import os
import re
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import date, datetime, timedelta, timezone
from typing import Any

import boto3

ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"
FLOOD_URL = "https://flood-api.open-meteo.com/v1/flood"
FORECAST_URL = "https://api.open-meteo.com/v1/forecast"
GDACS_SEARCH_URL = "https://www.gdacs.org/gdacsapi/api/events/geteventlist/SEARCH"

WEATHER_VARIABLES = [
    "precipitation_sum",
    "rain_sum",
    "temperature_2m_max",
    "temperature_2m_min",
    "temperature_2m_mean",
]
DISCHARGE_VARIABLES = ["river_discharge"]
FORECAST_WEATHER_VARIABLES = ["precipitation"]

DEFAULT_SOURCES = [
    "weather_history",
    "discharge_history",
    "forecast_weather",
    "forecast_discharge",
    "gdacs",
]


def slugify(value: str) -> str:
    """Convert a station name into a filesystem/S3-safe lowercase slug."""
    return re.sub(r"[^a-z0-9]+", "_", value.strip().lower()).strip("_")


def load_stations_from_s3(s3_client: Any, bucket: str, key: str) -> list[dict[str, Any]]:
    """Read and validate stations.csv from S3."""
    obj = s3_client.get_object(Bucket=bucket, Key=key)
    text = obj["Body"].read().decode("utf-8-sig")
    reader = csv.DictReader(io.StringIO(text))
    required = {"station", "lat", "lon", "elev"}
    if not reader.fieldnames or not required.issubset({c.strip() for c in reader.fieldnames}):
        raise ValueError(f"s3://{bucket}/{key} must contain columns: {sorted(required)}")

    stations: list[dict[str, Any]] = []
    for row in reader:
        cleaned = {k.strip(): (v.strip() if isinstance(v, str) else v) for k, v in row.items()}
        if not cleaned.get("station"):
            continue
        stations.append(
            {
                "station": cleaned["station"],
                "slug": slugify(cleaned["station"]),
                "lat": float(cleaned["lat"]),
                "lon": float(cleaned["lon"]),
                "elev": float(cleaned["elev"]),
            }
        )
    if not stations:
        raise ValueError(f"No valid stations found in s3://{bucket}/{key}")
    return stations


def fetch_json(
    url: str,
    params: dict[str, Any] | None = None,
    timeout: int = 30,
    retries: int = 4,
    backoff_sec: float = 2.0,
    rate_limit_wait_sec: float = 65.0,
) -> dict[str, Any]:
    """GET JSON using stdlib urllib with HTTP 429 and transient 5xx retries."""
    full_url = f"{url}?{urllib.parse.urlencode(params)}" if params else url
    req = urllib.request.Request(full_url, headers={"User-Agent": "flood-risk-pipeline/1.0"})
    last_error: Exception | None = None

    for attempt in range(1, retries + 1):
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                body = resp.read().decode("utf-8")
                return json.loads(body)
        except urllib.error.HTTPError as exc:
            last_error = exc
            if exc.code == 429:
                retry_after = exc.headers.get("Retry-After") if exc.headers else None
                wait_sec = (
                    float(retry_after)
                    if retry_after and retry_after.isdigit()
                    else rate_limit_wait_sec
                )
                if attempt < retries:
                    print(f"HTTP 429 rate limit on {url}; sleeping {int(wait_sec)}s (attempt {attempt}/{retries})")
                    time.sleep(wait_sec)
                    continue
                raise
            if exc.code in (500, 502, 503, 504) and attempt < retries:
                time.sleep(backoff_sec * attempt)
                continue
            raise
        except (urllib.error.URLError, TimeoutError, ValueError) as exc:
            last_error = exc
            if attempt < retries:
                time.sleep(backoff_sec * attempt)
                continue
            raise

    raise RuntimeError(f"GET {url} failed after {retries} attempts: {last_error}") from last_error


def put_bronze_json(
    s3_client: Any,
    bucket: str,
    key: str,
    payload: dict[str, Any],
    meta: dict[str, Any],
) -> None:
    """Persist raw API response to S3 with lightweight ingestion metadata."""
    enriched = dict(payload)
    enriched["_meta"] = meta
    s3_client.put_object(
        Bucket=bucket,
        Key=key,
        Body=json.dumps(enriched).encode("utf-8"),
        ContentType="application/json",
    )


def resolve_date_window(event: dict[str, Any], today: date | None = None) -> tuple[str, str]:
    """Resolve explicit start_date/end_date or fall back to days_back window."""
    ref_today = today or date.today()
    start_raw = str(event.get("start_date") or "").strip()
    end_raw = str(event.get("end_date") or "").strip()

    # Open-Meteo archive API typically lags by ~2 days.
    default_end = ref_today - timedelta(days=2)
    days_back = int(event.get("days_back") or 3)
    if days_back < 1:
        raise ValueError("days_back must be >= 1")

    end_date = date.fromisoformat(end_raw) if end_raw else default_end
    start_date = (
        date.fromisoformat(start_raw)
        if start_raw
        else end_date - timedelta(days=days_back - 1)
    )

    if start_date > end_date:
        raise ValueError(f"start_date ({start_date}) cannot be after end_date ({end_date})")

    return start_date.isoformat(), end_date.isoformat()


def _ingest_open_meteo(
    *,
    s3_client: Any,
    bucket: str,
    source: str,
    endpoint: str,
    stations: list[dict[str, Any]],
    section_key: str,
    variables: list[str],
    extra_params: dict[str, Any],
    run_id: str,
    ingested_at: str,
    delay_sec: float,
    meta_extra: dict[str, Any] | None = None,
) -> int:
    written = 0
    total = len(stations)
    for idx, st in enumerate(stations):
        params: dict[str, Any] = {
            "latitude": st["lat"],
            "longitude": st["lon"],
            section_key: ",".join(variables),
            "timezone": "Asia/Kathmandu",
            **extra_params,
        }
        payload = fetch_json(endpoint, params=params)
        key = f"bronze/batch/{source}/run_date={run_id}/{st['slug']}.json"
        meta = {
            "source": source,
            "station": st["station"],
            "station_slug": st["slug"],
            "ingested_at": ingested_at,
            **(meta_extra or {}),
        }
        put_bronze_json(s3_client, bucket, key, payload, meta)
        written += 1

        if delay_sec > 0 and idx < total - 1:
            time.sleep(delay_sec)
    return written


def _ingest_gdacs(
    *,
    s3_client: Any,
    bucket: str,
    from_date: str,
    to_date: str,
    run_id: str,
    ingested_at: str,
    max_pages: int = 10,
) -> int:
    written = 0
    page_size = 100
    for page in range(1, max_pages + 1):
        params = {
            "eventlist": "FL",
            "alertlevel": "green;orange;red",
            "fromdate": from_date,
            "todate": to_date,
            "pagenumber": page,
            "pagesize": page_size,
        }
        payload = fetch_json(GDACS_SEARCH_URL, params=params)
        features = payload.get("features") or []
        if not features:
            break

        key = f"bronze/batch/gdacs/run_date={run_id}/gdacs_page_{page}.json"
        meta = {
            "source": "gdacs",
            "ingested_at": ingested_at,
            "from_date": from_date,
            "to_date": to_date,
            "page": page,
        }
        put_bronze_json(s3_client, bucket, key, payload, meta)
        written += 1

        if len(features) < page_size:
            break
    return written


def lambda_handler(event: dict[str, Any] | None, context: Any) -> dict[str, Any]:
    """Ingest weather/discharge history, forecasts, and GDACS alerts to S3."""
    evt = event or {}
    bucket = os.environ["S3_BUCKET"]
    stations_key = os.environ.get("STATIONS_KEY", "bronze/lookup/stations.csv")
    delay_sec = float(os.environ.get("REQUEST_DELAY_SEC", "1.5"))
    forecast_weather_days = int(evt.get("forecast_weather_days") or 7)
    forecast_discharge_days = int(evt.get("forecast_discharge_days") or 14)
    sources = evt.get("sources") or DEFAULT_SOURCES

    start_date, end_date = resolve_date_window(evt)
    now = datetime.now(timezone.utc)
    ingested_at = now.isoformat()
    run_id = now.strftime("%Y-%m-%dT%H%M%SZ")

    s3_client = boto3.client("s3")
    stations = load_stations_from_s3(s3_client, bucket, stations_key)

    counts: dict[str, int] = {}

    if "weather_history" in sources:
        counts["weather_history"] = _ingest_open_meteo(
            s3_client=s3_client,
            bucket=bucket,
            source="weather_history",
            endpoint=ARCHIVE_URL,
            stations=stations,
            section_key="daily",
            variables=WEATHER_VARIABLES,
            extra_params={"start_date": start_date, "end_date": end_date},
            run_id=run_id,
            ingested_at=ingested_at,
            delay_sec=delay_sec,
            meta_extra={"start_date": start_date, "end_date": end_date},
        )

    if "discharge_history" in sources:
        counts["discharge_history"] = _ingest_open_meteo(
            s3_client=s3_client,
            bucket=bucket,
            source="discharge_history",
            endpoint=FLOOD_URL,
            stations=stations,
            section_key="daily",
            variables=DISCHARGE_VARIABLES,
            extra_params={"start_date": start_date, "end_date": end_date},
            run_id=run_id,
            ingested_at=ingested_at,
            delay_sec=delay_sec,
            meta_extra={"start_date": start_date, "end_date": end_date},
        )

    if "forecast_weather" in sources:
        counts["forecast_weather"] = _ingest_open_meteo(
            s3_client=s3_client,
            bucket=bucket,
            source="forecast_weather",
            endpoint=FORECAST_URL,
            stations=stations,
            section_key="hourly",
            variables=FORECAST_WEATHER_VARIABLES,
            extra_params={"forecast_days": forecast_weather_days},
            run_id=run_id,
            ingested_at=ingested_at,
            delay_sec=delay_sec,
            meta_extra={"forecast_days": forecast_weather_days},
        )

    if "forecast_discharge" in sources:
        counts["forecast_discharge"] = _ingest_open_meteo(
            s3_client=s3_client,
            bucket=bucket,
            source="forecast_discharge",
            endpoint=FLOOD_URL,
            stations=stations,
            section_key="daily",
            variables=DISCHARGE_VARIABLES,
            extra_params={"forecast_days": forecast_discharge_days},
            run_id=run_id,
            ingested_at=ingested_at,
            delay_sec=delay_sec,
            meta_extra={"forecast_days": forecast_discharge_days},
        )

    if "gdacs" in sources:
        # GDACS runs up to today (even when Open-Meteo archive lags by ~2 days).
        gdacs_to = evt.get("end_date") or date.today().isoformat()
        gdacs_from = evt.get("start_date") or (date.fromisoformat(gdacs_to) - timedelta(days=30)).isoformat()
        counts["gdacs"] = _ingest_gdacs(
            s3_client=s3_client,
            bucket=bucket,
            from_date=str(gdacs_from),
            to_date=str(gdacs_to),
            run_id=run_id,
            ingested_at=ingested_at,
        )

    total_files = sum(counts.values())
    result = {
        "status": "SUCCEEDED",
        "bucket": bucket,
        "run_id": run_id,
        "ingested_at": ingested_at,
        "start_date": start_date,
        "end_date": end_date,
        "stations_count": len(stations),
        "files_written": counts,
        "total_files": total_files,
    }
    print(json.dumps(result))
    return result
